//! Agent threads created from outside the app (the CLI's
//! `--agent-thread`), without bringing a window, a project or the thread
//! forward: the thread appears in the sidebar and runs there.

use std::{path::PathBuf, time::Duration};

use acp_thread::AcpThread;
use agent_client_protocol::v2::schema as acp_v2;
use anyhow::{Context as _, Result, anyhow, bail};
use futures::{FutureExt as _, StreamExt as _, channel::mpsc};
use gpui::{App, AsyncApp, Entity, SharedString, WindowHandle};
use project::AgentId;
use serde::{Deserialize, Serialize};
use settings::AgentConfigOptionValue;
use util::ResultExt as _;
use workspace::{MultiWorkspace, Workspace};

use crate::{
    Agent, AgentInitialContent, AgentPanel, AgentThreadSource, ConversationView,
    agent_panel::CreateThreadOptions, thread_metadata_store::ThreadMetadataStore,
};

/// A new workspace loads the agents it can run a moment after it opens.
const AGENT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(15);
/// Starting an agent can include downloading it.
const SESSION_START_TIMEOUT: Duration = Duration::from_secs(120);
const PROMPT_SEND_TIMEOUT: Duration = Duration::from_secs(30);
/// A workspace adds its panels a moment after it opens.
const PANEL_LOAD_TIMEOUT: Duration = Duration::from_secs(15);
/// For the defaults from the settings and the requested options together;
/// each one is a request to the agent.
const CONFIG_OPTIONS_TIMEOUT: Duration = Duration::from_secs(30);
const TITLE_SYNC_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentThreadRequest {
    Create(CreateAgentThread),
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateAgentThread {
    /// Root folder of the project the thread runs in.
    pub project: PathBuf,
    /// The ssh host the project is on. The project is local when absent.
    #[serde(default)]
    pub host: Option<String>,
    /// Id of the agent (`claude-acp`). The project's selected agent when absent.
    #[serde(default)]
    pub agent: Option<String>,
    /// Title of the thread, kept like one the user gave it.
    #[serde(default)]
    pub title: Option<String>,
    pub prompt: String,
    /// Session options of the agent (its model, its effort), set in this
    /// order before the prompt is sent.
    #[serde(default)]
    pub config_options: Vec<ConfigOptionRequest>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigOptionRequest {
    pub id: String,
    pub value: String,
}

#[derive(Debug, Serialize)]
pub struct DispatchedAgentThread {
    pub thread_id: String,
    pub session_id: String,
    /// Whether the prompt went to the agent. A thread whose prompt did not
    /// stays, with the prompt in its editor, for the user to send.
    pub sent: bool,
}

/// Starts a thread in `workspace` with the request's prompt and leaves the
/// active thread, the active workspace and the focus as they are.
pub async fn create_thread_in_background(
    workspace: Entity<Workspace>,
    window: WindowHandle<MultiWorkspace>,
    request: CreateAgentThread,
    cx: &mut AsyncApp,
) -> Result<DispatchedAgentThread> {
    if request.prompt.trim().is_empty() {
        bail!("the prompt is empty");
    }

    let panel = agent_panel(&workspace, cx)
        .await
        .context("the project has no agent panel (is `disable_ai` on?)")?;

    let agent = match request.agent.as_deref() {
        None => None,
        Some(id) if id == agent::ZED_AGENT_ID.as_ref() => Some(Agent::NativeAgent),
        Some(id) => Some(known_external_agent(&workspace, id, cx).await?),
    };
    let title = request
        .title
        .as_deref()
        .map(str::trim)
        .filter(|title| !title.is_empty())
        .map(|title| SharedString::from(title.to_string()));

    create_thread_in_panel(
        panel,
        window,
        agent,
        title,
        request.prompt,
        &request.config_options,
        cx,
    )
    .await
}

async fn agent_panel(
    workspace: &Entity<Workspace>,
    cx: &mut AsyncApp,
) -> Option<Entity<AgentPanel>> {
    let (added_tx, mut added_rx) = mpsc::unbounded();
    let _subscription = cx.update(|cx| {
        cx.subscribe(workspace, move |_, event: &workspace::Event, _| {
            if matches!(event, workspace::Event::PanelAdded(_)) {
                added_tx.unbounded_send(()).ok();
            }
        })
    });
    let mut timed_out = cx.background_executor().timer(PANEL_LOAD_TIMEOUT).fuse();
    loop {
        let panel = workspace.read_with(cx, |workspace, cx| workspace.panel::<AgentPanel>(cx));
        if panel.is_some() {
            return panel;
        }
        futures::select_biased! {
            _ = added_rx.next() => {}
            _ = timed_out => return None,
        }
    }
}

async fn create_thread_in_panel(
    panel: Entity<AgentPanel>,
    window: WindowHandle<MultiWorkspace>,
    agent: Option<Agent>,
    title: Option<SharedString>,
    prompt: String,
    config_options: &[ConfigOptionRequest],
    cx: &mut AsyncApp,
) -> Result<DispatchedAgentThread> {
    let options = CreateThreadOptions {
        title: title.clone(),
        // The prompt is sent below, once the session has its options.
        initial_content: Some(AgentInitialContent::ContentBlock {
            blocks: vec![acp_v2::ContentBlock::Text(acp_v2::TextContent::new(prompt))],
            auto_submit: false,
        }),
        agent,
        model: None,
        work_dirs: None,
    };
    let (thread_id, conversation_view) = window.update(cx, |_, window, cx| {
        panel.update(cx, |panel, cx| {
            let thread_id = panel.create_thread_with_options(
                options,
                AgentThreadSource::AgentPanel,
                window,
                cx,
            );
            panel.keep_dispatched_thread(thread_id);
            let conversation_view = panel.conversation_view_for_id(&thread_id, cx).cloned();
            (thread_id, conversation_view)
        })
    })?;

    let started = match conversation_view {
        Some(conversation_view) => {
            start_thread(&conversation_view, window, title, config_options, cx).await
        }
        None => Err(anyhow!("the new thread is not in the panel")),
    };
    match &started {
        Err(_) => {
            window
                .update(cx, |_, window, cx| {
                    panel.update(cx, |panel, cx| {
                        panel.remove_thread_without_activating_draft(thread_id, window, cx);
                    });
                })
                .log_err();
            panel.update(cx, |panel, cx| {
                panel.release_dispatched_thread(thread_id, cx)
            });
        }
        // An unsent thread keeps its place, with the brief in its editor, for
        // the user to send; the panel does not count that as saved input.
        Ok((_, false)) => {}
        Ok((_, true)) => panel.update(cx, |panel, cx| {
            panel.release_dispatched_thread(thread_id, cx)
        }),
    }
    match started {
        Ok((session_id, sent)) => Ok(DispatchedAgentThread {
            thread_id: thread_id.to_key_string(),
            session_id: session_id.0.to_string(),
            sent,
        }),
        Err(error) => Err(error.context("no thread was created")),
    }
}

/// Gives the new thread its options and title once its session exists, and
/// sends its prompt. Returns the session and whether the prompt was sent.
async fn start_thread(
    conversation_view: &Entity<ConversationView>,
    window: WindowHandle<MultiWorkspace>,
    title: Option<SharedString>,
    config_options: &[ConfigOptionRequest],
    cx: &mut AsyncApp,
) -> Result<(acp_v2::SessionId, bool)> {
    let session_started = wait_for(conversation_view, SESSION_START_TIMEOUT, cx, |view, _| {
        if view.root_thread_view().is_some() {
            Some(Ok(()))
        } else if view.as_connected().is_some() {
            Some(Err(anyhow!(
                "the agent asks to sign in; sign in to it in Zed first"
            )))
        } else if let Some(error) = view.load_error() {
            Some(Err(anyhow!("the agent did not start: {error}")))
        } else if !view.is_loading() {
            Some(Err(anyhow!("the agent did not start")))
        } else {
            None
        }
    })
    .await;
    session_started.with_context(|| {
        format!(
            "the agent started no session within {} s",
            SESSION_START_TIMEOUT.as_secs()
        )
    })??;
    let (thread_view, thread) = conversation_view
        .read_with(cx, |view, cx| {
            view.root_thread_view().zip(view.root_thread(cx))
        })
        .context("the thread closed while it started")?;

    let timed_out = cx.background_executor().timer(CONFIG_OPTIONS_TIMEOUT);
    futures::select_biased! {
        applied = apply_config_options(&thread, config_options, cx).fuse() => applied?,
        _ = timed_out.fuse() => bail!(
            "the agent did not take its options within {} s",
            CONFIG_OPTIONS_TIMEOUT.as_secs()
        ),
    }

    if let Some(title) = title {
        let title_sync = thread_view.update(cx, |thread_view, cx| {
            if let Some(store) = ThreadMetadataStore::try_global(cx) {
                let thread_id = thread_view.root_thread_id;
                store.update(cx, |store, cx| {
                    store.set_title_override(thread_id, title.clone(), cx);
                });
            }
            thread_view.renamed_title_sync(title, cx)
        });
        // The agent names a session from its first prompt unless it already has a title.
        // The title stays in Zed when the agent does not take it.
        let timed_out = cx.background_executor().timer(TITLE_SYNC_TIMEOUT);
        futures::select_biased! {
            synced = title_sync.fuse() => {
                synced.context("the agent did not take the thread's title").log_err();
            }
            _ = timed_out.fuse() => log::warn!(
                "the agent did not take the thread's title within {} s",
                TITLE_SYNC_TIMEOUT.as_secs()
            ),
        }
    }

    window.update(cx, |_, window, cx| {
        thread_view.update(cx, |thread_view, cx| thread_view.send(window, cx));
    })?;

    let sent = wait_for(&thread, PROMPT_SEND_TIMEOUT, cx, |thread, _| {
        (!thread.is_draft_thread()).then_some(())
    })
    .await
    .is_some();
    let session_id = thread.read_with(cx, |thread, _| thread.session_id().clone());
    Ok((session_id, sent))
}

async fn known_external_agent(
    workspace: &Entity<Workspace>,
    id: &str,
    cx: &mut AsyncApp,
) -> Result<Agent> {
    let store = workspace.read_with(cx, |workspace, cx| {
        workspace.project().read(cx).agent_server_store().clone()
    });
    let known = wait_for(&store, AGENT_LOOKUP_TIMEOUT, cx, |store, _| {
        store
            .external_agents()
            .any(|known| known.0.as_ref() == id)
            .then_some(())
    })
    .await;
    if known.is_none() {
        let available = store.read_with(cx, |store, _| {
            store
                .external_agents()
                .map(|known| known.0.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        });
        bail!("unknown agent `{id}`; the project has: {available}");
    }
    Ok(Agent::Custom {
        id: AgentId::new(id.to_string()),
    })
}

async fn apply_config_options(
    thread: &Entity<AcpThread>,
    requested: &[ConfigOptionRequest],
    cx: &mut AsyncApp,
) -> Result<()> {
    let (connection, session_id) = thread.read_with(cx, |thread, _| {
        (thread.connection().clone(), thread.session_id().clone())
    });
    // Only ACP v1 applies the settings' defaults after the session started;
    // v2 has them in place before.
    let acp_connection = connection
        .clone()
        .downcast::<agent_servers::AcpConnection>();
    // The prompt goes out with the defaults in place, and a requested option
    // set before they are through would be overwritten.
    if let Some(defaults_applied) = acp_connection
        .as_ref()
        .and_then(|connection| connection.default_config_applied(&session_id))
        && defaults_applied.await.is_err()
    {
        bail!("the session closed while it started");
    }
    if requested.is_empty() {
        return Ok(());
    }
    let config = cx
        .update(|cx| connection.session_config_options(&session_id, cx))
        .context("the agent has no session options")?;

    for request in requested {
        let options = config.config_options();
        let option = options
            .iter()
            .find(|option| option.config_id.0.as_ref() == request.id)
            .with_context(|| {
                let available = options
                    .iter()
                    .map(|option| option.config_id.0.as_ref())
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "the agent has no option `{}`; it has: {available}",
                    request.id
                )
            })?;
        if current_value(option).as_deref() == Some(request.value.as_str()) {
            continue;
        }
        let value = option_value(option, &request.value)?;
        let updated = cx
            .update(|cx| config.set_config_option(option.config_id.clone(), value, cx))
            .await
            .with_context(|| format!("setting the agent's option `{}`", request.id))?;
        let applied = updated
            .iter()
            .find(|updated| updated.config_id == option.config_id)
            .and_then(current_value);
        if applied.as_deref() != Some(request.value.as_str()) {
            bail!(
                "the agent set its option `{}` to `{}`, not `{}`",
                request.id,
                applied.unwrap_or_default(),
                request.value
            );
        }
    }

    // Changing an option (the model) can reset another one (its effort) to
    // the agent's own default, away from the default in the settings.
    let Some(acp_connection) = acp_connection else {
        return Ok(());
    };
    let options = config.config_options();
    for option in &options {
        let id = option.config_id.0.as_ref();
        if requested.iter().any(|request| request.id == id) {
            continue;
        }
        let Some(default) = acp_connection.default_config_option(id) else {
            continue;
        };
        let default = match default {
            AgentConfigOptionValue::ValueId(value) => value,
            AgentConfigOptionValue::Boolean(value) => value.to_string(),
        };
        if current_value(option).as_deref() == Some(default.as_str()) {
            continue;
        }
        let Some(value) = option_value(option, &default).log_err() else {
            continue;
        };
        cx.update(|cx| config.set_config_option(option.config_id.clone(), value, cx))
            .await
            .with_context(|| format!("restoring the default of the agent's option `{id}`"))
            .log_err();
    }

    // A restored default can in turn have reset a requested option.
    let options = config.config_options();
    for request in requested {
        let applied = options
            .iter()
            .find(|option| option.config_id.0.as_ref() == request.id)
            .and_then(current_value);
        if applied.as_deref() != Some(request.value.as_str()) {
            bail!(
                "the agent's option `{}` ended at `{}`, not `{}`",
                request.id,
                applied.unwrap_or_default(),
                request.value
            );
        }
    }
    Ok(())
}

fn option_value(
    option: &acp_v2::SessionConfigOption,
    value: &str,
) -> Result<acp_v2::SessionConfigOptionValue> {
    let id = option.config_id.0.as_ref();
    match &option.kind {
        acp_v2::SessionConfigKind::Select(select) => {
            let offered = offered_values(select);
            if !offered.contains(&value) {
                bail!(
                    "`{value}` is not a value of the agent's option `{id}`; it offers: {}",
                    offered.join(", ")
                );
            }
            Ok(acp_v2::SessionConfigOptionValue::id(value.to_string()))
        }
        acp_v2::SessionConfigKind::Boolean(_) => Ok(acp_v2::SessionConfigOptionValue::boolean(
            value
                .parse()
                .with_context(|| format!("the agent's option `{id}` takes true or false"))?,
        )),
        _ => bail!("the agent's option `{id}` cannot be set"),
    }
}

fn current_value(option: &acp_v2::SessionConfigOption) -> Option<String> {
    match &option.kind {
        acp_v2::SessionConfigKind::Select(select) => Some(select.current_value.0.to_string()),
        acp_v2::SessionConfigKind::Boolean(boolean) => Some(boolean.current_value.to_string()),
        _ => None,
    }
}

fn offered_values(select: &acp_v2::SessionConfigSelect) -> Vec<&str> {
    match &select.options {
        acp_v2::SessionConfigSelectOptions::Ungrouped(options) => options
            .iter()
            .map(|option| option.value.0.as_ref())
            .collect(),
        acp_v2::SessionConfigSelectOptions::Grouped(groups) => groups
            .iter()
            .flat_map(|group| group.options.iter())
            .map(|option| option.value.0.as_ref())
            .collect(),
        _ => Vec::new(),
    }
}

/// Waits until `check` returns a value for the entity, checking again each
/// time the entity notifies. `None` after the timeout.
async fn wait_for<T: 'static, R>(
    entity: &Entity<T>,
    timeout: Duration,
    cx: &mut AsyncApp,
    mut check: impl FnMut(&T, &App) -> Option<R>,
) -> Option<R> {
    let (changed_tx, mut changed_rx) = mpsc::unbounded();
    let _subscription = cx.update(|cx| {
        cx.observe(entity, move |_, _| {
            changed_tx.unbounded_send(()).ok();
        })
    });
    let mut timed_out = cx.background_executor().timer(timeout).fuse();
    loop {
        if let Some(result) = entity.read_with(cx, |entity, cx| check(entity, cx)) {
            return Some(result);
        }
        futures::select_biased! {
            _ = changed_rx.next() => {}
            _ = timed_out => return None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{init_test, set_stub_agent_connection};
    use acp_thread::{AgentThreadEntry, StubAgentConnection};
    use fs::FakeFs;
    use gpui::{AppContext as _, TestAppContext, VisualTestContext};
    use project::Project;
    use serde_json::json;
    use std::path::Path;

    async fn setup_panel(
        cx: &mut TestAppContext,
    ) -> (
        Entity<AgentPanel>,
        WindowHandle<MultiWorkspace>,
        VisualTestContext,
    ) {
        init_test(cx);
        cx.update(|cx| {
            agent::ThreadStore::init_global(cx);
            language_model::LanguageModelRegistry::test(cx);
            ThreadMetadataStore::init_global(cx);
        });

        let fs = FakeFs::new(cx.executor());
        cx.update(|cx| <dyn fs::Fs>::set_global(fs.clone(), cx));
        fs.insert_tree("/project", json!({ "file.txt": "" })).await;
        let project = Project::test(fs.clone(), [Path::new("/project")], cx).await;

        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project.clone(), window, cx));
        let workspace = multi_workspace
            .read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone())
            .unwrap();
        let mut cx = VisualTestContext::from_window(multi_workspace.into(), cx);
        let panel = workspace.update_in(&mut cx, |workspace, window, cx| {
            cx.new(|cx| AgentPanel::new(workspace, window, cx))
        });
        (panel, multi_workspace, cx)
    }

    fn dispatch(
        panel: &Entity<AgentPanel>,
        window: WindowHandle<MultiWorkspace>,
        title: &str,
        prompt: &str,
        config_options: Vec<ConfigOptionRequest>,
        cx: &mut VisualTestContext,
    ) -> gpui::Task<Result<DispatchedAgentThread>> {
        let panel = panel.clone();
        let title = SharedString::from(title.to_string());
        let prompt = prompt.to_string();
        cx.update(|_, cx| {
            cx.spawn(async move |cx| {
                create_thread_in_panel(
                    panel,
                    window,
                    Some(Agent::Stub),
                    Some(title),
                    prompt,
                    &config_options,
                    cx,
                )
                .await
            })
        })
    }

    #[gpui::test]
    async fn test_create_thread_sends_prompt_without_activating_thread(cx: &mut TestAppContext) {
        let (panel, window, mut cx) = setup_panel(cx).await;
        let _stub_connection = set_stub_agent_connection(StubAgentConnection::new());
        let active_thread_before = panel.read_with(&cx, |panel, cx| panel.active_thread_id(cx));

        let dispatched = dispatch(
            &panel,
            window,
            "FX1: fix login",
            "Fix the login redirect",
            Vec::new(),
            &mut cx,
        );
        cx.run_until_parked();
        let dispatched = dispatched.await.expect("thread should be dispatched");
        assert!(dispatched.sent, "the prompt should be sent");

        let metadata = cx.update(|_, cx| {
            ThreadMetadataStore::global(cx)
                .read(cx)
                .entry_by_session(&acp_v2::SessionId::new(dispatched.session_id.clone()))
                .cloned()
                .expect("the thread should be in the thread list under its session id")
        });
        assert_eq!(metadata.thread_id.to_key_string(), dispatched.thread_id);
        assert_eq!(metadata.title().as_deref(), Some("FX1: fix login"));

        panel.read_with(&cx, |panel, cx| {
            assert_eq!(
                panel.active_thread_id(cx),
                active_thread_before,
                "the active thread should stay the same"
            );
            let thread = panel
                .conversation_view_for_id(&metadata.thread_id, cx)
                .expect("the panel should keep the new thread")
                .read(cx)
                .root_thread(cx)
                .expect("the new thread should have a session");
            let Some(AgentThreadEntry::UserMessage(message)) = thread.read(cx).entries().first()
            else {
                panic!("the thread should start with the prompt");
            };
            assert!(
                message
                    .content
                    .to_markdown(cx)
                    .contains("Fix the login redirect"),
                "the first message should be the prompt"
            );
        });
    }

    #[gpui::test]
    async fn test_prompt_waits_until_the_agent_has_the_title(cx: &mut TestAppContext) {
        let (panel, window, mut cx) = setup_panel(cx).await;
        // `Agent::Stub` makes its own connection; the panel uses the one it already has.
        let stub_connection = StubAgentConnection::new();
        panel.update(&mut cx, |panel, cx| {
            panel.connection_store().update(cx, |store, cx| {
                store.request_connection(
                    Agent::Stub,
                    std::rc::Rc::new(crate::test_support::StubAgentServer::new(
                        stub_connection.clone(),
                    )),
                    cx,
                );
            });
        });
        let title_response = stub_connection.defer_next_title_response();

        let dispatched = dispatch(
            &panel,
            window,
            "FX3: wait for the title",
            "Do the work",
            Vec::new(),
            &mut cx,
        );
        cx.run_until_parked();

        let title_calls = stub_connection.take_set_title_calls();
        assert_eq!(
            title_calls.len(),
            1,
            "the title should be sent to the agent"
        );
        assert_eq!(title_calls[0].1.as_ref(), "FX3: wait for the title");
        let user_messages = |cx: &mut VisualTestContext| {
            cx.update(|_, cx| {
                let thread_id = ThreadMetadataStore::global(cx)
                    .read(cx)
                    .entries()
                    .find(|metadata| metadata.title().as_deref() == Some("FX3: wait for the title"))
                    .map(|metadata| metadata.thread_id)
                    .expect("the thread should be listed with its title");
                let thread = panel
                    .read(cx)
                    .conversation_view_for_id(&thread_id, cx)
                    .and_then(|view| view.read(cx).root_thread(cx))
                    .expect("the thread should have a session");
                thread
                    .read(cx)
                    .entries()
                    .iter()
                    .filter(|entry| matches!(entry, AgentThreadEntry::UserMessage(_)))
                    .count()
            })
        };
        assert_eq!(
            user_messages(&mut cx),
            0,
            "the prompt should wait until the agent has the title"
        );

        title_response
            .send(Ok("FX3: wait for the title".into()))
            .expect("the title request should still wait");
        cx.run_until_parked();
        let dispatched = dispatched.await.expect("thread should be dispatched");
        assert!(dispatched.sent, "the prompt should be sent");
        assert_eq!(user_messages(&mut cx), 1);
    }

    #[gpui::test]
    async fn test_threads_dispatched_at_once_keep_their_own_titles(cx: &mut TestAppContext) {
        let (panel, window, mut cx) = setup_panel(cx).await;
        let _stub_connection = set_stub_agent_connection(StubAgentConnection::new());

        let first = dispatch(&panel, window, "FX1: first", "Say one", Vec::new(), &mut cx);
        let second = dispatch(
            &panel,
            window,
            "FX2: second",
            "Say two",
            Vec::new(),
            &mut cx,
        );
        cx.run_until_parked();
        let first = first.await.expect("first thread should be dispatched");
        let second = second.await.expect("second thread should be dispatched");

        assert!(first.sent && second.sent, "both prompts should be sent");
        assert_ne!(first.session_id, second.session_id);
        for (dispatched, title) in [(&first, "FX1: first"), (&second, "FX2: second")] {
            let thread_title = cx.update(|_, cx| {
                ThreadMetadataStore::global(cx)
                    .read(cx)
                    .entry_by_session(&acp_v2::SessionId::new(dispatched.session_id.clone()))
                    .and_then(|metadata| metadata.title())
            });
            assert_eq!(thread_title.as_deref(), Some(title));
        }
    }

    #[gpui::test]
    async fn test_failed_dispatch_leaves_no_thread(cx: &mut TestAppContext) {
        let (panel, window, mut cx) = setup_panel(cx).await;
        // The stub agent has no session options, so asking for one fails.
        let _stub_connection = set_stub_agent_connection(StubAgentConnection::new());
        let thread_ids_before = cx.update(|_, cx| {
            ThreadMetadataStore::global(cx)
                .read(cx)
                .entry_ids()
                .collect::<Vec<_>>()
        });

        let dispatched = dispatch(
            &panel,
            window,
            "Doomed",
            "Say OK",
            vec![ConfigOptionRequest {
                id: "model".into(),
                value: "opus".into(),
            }],
            &mut cx,
        );
        cx.run_until_parked();
        let error = dispatched.await.expect_err("the dispatch should fail");
        assert!(
            format!("{error:#}").contains("no thread was created"),
            "unexpected error: {error:#}"
        );

        cx.run_until_parked();
        let thread_ids_after = cx.update(|_, cx| {
            ThreadMetadataStore::global(cx)
                .read(cx)
                .entry_ids()
                .collect::<Vec<_>>()
        });
        assert_eq!(
            thread_ids_after, thread_ids_before,
            "the failed thread should be removed from the thread list"
        );
    }

    #[test]
    fn test_request_with_unknown_field_is_refused() {
        let request =
            r#"{"action": "create", "project": "/project", "prompt": "Hi", "config_option": []}"#;
        assert!(serde_json::from_str::<AgentThreadRequest>(request).is_err());

        let request = r#"{"action": "create", "project": "/project", "prompt": "Hi",
            "config_options": [{"id": "model", "value": "sonnet"}]}"#;
        let Ok(AgentThreadRequest::Create(request)) =
            serde_json::from_str::<AgentThreadRequest>(request)
        else {
            panic!("a valid request should parse");
        };
        assert_eq!(request.config_options.len(), 1);
        assert_eq!(request.host, None);

        let request = r#"{"action": "create", "host": "agent-vm", "project": "/project",
            "prompt": "Hi"}"#;
        let Ok(AgentThreadRequest::Create(request)) =
            serde_json::from_str::<AgentThreadRequest>(request)
        else {
            panic!("a request for a project on a host should parse");
        };
        assert_eq!(request.host.as_deref(), Some("agent-vm"));
    }
}
