use acp_thread::{AcpThread, AgentSessionListRequest};
use anyhow::Context as _;
use chrono::{DateTime, Utc};
use collections::HashSet;
use futures::{
    FutureExt as _,
    future::{Either, Shared},
};
use gpui::{App, Entity, SharedString, Task};
use project::AgentId;
use remote::RemoteConnectionOptions;
use std::time::Duration;
use util::ResultExt as _;
use workspace::PathList;

use crate::{
    agent_connection_store::AgentConnectionStore,
    thread_import::{SessionListOutcome, collect_importable_threads, list_sessions_for_project},
    thread_metadata_store::{ThreadMetadata, ThreadMetadataStore},
};

/// The native agent keeps its threads on this machine, so only external agents are listed.
pub(crate) fn agents_to_discover<'a>(
    threads: impl IntoIterator<Item = &'a ThreadMetadata>,
    remote_connection: &RemoteConnectionOptions,
    selected_agent: AgentId,
) -> Vec<AgentId> {
    let mut agent_ids = Vec::new();
    let used_on_host = threads
        .into_iter()
        .filter(|thread| thread.matches_remote_connection(Some(remote_connection)))
        .map(|thread| thread.agent_id.clone());
    for agent_id in used_on_host.chain([selected_agent]) {
        if agent_id != *agent::ZED_AGENT_ID && !agent_ids.contains(&agent_id) {
            agent_ids.push(agent_id);
        }
    }
    agent_ids
}

#[derive(Default)]
pub(crate) struct SessionDiscovery {
    running_refresh: Option<RunningRefresh>,
}

struct RunningRefresh {
    task: Shared<Task<DiscoveryResult>>,
    agent_ids: Vec<AgentId>,
    project_paths: PathList,
}

impl SessionDiscovery {
    /// Joins a running refresh with the same inputs; a refresh with other inputs runs after it.
    pub(crate) fn refresh(
        &mut self,
        store: Entity<AgentConnectionStore>,
        agent_ids: Vec<AgentId>,
        project_paths: PathList,
        cx: &mut App,
    ) -> Shared<Task<DiscoveryResult>> {
        // Polled here because `Shared::peek` only sees a result once something has awaited it.
        let previous = self
            .running_refresh
            .as_ref()
            .filter(|running| running.task.clone().now_or_never().is_none());
        if let Some(running) = previous
            && running.agent_ids == agent_ids
            && running.project_paths == project_paths
        {
            return running.task.clone();
        }
        let previous = previous.map(|running| running.task.clone());

        let task = cx
            .spawn({
                let agent_ids = agent_ids.clone();
                let project_paths = project_paths.clone();
                async move |cx| {
                    if let Some(previous) = previous {
                        previous.await;
                    }
                    let agents_asked = agent_ids.len();
                    let (metadata_loaded, list_tasks) = cx.update(|cx| {
                        let metadata_loaded =
                            ThreadMetadataStore::global(cx).read(cx).reload_task();
                        let list_tasks = agent_ids
                            .into_iter()
                            .map(|agent_id| {
                                let listing = list_sessions_for_project(
                                    &store,
                                    agent_id.clone(),
                                    Some(project_paths.clone()),
                                    cx,
                                );
                                async move { (agent_id, listing.await) }
                            })
                            .collect::<Vec<_>>();
                        (metadata_loaded, list_tasks)
                    });
                    let mut sessions_by_agent = Vec::new();
                    let mut failures = Vec::new();
                    for (agent_id, outcome) in futures::future::join_all(list_tasks).await {
                        match outcome {
                            SessionListOutcome::Listed(sessions) => {
                                sessions_by_agent.push(sessions)
                            }
                            SessionListOutcome::Unsupported => {}
                            SessionListOutcome::ConnectionFailed(error) => {
                                failures.push(failure_line(&agent_id, &error.to_string()))
                            }
                            SessionListOutcome::ListFailed(error) => {
                                failures.push(failure_line(&agent_id, &format!("{error:#}")))
                            }
                        }
                    }
                    metadata_loaded.await;
                    let added = cx.update(|cx| {
                        let metadata = ThreadMetadataStore::global(cx);
                        let known_sessions: HashSet<_> = metadata
                            .read(cx)
                            .entries()
                            .filter_map(|thread| thread.session_id.clone())
                            .collect();
                        let threads = collect_importable_threads(sessions_by_agent, known_sessions);
                        let added = threads.len();
                        if !threads.is_empty() {
                            metadata.update(cx, |metadata, cx| metadata.save_all(threads, cx));
                        }
                        added
                    });
                    DiscoveryResult {
                        agents_asked,
                        added,
                        failures,
                    }
                }
            })
            .shared();
        self.running_refresh = Some(RunningRefresh {
            task: task.clone(),
            agent_ids,
            project_paths,
        });
        task
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct DiscoveryResult {
    pub(crate) agents_asked: usize,
    pub(crate) added: usize,
    pub(crate) failures: Vec<SharedString>,
}

pub(crate) fn refresh_notice(result: &DiscoveryResult) -> String {
    let mut notice = match (result.agents_asked, result.added) {
        (0, _) => {
            "No agent to ask yet: select the agent whose threads are on this host, then refresh."
                .to_string()
        }
        (_, 0) => "No new threads.".to_string(),
        (_, 1) => "Added 1 thread to the archive.".to_string(),
        (_, added) => format!("Added {added} threads to the archive."),
    };
    if !result.failures.is_empty() {
        notice.push_str(" Could not list threads of ");
        notice.push_str(&result.failures.join("; "));
        if !notice.ends_with(['.', '…']) {
            notice.push('.');
        }
    }
    notice
}

const FAILURE_MAX_CHARS: usize = 120;

/// The listing logs the full error; a crashed agent's stderr can run to many lines.
fn failure_line(agent_id: &AgentId, error: &str) -> SharedString {
    let first_line = error.lines().next().unwrap_or_default();
    util::truncate_and_trailoff(&format!("{agent_id}: {first_line}"), FAILURE_MAX_CHARS).into()
}

pub(crate) const CONTINUED_ELSEWHERE: &str = "This thread was continued on another machine, and sending here would lose those messages. Start a new thread to go on.";

const HOST_TIME_TIMEOUT: Duration = Duration::from_secs(5);
const HOST_TIME_MAX_PAGES: usize = 10;

/// The agent's own `updated_at` for a remote root thread; local metadata carries this machine's
/// clock instead. `None` when the agent cannot list, does not list the session, or is too slow.
pub(crate) fn host_updated_at(
    thread: &Entity<AcpThread>,
    cx: &mut App,
) -> Option<Task<Option<DateTime<Utc>>>> {
    let thread = thread.read(cx);
    if thread.parent_session_id().is_some() || !thread.project().read(cx).is_via_remote_server() {
        return None;
    }
    let session_id = thread.session_id().clone();
    let cwds = thread
        .work_dirs()
        .map(|work_dirs| work_dirs.paths().to_vec())
        .unwrap_or_default();
    let session_list = thread.connection().clone().session_list(cx)?;
    let timeout = cx.background_executor().timer(HOST_TIME_TIMEOUT);
    let listing = cx.spawn(async move |cx| {
        for cwd in cwds {
            let mut cursor: Option<String> = None;
            for _ in 0..HOST_TIME_MAX_PAGES {
                let request = AgentSessionListRequest {
                    cwd: Some(cwd.clone()),
                    cursor: cursor.clone(),
                    ..Default::default()
                };
                let response = cx
                    .update(|cx| session_list.list_sessions(request, cx))
                    .await?;
                if let Some(session) = response
                    .sessions
                    .into_iter()
                    .find(|session| session.session_id == session_id)
                {
                    return Ok(session.updated_at);
                }
                match response.next_cursor {
                    Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
                    _ => break,
                }
            }
        }
        anyhow::Ok(None)
    });
    Some(cx.spawn(async move |_| {
        match futures::future::select(listing, timeout).await {
            Either::Left((result, _)) => result
                .context("listing the agent's sessions")
                .log_err()
                .flatten(),
            Either::Right(_) => {
                log::warn!("listing the agent's sessions timed out");
                None
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Agent, AgentPanel, test_support::StubAgentServer, thread_metadata_store::ThreadId,
    };
    use acp_thread::{AgentSessionInfo, StubAgentConnection};
    use agent_client_protocol::v2::schema as acp;
    use fs::FakeFs;
    use gpui::{AppContext as _, TestAppContext, VisualTestContext};
    use project::{Project, WorktreePaths};
    use serde_json::json;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::Arc;
    use workspace::{MultiWorkspace, PathList, notifications::NotificationId};

    fn session(id: &str, folder: &str) -> AgentSessionInfo {
        AgentSessionInfo {
            session_id: acp::SessionId::new(id),
            title: Some(format!("Title of {id}").into()),
            work_dirs: Some(PathList::new(&[Path::new(folder)])),
            updated_at: None,
            created_at: None,
            meta: None,
        }
    }

    async fn setup_store(cx: &mut TestAppContext) -> Entity<AgentConnectionStore> {
        crate::test_support::init_test(cx);
        cx.update(|cx| {
            agent::ThreadStore::init_global(cx);
            ThreadMetadataStore::init_global(cx);
        });
        let fs = FakeFs::new(cx.executor());
        cx.update(|cx| <dyn fs::Fs>::set_global(fs.clone(), cx));
        fs.insert_tree("/project", json!({ "file.txt": "" })).await;
        let project = Project::test(fs, [Path::new("/project")], cx).await;
        cx.update(|cx| cx.new(|cx| AgentConnectionStore::new(project, cx)))
    }

    fn connect(
        store: &Entity<AgentConnectionStore>,
        agent_id: &str,
        connection: StubAgentConnection,
        cx: &mut TestAppContext,
    ) {
        let key = Agent::from(AgentId::new(agent_id));
        store.update(cx, |store, cx| {
            store.request_connection(key, Rc::new(StubAgentServer::new(connection)), cx)
        });
    }

    fn known_sessions(cx: &mut TestAppContext) -> Vec<(String, String, bool)> {
        cx.update(|cx| {
            let mut sessions = ThreadMetadataStore::global(cx)
                .read(cx)
                .entries()
                .filter_map(|thread| {
                    Some((
                        thread.session_id.as_ref()?.0.to_string(),
                        thread.agent_id.0.to_string(),
                        thread.archived,
                    ))
                })
                .collect::<Vec<_>>();
            sessions.sort();
            sessions
        })
    }

    fn thread_row(
        session_id: &str,
        agent_id: &str,
        remote_connection: Option<RemoteConnectionOptions>,
    ) -> ThreadMetadata {
        ThreadMetadata {
            thread_id: ThreadId::new(),
            session_id: Some(acp::SessionId::new(session_id)),
            agent_id: AgentId::new(agent_id),
            title: None,
            title_override: None,
            updated_at: chrono::Utc::now(),
            created_at: None,
            interacted_at: None,
            worktree_paths: WorktreePaths::from_folder_paths(&PathList::new(&[Path::new(
                "/project",
            )])),
            remote_connection,
            archived: false,
        }
    }

    fn mock_host(id: u64) -> RemoteConnectionOptions {
        RemoteConnectionOptions::Mock(remote::MockConnectionOptions { id })
    }

    #[test]
    fn test_agents_to_discover_are_this_hosts_agents_and_the_selected_one() {
        let threads = [
            thread_row("s1", "used-on-host", Some(mock_host(1))),
            thread_row("s2", "used-on-host", Some(mock_host(1))),
            thread_row("s3", "used-on-other-host", Some(mock_host(2))),
            thread_row("s4", "used-locally", None),
        ];

        assert_eq!(
            agents_to_discover(&threads, &mock_host(1), AgentId::new("selected")),
            vec![AgentId::new("used-on-host"), AgentId::new("selected")]
        );
        assert_eq!(
            agents_to_discover(&threads, &mock_host(1), agent::ZED_AGENT_ID.clone()),
            vec![AgentId::new("used-on-host")],
            "the native agent's threads are local, so it is never listed"
        );
    }

    async fn open_mock_remote_project(
        cx: &mut TestAppContext,
        server_cx: &mut TestAppContext,
    ) -> (
        Entity<Project>,
        Entity<remote::RemoteClient>,
        Entity<remote_server::HeadlessProject>,
    ) {
        let server_fs = FakeFs::new(server_cx.executor());
        server_fs
            .insert_tree("/project", json!({ "file.txt": "" }))
            .await;
        server_cx.update(|cx| release_channel::init("0.0.0".parse().expect("valid version"), cx));
        let (options, server_session, _) = remote::RemoteClient::fake_server(cx, server_cx);
        server_cx.update(remote_server::HeadlessProject::init);
        let server_executor = server_cx.executor();
        let headless = server_cx.new(|cx| {
            remote_server::HeadlessProject::new(
                remote_server::HeadlessAppState {
                    session: server_session.clone(),
                    fs: server_fs,
                    http_client: Arc::new(http_client::BlockedHttpClient),
                    managed_resources: remote_server::HeadlessProject::create_managed_resources(
                        server_session,
                        cx,
                    ),
                    languages: Arc::new(language::LanguageRegistry::new(server_executor)),
                    extension_host_proxy: Arc::new(extension::ExtensionHostProxy::new()),
                    startup_time: std::time::Instant::now(),
                },
                false,
                cx,
            )
        });
        let remote_client = remote::RemoteClient::connect_mock(options, cx).await;
        let project = cx.update(|cx| {
            let client = client::Client::new(
                Arc::new(clock::FakeSystemClock::new()),
                http_client::FakeHttpClient::with_404_response(),
                cx,
            );
            let user_store = cx.new(|cx| client::UserStore::new(client.clone(), cx));
            Project::remote(
                remote_client.clone(),
                client,
                cx.new(|_| managed_resources::ManagedResourceStore::default()),
                user_store,
                Arc::new(language::LanguageRegistry::test(
                    cx.background_executor().clone(),
                )),
                <dyn fs::Fs>::global(cx),
                false,
                cx,
            )
        });
        project
            .update(cx, |project, cx| {
                project.find_or_create_worktree("/project", true, cx)
            })
            .await
            .expect("the remote worktree should open");
        cx.run_until_parked();
        (project, remote_client, headless)
    }

    async fn init_panel_test(cx: &mut TestAppContext) -> Arc<FakeFs> {
        crate::test_support::init_test(cx);
        cx.update(|cx| {
            agent::ThreadStore::init_global(cx);
            ThreadMetadataStore::init_global(cx);
            language_model::LanguageModelRegistry::test(cx);
        });
        let fs = FakeFs::new(cx.executor());
        cx.update(|cx| <dyn fs::Fs>::set_global(fs.clone(), cx));
        fs
    }

    fn connect_lister(panel: &Entity<AgentPanel>, connection: StubAgentConnection, cx: &mut App) {
        let store = panel.read(cx).connection_store().clone();
        store.update(cx, |store, cx| {
            store.request_connection(
                Agent::from(AgentId::new("lister")),
                Rc::new(StubAgentServer::new(connection)),
                cx,
            )
        });
    }

    /// Opens an agent panel for `project` whose agent "lister" answers `session/list` through
    /// `connection`.
    fn open_panel_with_lister(
        project: Entity<Project>,
        connection: StubAgentConnection,
        cx: &mut TestAppContext,
    ) -> VisualTestContext {
        let window = cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace = window
            .read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone())
            .expect("window should exist");
        let mut cx = VisualTestContext::from_window(window.into(), cx);
        workspace.update_in(&mut cx, |workspace, window, cx| {
            let panel = cx.new(|cx| AgentPanel::new(workspace, window, cx));
            connect_lister(&panel, connection, cx);
            workspace.add_panel(panel, window, cx);
        });
        cx
    }

    #[gpui::test]
    async fn test_panel_discovers_on_remote_connect_and_reconnect(
        cx: &mut TestAppContext,
        server_cx: &mut TestAppContext,
    ) {
        init_panel_test(cx).await;
        let (project, remote_client, _headless) = open_mock_remote_project(cx, server_cx).await;
        let host = remote_client.read_with(cx, |client, _| client.connection_options().clone());
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| {
                metadata.save(thread_row("known", "lister", Some(host)), cx)
            })
        });
        let connection = StubAgentConnection::new().with_listed_sessions(vec![
            session("known", "/project"),
            session("new", "/project"),
        ]);

        let panel_cx = open_panel_with_lister(project, connection.clone(), cx);
        panel_cx.run_until_parked();
        assert_eq!(connection.session_list_calls(), 1);
        assert_eq!(
            known_sessions(cx),
            vec![
                ("known".into(), "lister".into(), false),
                ("new".into(), "lister".into(), true),
            ]
        );

        remote_client
            .update(cx, |client, cx| client.simulate_disconnect(cx))
            .detach();
        for _ in 0..30 {
            cx.executor()
                .advance_clock(std::time::Duration::from_secs(10));
            cx.run_until_parked();
            if connection.session_list_calls() >= 2 {
                break;
            }
        }
        assert_eq!(connection.session_list_calls(), 2);
    }

    #[gpui::test]
    async fn test_panel_discovers_again_when_the_host_reports_its_agents(
        cx: &mut TestAppContext,
        server_cx: &mut TestAppContext,
    ) {
        init_panel_test(cx).await;
        let (project, remote_client, _headless) = open_mock_remote_project(cx, server_cx).await;
        let host = remote_client.read_with(cx, |client, _| client.connection_options().clone());
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| {
                metadata.save(thread_row("known", "lister", Some(host)), cx)
            })
        });
        let connection = StubAgentConnection::new().with_listed_sessions(Vec::new());
        let mut panel_cx = open_panel_with_lister(project.clone(), connection.clone(), cx);
        panel_cx.run_until_parked();
        assert_eq!(connection.session_list_calls(), 1);

        let panel = panel_cx.update(|window, cx| {
            window
                .root::<MultiWorkspace>()
                .flatten()
                .expect("window should hold a multi-workspace")
                .read(cx)
                .workspace()
                .read(cx)
                .panel::<AgentPanel>(cx)
                .expect("the agent panel should be added")
        });
        cx.update(|cx| {
            project
                .read(cx)
                .agent_server_store()
                .clone()
                .update(cx, |_, cx| {
                    cx.emit(project::agent_server_store::AgentServersUpdated)
                });
        });
        // The update drops connections to agents the host did not report; "lister" is a stub.
        cx.update(|cx| connect_lister(&panel, connection.clone(), cx));
        panel_cx.run_until_parked();

        assert_eq!(connection.session_list_calls(), 2);
    }

    #[gpui::test]
    async fn test_refresh_threads_action_lists_again(
        cx: &mut TestAppContext,
        server_cx: &mut TestAppContext,
    ) {
        init_panel_test(cx).await;
        let (project, remote_client, _headless) = open_mock_remote_project(cx, server_cx).await;
        let host = remote_client.read_with(cx, |client, _| client.connection_options().clone());
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| {
                metadata.save(thread_row("known", "lister", Some(host)), cx)
            })
        });
        let connection =
            StubAgentConnection::new().with_listed_sessions(vec![session("known", "/project")]);
        let mut panel_cx = open_panel_with_lister(project, connection.clone(), cx);
        panel_cx.run_until_parked();
        assert_eq!(connection.session_list_calls(), 1);
        assert!(
            !has_refresh_notice(&mut panel_cx),
            "discovery on open stays silent"
        );

        panel_cx.dispatch_action(crate::RefreshThreads);
        panel_cx.run_until_parked();

        assert_eq!(connection.session_list_calls(), 2);
        assert!(has_refresh_notice(&mut panel_cx));
    }

    fn has_refresh_notice(cx: &mut VisualTestContext) -> bool {
        cx.update(|window, cx| {
            window
                .root::<MultiWorkspace>()
                .flatten()
                .expect("window should hold a multi workspace")
                .read(cx)
                .workspace()
                .read(cx)
                .has_notification(&NotificationId::unique::<
                    crate::agent_panel::RefreshThreadsNotice,
                >())
        })
    }

    fn user_message_count(panel: &Entity<AgentPanel>, cx: &VisualTestContext) -> usize {
        panel.read_with(cx, |panel, cx| {
            let thread = panel
                .active_agent_thread(cx)
                .expect("a thread should be open");
            thread
                .read(cx)
                .entries()
                .iter()
                .filter(|entry| matches!(entry, acp_thread::AgentThreadEntry::UserMessage(_)))
                .count()
        })
    }

    fn editor_text(panel: &Entity<AgentPanel>, cx: &VisualTestContext) -> String {
        panel.read_with(cx, |panel, cx| {
            let thread_view = panel
                .active_thread_view(cx)
                .expect("a thread should be open");
            thread_view.read(cx).message_editor.read(cx).text(cx)
        })
    }

    #[gpui::test]
    async fn test_send_is_blocked_after_another_machine_continued_the_thread(
        cx: &mut TestAppContext,
        server_cx: &mut TestAppContext,
    ) {
        init_panel_test(cx).await;
        let (project, _remote_client, _headless) = open_mock_remote_project(cx, server_cx).await;
        let mut panel_cx = open_panel_with_lister(project, StubAgentConnection::new(), cx);
        let panel = panel_cx.update(|window, cx| {
            window
                .root::<MultiWorkspace>()
                .flatten()
                .expect("window should hold a multi-workspace")
                .read(cx)
                .workspace()
                .read(cx)
                .panel::<AgentPanel>(cx)
                .expect("the agent panel should be added")
        });
        let connection = StubAgentConnection::new().with_listed_sessions(Vec::new());
        crate::test_support::open_thread_with_connection(&panel, connection.clone(), &mut panel_cx);
        let session_id = crate::test_support::active_session_id(&panel, &panel_cx);
        let session_at = move |updated_at: &str| AgentSessionInfo {
            updated_at: Some(
                chrono::DateTime::parse_from_rfc3339(updated_at)
                    .expect("valid time")
                    .into(),
            ),
            ..session(&session_id.0, "/project")
        };
        let send_with_turn = |updated_at: &'static str,
                              turn_result: Result<(), &'static str>,
                              panel_cx: &mut VisualTestContext| {
            let connection_in_turn = connection.clone();
            let session_at = session_at.clone();
            connection.set_next_prompt_action(move |_, _| {
                connection_in_turn.set_listed_sessions(vec![session_at(updated_at)]);
                turn_result.map_err(|error| anyhow::anyhow!(error))
            });
            crate::test_support::send_message(&panel, panel_cx);
        };
        let has_thread_error = |panel_cx: &VisualTestContext| {
            panel.read_with(panel_cx, |panel, cx| {
                panel
                    .active_thread_view(cx)
                    .expect("a thread should be open")
                    .read(cx)
                    .has_thread_error()
            })
        };

        connection.set_listed_sessions(vec![session_at("2026-01-01T10:00:00Z")]);
        send_with_turn("2026-01-01T10:01:00Z", Ok(()), &mut panel_cx);
        send_with_turn("2026-01-01T10:02:00Z", Err("turn failed"), &mut panel_cx);
        send_with_turn("2026-01-01T10:03:00Z", Ok(()), &mut panel_cx);
        assert_eq!(user_message_count(&panel, &panel_cx), 3);
        assert!(!has_thread_error(&panel_cx));

        connection.set_listed_sessions(vec![session_at("2026-01-01T11:00:00Z")]);
        send_with_turn("2026-01-01T11:01:00Z", Ok(()), &mut panel_cx);

        assert_eq!(user_message_count(&panel, &panel_cx), 3);
        assert_eq!(editor_text(&panel, &panel_cx), "Hello");
        assert!(has_thread_error(&panel_cx));
    }

    #[gpui::test]
    async fn test_panel_does_not_discover_for_local_project(cx: &mut TestAppContext) {
        let fs = init_panel_test(cx).await;
        fs.insert_tree("/project", json!({ "file.txt": "" })).await;
        let project = Project::test(fs, [Path::new("/project")], cx).await;
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| {
                metadata.save(thread_row("known", "lister", None), cx)
            })
        });
        let connection =
            StubAgentConnection::new().with_listed_sessions(vec![session("new", "/project")]);

        let mut panel_cx = open_panel_with_lister(project, connection.clone(), cx);
        panel_cx.run_until_parked();
        assert_eq!(connection.session_list_calls(), 0);

        panel_cx.dispatch_action(crate::RefreshThreads);
        panel_cx.run_until_parked();

        assert_eq!(connection.session_list_calls(), 0);
        assert!(
            has_refresh_notice(&mut panel_cx),
            "a refresh in a local project says why it does nothing"
        );
    }

    #[gpui::test]
    async fn test_refresh_adds_unknown_project_sessions_archived(cx: &mut TestAppContext) {
        let store = setup_store(cx).await;
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new().with_listed_sessions(vec![
                session("known", "/project"),
                session("new", "/project"),
                session("other-project", "/elsewhere"),
            ]),
            cx,
        );
        cx.run_until_parked();
        let mut discovery = SessionDiscovery::default();
        let result = cx
            .update(|cx| {
                discovery.refresh(
                    store.clone(),
                    vec![AgentId::new("agent-a")],
                    PathList::new(&[Path::new("/project")]),
                    cx,
                )
            })
            .await;
        assert_eq!(
            known_sessions(cx),
            vec![
                ("known".into(), "agent-a".into(), true),
                ("new".into(), "agent-a".into(), true),
            ]
        );
        assert_eq!(result.added, 2);

        cx.update(|cx| {
            let known = ThreadMetadataStore::global(cx)
                .read(cx)
                .entry_by_session(&acp::SessionId::new("known"))
                .cloned()
                .expect("known session should be stored");
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.unarchive(known.thread_id, cx));
        });
        let result = cx
            .update(|cx| {
                discovery.refresh(
                    store,
                    vec![AgentId::new("agent-a")],
                    PathList::new(&[Path::new("/project")]),
                    cx,
                )
            })
            .await;
        assert_eq!(result.added, 0);
        assert_eq!(
            known_sessions(cx),
            vec![
                ("known".into(), "agent-a".into(), false),
                ("new".into(), "agent-a".into(), true),
            ],
            "a second refresh adds no copy and leaves the existing row as it is"
        );
    }

    #[gpui::test]
    async fn test_refresh_skips_agents_that_cannot_list_or_fail(cx: &mut TestAppContext) {
        let store = setup_store(cx).await;
        connect(&store, "no-list", StubAgentConnection::new(), cx);
        connect(
            &store,
            "failing",
            StubAgentConnection::new().with_failing_session_list("host unreachable"),
            cx,
        );
        connect(
            &store,
            "lister",
            StubAgentConnection::new().with_listed_sessions(vec![session("listed", "/project")]),
            cx,
        );
        cx.run_until_parked();

        let mut discovery = SessionDiscovery::default();
        let result = cx
            .update(|cx| {
                discovery.refresh(
                    store,
                    vec![
                        AgentId::new("no-list"),
                        AgentId::new("failing"),
                        AgentId::new("lister"),
                    ],
                    PathList::new(&[Path::new("/project")]),
                    cx,
                )
            })
            .await;

        assert_eq!(
            known_sessions(cx),
            vec![("listed".into(), "lister".into(), true)]
        );
        assert_eq!(result.agents_asked, 3);
        assert_eq!(result.added, 1);
        assert_eq!(result.failures.len(), 1);
        assert!(result.failures[0].starts_with("failing: "));
        assert!(result.failures[0].contains("host unreachable"));
    }

    #[test]
    fn test_refresh_notice_says_what_was_found() {
        let notice = |agents_asked, added, failures: &[&str]| {
            refresh_notice(&DiscoveryResult {
                agents_asked,
                added,
                failures: failures.iter().map(|failure| (*failure).into()).collect(),
            })
        };
        assert_eq!(
            notice(0, 0, &[]),
            "No agent to ask yet: select the agent whose threads are on this host, then refresh."
        );
        assert_eq!(notice(1, 0, &[]), "No new threads.");
        assert_eq!(notice(1, 1, &[]), "Added 1 thread to the archive.");
        assert_eq!(notice(2, 3, &[]), "Added 3 threads to the archive.");
        assert_eq!(
            notice(2, 0, &["codex: unreachable", "claude: timed out"]),
            "No new threads. Could not list threads of codex: unreachable; claude: timed out."
        );
    }

    #[test]
    fn test_failure_line_keeps_the_start_of_the_first_line() {
        let agent_id = AgentId::new("claude");
        assert_eq!(
            failure_line(&agent_id, "exited with status 1\nstack trace line"),
            "claude: exited with status 1"
        );
        let long_line = failure_line(&agent_id, &"x".repeat(500));
        assert_eq!(long_line.chars().count(), FAILURE_MAX_CHARS + 1);
        assert!(long_line.starts_with("claude: xxx"));
        assert!(long_line.ends_with('…'));
    }

    #[gpui::test]
    async fn test_refresh_with_other_folders_runs_after_the_running_one(cx: &mut TestAppContext) {
        let store = setup_store(cx).await;
        let both_folders = AgentSessionInfo {
            work_dirs: Some(PathList::new(&[Path::new("/project"), Path::new("/other")])),
            ..session("both", "/project")
        };
        let connection = StubAgentConnection::new()
            .with_listed_sessions(vec![session("listed", "/project"), both_folders]);
        connect(&store, "agent-a", connection, cx);
        cx.run_until_parked();

        let mut discovery = SessionDiscovery::default();
        let (first, second) = cx.update(|cx| {
            let first = discovery.refresh(
                store.clone(),
                vec![AgentId::new("agent-a")],
                PathList::new(&[Path::new("/project")]),
                cx,
            );
            let second = discovery.refresh(
                store,
                vec![AgentId::new("agent-a")],
                PathList::new(&[Path::new("/project"), Path::new("/other")]),
                cx,
            );
            (first, second)
        });
        futures::join!(first, second);

        let mut session_ids = known_sessions(cx)
            .into_iter()
            .map(|(session_id, _, _)| session_id)
            .collect::<Vec<_>>();
        session_ids.sort();
        assert_eq!(session_ids, vec!["both".to_string(), "listed".to_string()]);
    }

    #[gpui::test]
    async fn test_refresh_requested_while_one_runs_joins_it(cx: &mut TestAppContext) {
        let store = setup_store(cx).await;
        let connection =
            StubAgentConnection::new().with_listed_sessions(vec![session("listed", "/project")]);
        connect(&store, "agent-a", connection.clone(), cx);
        cx.run_until_parked();

        let mut discovery = SessionDiscovery::default();
        let (first, second) = cx.update(|cx| {
            let paths = PathList::new(&[Path::new("/project")]);
            let first = discovery.refresh(
                store.clone(),
                vec![AgentId::new("agent-a")],
                paths.clone(),
                cx,
            );
            let second = discovery.refresh(store, vec![AgentId::new("agent-a")], paths, cx);
            (first, second)
        });
        futures::join!(first, second);

        assert_eq!(connection.session_list_calls(), 1);
        assert_eq!(
            known_sessions(cx),
            vec![("listed".into(), "agent-a".into(), true)]
        );
    }
}
