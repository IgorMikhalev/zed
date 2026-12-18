use acp_thread::{AcpThread, AgentSessionListRequest};
use agent_client_protocol::v2::schema as acp;
use anyhow::Context as _;
use chrono::{DateTime, Utc};
use collections::{HashMap, HashSet};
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
    archive_flag_store::{
        ArchiveFlags, FlagKey, changed_locally_since, flag_store_for_host, flush_pending_writes,
        local_change_count,
    },
    thread_import::{SessionListOutcome, collect_importable_threads, list_sessions_for_project},
    thread_metadata_store::{ThreadId, ThreadMetadata, ThreadMetadataStore},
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
        remote_connection: RemoteConnectionOptions,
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
                    let started_at = cx.update(|cx| local_change_count(cx));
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
                    // Read after the listing, which can take seconds, so the flags are as fresh
                    // as they can be when they are applied.
                    let flags = cx
                        .update(|cx| load_host_flags(&remote_connection, cx))
                        .await;
                    let flags = match flags {
                        Ok(flags) => flags,
                        Err(error) => {
                            log::warn!("Not adding threads, archive flags unavailable: {error:#}");
                            return DiscoveryResult {
                                agents_asked,
                                failures,
                                flag_error: Some(first_line(&format!("{error:#}"))),
                                ..DiscoveryResult::default()
                            };
                        }
                    };
                    let undated: HashSet<acp::SessionId> = sessions_by_agent
                        .iter()
                        .flat_map(|by_agent| &by_agent.sessions)
                        .filter(|session| session.updated_at.is_none())
                        .map(|session| session.session_id.clone())
                        .collect();
                    cx.update(|cx| {
                        ThreadMetadataStore::global(cx).update(cx, |metadata, cx| {
                            let flag_changes = known_flag_changes(
                                metadata.entries().filter(|thread| {
                                    !changed_locally_since(thread.thread_id, started_at, cx)
                                }),
                                &remote_connection,
                                &flags,
                            );
                            for (thread_id, archived) in &flag_changes {
                                metadata.apply_host_archive_flag(*thread_id, *archived, cx);
                            }
                            let known_sessions: HashSet<_> = metadata
                                .entries()
                                .filter_map(|thread| thread.session_id.clone())
                                .collect();
                            let mut threads =
                                collect_importable_threads(sessions_by_agent, known_sessions);
                            set_arrival_state(&mut threads, &flags, &undated, Utc::now());
                            let added = threads.len();
                            let added_archived =
                                threads.iter().filter(|thread| thread.archived).count();
                            if !threads.is_empty() {
                                metadata.save_all(threads, cx);
                            }
                            DiscoveryResult {
                                agents_asked,
                                added,
                                added_archived,
                                flag_changes: flag_changes.len(),
                                failures,
                                flag_error: None,
                            }
                        })
                    })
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

/// This machine's changes go to the host first, so that the file then holds the newest flag
/// from either machine.
fn load_host_flags(
    remote_connection: &RemoteConnectionOptions,
    cx: &mut App,
) -> Task<anyhow::Result<ArchiveFlags>> {
    let flushed = flush_pending_writes(remote_connection, cx);
    let flag_store = flag_store_for_host(remote_connection, cx);
    cx.spawn(async move |cx| {
        flushed.await?;
        let flag_store = flag_store.context("the host is not connected")?;
        cx.update(|cx| flag_store.load(cx)).await
    })
}

fn known_flag_changes<'a>(
    threads: impl IntoIterator<Item = &'a ThreadMetadata>,
    remote_connection: &RemoteConnectionOptions,
    flags: &ArchiveFlags,
) -> Vec<(ThreadId, bool)> {
    threads
        .into_iter()
        .filter(|thread| thread.matches_remote_connection(Some(remote_connection)))
        .filter_map(|thread| {
            let flag = flags.get(&FlagKey {
                agent_id: thread.agent_id.clone(),
                session_id: thread.session_id.clone()?,
            })?;
            (flag.archived != thread.archived).then_some((thread.thread_id, flag.archived))
        })
        .collect()
}

const RECENT_DAYS: i64 = 14;
const RECENT_PER_PROJECT: usize = 5;

/// A session with a flag in the host's file takes it. Of the others, the few most recent of each
/// project arrive active, as when the sidebar first migrated threads; the rest, and sessions
/// whose agent gives no time, arrive archived.
pub(crate) fn set_arrival_state(
    threads: &mut [ThreadMetadata],
    flags: &ArchiveFlags,
    undated: &HashSet<acp::SessionId>,
    now: DateTime<Utc>,
) {
    let mut recent_by_project: HashMap<PathList, Vec<&mut ThreadMetadata>> = HashMap::default();
    for thread in threads {
        let Some(session_id) = thread.session_id.clone() else {
            thread.archived = true;
            continue;
        };
        let flag = flags.get(&FlagKey {
            agent_id: thread.agent_id.clone(),
            session_id: session_id.clone(),
        });
        if let Some(flag) = flag {
            thread.archived = flag.archived;
            continue;
        }
        thread.archived = true;
        let is_recent = !undated.contains(&session_id)
            && now.signed_duration_since(thread.updated_at) <= chrono::Duration::days(RECENT_DAYS);
        if is_recent {
            recent_by_project
                .entry(thread.worktree_paths.folder_path_list().clone())
                .or_default()
                .push(thread);
        }
    }
    for threads in recent_by_project.values_mut() {
        threads.sort_by_key(|thread| std::cmp::Reverse(thread.updated_at));
        for thread in threads.iter_mut().take(RECENT_PER_PROJECT) {
            thread.archived = false;
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct DiscoveryResult {
    pub(crate) agents_asked: usize,
    pub(crate) added: usize,
    pub(crate) added_archived: usize,
    /// Known threads moved to or from the archive because another machine did.
    pub(crate) flag_changes: usize,
    pub(crate) failures: Vec<SharedString>,
    /// Set when no thread was added because the host's archive flags could not be read.
    pub(crate) flag_error: Option<SharedString>,
}

impl DiscoveryResult {
    pub(crate) fn has_failures(&self) -> bool {
        !self.failures.is_empty() || self.flag_error.is_some()
    }
}

fn plural(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("1 {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

pub(crate) fn refresh_notice(result: &DiscoveryResult) -> String {
    let mut notice = match (result.agents_asked, &result.flag_error, result.added) {
        (0, _, _) => {
            "No agent to ask yet: select the agent whose threads are on this host, then refresh."
                .to_string()
        }
        (_, Some(error), _) => format!("No threads added: {error}"),
        (_, None, 0) => "No new threads.".to_string(),
        (_, None, added) if result.added_archived == 0 => {
            format!("Added {}.", plural(added, "thread"))
        }
        (_, None, added) if result.added_archived == added => {
            format!("Added {} to the archive.", plural(added, "thread"))
        }
        (_, None, added) => format!(
            "Added {}, {} of them to the archive.",
            plural(added, "thread"),
            result.added_archived
        ),
    };
    if !notice.ends_with(['.', '…']) {
        notice.push('.');
    }
    if result.flag_changes > 0 {
        notice.push_str(&format!(
            " Archived or restored {} as another machine did.",
            plural(result.flag_changes, "thread")
        ));
    }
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
    first_line(&format!("{agent_id}: {error}"))
}

fn first_line(text: &str) -> SharedString {
    let first_line = text.lines().next().unwrap_or_default();
    util::truncate_and_trailoff(first_line, FAILURE_MAX_CHARS).into()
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
        Agent, AgentPanel,
        archive_flag_store::fake::{FakeFlagStore, use_fake_flag_store},
        test_support::StubAgentServer,
        thread_metadata_store::ThreadMetadataStoreEvent,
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
            use_fake_flag_store(Rc::default(), cx);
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
            use_fake_flag_store(Rc::default(), cx);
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
    async fn test_send_is_allowed_after_a_turn_this_machine_did_not_prompt(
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
        let session_at = {
            let session_id = session_id.clone();
            move |updated_at: &str| AgentSessionInfo {
                updated_at: Some(
                    chrono::DateTime::parse_from_rfc3339(updated_at)
                        .expect("valid time")
                        .into(),
                ),
                ..session(&session_id.0, "/project")
            }
        };
        connection.set_listed_sessions(vec![session_at("2026-01-01T10:00:00Z")]);
        let connection_in_turn = connection.clone();
        let session_in_turn = session_at.clone();
        connection.set_next_prompt_action(move |_, _| {
            connection_in_turn.set_listed_sessions(vec![session_in_turn("2026-01-01T10:01:00Z")]);
            Ok(())
        });
        crate::test_support::send_message(&panel, &mut panel_cx);
        panel_cx.run_until_parked();

        // A message from another session on the host starts a turn in this one.
        connection.set_listed_sessions(vec![session_at("2026-01-01T10:05:00Z")]);
        panel_cx.update(|_, cx| {
            connection.send_update(
                session_id.clone(),
                agent_client_protocol::v1::schema::SessionUpdate::AgentMessageChunk(
                    agent_client_protocol::v1::schema::ContentChunk::new(
                        "Result of the other thread".into(),
                    ),
                ),
                cx,
            )
        });
        panel_cx.run_until_parked();

        let connection_in_turn = connection.clone();
        connection.set_next_prompt_action(move |_, _| {
            connection_in_turn.set_listed_sessions(vec![session_at("2026-01-01T10:06:00Z")]);
            Ok(())
        });
        crate::test_support::send_message(&panel, &mut panel_cx);

        assert_eq!(user_message_count(&panel, &panel_cx), 2);
        assert!(
            !panel.read_with(&panel_cx, |panel, cx| {
                panel
                    .active_thread_view(cx)
                    .expect("a thread should be open")
                    .read(cx)
                    .has_thread_error()
            }),
            "the turn was shown here, so it was not continued elsewhere"
        );
    }

    #[gpui::test]
    async fn test_send_is_blocked_when_another_machine_continued_after_a_turn_this_machine_did_not_prompt(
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
        let session_at = {
            let session_id = session_id.clone();
            move |updated_at: &str| AgentSessionInfo {
                updated_at: Some(
                    chrono::DateTime::parse_from_rfc3339(updated_at)
                        .expect("valid time")
                        .into(),
                ),
                ..session(&session_id.0, "/project")
            }
        };
        connection.set_listed_sessions(vec![session_at("2026-01-01T10:00:00Z")]);
        let connection_in_turn = connection.clone();
        let session_in_turn = session_at.clone();
        connection.set_next_prompt_action(move |_, _| {
            connection_in_turn.set_listed_sessions(vec![session_in_turn("2026-01-01T10:01:00Z")]);
            Ok(())
        });
        crate::test_support::send_message(&panel, &mut panel_cx);
        panel_cx.run_until_parked();

        connection.set_listed_sessions(vec![session_at("2026-01-01T10:05:00Z")]);
        panel_cx.update(|_, cx| {
            connection.send_update(
                session_id.clone(),
                agent_client_protocol::v1::schema::SessionUpdate::AgentMessageChunk(
                    agent_client_protocol::v1::schema::ContentChunk::new(
                        "Result of the other thread".into(),
                    ),
                ),
                cx,
            )
        });
        panel_cx.run_until_parked();

        // Later, the session goes on on another machine.
        connection.set_listed_sessions(vec![session_at("2026-01-01T11:00:00Z")]);
        connection.set_next_prompt_action(|_, _| Ok(()));
        crate::test_support::send_message(&panel, &mut panel_cx);

        assert_eq!(user_message_count(&panel, &panel_cx), 1);
        assert!(panel.read_with(&panel_cx, |panel, cx| {
            panel
                .active_thread_view(cx)
                .expect("a thread should be open")
                .read(cx)
                .has_thread_error()
        }));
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
                    mock_host(1),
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
                    mock_host(1),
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
                    mock_host(1),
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
        let notice = |agents_asked, added, added_archived, failures: &[&str]| {
            refresh_notice(&DiscoveryResult {
                agents_asked,
                added,
                added_archived,
                failures: failures.iter().map(|failure| (*failure).into()).collect(),
                ..DiscoveryResult::default()
            })
        };
        assert_eq!(
            notice(0, 0, 0, &[]),
            "No agent to ask yet: select the agent whose threads are on this host, then refresh."
        );
        assert_eq!(notice(1, 0, 0, &[]), "No new threads.");
        assert_eq!(notice(1, 1, 1, &[]), "Added 1 thread to the archive.");
        assert_eq!(notice(2, 3, 3, &[]), "Added 3 threads to the archive.");
        assert_eq!(notice(2, 1, 0, &[]), "Added 1 thread.");
        assert_eq!(
            notice(2, 3, 2, &[]),
            "Added 3 threads, 2 of them to the archive."
        );
        assert_eq!(
            notice(2, 0, 0, &["codex: unreachable", "claude: timed out"]),
            "No new threads. Could not list threads of codex: unreachable; claude: timed out."
        );
        assert_eq!(
            refresh_notice(&DiscoveryResult {
                agents_asked: 1,
                flag_error: Some("the host is not connected".into()),
                ..DiscoveryResult::default()
            }),
            "No threads added: the host is not connected."
        );
        assert_eq!(
            refresh_notice(&DiscoveryResult {
                agents_asked: 1,
                flag_changes: 2,
                ..DiscoveryResult::default()
            }),
            "No new threads. Archived or restored 2 threads as another machine did."
        );
    }

    fn dated_session(id: &str, folder: &str, age_days: i64) -> AgentSessionInfo {
        AgentSessionInfo {
            updated_at: Some(chrono::Utc::now() - chrono::Duration::days(age_days)),
            ..session(id, folder)
        }
    }

    fn save_rows(rows: Vec<ThreadMetadata>, cx: &mut TestAppContext) {
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| metadata.save_all(rows, cx))
        });
        cx.run_until_parked();
    }

    async fn refresh_once(
        store: Entity<AgentConnectionStore>,
        cx: &mut TestAppContext,
    ) -> DiscoveryResult {
        let mut discovery = SessionDiscovery::default();
        cx.update(|cx| {
            discovery.refresh(
                store,
                mock_host(1),
                vec![AgentId::new("agent-a")],
                PathList::new(&[Path::new("/project")]),
                cx,
            )
        })
        .await
    }

    #[gpui::test]
    async fn test_refresh_adds_nothing_while_the_flag_file_is_unreadable(cx: &mut TestAppContext) {
        let store = setup_store(cx).await;
        let flags = Rc::new(FakeFlagStore::default());
        flags.push_line("agent-a", "known", true);
        flags.fail_reads.set(true);
        cx.update(|cx| use_fake_flag_store(flags.clone(), cx));
        save_rows(vec![thread_row("known", "agent-a", Some(mock_host(1)))], cx);
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new().with_listed_sessions(vec![
                session("known", "/project"),
                dated_session("new", "/project", 0),
            ]),
            cx,
        );
        cx.run_until_parked();

        let result = refresh_once(store, cx).await;

        assert_eq!(
            known_sessions(cx),
            vec![("known".into(), "agent-a".into(), false)],
            "no new row, and the known row keeps its state"
        );
        assert_eq!(result.added, 0);
        assert!(result.flag_error.is_some());
    }

    #[gpui::test]
    async fn test_refresh_takes_the_hosts_flags_without_archiving_worktrees_or_writing_back(
        cx: &mut TestAppContext,
    ) {
        let store = setup_store(cx).await;
        let flags = Rc::new(FakeFlagStore::default());
        flags.push_line("agent-a", "known-active", false);
        flags.push_line("agent-a", "known-active", true);
        flags.push_line("agent-a", "known-archived", false);
        flags.push_line("agent-a", "flagged-active", false);
        flags.push_line("agent-a", "flagged-archived", true);
        flags.push_line("agent-a", "other-host", true);
        cx.update(|cx| use_fake_flag_store(flags.clone(), cx));
        save_rows(
            vec![
                thread_row("known-active", "agent-a", Some(mock_host(1))),
                ThreadMetadata {
                    archived: true,
                    ..thread_row("known-archived", "agent-a", Some(mock_host(1)))
                },
                thread_row("other-host", "agent-a", Some(mock_host(2))),
            ],
            cx,
        );
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new().with_listed_sessions(vec![
                dated_session("flagged-active", "/project", 90),
                dated_session("flagged-archived", "/project", 0),
                dated_session("recent", "/project", 1),
                dated_session("old", "/project", 30),
                session("undated", "/project"),
            ]),
            cx,
        );
        cx.run_until_parked();
        let archived_events = Rc::new(std::cell::Cell::new(0));
        let _subscription = cx.update(|cx| {
            let archived_events = archived_events.clone();
            cx.subscribe(
                &ThreadMetadataStore::global(cx),
                move |_, event: &ThreadMetadataStoreEvent, _| match event {
                    ThreadMetadataStoreEvent::ThreadArchived(_) => {
                        archived_events.set(archived_events.get() + 1)
                    }
                },
            )
        });

        let result = refresh_once(store, cx).await;
        cx.run_until_parked();

        assert_eq!(
            known_sessions(cx),
            vec![
                ("flagged-active".into(), "agent-a".into(), false),
                ("flagged-archived".into(), "agent-a".into(), true),
                ("known-active".into(), "agent-a".into(), true),
                ("known-archived".into(), "agent-a".into(), false),
                ("old".into(), "agent-a".into(), true),
                ("other-host".into(), "agent-a".into(), false),
                ("recent".into(), "agent-a".into(), false),
                ("undated".into(), "agent-a".into(), true),
            ]
        );
        assert_eq!(result.added, 5);
        assert_eq!(result.added_archived, 3);
        assert_eq!(result.flag_changes, 2);
        assert_eq!(
            archived_events.get(),
            0,
            "a flag from the host is not a local archive"
        );
        assert_eq!(flags.write_attempts.get(), 0, "nothing is written back");
    }

    #[gpui::test]
    async fn test_refresh_writes_this_machines_change_before_taking_the_hosts_flags(
        cx: &mut TestAppContext,
    ) {
        let store = setup_store(cx).await;
        let flags = Rc::new(FakeFlagStore::default());
        flags.push_line("agent-a", "known", false);
        cx.update(|cx| use_fake_flag_store(flags.clone(), cx));
        let known = thread_row("known", "agent-a", Some(mock_host(1)));
        let known_id = known.thread_id;
        save_rows(vec![known], cx);
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new()
                .with_listed_sessions(vec![dated_session("new", "/project", 0)]),
            cx,
        );
        cx.run_until_parked();
        flags.fail_writes.set(true);
        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.archive(known_id, None, cx))
        });
        cx.run_until_parked();

        let blocked = refresh_once(store.clone(), cx).await;
        assert!(blocked.flag_error.is_some());
        assert_eq!(
            known_sessions(cx),
            vec![("known".into(), "agent-a".into(), true)]
        );

        flags.fail_writes.set(false);
        let result = refresh_once(store, cx).await;
        assert_eq!(result.flag_changes, 0);
        assert_eq!(
            known_sessions(cx),
            vec![
                ("known".into(), "agent-a".into(), true),
                ("new".into(), "agent-a".into(), false),
            ]
        );
        assert_eq!(
            flags.lines().last(),
            Some(&("agent-a".into(), "known".into(), true))
        );
    }

    #[gpui::test]
    async fn test_refresh_takes_a_newer_change_of_another_machine_over_a_late_write(
        cx: &mut TestAppContext,
    ) {
        let store = setup_store(cx).await;
        let flags = Rc::new(FakeFlagStore::default());
        cx.update(|cx| use_fake_flag_store(flags.clone(), cx));
        let known = thread_row("known", "agent-a", Some(mock_host(1)));
        let known_id = known.thread_id;
        save_rows(vec![known], cx);
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new().with_listed_sessions(Vec::new()),
            cx,
        );
        cx.run_until_parked();
        flags.fail_writes.set(true);
        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.archive(known_id, None, cx))
        });
        cx.run_until_parked();
        // Change times come from the wall clock, which executor timers do not move.
        std::thread::sleep(std::time::Duration::from_millis(2));
        flags.push_line("agent-a", "known", false);
        std::thread::sleep(std::time::Duration::from_millis(2));
        flags.fail_writes.set(false);

        let result = refresh_once(store, cx).await;

        assert_eq!(
            flags.lines().last(),
            Some(&("agent-a".into(), "known".into(), true)),
            "this machine's change is written late"
        );
        assert_eq!(result.flag_changes, 1);
        assert_eq!(
            known_sessions(cx),
            vec![("known".into(), "agent-a".into(), false)]
        );
    }

    #[gpui::test]
    async fn test_refresh_keeps_an_archive_made_while_it_read_the_hosts_flags(
        cx: &mut TestAppContext,
    ) {
        let store = setup_store(cx).await;
        let flags = Rc::new(FakeFlagStore::default());
        flags.push_line("agent-a", "known", false);
        cx.update(|cx| use_fake_flag_store(flags.clone(), cx));
        let known = thread_row("known", "agent-a", Some(mock_host(1)));
        let known_id = known.thread_id;
        save_rows(vec![known], cx);
        connect(
            &store,
            "agent-a",
            StubAgentConnection::new().with_listed_sessions(Vec::new()),
            cx,
        );
        cx.run_until_parked();
        let (release_read, held_read) = futures::channel::oneshot::channel();
        *flags.held_read.borrow_mut() = Some(held_read);

        let mut discovery = SessionDiscovery::default();
        let refresh = cx.update(|cx| {
            discovery.refresh(
                store,
                mock_host(1),
                vec![AgentId::new("agent-a")],
                PathList::new(&[Path::new("/project")]),
                cx,
            )
        });
        cx.run_until_parked();
        assert!(flags.held_read.borrow().is_none(), "the read has started");
        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.archive(known_id, None, cx))
        });
        cx.run_until_parked();
        release_read.send(()).ok();
        let result = refresh.await;

        assert_eq!(result.flag_changes, 0);
        assert_eq!(
            known_sessions(cx),
            vec![("known".into(), "agent-a".into(), true)]
        );
    }

    #[test]
    fn test_set_arrival_state_keeps_the_five_most_recent_per_project_active() {
        let now = chrono::Utc::now();
        let row = |id: &str, folder: &str, age_hours: i64| ThreadMetadata {
            updated_at: now - chrono::Duration::hours(age_hours),
            worktree_paths: WorktreePaths::from_folder_paths(&PathList::new(&[Path::new(folder)])),
            ..thread_row(id, "agent-a", Some(mock_host(1)))
        };
        let mut threads = (0..6)
            .map(|age| row(&format!("a{age}"), "/a", age))
            .chain([row("b0", "/b", 0)])
            .collect::<Vec<_>>();

        set_arrival_state(
            &mut threads,
            &ArchiveFlags::default(),
            &HashSet::default(),
            now,
        );

        let archived = threads
            .iter()
            .filter(|thread| thread.archived)
            .filter_map(|thread| Some(thread.session_id.as_ref()?.0.to_string()))
            .collect::<Vec<_>>();
        assert_eq!(archived, vec!["a5".to_string()]);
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
                mock_host(1),
                vec![AgentId::new("agent-a")],
                PathList::new(&[Path::new("/project")]),
                cx,
            );
            let second = discovery.refresh(
                store,
                mock_host(1),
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
                mock_host(1),
                vec![AgentId::new("agent-a")],
                paths.clone(),
                cx,
            );
            let second = discovery.refresh(
                store,
                mock_host(1),
                vec![AgentId::new("agent-a")],
                paths,
                cx,
            );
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
