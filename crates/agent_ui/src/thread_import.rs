use std::time::Duration;

use acp_thread::AgentSessionListRequest;
use agent::ThreadStore;
use agent_client_protocol::v2::schema as acp;
use chrono::Utc;
use collections::{HashMap, HashSet};
use db::kvp::Dismissable;
use db::sqlez;
use fs::Fs;
use gpui::{
    Animation, AnimationExt as _, App, Context, DismissEvent, Entity, EventEmitter, FocusHandle,
    Focusable, MouseDownEvent, Render, SharedString, Task, TaskExt, WeakEntity, Window,
    pulsating_between,
};
use itertools::Itertools as _;
use notifications::status_toast::StatusToast;
use project::{AgentId, AgentRegistryStore, AgentServerStore};
use release_channel::ReleaseChannel;
use remote::RemoteConnectionOptions;
use ui::{
    Checkbox, CommonAnimationExt, KeyBinding, ListItem, ListItemSpacing, Modal, ModalFooter,
    ModalHeader, Section, Tooltip, prelude::*,
};
use util::ResultExt;
use workspace::{ModalView, MultiWorkspace, PathList, Workspace};

use crate::{
    Agent, AgentPanel,
    agent_connection_store::AgentConnectionStore,
    thread_metadata_store::{ThreadId, ThreadMetadata, ThreadMetadataStore, WorktreePaths},
};

pub struct AcpThreadImportOnboarding;
pub struct CrossChannelImportOnboarding;

impl AcpThreadImportOnboarding {
    pub fn dismissed(cx: &App) -> bool {
        <Self as Dismissable>::dismissed(cx)
    }

    pub fn dismiss(cx: &mut App) {
        <Self as Dismissable>::set_dismissed(true, cx);
    }
}

impl Dismissable for AcpThreadImportOnboarding {
    const KEY: &'static str = "dismissed-acp-thread-import";
}

impl CrossChannelImportOnboarding {
    pub fn dismissed(cx: &App) -> bool {
        <Self as Dismissable>::dismissed(cx)
    }

    pub fn dismiss(cx: &mut App) {
        <Self as Dismissable>::set_dismissed(true, cx);
    }
}

impl Dismissable for CrossChannelImportOnboarding {
    const KEY: &'static str = "dismissed-cross-channel-thread-import";
}

pub fn channels_with_threads(cx: &App) -> Task<Vec<SharedString>> {
    let Some(current_channel) = ReleaseChannel::try_global(cx) else {
        return Task::ready(Vec::new());
    };
    let database_dir = paths::database_dir();

    let channel_has_threads = |database_dir: &std::path::Path, channel: ReleaseChannel| {
        let db_path = db::db_path(database_dir, channel);
        if !db_path.exists() {
            return false;
        }
        let connection = sqlez::connection::Connection::open_file(&db_path.to_string_lossy());
        connection
            .select_row::<bool>("SELECT 1 FROM sidebar_threads LIMIT 1")
            .ok()
            .and_then(|mut query| query().ok().flatten())
            .unwrap_or(false)
    };

    cx.background_spawn(async move {
        ReleaseChannel::ALL
            .iter()
            .copied()
            .filter(|channel| {
                *channel != current_channel
                    && *channel != ReleaseChannel::Dev
                    && channel_has_threads(database_dir, *channel)
            })
            .map(|channel| SharedString::new_static(channel.display_name()))
            .collect()
    })
}

#[derive(Clone)]
struct AgentEntry {
    agent_id: AgentId,
    display_name: SharedString,
    icon_path: Option<SharedString>,
}

#[derive(Clone)]
enum AgentImportStatus {
    Loading,
    Ready { importable_count: usize },
    Unsupported,
    Error(SharedString),
}

impl AgentImportStatus {
    fn is_selectable(&self) -> bool {
        matches!(self, Self::Ready { importable_count } if *importable_count > 0)
    }

    fn tooltip_text(&self) -> Option<SharedString> {
        match self {
            Self::Loading => Some("Fetching Sessions…".into()),
            Self::Ready { .. } => None,
            Self::Unsupported => Some("Importing threads from this agent is not possible as it doesn't support ACP's session/list capability.".into()),
            Self::Error(error) => Some(format!("Failed to fetch sessions: {error}").into()),
        }
    }
}

fn importable_count_label(count: usize) -> SharedString {
    match count {
        0 => "No new threads".into(),
        1 => "1 new thread".into(),
        count => format!("{count} new threads").into(),
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum ImportScope {
    #[default]
    ActiveProject,
    AllOpenProjects,
}

pub struct ThreadImportModal {
    focus_handle: FocusHandle,
    workspace: WeakEntity<Workspace>,
    scope: ImportScope,
    fetch_tasks: Vec<Task<anyhow::Result<()>>>,
    multi_workspace: WeakEntity<MultiWorkspace>,
    agent_entries: Vec<AgentEntry>,
    unchecked_agents: HashSet<AgentId>,
    agent_import_statuses: HashMap<AgentId, AgentImportStatus>,
    sessions_by_agent: Vec<SessionByAgent>,
    selected_index: Option<usize>,
    is_fetching_sessions: bool,
    is_importing: bool,
    last_error: Option<SharedString>,
}

impl ThreadImportModal {
    pub fn new(
        agent_server_store: Entity<AgentServerStore>,
        agent_registry_store: Entity<AgentRegistryStore>,
        workspace: WeakEntity<Workspace>,
        multi_workspace: WeakEntity<MultiWorkspace>,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        AcpThreadImportOnboarding::dismiss(cx);

        let agent_entries = agent_server_store
            .read(cx)
            .external_agents()
            .map(|agent_id| {
                let display_name = agent_server_store
                    .read(cx)
                    .agent_display_name(agent_id)
                    .or_else(|| {
                        agent_registry_store
                            .read(cx)
                            .agent(agent_id)
                            .map(|agent| agent.name().clone())
                    })
                    .unwrap_or_else(|| agent_id.0.clone());
                let icon_path = agent_server_store
                    .read(cx)
                    .agent_icon(agent_id)
                    .or_else(|| {
                        agent_registry_store
                            .read(cx)
                            .agent(agent_id)
                            .and_then(|agent| agent.icon_path().cloned())
                    });

                AgentEntry {
                    agent_id: agent_id.clone(),
                    display_name,
                    icon_path,
                }
            })
            .sorted_unstable_by_key(|entry| entry.display_name.to_lowercase())
            .collect::<Vec<_>>();

        let this = Self {
            focus_handle: cx.focus_handle(),
            workspace,
            scope: ImportScope::default(),
            fetch_tasks: Vec::new(),
            multi_workspace,
            agent_entries,
            unchecked_agents: HashSet::default(),
            agent_import_statuses: HashMap::default(),
            sessions_by_agent: Vec::new(),
            selected_index: None,
            is_fetching_sessions: false,
            is_importing: false,
            last_error: None,
        };
        cx.spawn(async move |this, cx| this.update(cx, |this, cx| this.fetch_sessions(cx)))
            .detach_and_log_err(cx);
        this
    }

    fn agent_ids(&self) -> Vec<AgentId> {
        self.agent_entries
            .iter()
            .map(|entry| entry.agent_id.clone())
            .collect()
    }

    fn fetch_sessions(&mut self, cx: &mut Context<Self>) {
        // Before any early return, so a previous scope's results never land.
        self.fetch_tasks.clear();
        if self.agent_entries.is_empty() {
            return;
        }

        let Some(multi_workspace) = self.multi_workspace.upgrade() else {
            self.mark_all_agents_failed("Could not find workspace to import from.");
            return;
        };

        let Some(active_workspace) = self.workspace.upgrade() else {
            self.mark_all_agents_failed("Could not find workspace to import from.");
            return;
        };

        let stores =
            resolve_agent_connection_stores(&multi_workspace, &active_workspace, self.scope, cx);
        if stores.is_empty() {
            log::error!("Did not find any workspaces to import from");
            self.mark_all_agents_failed("Did not find any workspaces to import from.");
            return;
        }

        self.is_fetching_sessions = true;
        self.last_error = None;
        self.sessions_by_agent.clear();
        self.agent_import_statuses = self
            .agent_ids()
            .into_iter()
            .map(|agent_id| (agent_id, AgentImportStatus::Loading))
            .collect();

        let existing_sessions: HashSet<acp::SessionId> = ThreadMetadataStore::global(cx)
            .read(cx)
            .entries()
            .filter_map(|metadata| metadata.session_id.clone())
            .collect();

        for agent_id in self.agent_ids() {
            let task =
                fetch_sessions_for_agent(agent_id, existing_sessions.clone(), stores.clone(), cx);
            let fetch_task = cx.spawn(async move |this, cx| {
                let result = task.await;
                this.update(cx, |this, cx| {
                    let AgentSessionFetchResult {
                        agent_id,
                        sessions_by_agent,
                        status,
                    } = result;
                    this.sessions_by_agent
                        .retain(|sessions| sessions.agent_id != agent_id);
                    this.sessions_by_agent.extend(sessions_by_agent);
                    this.agent_import_statuses.insert(agent_id, status);
                    this.is_fetching_sessions = this.has_loading_agents();
                    cx.notify();
                })
            });
            self.fetch_tasks.push(fetch_task);
        }
    }

    fn set_scope(&mut self, scope: ImportScope, cx: &mut Context<Self>) {
        if self.is_importing || self.scope == scope {
            return;
        }
        self.scope = scope;
        self.fetch_sessions(cx);
        cx.notify();
    }

    fn mark_all_agents_failed(&mut self, message: impl Into<SharedString>) {
        let message = message.into();
        self.is_fetching_sessions = false;
        self.sessions_by_agent.clear();
        self.last_error = Some(message.clone());
        self.agent_import_statuses = self
            .agent_ids()
            .into_iter()
            .map(|agent_id| (agent_id, AgentImportStatus::Error(message.clone())))
            .collect();
    }

    fn agent_is_selectable(&self, agent_id: &AgentId) -> bool {
        self.agent_import_statuses
            .get(agent_id)
            .map_or(false, AgentImportStatus::is_selectable)
    }

    fn has_checked_selectable_agent(&self) -> bool {
        self.agent_entries.iter().any(|entry| {
            self.agent_is_selectable(&entry.agent_id)
                && !self.unchecked_agents.contains(&entry.agent_id)
        })
    }

    fn has_loading_agents(&self) -> bool {
        self.agent_import_statuses
            .values()
            .any(|status| matches!(status, AgentImportStatus::Loading))
    }

    fn toggle_agent_checked(&mut self, agent_id: AgentId, cx: &mut Context<Self>) {
        if self.is_importing || !self.agent_is_selectable(&agent_id) {
            return;
        }

        if self.unchecked_agents.contains(&agent_id) {
            self.unchecked_agents.remove(&agent_id);
        } else {
            self.unchecked_agents.insert(agent_id);
        }
        cx.notify();
    }

    fn select_next(&mut self, _: &menu::SelectNext, _window: &mut Window, cx: &mut Context<Self>) {
        if self.agent_entries.is_empty() {
            return;
        }
        self.selected_index = Some(match self.selected_index {
            Some(ix) if ix + 1 >= self.agent_entries.len() => 0,
            Some(ix) => ix + 1,
            None => 0,
        });
        cx.notify();
    }

    fn select_previous(
        &mut self,
        _: &menu::SelectPrevious,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.agent_entries.is_empty() {
            return;
        }
        self.selected_index = Some(match self.selected_index {
            Some(0) => self.agent_entries.len() - 1,
            Some(ix) => ix - 1,
            None => self.agent_entries.len() - 1,
        });
        cx.notify();
    }

    fn confirm(&mut self, _: &menu::Confirm, _window: &mut Window, cx: &mut Context<Self>) {
        if let Some(ix) = self.selected_index {
            if let Some(entry) = self.agent_entries.get(ix) {
                self.toggle_agent_checked(entry.agent_id.clone(), cx);
            }
        }
    }

    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        cx.emit(DismissEvent);
    }

    fn import_threads(
        &mut self,
        _: &menu::SecondaryConfirm,
        _: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.is_importing || !self.has_checked_selectable_agent() {
            return;
        }

        self.is_importing = true;
        self.last_error = None;

        let existing_sessions: HashSet<acp::SessionId> = ThreadMetadataStore::global(cx)
            .read(cx)
            .entries()
            .filter_map(|metadata| metadata.session_id.clone())
            .collect();

        let selected_sessions_by_agent = self
            .sessions_by_agent
            .iter()
            .filter(|sessions| {
                self.agent_is_selectable(&sessions.agent_id)
                    && !self.unchecked_agents.contains(&sessions.agent_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        let threads = collect_importable_threads(selected_sessions_by_agent, existing_sessions);
        let imported_count = threads.len();

        ThreadMetadataStore::global(cx).update(cx, |store, cx| store.save_all(threads, cx));

        self.is_importing = false;
        self.show_imported_threads_toast(imported_count, cx);
        cx.emit(DismissEvent);
    }

    fn show_imported_threads_toast(&self, imported_count: usize, cx: &mut App) {
        let status_toast = if imported_count == 0 {
            StatusToast::new("No threads found to import.", cx, |this, _cx| {
                this.icon(
                    Icon::new(IconName::Info)
                        .size(IconSize::Small)
                        .color(Color::Muted),
                )
                .dismiss_button(true)
            })
        } else {
            let message = if imported_count == 1 {
                "Imported 1 thread.".to_string()
            } else {
                format!("Imported {imported_count} threads.")
            };
            StatusToast::new(message, cx, |this, _cx| {
                this.icon(
                    Icon::new(IconName::Check)
                        .size(IconSize::Small)
                        .color(Color::Success),
                )
                .dismiss_button(true)
            })
        };

        self.workspace
            .update(cx, |workspace, cx| {
                workspace.toggle_status_toast(status_toast, cx);
            })
            .log_err();
    }
}

impl EventEmitter<DismissEvent> for ThreadImportModal {}

impl Focusable for ThreadImportModal {
    fn focus_handle(&self, _cx: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

impl ModalView for ThreadImportModal {}

impl Render for ThreadImportModal {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let has_agents = !self.agent_entries.is_empty();
        let disabled_import_thread =
            self.is_importing || !has_agents || !self.has_checked_selectable_agent();

        let agent_rows = self
            .agent_entries
            .iter()
            .enumerate()
            .map(|(ix, entry)| {
                let status = self
                    .agent_import_statuses
                    .get(&entry.agent_id)
                    .cloned()
                    .unwrap_or(AgentImportStatus::Loading);
                let is_selectable = status.is_selectable();
                let is_checked = is_selectable && !self.unchecked_agents.contains(&entry.agent_id);
                let is_focused = self.selected_index == Some(ix);
                let row_disabled = self.is_importing || !is_selectable;
                let checkbox_state = if is_checked {
                    ToggleState::Selected
                } else {
                    ToggleState::Unselected
                };
                let end_slot = match &status {
                    AgentImportStatus::Loading
                    | AgentImportStatus::Unsupported
                    | AgentImportStatus::Error(_) => {
                        Checkbox::new(("thread-import-agent-checkbox", ix), checkbox_state)
                            .disabled(true)
                            .into_any_element()
                    }
                    AgentImportStatus::Ready { .. } => {
                        Checkbox::new(("thread-import-agent-checkbox", ix), checkbox_state)
                            .disabled(row_disabled)
                            .into_any_element()
                    }
                };

                let is_loading = matches!(status, AgentImportStatus::Loading);

                let icon_color = if is_checked {
                    Color::Muted
                } else {
                    Color::Disabled
                };

                let item = h_flex()
                    .w_full()
                    .gap_2()
                    .child(if let Some(icon_path) = entry.icon_path.clone() {
                        Icon::from_external_svg(icon_path)
                            .color(icon_color)
                            .size(IconSize::Small)
                    } else {
                        Icon::new(IconName::Sparkle)
                            .color(icon_color)
                            .size(IconSize::Small)
                    })
                    .child(
                        Label::new(entry.display_name.clone())
                            .when(!is_checked, |s| s.color(Color::Disabled)),
                    )
                    .map(|this| match status {
                        AgentImportStatus::Loading => this,
                        AgentImportStatus::Ready {
                            importable_count: count,
                        } => this.child(
                            Label::new(importable_count_label(count))
                                .size(LabelSize::Small)
                                .color(Color::Muted),
                        ),
                        AgentImportStatus::Unsupported => this.child(
                            Icon::new(IconName::Warning)
                                .color(Color::Warning)
                                .size(IconSize::Small),
                        ),
                        AgentImportStatus::Error(_) => this.child(
                            Icon::new(IconName::XCircle)
                                .color(Color::Error)
                                .size(IconSize::Small),
                        ),
                    });

                let item = if is_loading {
                    item.with_animation(
                        "pulsating-icon",
                        Animation::new(Duration::from_secs(1))
                            .repeat()
                            .with_easing(pulsating_between(0.2, 0.6)),
                        |icon, delta| icon.opacity(delta),
                    )
                    .into_any_element()
                } else {
                    item.into_any_element()
                };

                ListItem::new(("thread-import-agent", ix))
                    .rounded()
                    .spacing(ListItemSpacing::Sparse)
                    .focused(is_focused)
                    .disabled(row_disabled)
                    .child(item)
                    .end_slot(end_slot)
                    .when_some(status.tooltip_text(), |this, tooltip| {
                        this.tooltip(Tooltip::text(tooltip))
                    })
                    .on_click({
                        let agent_id = entry.agent_id.clone();
                        cx.listener(move |this, _event, _window, cx| {
                            this.toggle_agent_checked(agent_id.clone(), cx);
                        })
                    })
            })
            .collect::<Vec<_>>();

        v_flex()
            .id("thread-import-modal")
            .key_context("ThreadImportModal")
            .w(rems(34.))
            .elevation_3(cx)
            .overflow_hidden()
            .track_focus(&self.focus_handle)
            .on_action(cx.listener(Self::cancel))
            .on_action(cx.listener(Self::confirm))
            .on_action(cx.listener(Self::select_next))
            .on_action(cx.listener(Self::select_previous))
            .on_action(cx.listener(Self::import_threads))
            .on_any_mouse_down(cx.listener(|this, _: &MouseDownEvent, window, cx| {
                this.focus_handle.focus(window, cx);
            }))
            .child(
                Modal::new("import-threads", None)
                    .header(
                        ModalHeader::new()
                            .headline("Import External Agent Threads")
                            .description(
                                "Import threads from agents like Claude Agent, Codex, and more, whether started in Zed or another client. \
                                Choose which agents to include, and their threads will appear in your thread history."
                            )
                            .show_dismiss_button(true),

                    )
                    .section(
                        Section::new().child(
                            Checkbox::new(
                                "thread-import-scope",
                                if self.scope == ImportScope::ActiveProject {
                                    ToggleState::Selected
                                } else {
                                    ToggleState::Unselected
                                },
                            )
                            .label("Only threads of this project")
                            .disabled(self.is_importing)
                            .on_click(cx.listener(|this, state: &ToggleState, _window, cx| {
                                let scope = if state.selected() {
                                    ImportScope::ActiveProject
                                } else {
                                    ImportScope::AllOpenProjects
                                };
                                this.set_scope(scope, cx);
                            })),
                        ),
                    )
                    .section(
                        Section::new().child(
                            v_flex()
                                .id("thread-import-agent-list")
                                .max_h(rems_from_px(320_f32))
                                .pb_1()
                                .overflow_y_scroll()
                                .when(has_agents, |this| this.children(agent_rows))
                                .when(!has_agents, |this| {
                                    this.child(
                                        Label::new("No external agents available.")
                                            .color(Color::Muted)
                                            .size(LabelSize::Small),
                                    )
                                }),
                        ),
                    )
                    .footer(
                        ModalFooter::new()
                            .when(self.is_fetching_sessions, |this| {
                                this.start_slot(
                                    h_flex()
                                        .gap_1()
                                        .child(
                                            Icon::new(IconName::LoadCircle)
                                                .size(IconSize::Small)
                                                .color(Color::Muted)
                                                .with_rotate_animation(3),
                                        )
                                        .child(Label::new("Fetching Agent Threads…")
                                            .size(LabelSize::Small)
                                            .color(Color::Muted))

                                )
                            })
                            .when_some(self.last_error.clone(), |this, error| {
                                this.start_slot(
                                    Label::new(error)
                                        .size(LabelSize::Small)
                                        .color(Color::Error)
                                        .truncate(),
                                )
                            })
                            .end_slot(
                                Button::new("import-threads", "Import Threads")
                                    .loading(self.is_importing)
                                    .disabled(disabled_import_thread)
                                    .key_binding(
                                        KeyBinding::for_action(&menu::SecondaryConfirm, cx)
                                            .map(|kb| kb.size(rems_from_px(12_f32))),
                                    )
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.import_threads(&menu::SecondaryConfirm, window, cx);
                                    })),
                            ),
                    ),
            )
    }
}

struct ImportSource {
    workspace: Entity<Workspace>,
    /// `None` lists every session.
    project_paths: Option<PathList>,
}

fn resolve_import_sources(
    multi_workspace: &Entity<MultiWorkspace>,
    active_workspace: &Entity<Workspace>,
    scope: ImportScope,
    cx: &App,
) -> Vec<ImportSource> {
    if scope == ImportScope::ActiveProject {
        let project_paths = active_workspace
            .read(cx)
            .project()
            .read(cx)
            .worktree_paths(cx)
            .folder_path_list()
            .clone();
        if project_paths.is_empty() {
            return Vec::new();
        }
        return vec![ImportSource {
            workspace: active_workspace.clone(),
            project_paths: Some(project_paths),
        }];
    }

    let mut sources = Vec::new();
    let mut included_local_workspace = false;

    for workspace in multi_workspace.read(cx).workspaces() {
        let project = workspace.read(cx).project().read(cx);

        // We only want to include scores from one local workspace, since we
        // know that they live on the same machine
        let include_workspace = if project.is_remote() {
            true
        } else if project.is_local() && !included_local_workspace {
            included_local_workspace = true;
            true
        } else {
            false
        };

        if include_workspace {
            sources.push(ImportSource {
                workspace: workspace.clone(),
                project_paths: None,
            });
        }
    }

    sources
}

fn resolve_agent_connection_stores(
    multi_workspace: &Entity<MultiWorkspace>,
    active_workspace: &Entity<Workspace>,
    scope: ImportScope,
    cx: &App,
) -> Vec<(Entity<AgentConnectionStore>, Option<PathList>)> {
    resolve_import_sources(multi_workspace, active_workspace, scope, cx)
        .into_iter()
        .filter_map(|source| {
            let panel = source.workspace.read(cx).panel::<AgentPanel>(cx)?;
            Some((
                panel.read(cx).connection_store().clone(),
                source.project_paths,
            ))
        })
        .collect()
}

struct AgentSessionFetchResult {
    agent_id: AgentId,
    sessions_by_agent: Vec<SessionByAgent>,
    status: AgentImportStatus,
}

#[derive(Default)]
struct AgentSessionFetchStats {
    supported_attempt_count: usize,
    successful_attempt_count: usize,
    unsupported_attempt_count: usize,
    errors: Vec<SharedString>,
}

pub(crate) enum SessionListOutcome {
    ConnectionFailed(acp_thread::LoadError),
    Unsupported,
    ListFailed(anyhow::Error),
    Listed(SessionByAgent),
}

pub(crate) fn list_sessions_for_project(
    store: &Entity<AgentConnectionStore>,
    agent_id: AgentId,
    project_paths: Option<PathList>,
    cx: &mut App,
) -> Task<SessionListOutcome> {
    let remote_connection = store
        .read(cx)
        .project()
        .read(cx)
        .remote_connection_options(cx)
        .cloned();
    let agent = Agent::from(agent_id.clone());
    let server = agent.server(<dyn Fs>::global(cx), ThreadStore::global(cx));
    let entry = store.update(cx, |store, cx| store.request_connection(agent, server, cx));
    let wait_for_connection = entry.read(cx).wait_for_connection();

    cx.spawn(async move |cx| {
        let state = match wait_for_connection.await {
            Ok(state) => state,
            Err(error) => {
                log::warn!("Failed to connect to {agent_id} to list sessions: {error}");
                return SessionListOutcome::ConnectionFailed(error);
            }
        };

        let Some(list) = cx.update(|cx| state.connection.session_list(cx)) else {
            return SessionListOutcome::Unsupported;
        };

        match collect_all_sessions(
            agent_id.clone(),
            remote_connection,
            list,
            project_paths.as_ref(),
            cx,
        )
        .await
        {
            Ok(sessions) => SessionListOutcome::Listed(sessions),
            Err(error) => {
                log::warn!("Failed to list sessions for {agent_id}: {error}");
                SessionListOutcome::ListFailed(error)
            }
        }
    })
}

fn fetch_sessions_for_agent(
    agent_id: AgentId,
    existing_sessions: HashSet<acp::SessionId>,
    stores: Vec<(Entity<AgentConnectionStore>, Option<PathList>)>,
    cx: &mut App,
) -> Task<AgentSessionFetchResult> {
    let list_tasks = stores
        .into_iter()
        .map(|(store, project_paths)| {
            list_sessions_for_project(&store, agent_id.clone(), project_paths, cx)
        })
        .collect::<Vec<_>>();

    cx.spawn(async move |_cx| {
        let mut stats = AgentSessionFetchStats::default();
        let mut sessions_by_agent = Vec::new();
        for outcome in futures::future::join_all(list_tasks).await {
            match outcome {
                SessionListOutcome::ConnectionFailed(error) => {
                    stats.errors.push(error.to_string().into());
                }
                SessionListOutcome::Unsupported => {
                    stats.unsupported_attempt_count += 1;
                }
                SessionListOutcome::ListFailed(error) => {
                    stats.supported_attempt_count += 1;
                    stats.errors.push(error.to_string().into());
                }
                SessionListOutcome::Listed(sessions) => {
                    stats.supported_attempt_count += 1;
                    stats.successful_attempt_count += 1;
                    sessions_by_agent.push(sessions);
                }
            }
        }

        let importable_counts_by_agent =
            count_importable_threads_by_agent(&sessions_by_agent, &existing_sessions);
        let status = if stats.successful_attempt_count > 0 {
            AgentImportStatus::Ready {
                importable_count: importable_counts_by_agent
                    .get(&agent_id)
                    .copied()
                    .unwrap_or(0),
            }
        } else if stats.supported_attempt_count > 0 {
            AgentImportStatus::Error(
                stats
                    .errors
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "Failed to list sessions.".into()),
            )
        } else if stats.unsupported_attempt_count > 0 {
            AgentImportStatus::Unsupported
        } else if let Some(error) = stats.errors.first().cloned() {
            AgentImportStatus::Error(error)
        } else {
            AgentImportStatus::Unsupported
        };

        AgentSessionFetchResult {
            agent_id,
            sessions_by_agent,
            status,
        }
    })
}

async fn collect_all_sessions(
    agent_id: AgentId,
    remote_connection: Option<RemoteConnectionOptions>,
    list: std::rc::Rc<dyn acp_thread::AgentSessionList>,
    project_paths: Option<&PathList>,
    cx: &mut gpui::AsyncApp,
) -> anyhow::Result<SessionByAgent> {
    let cwds = match project_paths {
        Some(project_paths) => project_paths.paths().iter().cloned().map(Some).collect(),
        None => vec![None],
    };
    let mut sessions = Vec::new();
    let mut seen_sessions = HashSet::default();
    for cwd in cwds {
        let mut cursor: Option<String> = None;
        loop {
            let request = AgentSessionListRequest {
                cwd: cwd.clone(),
                cursor: cursor.clone(),
                ..Default::default()
            };
            let task = cx.update(|cx| list.list_sessions(request, cx));
            let response = task.await?;
            // Agents may ignore `cwd`.
            sessions.extend(response.sessions.into_iter().filter(|session| {
                let in_project = project_paths.is_none_or(|project_paths| {
                    session
                        .work_dirs
                        .as_ref()
                        .is_some_and(|work_dirs| session_matches_project(work_dirs, project_paths))
                });
                in_project && seen_sessions.insert(session.session_id.clone())
            }));
            match response.next_cursor {
                Some(next) if Some(&next) != cursor.as_ref() => cursor = Some(next),
                _ => break,
            }
        }
    }
    Ok(SessionByAgent {
        agent_id,
        remote_connection,
        sessions,
    })
}

/// A subfolder does not match: the sidebar would show its thread under no project.
pub(crate) fn session_matches_project(work_dirs: &PathList, project_paths: &PathList) -> bool {
    if work_dirs.is_empty() || project_paths.is_empty() {
        return false;
    }
    if work_dirs == project_paths {
        return true;
    }
    match work_dirs.paths() {
        [work_dir] => project_paths.paths().contains(work_dir),
        _ => false,
    }
}

#[derive(Clone)]
pub(crate) struct SessionByAgent {
    pub(crate) agent_id: AgentId,
    pub(crate) remote_connection: Option<RemoteConnectionOptions>,
    pub(crate) sessions: Vec<acp_thread::AgentSessionInfo>,
}

fn count_importable_threads_by_agent(
    sessions_by_agent: &[SessionByAgent],
    existing_sessions: &HashSet<acp::SessionId>,
) -> HashMap<AgentId, usize> {
    let mut counts_by_agent = HashMap::default();
    let mut seen_sessions_by_agent = HashMap::<AgentId, HashSet<acp::SessionId>>::default();

    for sessions_for_agent in sessions_by_agent {
        let seen_sessions = seen_sessions_by_agent
            .entry(sessions_for_agent.agent_id.clone())
            .or_insert_with(|| existing_sessions.clone());
        for session in &sessions_for_agent.sessions {
            if !seen_sessions.insert(session.session_id.clone()) {
                continue;
            }
            if session.work_dirs.is_some() {
                *counts_by_agent
                    .entry(sessions_for_agent.agent_id.clone())
                    .or_insert(0) += 1;
            }
        }
    }

    counts_by_agent
}

pub(crate) fn collect_importable_threads(
    sessions_by_agent: Vec<SessionByAgent>,
    mut existing_sessions: HashSet<acp::SessionId>,
) -> Vec<ThreadMetadata> {
    let mut to_insert = Vec::new();
    for SessionByAgent {
        agent_id,
        remote_connection,
        sessions,
    } in sessions_by_agent
    {
        for session in sessions {
            if !existing_sessions.insert(session.session_id.clone()) {
                continue;
            }
            let Some(folder_paths) = session.work_dirs else {
                continue;
            };
            to_insert.push(ThreadMetadata {
                thread_id: ThreadId::new(),
                session_id: Some(session.session_id),
                agent_id: agent_id.clone(),
                title: session.title,
                title_override: None,
                updated_at: session.updated_at.unwrap_or_else(|| Utc::now()),
                created_at: session.created_at,
                interacted_at: None,
                worktree_paths: WorktreePaths::from_folder_paths(&folder_paths),
                remote_connection: remote_connection.clone(),
                archived: true,
            });
        }
    }
    to_insert
}

pub fn import_threads_from_other_channels(_workspace: &mut Workspace, cx: &mut Context<Workspace>) {
    let database_dir = paths::database_dir().clone();
    import_threads_from_other_channels_in(database_dir, cx);
}

fn import_threads_from_other_channels_in(
    database_dir: std::path::PathBuf,
    cx: &mut Context<Workspace>,
) {
    let current_channel = ReleaseChannel::global(cx);

    let existing_thread_ids: HashSet<ThreadId> = ThreadMetadataStore::global(cx)
        .read(cx)
        .entries()
        .map(|metadata| metadata.thread_id)
        .collect();

    let workspace_handle = cx.weak_entity();
    cx.spawn(async move |_this, cx| {
        let mut imported_threads = Vec::new();

        for channel in &ReleaseChannel::ALL {
            if *channel == current_channel || *channel == ReleaseChannel::Dev {
                continue;
            }

            match read_threads_from_channel(&database_dir, *channel) {
                Ok(threads) => {
                    let new_threads = threads
                        .into_iter()
                        .filter(|thread| !existing_thread_ids.contains(&thread.thread_id));
                    imported_threads.extend(new_threads);
                }
                Err(error) => {
                    log::warn!(
                        "Failed to read threads from {} channel database: {}",
                        channel.dev_name(),
                        error
                    );
                }
            }
        }

        let imported_count = imported_threads.len();

        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |store, cx| store.save_all(imported_threads, cx));

            show_cross_channel_import_toast(&workspace_handle, imported_count, cx);
        })
    })
    .detach();
}

fn read_threads_from_channel(
    database_dir: &std::path::Path,
    channel: ReleaseChannel,
) -> anyhow::Result<Vec<ThreadMetadata>> {
    let db_path = db::db_path(database_dir, channel);
    if !db_path.exists() {
        return Ok(Vec::new());
    }
    let connection = sqlez::connection::Connection::open_file(&db_path.to_string_lossy());
    crate::thread_metadata_store::list_thread_metadata_from_connection(&connection)
}

fn show_cross_channel_import_toast(
    workspace: &WeakEntity<Workspace>,
    imported_count: usize,
    cx: &mut App,
) {
    let status_toast = if imported_count == 0 {
        StatusToast::new("No new threads found to import.", cx, |this, _cx| {
            this.icon(Icon::new(IconName::Info).color(Color::Muted))
                .dismiss_button(true)
        })
    } else {
        let message = if imported_count == 1 {
            "Imported 1 thread from other channels.".to_string()
        } else {
            format!("Imported {imported_count} threads from other channels.")
        };
        StatusToast::new(message, cx, |this, _cx| {
            this.icon(Icon::new(IconName::Check).color(Color::Success))
                .dismiss_button(true)
        })
    };

    workspace
        .update(cx, |workspace, cx| {
            workspace.toggle_status_toast(status_toast, cx);
        })
        .log_err();
}

#[cfg(test)]
mod tests {
    use super::*;
    use acp_thread::AgentSessionInfo;
    use chrono::Utc;
    use gpui::TestAppContext;
    use std::path::Path;

    fn make_session(
        session_id: &str,
        title: Option<&str>,
        work_dirs: Option<PathList>,
        updated_at: Option<chrono::DateTime<Utc>>,
        created_at: Option<chrono::DateTime<Utc>>,
    ) -> AgentSessionInfo {
        AgentSessionInfo {
            session_id: acp::SessionId::new(session_id),
            title: title.map(|t| SharedString::from(t.to_string())),
            work_dirs,
            updated_at,
            created_at,
            meta: None,
        }
    }

    struct CwdIgnoringSessionList {
        sessions: Vec<AgentSessionInfo>,
        requested_cwds: std::cell::RefCell<Vec<Option<std::path::PathBuf>>>,
    }

    impl acp_thread::AgentSessionList for CwdIgnoringSessionList {
        fn list_sessions(
            &self,
            request: AgentSessionListRequest,
            _cx: &mut App,
        ) -> Task<anyhow::Result<acp_thread::AgentSessionListResponse>> {
            self.requested_cwds.borrow_mut().push(request.cwd);
            Task::ready(Ok(acp_thread::AgentSessionListResponse::new(
                self.sessions.clone(),
            )))
        }

        fn into_any(self: std::rc::Rc<Self>) -> std::rc::Rc<dyn std::any::Any> {
            self
        }
    }

    fn make_sessions_around_project() -> Vec<AgentSessionInfo> {
        let session = |id: &str, dirs: Option<&[&str]>| {
            make_session(id, None, dirs.map(PathList::new), None, None)
        };
        vec![
            session("app", Some(&["/work/app"])),
            session("lib", Some(&["/work/lib"])),
            session("both", Some(&["/work/lib", "/work/app"])),
            session("subfolder", Some(&["/work/app/src"])),
            session("parent", Some(&["/work"])),
            session("name-prefix", Some(&["/work/application"])),
            session("extra-directory", Some(&["/work/app", "/other"])),
            session("other", Some(&["/other"])),
            session("no-directories", None),
        ]
    }

    fn session_ids(sessions: &SessionByAgent) -> Vec<&str> {
        sessions
            .sessions
            .iter()
            .map(|session| session.session_id.0.as_ref())
            .collect()
    }

    #[gpui::test]
    async fn test_collect_all_sessions_filters_when_agent_ignores_cwd(cx: &mut TestAppContext) {
        let list = std::rc::Rc::new(CwdIgnoringSessionList {
            sessions: make_sessions_around_project(),
            requested_cwds: Default::default(),
        });
        let project_paths = PathList::new(&[Path::new("/work/app"), Path::new("/work/lib")]);

        let sessions = collect_all_sessions(
            AgentId::new("agent-a"),
            None,
            list.clone(),
            Some(&project_paths),
            &mut cx.to_async(),
        )
        .await
        .expect("listing should succeed");

        assert_eq!(
            *list.requested_cwds.borrow(),
            vec![
                Some(std::path::PathBuf::from("/work/app")),
                Some(std::path::PathBuf::from("/work/lib")),
            ]
        );
        assert_eq!(session_ids(&sessions), vec!["app", "lib", "both"]);
    }

    struct PagedSessionList {
        requests: std::cell::RefCell<Vec<(Option<std::path::PathBuf>, Option<String>)>>,
    }

    impl acp_thread::AgentSessionList for PagedSessionList {
        fn list_sessions(
            &self,
            request: AgentSessionListRequest,
            _cx: &mut App,
        ) -> Task<anyhow::Result<acp_thread::AgentSessionListResponse>> {
            self.requests
                .borrow_mut()
                .push((request.cwd.clone(), request.cursor.clone()));
            let Some(cwd) = request.cwd else {
                return Task::ready(Ok(acp_thread::AgentSessionListResponse::new(Vec::new())));
            };
            let page = request.cursor.unwrap_or_else(|| "first".to_string());
            let session = make_session(
                &format!("{}-{page}", cwd.display()),
                None,
                Some(PathList::new(&[cwd.as_path()])),
                None,
                None,
            );
            let mut response = acp_thread::AgentSessionListResponse::new(vec![session]);
            if page == "first" {
                response.next_cursor = Some("second".to_string());
            }
            Task::ready(Ok(response))
        }

        fn into_any(self: std::rc::Rc<Self>) -> std::rc::Rc<dyn std::any::Any> {
            self
        }
    }

    #[gpui::test]
    async fn test_collect_all_sessions_pages_each_root_from_the_start(cx: &mut TestAppContext) {
        let list = std::rc::Rc::new(PagedSessionList {
            requests: Default::default(),
        });
        let project_paths = PathList::new(&[Path::new("/work/app"), Path::new("/work/lib")]);

        let sessions = collect_all_sessions(
            AgentId::new("agent-a"),
            None,
            list.clone(),
            Some(&project_paths),
            &mut cx.to_async(),
        )
        .await
        .expect("listing should succeed");

        let app = Some(std::path::PathBuf::from("/work/app"));
        let lib = Some(std::path::PathBuf::from("/work/lib"));
        assert_eq!(
            *list.requests.borrow(),
            vec![
                (app.clone(), None),
                (app, Some("second".to_string())),
                (lib.clone(), None),
                (lib, Some("second".to_string())),
            ]
        );
        assert_eq!(
            session_ids(&sessions),
            vec![
                "/work/app-first",
                "/work/app-second",
                "/work/lib-first",
                "/work/lib-second"
            ]
        );
    }

    #[gpui::test]
    async fn test_collect_all_sessions_without_project_lists_everything(cx: &mut TestAppContext) {
        let list = std::rc::Rc::new(CwdIgnoringSessionList {
            sessions: make_sessions_around_project(),
            requested_cwds: Default::default(),
        });

        let sessions = collect_all_sessions(
            AgentId::new("agent-a"),
            None,
            list.clone(),
            None,
            &mut cx.to_async(),
        )
        .await
        .expect("listing should succeed");

        assert_eq!(*list.requested_cwds.borrow(), vec![None]);
        assert_eq!(sessions.sessions.len(), 9);
    }

    #[gpui::test]
    async fn test_resolve_import_sources_by_scope(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = fs::FakeFs::new(cx.executor());
        fs.insert_tree("/work/app", serde_json::json!({ "file.txt": "" }))
            .await;
        fs.insert_tree("/work/lib", serde_json::json!({ "file.txt": "" }))
            .await;
        let app_project = project::Project::test(fs.clone(), ["/work/app".as_ref()], cx).await;
        let lib_project = project::Project::test(fs, ["/work/lib".as_ref()], cx).await;
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(app_project, window, cx));
        let app_workspace = multi_workspace
            .read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone())
            .expect("window should exist");
        let lib_workspace = multi_workspace
            .update(cx, |multi_workspace, window, cx| {
                multi_workspace.test_add_workspace(lib_project, window, cx)
            })
            .expect("window should exist");
        let multi_workspace = multi_workspace
            .entity(cx)
            .expect("window should hold a multi-workspace");
        cx.run_until_parked();

        cx.update(|cx| {
            let sources = resolve_import_sources(
                &multi_workspace,
                &lib_workspace,
                ImportScope::ActiveProject,
                cx,
            );
            assert_eq!(sources.len(), 1);
            assert_eq!(sources[0].workspace, lib_workspace);
            assert_eq!(
                sources[0].project_paths,
                Some(PathList::new(&[Path::new("/work/lib")]))
            );

            let sources = resolve_import_sources(
                &multi_workspace,
                &lib_workspace,
                ImportScope::AllOpenProjects,
                cx,
            );
            assert_eq!(sources.len(), 1, "only the first local workspace is listed");
            assert_eq!(sources[0].workspace, app_workspace);
            assert_eq!(sources[0].project_paths, None);
        });
    }

    #[gpui::test]
    async fn test_resolve_import_sources_without_folders_is_empty(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = fs::FakeFs::new(cx.executor());
        let project = project::Project::test(fs, [], cx).await;
        let window = cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace = window
            .read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone())
            .expect("window should exist");
        let multi_workspace = window
            .entity(cx)
            .expect("window should hold a multi-workspace");

        cx.update(|cx| {
            let sources = resolve_import_sources(
                &multi_workspace,
                &workspace,
                ImportScope::ActiveProject,
                cx,
            );
            assert!(sources.is_empty());
        });
    }

    #[test]
    fn test_collect_skips_sessions_already_in_existing_set() {
        let existing = HashSet::from_iter(vec![acp::SessionId::new("existing-1")]);
        let paths = PathList::new(&[Path::new("/project")]);

        let sessions_by_agent = vec![SessionByAgent {
            agent_id: AgentId::new("agent-a"),
            remote_connection: None,
            sessions: vec![
                make_session(
                    "existing-1",
                    Some("Already There"),
                    Some(paths.clone()),
                    None,
                    None,
                ),
                make_session("new-1", Some("Brand New"), Some(paths), None, None),
            ],
        }];

        let result = collect_importable_threads(sessions_by_agent, existing);

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].session_id.as_ref().unwrap().0.as_ref(), "new-1");
        assert_eq!(result[0].display_title(), "Brand New");
    }

    #[test]
    fn test_collect_skips_sessions_without_work_dirs() {
        let existing = HashSet::default();
        let paths = PathList::new(&[Path::new("/project")]);

        let sessions_by_agent = vec![SessionByAgent {
            agent_id: AgentId::new("agent-a"),
            remote_connection: None,
            sessions: vec![
                make_session("has-dirs", Some("With Dirs"), Some(paths), None, None),
                make_session("no-dirs", Some("No Dirs"), None, None, None),
            ],
        }];

        let result = collect_importable_threads(sessions_by_agent, existing);

        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].session_id.as_ref().unwrap().0.as_ref(),
            "has-dirs"
        );
    }

    #[test]
    fn test_collect_marks_all_imported_threads_as_archived() {
        let existing = HashSet::default();
        let paths = PathList::new(&[Path::new("/project")]);

        let sessions_by_agent = vec![SessionByAgent {
            agent_id: AgentId::new("agent-a"),
            remote_connection: None,
            sessions: vec![
                make_session("s1", Some("Thread 1"), Some(paths.clone()), None, None),
                make_session("s2", Some("Thread 2"), Some(paths), None, None),
            ],
        }];

        let result = collect_importable_threads(sessions_by_agent, existing);

        assert_eq!(result.len(), 2);
        assert!(result.iter().all(|t| t.archived));
    }

    #[test]
    fn test_collect_assigns_correct_agent_id_per_session() {
        let existing = HashSet::default();
        let paths = PathList::new(&[Path::new("/project")]);

        let sessions_by_agent = vec![
            SessionByAgent {
                agent_id: AgentId::new("agent-a"),
                remote_connection: None,
                sessions: vec![make_session(
                    "s1",
                    Some("From A"),
                    Some(paths.clone()),
                    None,
                    None,
                )],
            },
            SessionByAgent {
                agent_id: AgentId::new("agent-b"),
                remote_connection: None,
                sessions: vec![make_session("s2", Some("From B"), Some(paths), None, None)],
            },
        ];

        let result = collect_importable_threads(sessions_by_agent, existing);

        assert_eq!(result.len(), 2);
        let s1 = result
            .iter()
            .find(|t| t.session_id.as_ref().map(|s| s.0.as_ref()) == Some("s1"))
            .unwrap();
        let s2 = result
            .iter()
            .find(|t| t.session_id.as_ref().map(|s| s.0.as_ref()) == Some("s2"))
            .unwrap();
        assert_eq!(s1.agent_id.as_ref(), "agent-a");
        assert_eq!(s2.agent_id.as_ref(), "agent-b");
    }

    #[test]
    fn test_collect_deduplicates_across_agents() {
        let existing = HashSet::default();
        let paths = PathList::new(&[Path::new("/project")]);

        let sessions_by_agent = vec![
            SessionByAgent {
                agent_id: AgentId::new("agent-a"),
                remote_connection: None,
                sessions: vec![make_session(
                    "shared-session",
                    Some("From A"),
                    Some(paths.clone()),
                    None,
                    None,
                )],
            },
            SessionByAgent {
                agent_id: AgentId::new("agent-b"),
                remote_connection: None,
                sessions: vec![make_session(
                    "shared-session",
                    Some("From B"),
                    Some(paths),
                    None,
                    None,
                )],
            },
        ];

        let result = collect_importable_threads(sessions_by_agent, existing);

        assert_eq!(result.len(), 1);
        assert_eq!(
            result[0].session_id.as_ref().unwrap().0.as_ref(),
            "shared-session"
        );
        assert_eq!(
            result[0].agent_id.as_ref(),
            "agent-a",
            "first agent encountered should win"
        );
    }

    #[test]
    fn test_collect_all_existing_returns_empty() {
        let paths = PathList::new(&[Path::new("/project")]);
        let existing =
            HashSet::from_iter(vec![acp::SessionId::new("s1"), acp::SessionId::new("s2")]);

        let sessions_by_agent = vec![SessionByAgent {
            agent_id: AgentId::new("agent-a"),
            remote_connection: None,
            sessions: vec![
                make_session("s1", Some("T1"), Some(paths.clone()), None, None),
                make_session("s2", Some("T2"), Some(paths), None, None),
            ],
        }];

        let result = collect_importable_threads(sessions_by_agent, existing);
        assert!(result.is_empty());
    }

    #[test]
    fn test_count_importable_threads_by_agent_counts_each_agent_independently() {
        let existing = HashSet::from_iter(vec![acp::SessionId::new("existing")]);
        let paths = PathList::new(&[Path::new("/project")]);
        let sessions_by_agent = vec![
            SessionByAgent {
                agent_id: AgentId::new("agent-a"),
                remote_connection: None,
                sessions: vec![
                    make_session(
                        "existing",
                        Some("Existing"),
                        Some(paths.clone()),
                        None,
                        None,
                    ),
                    make_session("shared", Some("Shared A"), Some(paths.clone()), None, None),
                    make_session("no-dirs", Some("No Dirs"), None, None, None),
                ],
            },
            SessionByAgent {
                agent_id: AgentId::new("agent-b"),
                remote_connection: None,
                sessions: vec![make_session(
                    "shared",
                    Some("Shared B"),
                    Some(paths),
                    None,
                    None,
                )],
            },
        ];

        let counts = count_importable_threads_by_agent(&sessions_by_agent, &existing);

        assert_eq!(counts.get(&AgentId::new("agent-a")), Some(&1));
        assert_eq!(counts.get(&AgentId::new("agent-b")), Some(&1));
    }

    fn create_channel_db(
        db_dir: &std::path::Path,
        channel: ReleaseChannel,
    ) -> db::sqlez::connection::Connection {
        let db_path = db::db_path(db_dir, channel);
        std::fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        let connection = db::sqlez::connection::Connection::open_file(&db_path.to_string_lossy());
        crate::thread_metadata_store::run_thread_metadata_migrations(&connection);
        connection
    }

    fn insert_thread(
        connection: &db::sqlez::connection::Connection,
        title: &str,
        updated_at: &str,
        archived: bool,
    ) {
        let thread_id = uuid::Uuid::new_v4();
        let session_id = uuid::Uuid::new_v4().to_string();
        connection
            .exec_bound::<(uuid::Uuid, &str, &str, &str, bool)>(
                "INSERT INTO sidebar_threads \
                 (thread_id, session_id, title, updated_at, archived) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
            )
            .unwrap()((thread_id, session_id.as_str(), title, updated_at, archived))
        .unwrap();
    }

    #[test]
    fn test_returns_empty_when_channel_db_missing() {
        let dir = tempfile::tempdir().unwrap();
        let threads = read_threads_from_channel(dir.path(), ReleaseChannel::Nightly).unwrap();
        assert!(threads.is_empty());
    }

    #[test]
    fn test_cross_channel_import_preserves_legacy_session_ids_and_drafts() {
        let directory = tempfile::tempdir().expect("temporary database directory should exist");
        let connection = create_channel_db(directory.path(), ReleaseChannel::Nightly);
        let legacy_session_id =
            agent_client_protocol::v1::schema::SessionId::new("legacy/session:opaque-☃");
        let saved_thread_id = ThreadId::new();
        let draft_thread_id = ThreadId::new();
        let mut insert = connection
            .exec_bound::<(ThreadId, Option<std::sync::Arc<str>>)>(
                "INSERT INTO sidebar_threads \
                 (thread_id, session_id, title, updated_at, archived) \
                 VALUES (?1, ?2, 'Legacy thread', '2025-01-15T10:00:00Z', 1)",
            )
            .expect("legacy metadata insert should prepare");
        insert((saved_thread_id, Some(legacy_session_id.0.clone())))
            .expect("legacy session metadata should insert");
        insert((draft_thread_id, None)).expect("legacy draft metadata should insert");
        drop(insert);
        drop(connection);

        let imported = read_threads_from_channel(directory.path(), ReleaseChannel::Nightly)
            .expect("legacy channel metadata should load");
        assert_eq!(imported.len(), 2);
        let saved = imported
            .iter()
            .find(|metadata| metadata.thread_id == saved_thread_id)
            .expect("legacy session should be imported");
        assert_eq!(
            saved.session_id,
            Some(acp::SessionId::new(legacy_session_id.0))
        );
        let draft = imported
            .iter()
            .find(|metadata| metadata.thread_id == draft_thread_id)
            .expect("legacy draft should be imported");
        assert!(draft.is_draft());
        assert!(saved.archived && draft.archived);
    }

    #[test]
    fn test_preserves_archived_state() {
        let dir = tempfile::tempdir().unwrap();
        let connection = create_channel_db(dir.path(), ReleaseChannel::Nightly);

        insert_thread(&connection, "Active Thread", "2025-01-15T10:00:00Z", false);
        insert_thread(&connection, "Archived Thread", "2025-01-15T09:00:00Z", true);
        drop(connection);

        let threads = read_threads_from_channel(dir.path(), ReleaseChannel::Nightly).unwrap();
        assert_eq!(threads.len(), 2);

        let active = threads
            .iter()
            .find(|t| t.display_title().as_ref() == "Active Thread")
            .unwrap();
        assert!(!active.archived);

        let archived = threads
            .iter()
            .find(|t| t.display_title().as_ref() == "Archived Thread")
            .unwrap();
        assert!(archived.archived);
    }

    fn init_test(cx: &mut TestAppContext) {
        let fs = fs::FakeFs::new(cx.executor());
        cx.update(|cx| {
            let settings_store = settings::SettingsStore::test(cx);
            cx.set_global(settings_store);
            theme_settings::init(theme::LoadThemes::JustBase, cx);
            release_channel::init("0.0.0".parse().unwrap(), cx);
            <dyn fs::Fs>::set_global(fs, cx);
            ThreadMetadataStore::init_global(cx);
        });
        cx.run_until_parked();
    }

    /// Returns two release channels that are not the current one and not Dev.
    /// This ensures tests work regardless of which release channel branch
    /// they run on.
    fn foreign_channels(cx: &TestAppContext) -> (ReleaseChannel, ReleaseChannel) {
        let current = cx.update(|cx| ReleaseChannel::global(cx));
        let mut channels = ReleaseChannel::ALL
            .iter()
            .copied()
            .filter(|ch| *ch != current && *ch != ReleaseChannel::Dev);
        (channels.next().unwrap(), channels.next().unwrap())
    }

    #[gpui::test]
    async fn test_import_threads_from_other_channels(cx: &mut TestAppContext) {
        init_test(cx);

        let dir = tempfile::tempdir().unwrap();
        let database_dir = dir.path().to_path_buf();

        let (channel_a, channel_b) = foreign_channels(cx);

        // Set up databases for two foreign channels.
        let db_a = create_channel_db(dir.path(), channel_a);
        insert_thread(&db_a, "Thread A1", "2025-01-15T10:00:00Z", false);
        insert_thread(&db_a, "Thread A2", "2025-01-15T11:00:00Z", true);
        drop(db_a);

        let db_b = create_channel_db(dir.path(), channel_b);
        insert_thread(&db_b, "Thread B1", "2025-01-15T12:00:00Z", false);
        drop(db_b);

        // Create a workspace and run the import.
        let fs = fs::FakeFs::new(cx.executor());
        let project = project::Project::test(fs, [], cx).await;
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace_entity = multi_workspace
            .read_with(cx, |mw, _cx| mw.workspace().clone())
            .unwrap();
        let mut vcx = gpui::VisualTestContext::from_window(multi_workspace.into(), cx);

        workspace_entity.update_in(&mut vcx, |_workspace, _window, cx| {
            import_threads_from_other_channels_in(database_dir, cx);
        });
        cx.run_until_parked();

        // Verify all three threads were imported into the store.
        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);
            let titles: collections::HashSet<String> = store
                .entries()
                .map(|m| m.display_title().to_string())
                .collect();

            assert_eq!(titles.len(), 3);
            assert!(titles.contains("Thread A1"));
            assert!(titles.contains("Thread A2"));
            assert!(titles.contains("Thread B1"));

            // Verify archived state is preserved.
            let thread_a2 = store
                .entries()
                .find(|m| m.display_title().as_ref() == "Thread A2")
                .unwrap();
            assert!(thread_a2.archived);

            let thread_b1 = store
                .entries()
                .find(|m| m.display_title().as_ref() == "Thread B1")
                .unwrap();
            assert!(!thread_b1.archived);
        });
    }

    #[gpui::test]
    async fn test_import_skips_already_existing_threads(cx: &mut TestAppContext) {
        init_test(cx);

        let dir = tempfile::tempdir().unwrap();
        let database_dir = dir.path().to_path_buf();

        let (channel_a, _) = foreign_channels(cx);

        // Set up a database for a foreign channel.
        let db_a = create_channel_db(dir.path(), channel_a);
        insert_thread(&db_a, "Thread A", "2025-01-15T10:00:00Z", false);
        insert_thread(&db_a, "Thread B", "2025-01-15T11:00:00Z", false);
        drop(db_a);

        // Read the threads so we can pre-populate one into the store.
        let foreign_threads = read_threads_from_channel(dir.path(), channel_a).unwrap();
        let thread_a = foreign_threads
            .iter()
            .find(|t| t.display_title().as_ref() == "Thread A")
            .unwrap()
            .clone();

        // Pre-populate Thread A into the store.
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |store, cx| store.save(thread_a, cx));
        });
        cx.run_until_parked();

        // Run the import.
        let fs = fs::FakeFs::new(cx.executor());
        let project = project::Project::test(fs, [], cx).await;
        let multi_workspace =
            cx.add_window(|window, cx| MultiWorkspace::test_new(project, window, cx));
        let workspace_entity = multi_workspace
            .read_with(cx, |mw, _cx| mw.workspace().clone())
            .unwrap();
        let mut vcx = gpui::VisualTestContext::from_window(multi_workspace.into(), cx);

        workspace_entity.update_in(&mut vcx, |_workspace, _window, cx| {
            import_threads_from_other_channels_in(database_dir, cx);
        });
        cx.run_until_parked();

        // Verify only Thread B was added (Thread A already existed).
        cx.update(|cx| {
            let store = ThreadMetadataStore::global(cx);
            let store = store.read(cx);
            assert_eq!(store.entries().count(), 2);

            let titles: collections::HashSet<String> = store
                .entries()
                .map(|m| m.display_title().to_string())
                .collect();
            assert!(titles.contains("Thread A"));
            assert!(titles.contains("Thread B"));
        });
    }
}
