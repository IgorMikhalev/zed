use gpui::{
    ClickEvent, DismissEvent, Entity, EventEmitter, FocusHandle, Focusable, MouseButton, Render,
    WeakEntity,
};
use project::project_settings::ProjectSettings;
use remote::RemoteConnectionOptions;
use settings::Settings;
use ui::{ElevationIndex, Modal, ModalFooter, ModalHeader, Section, prelude::*};
use workspace::{
    ModalView, MultiWorkspace, OpenOptions, ProjectGroupKey, Workspace,
    notifications::DetachAndPromptErr,
};

use crate::open_remote_project;

enum Host {
    CollabGuestProject,
    RemoteServerProject(RemoteConnectionOptions, bool),
}

pub struct DisconnectedOverlay {
    workspace: WeakEntity<Workspace>,
    host: Host,
    focus_handle: FocusHandle,
    finished: bool,
}

impl EventEmitter<DismissEvent> for DisconnectedOverlay {}
impl Focusable for DisconnectedOverlay {
    fn focus_handle(&self, _cx: &gpui::App) -> gpui::FocusHandle {
        self.focus_handle.clone()
    }
}
impl ModalView for DisconnectedOverlay {
    fn on_before_dismiss(
        &mut self,
        _window: &mut Window,
        _: &mut Context<Self>,
    ) -> workspace::DismissDecision {
        workspace::DismissDecision::Dismiss(self.finished)
    }
    fn fade_out_background(&self) -> bool {
        true
    }
}

impl DisconnectedOverlay {
    pub fn register(
        workspace: &mut Workspace,
        window: Option<&mut Window>,
        cx: &mut Context<Workspace>,
    ) {
        let Some(window) = window else {
            return;
        };
        cx.subscribe_in(
            workspace.project(),
            window,
            |workspace, project, event, window, cx| {
                if !matches!(
                    event,
                    project::Event::DisconnectedFromHost
                        | project::Event::DisconnectedFromRemote { .. }
                ) {
                    return;
                }
                let handle = cx.entity().downgrade();

                let remote_connection_options =
                    project.read(cx).remote_connection_options(cx).cloned();
                let host = if let Some(remote_connection_options) = remote_connection_options {
                    Host::RemoteServerProject(
                        remote_connection_options,
                        matches!(
                            event,
                            project::Event::DisconnectedFromRemote {
                                server_not_running: true
                            }
                        ),
                    )
                } else {
                    Host::CollabGuestProject
                };

                workspace.toggle_modal(window, cx, |_, cx| DisconnectedOverlay {
                    finished: false,
                    workspace: handle,
                    host,
                    focus_handle: cx.focus_handle(),
                });
            },
        )
        .detach();
    }

    fn handle_reconnect(&mut self, _: &ClickEvent, window: &mut Window, cx: &mut Context<Self>) {
        self.finished = true;
        cx.emit(DismissEvent);

        if let Host::RemoteServerProject(remote_connection_options, _) = &self.host {
            self.reconnect_to_remote_project(remote_connection_options.clone(), window, cx);
        }
    }

    fn reconnect_to_remote_project(
        &self,
        connection_options: RemoteConnectionOptions,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(workspace) = self.workspace.upgrade() else {
            return;
        };

        let Some(window_handle) = window.window_handle().downcast::<MultiWorkspace>() else {
            return;
        };

        let app_state = workspace.read(cx).app_state().clone();
        let paths = workspace
            .read(cx)
            .root_paths(cx)
            .iter()
            .map(|path| path.to_path_buf())
            .collect();

        cx.spawn_in(window, async move |_, cx| {
            open_remote_project(
                connection_options,
                paths,
                app_state,
                OpenOptions {
                    requesting_window: Some(window_handle),
                    ..Default::default()
                },
                cx,
            )
            .await?;
            Ok(())
        })
        .detach_and_prompt_err("Failed to reconnect", window, cx, |_, _, _| None);
    }

    fn find_project_to_close(&self, cx: &App) -> Option<(Entity<MultiWorkspace>, ProjectGroupKey)> {
        let workspace = self.workspace.upgrade()?;
        let multi_workspace = workspace.read(cx).multi_workspace()?.upgrade()?;
        let project_group_key = workspace.read(cx).project_group_key(cx);
        let multi_workspace_state = multi_workspace.read(cx);
        // A restored session lists every project in the sidebar but opens only the active one,
        // so projects without an open workspace count too.
        let has_other_projects = multi_workspace_state
            .workspaces()
            .any(|other| other != &workspace)
            || multi_workspace_state
                .project_group_keys()
                .iter()
                .any(|key| key != &project_group_key);
        has_other_projects.then_some((multi_workspace, project_group_key))
    }

    fn closes_window(&self, cx: &App) -> bool {
        self.find_project_to_close(cx).is_none()
    }

    fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((multi_workspace, project_group_key)) = self.find_project_to_close(cx) else {
            window.remove_window();
            return;
        };
        multi_workspace
            .update(cx, |multi_workspace, cx| {
                multi_workspace.remove_project_group(&project_group_key, window, cx)
            })
            .detach_and_prompt_err("Failed to close project", window, cx, |_, _, _| None);
    }

    fn cancel(&mut self, _: &menu::Cancel, _: &mut Window, cx: &mut Context<Self>) {
        self.finished = true;
        cx.emit(DismissEvent)
    }
}

impl Render for DisconnectedOverlay {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let can_reconnect = matches!(self.host, Host::RemoteServerProject(..));
        let close_label = if self.closes_window(cx) {
            "Close Window"
        } else {
            "Close Project"
        };

        let message = match &self.host {
            Host::CollabGuestProject => {
                "Your connection to the remote project has been lost.".to_string()
            }
            Host::RemoteServerProject(options, server_not_running) => {
                let autosave = if ProjectSettings::get_global(cx)
                    .session
                    .restore_unsaved_buffers
                {
                    "\nUnsaved changes are stored locally."
                } else {
                    ""
                };
                let reason = if *server_not_running {
                    "process exiting unexpectedly"
                } else {
                    "not responding"
                };
                format!(
                    "Your connection to {} has been lost due to the server {reason}.{autosave}",
                    options.display_name(),
                )
            }
        };

        div()
            .track_focus(&self.focus_handle(cx))
            // Buttons keep focus where it was, and the header's dismiss button sends Cancel to the
            // focused element, which is outside the overlay when a thread took focus after it opened.
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| window.focus(&this.focus_handle, cx)),
            )
            .elevation_3(cx)
            .on_action(cx.listener(Self::cancel))
            .occlude()
            .w(rems(24.))
            .max_h(rems(40.))
            .child(
                Modal::new("disconnected", None)
                    .header(
                        ModalHeader::new()
                            .show_dismiss_button(true)
                            .child(Headline::new("Disconnected").size(HeadlineSize::Small)),
                    )
                    .section(Section::new().child(Label::new(message)))
                    .footer(
                        ModalFooter::new().end_slot(
                            h_flex()
                                .gap_2()
                                .child(
                                    Button::new("close", close_label)
                                        .style(ButtonStyle::Filled)
                                        .layer(ElevationIndex::ModalSurface)
                                        .on_click(cx.listener(|this, _, window, cx| {
                                            this.close(window, cx);
                                        })),
                                )
                                .when(can_reconnect, |el| {
                                    el.child(
                                        Button::new("reconnect", "Reconnect")
                                            .style(ButtonStyle::Filled)
                                            .layer(ElevationIndex::ModalSurface)
                                            .start_icon(Icon::new(IconName::ArrowCircle))
                                            .on_click(cx.listener(Self::handle_reconnect)),
                                    )
                                }),
                        ),
                    ),
            )
    }
}

#[cfg(test)]
mod tests {
    use fs::FakeFs;
    use gpui::{Modifiers, TestAppContext, VisualTestContext};
    use project::Project;
    use serde_json::json;
    use std::path::PathBuf;
    use workspace::{AppState, PathList, ProjectGroupKey, SerializedProjectGroupState};

    use super::*;

    fn init_test(cx: &mut TestAppContext) {
        cx.update(|cx| {
            AppState::test(cx);
        });
    }

    fn open_overlay(
        workspace: &Entity<Workspace>,
        cx: &mut VisualTestContext,
    ) -> Entity<DisconnectedOverlay> {
        workspace.update_in(cx, |workspace, window, cx| {
            let handle = cx.entity().downgrade();
            workspace.toggle_modal(window, cx, |_, cx| DisconnectedOverlay {
                finished: false,
                workspace: handle,
                host: Host::CollabGuestProject,
                focus_handle: cx.focus_handle(),
            });
            workspace
                .active_modal::<DisconnectedOverlay>(cx)
                .expect("the disconnected overlay should be open")
        })
    }

    #[gpui::test]
    async fn test_close_leaves_other_projects_in_window(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/local", json!({ "file.txt": "" })).await;
        fs.insert_tree("/remote", json!({ "file.txt": "" })).await;
        let local_project = Project::test(fs.clone(), ["/local".as_ref()], cx).await;
        let remote_project = Project::test(fs, ["/remote".as_ref()], cx).await;

        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(local_project, window, cx));
        let local_workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        let remote_workspace = multi_workspace.update_in(cx, |multi_workspace, window, cx| {
            multi_workspace.test_add_workspace(remote_project, window, cx)
        });
        multi_workspace.update(cx, |multi_workspace, cx| multi_workspace.open_sidebar(cx));
        cx.run_until_parked();

        let overlay = open_overlay(&remote_workspace, cx);
        assert!(!overlay.read_with(cx, |overlay, cx| overlay.closes_window(cx)));

        overlay.update_in(cx, |overlay, window, cx| overlay.close(window, cx));
        cx.run_until_parked();

        let local_key =
            local_workspace.read_with(cx, |workspace, cx| workspace.project_group_key(cx));
        multi_workspace.read_with(cx, |multi_workspace, _| {
            let workspaces = multi_workspace.workspaces().cloned().collect::<Vec<_>>();
            assert_eq!(workspaces, vec![local_workspace.clone()]);
            assert_eq!(multi_workspace.workspace(), &local_workspace);
            assert_eq!(
                multi_workspace.project_group_keys(),
                vec![local_key.clone()]
            );
        });
        assert_eq!(cx.windows().len(), 1, "the window should stay open");
    }

    #[gpui::test]
    async fn test_close_leaves_projects_listed_without_open_workspace(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/local", json!({ "file.txt": "" })).await;
        fs.insert_tree("/remote", json!({ "file.txt": "" })).await;
        let remote_project = Project::test(fs, ["/remote".as_ref()], cx).await;
        let remote_key = remote_project.read_with(cx, |project, cx| project.project_group_key(cx));
        let local_key = ProjectGroupKey::new(None, PathList::new(&[PathBuf::from("/local")]));

        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(remote_project, window, cx));
        let remote_workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        // A restored session lists every project in the sidebar but opens only the active one.
        multi_workspace.update(cx, |multi_workspace, cx| {
            multi_workspace.restore_project_groups(
                vec![
                    SerializedProjectGroupState {
                        key: remote_key.clone(),
                        expanded: true,
                    },
                    SerializedProjectGroupState {
                        key: local_key.clone(),
                        expanded: true,
                    },
                ],
                cx,
            );
        });
        cx.run_until_parked();

        let overlay = open_overlay(&remote_workspace, cx);
        assert!(!overlay.read_with(cx, |overlay, cx| overlay.closes_window(cx)));

        overlay.update_in(cx, |overlay, window, cx| overlay.close(window, cx));
        cx.run_until_parked();

        assert_eq!(cx.windows().len(), 1, "the window should stay open");
        multi_workspace.read_with(cx, |multi_workspace, _| {
            assert_eq!(
                multi_workspace.project_group_keys(),
                vec![local_key.clone()]
            );
        });
    }

    #[gpui::test]
    async fn test_dismiss_button_closes_overlay_when_focus_is_elsewhere(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/remote", json!({ "file.txt": "" })).await;
        let remote_project = Project::test(fs, ["/remote".as_ref()], cx).await;

        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(remote_project, window, cx));
        let remote_workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        cx.run_until_parked();

        open_overlay(&remote_workspace, cx);
        cx.run_until_parked();
        let other_focus = remote_workspace.update_in(cx, |workspace, window, cx| {
            let other_focus = workspace.active_pane().focus_handle(cx);
            window.focus(&other_focus, cx);
            other_focus
        });
        cx.run_until_parked();
        assert!(cx.update(|window, _| other_focus.is_focused(window)));

        let dismiss_bounds = cx
            .debug_bounds("ICON-Close")
            .expect("the dismiss button should be rendered");
        cx.simulate_click(dismiss_bounds.center(), Modifiers::default());
        cx.run_until_parked();

        remote_workspace.read_with(cx, |workspace, cx| {
            assert!(workspace.active_modal::<DisconnectedOverlay>(cx).is_none());
        });
        assert_eq!(cx.windows().len(), 1, "the window should stay open");
    }

    #[gpui::test]
    async fn test_close_removes_window_with_one_project(cx: &mut TestAppContext) {
        init_test(cx);
        let fs = FakeFs::new(cx.executor());
        fs.insert_tree("/remote", json!({ "file.txt": "" })).await;
        let remote_project = Project::test(fs, ["/remote".as_ref()], cx).await;

        let (multi_workspace, cx) =
            cx.add_window_view(|window, cx| MultiWorkspace::test_new(remote_project, window, cx));
        let remote_workspace =
            multi_workspace.read_with(cx, |multi_workspace, _| multi_workspace.workspace().clone());
        cx.run_until_parked();

        let overlay = open_overlay(&remote_workspace, cx);
        assert!(overlay.read_with(cx, |overlay, cx| overlay.closes_window(cx)));

        overlay.update_in(cx, |overlay, window, cx| overlay.close(window, cx));
        cx.run_until_parked();

        assert!(cx.windows().is_empty(), "the window should be closed");
    }
}
