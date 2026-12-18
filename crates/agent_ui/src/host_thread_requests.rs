//! Agent threads requested from an ssh host. A program on the host (the agent
//! hub's `zed-dispatch`) cannot reach this machine, so it leaves a request in a
//! folder there, and Zed picks it up over the connection it has to the host.

use std::{rc::Rc, sync::Arc, time::Duration};

use anyhow::{Context as _, Result, bail};
use collections::HashMap;
use futures::{StreamExt as _, future::LocalBoxFuture};
use gpui::{App, AsyncApp, Global, Task};
use remote::RemoteConnectionOptions;
use serde::Serialize;
use util::ResultExt as _;

use crate::{
    archive_flag_store::{HostShell, RemoteHostShell, check_status, with_timeout},
    thread_dispatch::{AgentThreadRequest, CreateAgentThread},
};

/// Exit status of the take script when there is nothing to take.
const NOT_TAKEN: i32 = 3;
const RESTART_DELAY: Duration = Duration::from_secs(5);

/// The agents that run on the host. Zed's own agent would run on this machine,
/// with its model access, which a host must not get at.
const AGENTS_ON_HOST: [&str; 2] = ["claude-acp", "codex-acp"];

/// Requests written while no watcher ran are listed once `tail` is up, since a watcher is
/// replaced whenever a project on the host opens or reconnects. Listed twice does no harm.
///
/// `exec`, so that no shell stays behind: `tail` ends when its output closes.
const WATCH_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-requests"
umask 077
mkdir -p -- "$dir" || exit 1
find "$dir" -type f ! -name wake.log -mtime +0 -exec rm -f -- {} + 2>/dev/null
: >> "$dir/wake.log" || exit 1
(sleep 1; cd -- "$dir" && for file in *.request; do [ -e "$file" ] && echo "${file%.request}"; done) &
exec tail -n 0 -F "$dir/wake.log""#;

/// The rename decides who gets the request: one Zed, or the caller that withdraws
/// it. The age is taken from the host's clock alone. A request cut off at 1 MiB is no
/// longer valid JSON, so it is refused.
const TAKE_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-requests"
cd -- "$dir" || exit 1
written=$(stat -c %Y "$1.request" 2>/dev/null || stat -f %m "$1.request" 2>/dev/null) || exit 3
[ $(($(date +%s) - written)) -le 60 ] || exit 3
mv -- "$1.request" "$1.taken" 2>/dev/null || exit 3
head -c 1048576 "$1.taken""#;

/// Renamed into place, so the caller never reads a file being written. One cut off reads
/// as invalid JSON there, which the caller reports as an unknown outcome.
const ANSWER_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-requests"
umask 077
cd -- "$dir" || exit 1
cat > "$1.answer.tmp" && mv -f -- "$1.answer.tmp" "$1.answer""#;

/// Creates the thread and gives what `zed --agent-thread` would print.
pub type CreateThread =
    Rc<dyn Fn(CreateAgentThread, AsyncApp) -> LocalBoxFuture<'static, Result<String>>>;

type OpenShell = Rc<dyn Fn(&RemoteConnectionOptions, &App) -> Option<Arc<dyn HostShell>>>;

struct HostThreadRequests {
    create_thread: CreateThread,
    open_shell: OpenShell,
    /// One watcher per host. A watcher ends by itself once the host is not connected.
    watchers: HashMap<String, Task<()>>,
}

impl Global for HostThreadRequests {}

/// What the caller on the host gets to see, as from the CLI.
#[derive(Serialize)]
struct Answer {
    status: i32,
    stdout: String,
    stderr: String,
}

pub fn init(create_thread: CreateThread, cx: &mut App) {
    init_with_shell(
        create_thread,
        Rc::new(|connection, cx| {
            let connection = remote::active_connection(connection, cx)?;
            Some(Arc::new(RemoteHostShell(connection)))
        }),
        cx,
    );
}

fn init_with_shell(create_thread: CreateThread, open_shell: OpenShell, cx: &mut App) {
    cx.set_global(HostThreadRequests {
        create_thread,
        open_shell,
        watchers: HashMap::default(),
    });
}

/// Call when a project on `host` opened or its connection came back. Always replaces the
/// running watcher: its command can hang on a connection that is gone.
pub fn watch(host: &str, connection: RemoteConnectionOptions, cx: &mut App) {
    if !cx.has_global::<HostThreadRequests>() {
        return;
    }
    let watcher = cx.spawn({
        let host = host.to_string();
        async move |cx| watch_host(host, connection, cx).await
    });
    cx.global_mut::<HostThreadRequests>()
        .watchers
        .insert(host.to_string(), watcher);
}

#[cfg(any(test, feature = "test-support"))]
pub fn is_watched(host: &str, cx: &App) -> bool {
    cx.try_global::<HostThreadRequests>()
        .is_some_and(|requests| requests.watchers.contains_key(host))
}

/// Ends when the host is not connected; the next open project or reconnect starts it again.
async fn watch_host(host: String, connection: RemoteConnectionOptions, cx: &mut AsyncApp) {
    loop {
        // Not kept while the command runs: it would hold the connection open after the last
        // project on the host closed.
        let Some(shell) = open_shell(&connection, cx) else {
            return;
        };
        let lines = shell.lines(vec!["-c".to_string(), WATCH_SCRIPT.to_string()]);
        drop(shell);
        match lines {
            Ok(mut lines) => {
                while let Some(id) = lines.next().await {
                    let Some(id) = id.log_err() else {
                        break;
                    };
                    if !is_request_id(&id) {
                        continue;
                    }
                    // Detached: replacing the watcher must not cut off a thread being created.
                    cx.spawn({
                        let host = host.clone();
                        let connection = connection.clone();
                        async move |cx| {
                            handle_request(id, host, connection, cx).await.log_err();
                        }
                    })
                    .detach();
                }
                log::warn!("the watcher for thread requests on {host} ended");
            }
            Err(error) => log::error!("watching {host} for thread requests: {error:#}"),
        }
        cx.background_executor().timer(RESTART_DELAY).await;
    }
}

fn open_shell(
    connection: &RemoteConnectionOptions,
    cx: &mut AsyncApp,
) -> Option<Arc<dyn HostShell>> {
    cx.update(|cx| {
        let open_shell = cx.global::<HostThreadRequests>().open_shell.clone();
        open_shell(connection, cx)
    })
}

async fn handle_request(
    id: String,
    host: String,
    connection: RemoteConnectionOptions,
    cx: &mut AsyncApp,
) -> Result<()> {
    let not_connected = || format!("{host} is not connected");
    let shell = open_shell(&connection, cx).with_context(not_connected)?;
    let Some(request) = take_request(shell, &id, cx).await? else {
        return Ok(());
    };
    log::info!("thread request {id} from {host}");

    let created = match parse_request(&request, &host) {
        Ok(request) => {
            let create_thread =
                cx.update(|cx| cx.global::<HostThreadRequests>().create_thread.clone());
            create_thread(request, cx.clone()).await
        }
        Err(error) => Err(error),
    };
    let answer = match created {
        Ok(stdout) => Answer {
            status: 0,
            stdout,
            stderr: String::new(),
        },
        Err(error) => Answer {
            status: 1,
            stdout: String::new(),
            stderr: format!("{error:#}"),
        },
    };

    let answer = serde_json::to_vec(&answer)?;
    // Creating the thread can take minutes, so the connection may be another one now.
    let shell = open_shell(&connection, cx).with_context(not_connected)?;
    let args = script_args(ANSWER_SCRIPT, &id);
    let output = with_timeout(shell.run(args, Some(answer)), cx.background_executor()).await?;
    check_status(&output).with_context(|| format!("answering thread request {id} on {host}"))
}

/// `None` when another Zed has the request, or its caller withdrew it or is long gone.
async fn take_request(
    shell: Arc<dyn HostShell>,
    id: &str,
    cx: &AsyncApp,
) -> Result<Option<Vec<u8>>> {
    let args = script_args(TAKE_SCRIPT, id);
    let output = with_timeout(shell.run(args, None), cx.background_executor()).await?;
    if output.status.code() == Some(NOT_TAKEN) {
        return Ok(None);
    }
    check_status(&output).with_context(|| format!("taking thread request {id}"))?;
    Ok(Some(output.stdout))
}

/// The thread goes to the host the request was found on, whatever the request says.
fn parse_request(request: &[u8], host: &str) -> Result<CreateAgentThread> {
    let AgentThreadRequest::Create(mut request) =
        serde_json::from_slice(request).context("invalid agent thread request")?;
    if request.host.is_some() {
        bail!("a request from a host cannot name a `host`");
    }
    match request.agent.as_deref() {
        Some(agent) if AGENTS_ON_HOST.contains(&agent) => {}
        agent => bail!(
            "a request from a host needs an `agent` that runs there ({}), not `{}`",
            AGENTS_ON_HOST.join(", "),
            agent.unwrap_or_default()
        ),
    }
    request.host = Some(host.to_string());
    Ok(request)
}

/// It becomes part of file names on the host.
fn is_request_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// The id goes in as a positional parameter, never into the script text.
fn script_args(script: &str, id: &str) -> Vec<String> {
    vec![
        "-c".to_string(),
        script.to_string(),
        "sh".to_string(),
        id.to_string(),
    ]
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::archive_flag_store::{run_with_input, spawn_lines};
    use futures::{FutureExt as _, channel::mpsc, future::BoxFuture, stream::BoxStream};
    use gpui::TestAppContext;
    use parking_lot::Mutex;
    use remote::SshConnectionOptions;
    use std::{
        cell::RefCell,
        path::{Path, PathBuf},
    };

    /// Runs the scripts on this machine, in a folder of the test.
    struct LocalShell(PathBuf);

    impl LocalShell {
        fn command(&self, args: &[String]) -> util::command::Command {
            let mut command = util::command::new_command("sh");
            command.args(args).env("XDG_DATA_HOME", &self.0);
            command
        }
    }

    impl HostShell for LocalShell {
        fn run(
            &self,
            args: Vec<String>,
            input: Option<Vec<u8>>,
        ) -> BoxFuture<'static, Result<std::process::Output>> {
            run_with_input(self.command(&args), input).boxed()
        }

        fn lines(&self, args: Vec<String>) -> Result<BoxStream<'static, std::io::Result<String>>> {
            spawn_lines(self.command(&args))
        }
    }

    type Created = Rc<RefCell<Vec<CreateAgentThread>>>;

    fn recording_create(created: &Created) -> CreateThread {
        let created = created.clone();
        Rc::new(move |request, _| {
            let created = created.clone();
            async move {
                if request.prompt == "fail" {
                    bail!("no thread was created");
                }
                created.borrow_mut().push(request);
                Ok(r#"{"sent":true}"#.to_string())
            }
            .boxed_local()
        })
    }

    fn agent_vm() -> RemoteConnectionOptions {
        RemoteConnectionOptions::Ssh(SshConnectionOptions {
            host: "agent-vm".into(),
            ..Default::default()
        })
    }

    fn init_local(data_home: &Path, cx: &mut TestAppContext) -> Created {
        cx.executor().allow_parking();
        let created = Created::default();
        let shell = Arc::new(LocalShell(data_home.to_path_buf()));
        cx.update(|cx| {
            init_with_shell(
                recording_create(&created),
                Rc::new(move |_, _| Some(shell.clone())),
                cx,
            )
        });
        created
    }

    fn write_request(data_home: &Path, id: &str, request: &str) -> PathBuf {
        let folder = data_home.join("zed-thread-requests");
        std::fs::create_dir_all(&folder).expect("request folder");
        std::fs::write(folder.join(format!("{id}.request")), request).expect("request");
        folder
    }

    fn request(prompt: &str) -> String {
        format!(r#"{{"action":"create","project":"/p","agent":"claude-acp","prompt":"{prompt}"}}"#)
    }

    async fn handle(id: &str, cx: &mut TestAppContext) {
        handle_request(
            id.to_string(),
            "agent-vm".to_string(),
            agent_vm(),
            &mut cx.to_async(),
        )
        .await
        .expect("the request should be handled");
    }

    fn answer(folder: &Path, id: &str) -> serde_json::Value {
        let answer = std::fs::read(folder.join(format!("{id}.answer"))).expect("an answer");
        serde_json::from_slice(&answer).expect("the answer should be JSON")
    }

    #[gpui::test]
    async fn test_request_is_taken_created_on_its_host_and_answered(cx: &mut TestAppContext) {
        let data_home = tempfile::tempdir().expect("temp dir");
        let created = init_local(data_home.path(), cx);
        let folder = write_request(data_home.path(), "one", &request("Hi"));

        handle("one", cx).await;
        // The line of a request can arrive twice.
        handle("one", cx).await;

        let created = created.borrow();
        assert_eq!(created.len(), 1, "one request should make one thread");
        assert_eq!(created[0].host.as_deref(), Some("agent-vm"));
        assert_eq!(created[0].prompt, "Hi");
        let answer = answer(&folder, "one");
        assert_eq!(answer["status"], 0);
        assert_eq!(answer["stdout"], r#"{"sent":true}"#);
        assert!(folder.join("one.taken").exists());
        assert!(!folder.join("one.request").exists());
    }

    #[gpui::test]
    async fn test_failed_request_is_answered_with_the_reason(cx: &mut TestAppContext) {
        let data_home = tempfile::tempdir().expect("temp dir");
        init_local(data_home.path(), cx);
        let folder = write_request(data_home.path(), "one", &request("fail"));

        handle("one", cx).await;

        let answer = answer(&folder, "one");
        assert_eq!(answer["status"], 1);
        assert_eq!(answer["stderr"], "no thread was created");
    }

    #[gpui::test]
    async fn test_request_beyond_the_host_is_refused(cx: &mut TestAppContext) {
        let data_home = tempfile::tempdir().expect("temp dir");
        let created = init_local(data_home.path(), cx);
        let too_large = request(&"x".repeat(1024 * 1024));
        let cases = [
            (
                "host",
                r#"{"action":"create","host":"other","project":"/p","agent":"claude-acp","prompt":"Hi"}"#,
                "cannot name a `host`",
            ),
            (
                "native",
                r#"{"action":"create","project":"/p","agent":"Zed Agent","prompt":"Hi"}"#,
                "not `Zed Agent`",
            ),
            (
                "no-agent",
                r#"{"action":"create","project":"/p","prompt":"Hi"}"#,
                "needs an `agent`",
            ),
            (
                "unknown-field",
                r#"{"action":"create","project":"/p","agent":"claude-acp","prompt":"Hi","run":"ls"}"#,
                "invalid agent thread request",
            ),
            ("not-json", "rm -rf", "invalid agent thread request"),
            (
                "too-large",
                too_large.as_str(),
                "invalid agent thread request",
            ),
        ];
        for (id, request, reason) in cases {
            let folder = write_request(data_home.path(), id, request);
            handle(id, cx).await;
            let answer = answer(&folder, id);
            assert_eq!(answer["status"], 1, "{id}");
            let stderr = answer["stderr"].as_str().expect("a reason");
            assert!(stderr.contains(reason), "{id}: {stderr}");
        }
        assert!(created.borrow().is_empty());
    }

    #[gpui::test]
    async fn test_withdrawn_or_old_request_makes_no_thread(cx: &mut TestAppContext) {
        let data_home = tempfile::tempdir().expect("temp dir");
        let created = init_local(data_home.path(), cx);
        let folder = write_request(data_home.path(), "withdrawn", &request("Hi"));
        std::fs::rename(
            folder.join("withdrawn.request"),
            folder.join("withdrawn.withdrawn"),
        )
        .expect("withdraw");
        write_request(data_home.path(), "old", &request("Hi"));
        std::fs::File::options()
            .write(true)
            .open(folder.join("old.request"))
            .and_then(|file| {
                file.set_modified(std::time::SystemTime::now() - Duration::from_secs(90))
            })
            .expect("set the age");

        for id in ["withdrawn", "old"] {
            handle(id, cx).await;
            assert!(!folder.join(format!("{id}.answer")).exists(), "{id}");
            assert!(!folder.join(format!("{id}.taken")).exists(), "{id}");
        }
        assert!(created.borrow().is_empty());
    }

    #[test]
    fn test_request_id() {
        assert!(is_request_id("20261216-181349-15096"));
        for id in ["", "../x", "a b", "a;b", "a.b", &"a".repeat(65)] {
            assert!(!is_request_id(id), "{id}");
        }
    }

    #[gpui::test]
    async fn test_watch_script_reports_requests_already_waiting(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let data_home = tempfile::tempdir().expect("temp dir");
        let folder = write_request(data_home.path(), "waiting", &request("Hi"));
        std::fs::write(folder.join("wake.log"), "waiting\n").expect("wake log");

        let mut lines = LocalShell(data_home.path().to_path_buf())
            .lines(vec!["-c".to_string(), WATCH_SCRIPT.to_string()])
            .expect("the watch script should start");
        let line = lines.next().await.expect("a line").expect("readable");
        assert_eq!(line, "waiting");
    }

    #[gpui::test]
    async fn test_watch_script_reports_ids_appended_later(cx: &mut TestAppContext) {
        cx.executor().allow_parking();
        let data_home = tempfile::tempdir().expect("temp dir");
        let folder = write_request(data_home.path(), "stale", "");
        std::fs::write(folder.join("wake.log"), "before\n").expect("wake log");
        std::fs::File::options()
            .write(true)
            .open(folder.join("stale.request"))
            .and_then(|file| {
                file.set_modified(std::time::SystemTime::now() - Duration::from_secs(3 * 86400))
            })
            .expect("set the age");

        let mut lines = LocalShell(data_home.path().to_path_buf())
            .lines(vec!["-c".to_string(), WATCH_SCRIPT.to_string()])
            .expect("the watch script should start");
        // `tail` says nothing when it is ready, so lines are added until it reports one.
        let append = std::thread::spawn({
            let wake_log = folder.join("wake.log");
            move || {
                use std::io::Write as _;
                for _ in 0..50 {
                    std::fs::File::options()
                        .append(true)
                        .open(&wake_log)
                        .and_then(|mut file| file.write_all(b"after\n"))
                        .expect("append");
                    std::thread::sleep(Duration::from_millis(100));
                }
            }
        });
        let line = lines.next().await.expect("a line").expect("readable");
        assert_eq!(line, "after");
        assert!(
            !folder.join("stale.request").exists(),
            "old files should go"
        );
        drop(lines);
        append.join().expect("the writer should end");
    }

    /// Hands out one stream of lines per start.
    #[derive(Default)]
    struct FakeHost {
        connected: Mutex<bool>,
        watchers: Mutex<Vec<mpsc::UnboundedSender<std::io::Result<String>>>>,
        taken: Mutex<Vec<String>>,
    }

    struct FakeShell(Arc<FakeHost>);

    impl HostShell for FakeShell {
        fn run(
            &self,
            args: Vec<String>,
            _input: Option<Vec<u8>>,
        ) -> BoxFuture<'static, Result<std::process::Output>> {
            use std::os::unix::process::ExitStatusExt as _;
            self.0.taken.lock().push(args[3].clone());
            async move {
                Ok(std::process::Output {
                    status: std::process::ExitStatus::from_raw(NOT_TAKEN << 8),
                    stdout: Vec::new(),
                    stderr: Vec::new(),
                })
            }
            .boxed()
        }

        fn lines(&self, _: Vec<String>) -> Result<BoxStream<'static, std::io::Result<String>>> {
            let (sender, receiver) = mpsc::unbounded();
            self.0.watchers.lock().push(sender);
            Ok(receiver.boxed())
        }
    }

    impl FakeHost {
        fn running(&self) -> usize {
            let watchers = self.watchers.lock();
            watchers
                .iter()
                .filter(|watcher| !watcher.is_closed())
                .count()
        }
    }

    #[gpui::test]
    async fn test_one_watcher_per_host_that_restarts_until_the_host_is_gone(
        cx: &mut TestAppContext,
    ) {
        let host = Arc::new(FakeHost::default());
        *host.connected.lock() = true;
        cx.update(|cx| {
            init_with_shell(
                recording_create(&Created::default()),
                Rc::new({
                    let host = host.clone();
                    move |_, _| {
                        host.connected
                            .lock()
                            .then(|| Arc::new(FakeShell(host.clone())) as Arc<dyn HostShell>)
                    }
                }),
                cx,
            )
        });
        cx.update(|cx| watch("agent-vm", agent_vm(), cx));
        cx.run_until_parked();
        cx.update(|cx| watch("agent-vm", agent_vm(), cx));
        cx.run_until_parked();
        assert_eq!(host.running(), 1, "a second project replaces the watcher");

        let watcher = host.watchers.lock()[1].clone();
        watcher
            .unbounded_send(Ok("one".to_string()))
            .expect("the watcher should listen");
        watcher
            .unbounded_send(Ok("../two".to_string()))
            .expect("the watcher should listen");
        cx.run_until_parked();
        assert_eq!(*host.taken.lock(), ["one"], "a bad id should be ignored");

        watcher.close_channel();
        cx.executor().advance_clock(RESTART_DELAY);
        cx.run_until_parked();
        assert_eq!(host.running(), 1, "a watcher that ends starts again");

        *host.connected.lock() = false;
        host.watchers.lock()[2].close_channel();
        cx.executor().advance_clock(RESTART_DELAY * 3);
        cx.run_until_parked();
        assert_eq!(
            host.watchers.lock().len(),
            3,
            "nothing starts once the host is gone"
        );
    }
}
