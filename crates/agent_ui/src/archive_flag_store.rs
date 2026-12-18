use agent_client_protocol::v2::schema as acp;
use anyhow::{Context as _, Result, anyhow};
use collections::HashMap;
use db::kvp::KeyValueStore;
use futures::{
    AsyncBufReadExt as _, AsyncWriteExt as _, FutureExt as _, StreamExt as _,
    future::{BoxFuture, Either, Shared},
    io::BufReader,
    stream::BoxStream,
};
use gpui::{App, AppContext as _, BackgroundExecutor, Context, Entity, Global, Task};
use project::AgentId;
use remote::{Interactive, RemoteConnection, RemoteConnectionOptions};
use serde::{Deserialize, Serialize};
use std::{
    rc::Rc,
    sync::Arc,
    time::{Duration, SystemTime},
};
use util::ResultExt as _;

use crate::thread_metadata_store::{ThreadId, ThreadMetadata, ThreadMetadataStore};

const FLAG_LINE_VERSION: u64 = 1;
const HOST_COMMAND_TIMEOUT: Duration = Duration::from_secs(10);
const PENDING_WRITES_KEY: &str = "archive-flag-pending-writes";
/// A line further ahead than this came from a wrong clock, and would outrank every real change.
const MAX_CLOCK_AHEAD: Duration = Duration::from_secs(24 * 60 * 60);
/// The file is read whole at every refresh; below this, rewriting it is not worth a command.
const COMPACT_ABOVE_LINES: usize = 1000;

/// The file lives outside the remote server's own directory, so no Zed version owns it.
/// A folder that cannot be searched hides the file, so it is an error rather than "no flags".
const READ_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-flags"
if [ -e "$dir/archive.jsonl" ]; then cat -- "$dir/archive.jsonl"
elif [ -e "$dir" ] && ! [ -x "$dir" ]; then echo "cannot search $dir" >&2; exit 1
fi"#;

/// One `printf` per change, so concurrent appends from two machines do not interleave. The lock
/// keeps a compaction from dropping a line appended while it runs.
const WRITE_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-flags"
mkdir -p -- "$dir" || exit 1
if command -v flock >/dev/null 2>&1; then exec 9>>"$dir/archive.lock" && flock -w 5 9 || exit 1; fi
printf '{"v":1,"agent":"%s","session":"%s","archived":%s,"at":%s}\n' "$1" "$2" "$3" "$4" >> "$dir/archive.jsonl""#;

/// Replaces the file with stdin only if all `$2` bytes arrived and the file still has the size
/// `$1` that was read, so neither a cut connection nor a line another machine appended since is
/// lost. Stdin is taken before the lock, so a stalled upload never blocks appends. Without
/// `flock` the host is never compacted.
const COMPACT_SCRIPT: &str = r#"dir="${XDG_DATA_HOME:-$HOME/.local/share}/zed-thread-flags"
file="$dir/archive.jsonl"
if ! command -v flock >/dev/null 2>&1; then cat >/dev/null; exit 0; fi
tmp="$file.tmp.$$"
trap 'rm -f -- "$tmp"' EXIT
cat > "$tmp" && [ $(wc -c < "$tmp") -eq "$2" ] || { echo "the rewrite arrived incomplete" >&2; exit 1; }
exec 9>>"$dir/archive.lock" && flock -w 5 9 || exit 1
[ $(wc -c < "$file") -eq "$1" ] || exit 0
mv -f -- "$tmp" "$file""#;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct FlagKey {
    pub(crate) agent_id: AgentId,
    pub(crate) session_id: acp::SessionId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ArchiveFlag {
    pub(crate) archived: bool,
    /// When the machine that made the change made it, in nanoseconds since the epoch, so that a
    /// change written late does not undo a newer one. Assumes the machines' clocks agree.
    pub(crate) changed_at: u64,
}

pub(crate) type ArchiveFlags = HashMap<FlagKey, ArchiveFlag>;

/// The archive flag of each agent session on one host, shared by every machine that opens it.
pub(crate) trait ArchiveFlagStore {
    fn load(&self, cx: &App) -> Task<Result<ArchiveFlags>>;
    fn set(&self, key: &FlagKey, flag: ArchiveFlag, cx: &App) -> Task<Result<()>>;
}

/// Runs `sh` with the given arguments on a host, with `input` as its stdin.
pub(crate) trait HostShell: Send + Sync {
    fn run(
        &self,
        args: Vec<String>,
        input: Option<Vec<u8>>,
    ) -> BoxFuture<'static, Result<std::process::Output>>;

    /// Runs `sh` with the given arguments on a host until it ends or the stream is dropped, and
    /// gives its output line by line.
    fn lines(&self, args: Vec<String>) -> Result<BoxStream<'static, std::io::Result<String>>>;
}

pub(crate) fn spawn_lines(
    mut command: util::command::Command,
) -> Result<BoxStream<'static, std::io::Result<String>>> {
    let mut child = command
        .stdin(util::command::Stdio::null())
        .stdout(util::command::Stdio::piped())
        .stderr(util::command::Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let stdout = child.stdout.take().context("the command has no output")?;
    let lines = BufReader::new(stdout).lines();
    // The stream owns the process, so dropping the stream ends it.
    Ok(
        futures::stream::unfold((child, lines), |(child, mut lines)| async move {
            let line = lines.next().await?;
            Some((line, (child, lines)))
        })
        .boxed(),
    )
}

pub(crate) async fn run_with_input(
    mut command: util::command::Command,
    input: Option<Vec<u8>>,
) -> Result<std::process::Output> {
    let Some(input) = input else {
        return Ok(command.output().await?);
    };
    command
        .stdin(util::command::Stdio::piped())
        .stdout(util::command::Stdio::piped())
        .stderr(util::command::Stdio::piped());
    let mut child = command.spawn()?;
    let written = match child.stdin.take() {
        Some(mut stdin) => stdin.write_all(&input).await,
        None => Ok(()),
    };
    let output = child.output().await?;
    // A script that stopped early closed its stdin; its own error says more than a broken pipe.
    if output.status.success() {
        written?;
    }
    Ok(output)
}

pub(crate) struct RemoteHostShell(pub(crate) Arc<dyn RemoteConnection>);

impl RemoteHostShell {
    fn command(&self, args: &[String]) -> Result<remote::CommandTemplate> {
        self.0.build_command(
            Some("sh".to_string()),
            args,
            &Default::default(),
            None,
            None,
            Interactive::No,
        )
    }
}

impl HostShell for RemoteHostShell {
    fn run(
        &self,
        args: Vec<String>,
        input: Option<Vec<u8>>,
    ) -> BoxFuture<'static, Result<std::process::Output>> {
        let command = self.command(&args);
        async move {
            let command = command?;
            let mut process = util::command::new_command(&command.program);
            process
                .args(&command.args)
                .envs(&command.env)
                .kill_on_drop(true);
            run_with_input(process, input).await
        }
        .boxed()
    }

    fn lines(&self, args: Vec<String>) -> Result<BoxStream<'static, std::io::Result<String>>> {
        let command = self.command(&args)?;
        let mut process = util::command::new_command(&command.program);
        // With all sessions of the shared connection in use, ssh opens one of its own, which
        // would not notice that the host is gone.
        process
            .args(["-o", "ServerAliveInterval=15"])
            .args(&command.args)
            .envs(&command.env);
        spawn_lines(process)
    }
}

pub(crate) struct HostFileArchiveFlagStore {
    shell: Arc<dyn HostShell>,
}

impl HostFileArchiveFlagStore {
    pub(crate) fn new(shell: Arc<dyn HostShell>) -> Self {
        Self { shell }
    }

    fn read(&self) -> BoxFuture<'static, Result<FlagFile>> {
        let output = self.shell.run(read_args(), None);
        async move {
            let output = output.await?;
            check_status(&output).context("could not read the archive flags on the host")?;
            Ok(parse_flag_file(&output.stdout))
        }
        .boxed()
    }

    fn append(&self, key: &FlagKey, flag: ArchiveFlag) -> BoxFuture<'static, Result<()>> {
        let output = write_args(key, flag).map(|args| self.shell.run(args, None));
        async move {
            let output = output?.await?;
            check_status(&output).context("appending to the archive flag file")
        }
        .boxed()
    }
}

impl ArchiveFlagStore for HostFileArchiveFlagStore {
    fn load(&self, cx: &App) -> Task<Result<ArchiveFlags>> {
        let read = self.read();
        let shell = self.shell.clone();
        let executor = cx.background_executor().clone();
        cx.background_executor().spawn(async move {
            let file = with_timeout(read, &executor).await?;
            if let Some(compaction) = compaction(shell.as_ref(), &file) {
                // The flags were read either way; a later refresh tries again.
                with_timeout(compaction, &executor).await.log_err();
            }
            Ok(file.flags)
        })
    }

    fn set(&self, key: &FlagKey, flag: ArchiveFlag, cx: &App) -> Task<Result<()>> {
        let append = self.append(key, flag);
        let executor = cx.background_executor().clone();
        cx.background_executor()
            .spawn(async move { with_timeout(append, &executor).await })
    }
}

/// `None` while the file has too few lines another one replaces to be worth rewriting.
fn compaction(shell: &dyn HostShell, file: &FlagFile) -> Option<BoxFuture<'static, Result<()>>> {
    let contents = file.compacted.clone()?.into_bytes();
    let output = shell.run(compact_args(file.size, contents.len()), Some(contents));
    Some(
        async move {
            let output = output.await?;
            check_status(&output).context("compacting the archive flag file")
        }
        .boxed(),
    )
}

pub(crate) async fn with_timeout<T>(
    command: BoxFuture<'static, Result<T>>,
    executor: &BackgroundExecutor,
) -> Result<T> {
    match futures::future::select(command, executor.timer(HOST_COMMAND_TIMEOUT)).await {
        Either::Left((result, _)) => result,
        Either::Right(_) => Err(anyhow!(
            "the host did not answer within {} s",
            HOST_COMMAND_TIMEOUT.as_secs()
        )),
    }
}

pub(crate) fn check_status(output: &std::process::Output) -> Result<()> {
    if output.status.success() {
        Ok(())
    } else {
        Err(anyhow!(
            "{}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

fn read_args() -> Vec<String> {
    vec!["-c".to_string(), READ_SCRIPT.to_string()]
}

fn compact_args(size_read: usize, size_sent: usize) -> Vec<String> {
    vec![
        "-c".to_string(),
        COMPACT_SCRIPT.to_string(),
        "sh".to_string(),
        size_read.to_string(),
        size_sent.to_string(),
    ]
}

/// Ids go in as positional parameters, never into the script text.
fn write_args(key: &FlagKey, flag: ArchiveFlag) -> Result<Vec<String>> {
    check_id(&key.agent_id.0)?;
    check_id(&key.session_id.0)?;
    Ok(vec![
        "-c".to_string(),
        WRITE_SCRIPT.to_string(),
        "sh".to_string(),
        key.agent_id.0.to_string(),
        key.session_id.0.to_string(),
        flag.archived.to_string(),
        flag.changed_at.to_string(),
    ])
}

type OpenFlagStore = dyn Fn(&RemoteConnectionOptions, &App) -> Option<Rc<dyn ArchiveFlagStore>>;

struct ArchiveFlagStores(Box<OpenFlagStore>);

impl Global for ArchiveFlagStores {}

pub(crate) fn init(cx: &mut App) {
    cx.set_global(ArchiveFlagStores(Box::new(|remote_connection, cx| {
        let connection = remote::active_connection(remote_connection, cx)?;
        Some(Rc::new(HostFileArchiveFlagStore::new(Arc::new(
            RemoteHostShell(connection),
        ))))
    })));
    let sync = cx.new(ArchiveFlagSync::new);
    cx.set_global(GlobalArchiveFlagSync(sync));
}

#[cfg(test)]
pub(crate) fn set_flag_stores_for_test(open: Box<OpenFlagStore>, cx: &mut App) {
    cx.set_global(ArchiveFlagStores(open));
}

/// `None` while the host is not connected.
pub(crate) fn flag_store_for_host(
    remote_connection: &RemoteConnectionOptions,
    cx: &App,
) -> Option<Rc<dyn ArchiveFlagStore>> {
    (cx.try_global::<ArchiveFlagStores>()?.0)(remote_connection, cx)
}

/// `None` for threads the file cannot hold: local ones, the native agent's (whose history is on
/// this machine), and ones whose ids the host's shell would not get unchecked.
fn flag_key(thread: &ThreadMetadata) -> Option<(&RemoteConnectionOptions, FlagKey)> {
    if thread.agent_id == *agent::ZED_AGENT_ID {
        return None;
    }
    let session_id = thread.session_id.clone()?;
    if check_id(&thread.agent_id.0).is_err() || check_id(&session_id.0).is_err() {
        return None;
    }
    Some((
        thread.remote_connection.as_ref()?,
        FlagKey {
            agent_id: thread.agent_id.clone(),
            session_id,
        },
    ))
}

/// Called for archive and unarchive by the user, so that other machines follow.
pub(crate) fn record_local_change(thread: &ThreadMetadata, archived: bool, cx: &mut App) {
    if flag_key(thread).is_none() {
        return;
    }
    let Some(sync) = cx
        .try_global::<GlobalArchiveFlagSync>()
        .map(|sync| sync.0.clone())
    else {
        return;
    };
    let thread_id = thread.thread_id;
    sync.update(cx, |sync, cx| {
        sync.change_count += 1;
        sync.last_change.insert(thread_id, sync.change_count);
        sync.pending.push(PendingWrite {
            thread_id,
            archived,
            changed_at: now_nanos(),
        });
        sync.persist(cx);
        // The entity keeps the task, so dropping this handle does not cancel the flush.
        drop(sync.flush(cx));
    });
}

/// Marks a point to compare with [`changed_locally_since`].
pub(crate) fn local_change_count(cx: &App) -> u64 {
    cx.try_global::<GlobalArchiveFlagSync>()
        .map_or(0, |sync| sync.0.read(cx).change_count)
}

/// Flags read from the host before such a change are older than it.
pub(crate) fn changed_locally_since(thread_id: ThreadId, count: u64, cx: &App) -> bool {
    cx.try_global::<GlobalArchiveFlagSync>()
        .and_then(|sync| sync.0.read(cx).last_change.get(&thread_id).copied())
        .is_some_and(|changed| changed > count)
}

/// Writes this machine's changes still missing on `remote_connection`'s host; fails while any
/// remain, since the host's flags would then overwrite them.
pub(crate) fn flush_pending_writes(
    remote_connection: &RemoteConnectionOptions,
    cx: &mut App,
) -> Task<Result<()>> {
    let Some(sync) = cx
        .try_global::<GlobalArchiveFlagSync>()
        .map(|sync| sync.0.clone())
    else {
        return Task::ready(Ok(()));
    };
    let flushed = sync.update(cx, |sync, cx| sync.flush(cx));
    let remote_connection = remote_connection.clone();
    cx.spawn(async move |cx| {
        flushed.await;
        let unwritten = cx.update(|cx| {
            let metadata = ThreadMetadataStore::global(cx).read(cx);
            sync.read(cx)
                .pending
                .iter()
                .filter(|pending| {
                    metadata.entry(pending.thread_id).is_some_and(|thread| {
                        thread.matches_remote_connection(Some(&remote_connection))
                    })
                })
                .count()
        });
        if unwritten == 0 {
            Ok(())
        } else if unwritten == 1 {
            Err(anyhow!(
                "1 archive change of this machine could not be written to the host yet"
            ))
        } else {
            Err(anyhow!(
                "{unwritten} archive changes of this machine could not be written to the host yet"
            ))
        }
    })
}

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX)
        })
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
struct PendingWrite {
    thread_id: ThreadId,
    archived: bool,
    /// Entries queued by an earlier build have no time.
    #[serde(default = "now_nanos")]
    changed_at: u64,
}

impl PendingWrite {
    fn flag(&self) -> ArchiveFlag {
        ArchiveFlag {
            archived: self.archived,
            changed_at: self.changed_at,
        }
    }
}

struct GlobalArchiveFlagSync(Entity<ArchiveFlagSync>);

impl Global for GlobalArchiveFlagSync {}

/// Writes are queued, and survive a restart, so that a host that cannot be reached now gets
/// them in their order once it can.
struct ArchiveFlagSync {
    pending: Vec<PendingWrite>,
    flushing: Option<Shared<Task<()>>>,
    persisting: Task<()>,
    change_count: u64,
    last_change: HashMap<ThreadId, u64>,
}

impl ArchiveFlagSync {
    fn new(cx: &mut Context<Self>) -> Self {
        let pending = KeyValueStore::global(cx)
            .read_kvp(PENDING_WRITES_KEY)
            .log_err()
            .flatten()
            .and_then(|value| serde_json::from_str(&value).log_err())
            .unwrap_or_default();
        Self {
            pending,
            flushing: None,
            persisting: Task::ready(()),
            change_count: 0,
            last_change: HashMap::default(),
        }
    }

    fn persist(&mut self, cx: &mut Context<Self>) {
        let Some(value) = serde_json::to_string(&self.pending).log_err() else {
            return;
        };
        let kvp = KeyValueStore::global(cx);
        let previous = std::mem::replace(&mut self.persisting, Task::ready(()));
        self.persisting = cx.background_spawn(async move {
            previous.await;
            kvp.write_kvp(PENDING_WRITES_KEY.to_string(), value)
                .await
                .log_err();
        });
    }

    /// One pass over the queue; a host that fails once is skipped for the rest of the pass.
    fn flush(&mut self, cx: &mut Context<Self>) -> Shared<Task<()>> {
        if let Some(flushing) = &self.flushing
            && flushing.clone().now_or_never().is_none()
        {
            return flushing.clone();
        }
        // Called from within metadata store updates, so the store is read only once this runs.
        let flushing = cx
            .spawn(async move |this, cx| {
                let metadata_loaded =
                    cx.update(|cx| ThreadMetadataStore::global(cx).read(cx).reload_task());
                metadata_loaded.await;
                let mut failed_hosts: Vec<RemoteConnectionOptions> = Vec::new();
                loop {
                    let next = this.update(cx, |this, cx| this.next_write(&failed_hosts, cx));
                    let Ok(Some(NextWrite {
                        pending,
                        host,
                        write,
                    })) = next
                    else {
                        break;
                    };
                    let result = match write {
                        Some(write) => write.await,
                        None => Err(anyhow!("the host is not connected")),
                    };
                    let updated = this.update(cx, |this, cx| match result {
                        Ok(()) => {
                            if let Some(index) = this.pending.iter().position(|p| *p == pending) {
                                this.pending.remove(index);
                            }
                            this.persist(cx);
                        }
                        Err(error) => {
                            log::info!("archive flag kept for a later refresh: {error:#}");
                            failed_hosts.push(host);
                        }
                    });
                    if updated.is_err() {
                        break;
                    }
                }
            })
            .shared();
        self.flushing = Some(flushing.clone());
        flushing
    }

    fn next_write(
        &mut self,
        failed_hosts: &[RemoteConnectionOptions],
        cx: &mut Context<Self>,
    ) -> Option<NextWrite> {
        let metadata = ThreadMetadataStore::global(cx);
        loop {
            let pending = *self.pending.iter().find(|pending| {
                metadata
                    .read(cx)
                    .entry(pending.thread_id)
                    .and_then(flag_key)
                    .is_none_or(|(host, _)| {
                        !failed_hosts
                            .iter()
                            .any(|failed| failed.identity() == host.identity())
                    })
            })?;
            let Some((host, key)) = metadata
                .read(cx)
                .entry(pending.thread_id)
                .and_then(flag_key)
                .map(|(host, key)| (host.clone(), key))
            else {
                // Deleted since, or an id the file cannot hold: nothing to tell the host.
                self.pending.retain(|other| *other != pending);
                self.persist(cx);
                continue;
            };
            let write =
                flag_store_for_host(&host, cx).map(|store| store.set(&key, pending.flag(), cx));
            return Some(NextWrite {
                pending,
                host,
                write,
            });
        }
    }
}

struct NextWrite {
    pending: PendingWrite,
    host: RemoteConnectionOptions,
    /// `None` while the host is not connected.
    write: Option<Task<Result<()>>>,
}

/// Ids are passed to a shell on the host, so anything that could need quoting is refused.
pub(crate) fn check_id(id: &str) -> Result<()> {
    let allowed = |character: char| character.is_ascii_alphanumeric() || ".-_:".contains(character);
    if !id.is_empty() && id.chars().all(allowed) {
        Ok(())
    } else {
        Err(anyhow!("id {id:?} has characters outside [A-Za-z0-9._:-]"))
    }
}

#[derive(Deserialize)]
struct LineVersion {
    v: u64,
}

#[derive(Deserialize)]
struct FlagLine {
    agent: String,
    session: String,
    archived: bool,
    at: u64,
}

/// The newest change wins wherever its line is, since a machine that was offline appends late;
/// of equal times the later line wins.
fn outranks(flag: &ArchiveFlag, existing: Option<&ArchiveFlag>) -> bool {
    existing.is_none_or(|existing| existing.changed_at <= flag.changed_at)
}

struct FlagFile {
    flags: ArchiveFlags,
    /// Bytes read, for the compaction to tell whether the file grew since.
    size: usize,
    /// Each session's winning line and the lines of versions this build cannot read, in file
    /// order; `None` while rewriting the file is not worth it.
    compacted: Option<String>,
}

fn parse_flag_file(bytes: &[u8]) -> FlagFile {
    let contents = String::from_utf8_lossy(bytes);
    let latest_believable =
        now_nanos().saturating_add(u64::try_from(MAX_CLOCK_AHEAD.as_nanos()).unwrap_or(u64::MAX));
    let lines: Vec<&str> = contents
        .lines()
        .filter(|line| !line.trim().is_empty())
        .collect();
    let mut winners: HashMap<FlagKey, (ArchiveFlag, usize)> = HashMap::default();
    let mut kept = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let Ok(version) = serde_json::from_str::<LineVersion>(line) else {
            continue;
        };
        if version.v != FLAG_LINE_VERSION {
            kept.push(index);
            continue;
        }
        let Ok(flag_line) = serde_json::from_str::<FlagLine>(line) else {
            continue;
        };
        if check_id(&flag_line.agent).is_err() || check_id(&flag_line.session).is_err() {
            continue;
        }
        if flag_line.at > latest_believable {
            // Ignored only while this clock is behind; another machine may be right.
            kept.push(index);
            continue;
        }
        let key = FlagKey {
            agent_id: AgentId::new(flag_line.agent),
            session_id: acp::SessionId::new(flag_line.session),
        };
        let flag = ArchiveFlag {
            archived: flag_line.archived,
            changed_at: flag_line.at,
        };
        if outranks(&flag, winners.get(&key).map(|(existing, _)| existing)) {
            winners.insert(key, (flag, index));
        }
    }
    kept.extend(winners.values().map(|(_, index)| *index));
    kept.sort_unstable();
    let worth_compacting = lines.len() > COMPACT_ABOVE_LINES && lines.len() > 2 * kept.len();
    FlagFile {
        flags: winners
            .into_iter()
            .map(|(key, (flag, _))| (key, flag))
            .collect(),
        size: bytes.len(),
        compacted: worth_compacting.then(|| {
            kept.iter()
                .filter_map(|index| lines.get(*index))
                .map(|line| format!("{line}\n"))
                .collect()
        }),
    }
}

#[cfg(test)]
pub(crate) mod fake {
    use super::*;
    use std::cell::{Cell, RefCell};

    /// Keeps one host's flag lines in memory; `fail_reads` and `fail_writes` act like an
    /// unreachable host or an unreadable file.
    #[derive(Default)]
    pub(crate) struct FakeFlagStore {
        pub(crate) lines: RefCell<Vec<(FlagKey, ArchiveFlag)>>,
        pub(crate) fail_reads: Cell<bool>,
        pub(crate) fail_writes: Cell<bool>,
        pub(crate) write_attempts: Cell<usize>,
        /// While set, a load answers with the lines it saw when called, once this resolves.
        pub(crate) held_read: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
    }

    impl FakeFlagStore {
        /// A change made by another machine now.
        pub(crate) fn push_line(&self, agent: &str, session: &str, archived: bool) {
            self.lines.borrow_mut().push((
                FlagKey {
                    agent_id: AgentId::new(agent),
                    session_id: acp::SessionId::new(session),
                },
                ArchiveFlag {
                    archived,
                    changed_at: now_nanos(),
                },
            ));
        }

        pub(crate) fn lines(&self) -> Vec<(String, String, bool)> {
            self.lines
                .borrow()
                .iter()
                .map(|(key, flag)| {
                    (
                        key.agent_id.0.to_string(),
                        key.session_id.0.to_string(),
                        flag.archived,
                    )
                })
                .collect()
        }
    }

    fn parse_lines(lines: &[(FlagKey, ArchiveFlag)]) -> ArchiveFlags {
        let mut flags = ArchiveFlags::default();
        for (key, flag) in lines {
            if outranks(flag, flags.get(key)) {
                flags.insert(key.clone(), *flag);
            }
        }
        flags
    }

    impl ArchiveFlagStore for FakeFlagStore {
        fn load(&self, cx: &App) -> Task<Result<ArchiveFlags>> {
            if self.fail_reads.get() {
                return Task::ready(Err(anyhow!("permission denied")));
            }
            if let Some(release) = self.held_read.borrow_mut().take() {
                let flags = parse_lines(&self.lines.borrow());
                return cx.background_executor().spawn(async move {
                    release.await.ok();
                    Ok(flags)
                });
            }
            Task::ready(Ok(parse_lines(&self.lines.borrow())))
        }

        fn set(&self, key: &FlagKey, flag: ArchiveFlag, _cx: &App) -> Task<Result<()>> {
            self.write_attempts.set(self.write_attempts.get() + 1);
            if self.fail_writes.get() {
                return Task::ready(Err(anyhow!("host unreachable")));
            }
            self.lines.borrow_mut().push((key.clone(), flag));
            Task::ready(Ok(()))
        }
    }

    /// Installs the flag store globals with `store` as the file of every host.
    pub(crate) fn use_fake_flag_store(store: Rc<FakeFlagStore>, cx: &mut App) {
        init(cx);
        set_flag_stores_for_test(
            Box::new(move |_, _| Some(store.clone() as Rc<dyn ArchiveFlagStore>)),
            cx,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::fake::{FakeFlagStore, use_fake_flag_store};
    use super::*;
    use gpui::TestAppContext;

    fn key(agent: &str, session: &str) -> FlagKey {
        FlagKey {
            agent_id: AgentId::new(agent),
            session_id: acp::SessionId::new(session),
        }
    }

    fn flag(archived: bool, changed_at: u64) -> ArchiveFlag {
        ArchiveFlag {
            archived,
            changed_at,
        }
    }

    #[test]
    fn test_parse_flag_lines_takes_the_newest_change_per_session() {
        let flags = parse_flag_file(
            concat!(
                r#"{"v":1,"agent":"claude-acp","session":"s1","archived":false,"at":5}"#,
                "\n",
                r#"{"v":1,"agent":"codex-acp","session":"s1","archived":true,"at":2}"#,
                "\n",
                r#"{"v":1,"agent":"claude-acp","session":"s1","archived":true,"at":3}"#,
                "\n",
                r#"{"v":1,"agent":"codex-acp","session":"s1","archived":false,"at":2}"#,
                "\n",
            )
            .as_bytes(),
        )
        .flags;
        assert_eq!(flags.len(), 2);
        assert_eq!(flags.get(&key("claude-acp", "s1")), Some(&flag(false, 5)));
        assert_eq!(
            flags.get(&key("codex-acp", "s1")),
            Some(&flag(false, 2)),
            "of equal times the later line wins"
        );
    }

    #[test]
    fn test_parse_flag_lines_skips_lines_it_cannot_use() {
        let flags = parse_flag_file(concat!(
            r#"{"v":2,"agent":"a","session":"unknown-version","archived":true,"at":1}"#,
            "\n",
            r#"{"agent":"a","session":"no-version","archived":true,"at":1}"#,
            "\n",
            "not json\n",
            r#"{"v":1,"agent":"a","session":"cut off"#,
            "\n",
            r#"{"v":1,"agent":"a","session":"bad id;","archived":true,"at":1}"#,
            "\n",
            r#"{"v":1,"agent":"a","session":"no-flag","at":1}"#,
            "\n",
            r#"{"v":1,"agent":"a","session":"far-future","archived":true,"at":18446744073709551615}"#,
            "\n\n",
            r#"{"v":1,"agent":"a","session":"kept","archived":true,"at":5,"by":"another-mac"}"#,
        ).as_bytes())
        .flags;
        assert_eq!(flags.len(), 1, "{flags:?}");
        assert_eq!(flags.get(&key("a", "kept")), Some(&flag(true, 5)));
        assert!(parse_flag_file(b"").flags.is_empty());
    }

    struct LocalShell {
        data_home: std::path::PathBuf,
        path: std::ffi::OsString,
    }

    impl HostShell for LocalShell {
        fn run(
            &self,
            args: Vec<String>,
            input: Option<Vec<u8>>,
        ) -> BoxFuture<'static, Result<std::process::Output>> {
            let mut command = util::command::new_command("sh");
            command
                .args(&args)
                .env("XDG_DATA_HOME", &self.data_home)
                .env("PATH", &self.path);
            run_with_input(command, input).boxed()
        }

        fn lines(&self, _: Vec<String>) -> Result<BoxStream<'static, std::io::Result<String>>> {
            Err(anyhow!("the flag file is never followed"))
        }
    }

    /// macOS has no `flock`, so a stand-in that takes no lock lets the scripts run here.
    fn local_store(data_home: &std::path::Path) -> HostFileArchiveFlagStore {
        use std::os::unix::fs::PermissionsExt as _;
        let bin = data_home.join("bin");
        std::fs::create_dir_all(&bin).expect("bin dir");
        let flock = bin.join("flock");
        std::fs::write(&flock, "#!/bin/sh\nexit 0\n").expect("stand-in flock");
        std::fs::set_permissions(&flock, std::fs::Permissions::from_mode(0o755))
            .expect("chmod should succeed");
        let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        )))
        .expect("valid PATH");
        HostFileArchiveFlagStore::new(Arc::new(LocalShell {
            data_home: data_home.to_path_buf(),
            path,
        }))
    }

    fn flag_line(session: &str, archived: bool, at: u64) -> String {
        format!(
            r#"{{"v":1,"agent":"claude-acp","session":"{session}","archived":{archived},"at":{at}}}"#
        )
    }

    fn write_flag_file(data_home: &std::path::Path, lines: &[String]) -> std::path::PathBuf {
        let folder = data_home.join("zed-thread-flags");
        std::fs::create_dir_all(&folder).expect("flag folder");
        let file = folder.join("archive.jsonl");
        let contents: String = lines.iter().map(|line| format!("{line}\n")).collect();
        std::fs::write(&file, contents).expect("flag file");
        file
    }

    fn superseded_lines(count: u64) -> Vec<String> {
        let mut lines = vec![
            r#"{"v":2,"from":"a later build"}"#.to_string(),
            flag_line("s2", true, 5),
            flag_line("s2", false, u64::MAX),
        ];
        lines.extend((1..=count).map(|at| flag_line("s1", at % 2 == 1, at)));
        lines
    }

    #[test]
    fn test_host_file_store_compacts_once_most_lines_are_replaced() {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let file = write_flag_file(
            data_home.path(),
            &superseded_lines(COMPACT_ABOVE_LINES as u64 - 3),
        );
        let read = || futures::executor::block_on(store.read()).expect("read should succeed");
        assert!(
            compaction(store.shell.as_ref(), &read()).is_none(),
            "not worth it yet"
        );

        futures::executor::block_on(store.append(&key("claude-acp", "s1"), flag(false, 2000)))
            .expect("append should succeed");
        let before = read();
        let compaction = compaction(store.shell.as_ref(), &before).expect("worth it now");
        futures::executor::block_on(compaction).expect("compaction should succeed");

        assert_eq!(
            std::fs::read_to_string(&file).expect("the file should exist"),
            format!(
                "{}\n{}\n{}\n{}\n",
                r#"{"v":2,"from":"a later build"}"#,
                flag_line("s2", true, 5),
                flag_line("s2", false, u64::MAX),
                flag_line("s1", false, 2000)
            )
        );
        assert_eq!(read().flags, before.flags);
    }

    #[gpui::test]
    async fn test_host_file_store_load_compacts_the_file(cx: &mut TestAppContext) {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let file = write_flag_file(
            data_home.path(),
            &superseded_lines(COMPACT_ABOVE_LINES as u64),
        );
        cx.executor().allow_parking();

        let flags = cx
            .update(|cx| store.load(cx))
            .await
            .expect("load should succeed");

        assert_eq!(flags.len(), 2);
        let contents = std::fs::read_to_string(&file).expect("the file should exist");
        assert_eq!(contents.lines().count(), 4);
    }

    #[test]
    fn test_host_file_store_compaction_keeps_the_file_when_the_upload_is_cut_off() {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let file = write_flag_file(
            data_home.path(),
            &superseded_lines(COMPACT_ABOVE_LINES as u64),
        );
        let before = std::fs::read_to_string(&file).expect("the file should exist");
        let read = futures::executor::block_on(store.read()).expect("read should succeed");
        let compacted = read.compacted.expect("worth it");
        let cut_off = compacted.as_bytes()[..compacted.len() / 2].to_vec();

        let output = futures::executor::block_on(
            store
                .shell
                .run(compact_args(read.size, compacted.len()), Some(cut_off)),
        )
        .expect("the script should run");

        assert!(!output.status.success());
        assert_eq!(
            std::fs::read_to_string(&file).expect("the file should exist"),
            before
        );
        let folder = std::fs::read_dir(data_home.path().join("zed-thread-flags"))
            .expect("flag folder")
            .count();
        assert_eq!(folder, 1, "the partial upload is removed");
    }

    #[test]
    fn test_host_file_store_does_not_compact_a_file_of_current_lines() {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let lines: Vec<String> = (0..COMPACT_ABOVE_LINES * 3 / 2)
            .map(|index| flag_line(&format!("s{index}"), true, 1))
            .collect();
        write_flag_file(data_home.path(), &lines);
        let file = futures::executor::block_on(store.read()).expect("read should succeed");
        assert!(compaction(store.shell.as_ref(), &file).is_none());
    }

    #[test]
    fn test_host_file_store_compaction_keeps_a_line_appended_after_the_read() {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let file = write_flag_file(
            data_home.path(),
            &superseded_lines(COMPACT_ABOVE_LINES as u64),
        );
        let before = futures::executor::block_on(store.read()).expect("read should succeed");
        let compaction = compaction(store.shell.as_ref(), &before).expect("worth it");

        futures::executor::block_on(store.append(&key("claude-acp", "s3"), flag(true, 3000)))
            .expect("append should succeed");
        futures::executor::block_on(compaction).expect("a skipped compaction is no error");

        let contents = std::fs::read_to_string(&file).expect("the file should exist");
        assert_eq!(contents.lines().count(), COMPACT_ABOVE_LINES + 4);
        assert_eq!(
            contents.lines().last(),
            Some(flag_line("s3", true, 3000).as_str())
        );
    }

    #[test]
    fn test_host_file_store_reads_back_what_it_appended() {
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        let read = || {
            futures::executor::block_on(store.read())
                .expect("read should succeed")
                .flags
        };
        assert!(read().is_empty(), "a missing file holds no flags");

        for (session, archived, at) in [
            ("s1", true, 1_700_000_000_000_000_001),
            ("s2", true, 7),
            ("s1", false, 1_700_000_000_000_000_002),
        ] {
            futures::executor::block_on(
                store.append(&key("claude-acp", session), flag(archived, at)),
            )
            .expect("append should succeed");
        }

        let flags = read();
        assert_eq!(flags.len(), 2);
        assert_eq!(
            flags[&key("claude-acp", "s1")],
            flag(false, 1_700_000_000_000_000_002)
        );
        assert_eq!(flags[&key("claude-acp", "s2")], flag(true, 7));
        let file = data_home.path().join("zed-thread-flags/archive.jsonl");
        let contents = std::fs::read_to_string(file).expect("the file should exist");
        assert_eq!(contents.lines().count(), 3);
    }

    #[test]
    fn test_host_file_store_read_fails_on_an_unreadable_file() {
        use std::os::unix::fs::PermissionsExt as _;
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        futures::executor::block_on(store.append(&key("claude-acp", "s1"), flag(true, 1)))
            .expect("append should succeed");
        let file = data_home.path().join("zed-thread-flags/archive.jsonl");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o000))
            .expect("chmod should succeed");

        let result = futures::executor::block_on(store.read());

        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600))
            .expect("chmod should succeed");
        assert!(
            result.is_err(),
            "an unreadable file is an error, not an empty map"
        );
    }

    #[test]
    fn test_host_file_store_read_fails_on_an_unsearchable_folder() {
        use std::os::unix::fs::PermissionsExt as _;
        let data_home = tempfile::tempdir().expect("temp dir");
        let store = local_store(data_home.path());
        futures::executor::block_on(store.append(&key("claude-acp", "s1"), flag(true, 1)))
            .expect("append should succeed");
        let folder = data_home.path().join("zed-thread-flags");
        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o000))
            .expect("chmod should succeed");

        let result = futures::executor::block_on(store.read());

        std::fs::set_permissions(&folder, std::fs::Permissions::from_mode(0o700))
            .expect("chmod should succeed");
        assert!(
            result.is_err(),
            "a hidden file is an error, not an empty map"
        );
    }

    #[gpui::test]
    async fn test_ids_the_file_cannot_hold_never_block_the_host(cx: &mut TestAppContext) {
        let store = init_store_test(cx);
        let spaced_agent = save_thread("s1", "My Agent", Some(mock_host()), cx);
        let queued_earlier = save_thread("s/2", "claude-acp", Some(mock_host()), cx);
        let valid = save_thread("s3", "claude-acp", Some(mock_host()), cx);
        let queued_by_an_earlier_build = save_thread("s4", "claude-acp", Some(mock_host()), cx);
        cx.run_until_parked();
        let queued = serde_json::json!([
            {"thread_id": queued_earlier, "archived": true, "changed_at": 1},
            {"thread_id": queued_by_an_earlier_build, "archived": true},
        ])
        .to_string();
        let kvp = cx.update(|cx| KeyValueStore::global(cx));
        kvp.write_kvp(PENDING_WRITES_KEY.into(), queued)
            .await
            .expect("kvp write");
        cx.update(|cx| use_fake_flag_store(store.clone(), cx));

        archive(spaced_agent, cx);
        archive(valid, cx);

        cx.update(|cx| flush_pending_writes(&mock_host(), cx))
            .await
            .expect("nothing the host could take is left");
        assert_eq!(
            store.lines(),
            vec![
                ("claude-acp".into(), "s4".into(), true),
                ("claude-acp".into(), "s3".into(), true),
            ]
        );
    }

    #[test]
    fn test_write_args_pass_ids_only_as_positional_parameters() {
        let args = write_args(&key("claude-acp", "s-1"), flag(true, 42)).expect("valid ids");
        assert_eq!(&args[2..], ["sh", "claude-acp", "s-1", "true", "42"]);
        assert!(!args[1].contains("claude-acp"));
        assert!(write_args(&key("claude-acp", "s'1"), flag(true, 42)).is_err());
        assert!(write_args(&key("Zed Agent", "s1"), flag(false, 42)).is_err());
    }

    fn init_store_test(cx: &mut TestAppContext) -> Rc<FakeFlagStore> {
        crate::test_support::init_test(cx);
        cx.update(|cx| {
            agent::ThreadStore::init_global(cx);
            ThreadMetadataStore::init_global(cx);
        });
        let store = Rc::new(FakeFlagStore::default());
        cx.update(|cx| use_fake_flag_store(store.clone(), cx));
        store
    }

    fn mock_host() -> RemoteConnectionOptions {
        RemoteConnectionOptions::Mock(remote::MockConnectionOptions { id: 1 })
    }

    fn save_thread(
        session: &str,
        agent: &str,
        remote_connection: Option<RemoteConnectionOptions>,
        cx: &mut TestAppContext,
    ) -> ThreadId {
        let thread = ThreadMetadata {
            thread_id: ThreadId::new(),
            session_id: Some(acp::SessionId::new(session)),
            agent_id: AgentId::new(agent),
            title: None,
            title_override: None,
            updated_at: chrono::Utc::now(),
            created_at: None,
            interacted_at: None,
            worktree_paths: Default::default(),
            remote_connection,
            archived: false,
        };
        let thread_id = thread.thread_id;
        cx.update(|cx| {
            ThreadMetadataStore::global(cx).update(cx, |metadata, cx| metadata.save(thread, cx))
        });
        thread_id
    }

    fn archive(thread_id: ThreadId, cx: &mut TestAppContext) {
        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.archive(thread_id, None, cx))
        });
        cx.run_until_parked();
    }

    fn unarchive(thread_id: ThreadId, cx: &mut TestAppContext) {
        cx.update(|cx| {
            ThreadMetadataStore::global(cx)
                .update(cx, |metadata, cx| metadata.unarchive(thread_id, cx))
        });
        cx.run_until_parked();
    }

    #[gpui::test]
    async fn test_record_local_change_writes_only_real_changes_of_remote_threads(
        cx: &mut TestAppContext,
    ) {
        let store = init_store_test(cx);
        let remote = save_thread("remote-session", "claude-acp", Some(mock_host()), cx);
        let local = save_thread("local-session", "claude-acp", None, cx);
        let native = save_thread("native-session", "Zed Agent", Some(mock_host()), cx);
        cx.run_until_parked();

        unarchive(remote, cx);
        archive(remote, cx);
        archive(remote, cx);
        unarchive(remote, cx);
        archive(local, cx);
        archive(native, cx);

        assert_eq!(
            store.lines(),
            vec![
                ("claude-acp".into(), "remote-session".into(), true),
                ("claude-acp".into(), "remote-session".into(), false),
            ]
        );
    }

    #[gpui::test]
    async fn test_failed_write_is_kept_across_a_restart_and_flushed_once(cx: &mut TestAppContext) {
        let store = init_store_test(cx);
        let thread_id = save_thread("s1", "claude-acp", Some(mock_host()), cx);
        cx.run_until_parked();
        store.fail_writes.set(true);
        archive(thread_id, cx);
        unarchive(thread_id, cx);
        assert!(store.lines().is_empty());

        let blocked = cx.update(|cx| flush_pending_writes(&mock_host(), cx)).await;
        assert!(
            blocked.is_err(),
            "unwritten changes keep the host's flags out"
        );

        cx.update(|cx| use_fake_flag_store(store.clone(), cx));
        store.fail_writes.set(false);
        cx.update(|cx| flush_pending_writes(&mock_host(), cx))
            .await
            .expect("the kept changes should now be written");
        cx.run_until_parked();
        let attempts = store.write_attempts.get();
        cx.update(|cx| flush_pending_writes(&mock_host(), cx))
            .await
            .expect("nothing is left to write");

        assert_eq!(
            store.lines(),
            vec![
                ("claude-acp".into(), "s1".into(), true),
                ("claude-acp".into(), "s1".into(), false),
            ],
            "both changes arrive, in their order"
        );
        assert_eq!(store.write_attempts.get(), attempts, "written only once");
    }

    #[test]
    fn test_check_id_refuses_anything_a_shell_could_read_as_syntax() {
        for id in [
            "claude-acp",
            "b774c96a-191c-4b94-a3b5-0a3c69cc037a",
            "a.b_c:d",
        ] {
            assert!(check_id(id).is_ok(), "{id}");
        }
        for id in [
            "",
            "Zed Agent",
            "a'b",
            "a\"b",
            "a;b",
            "$(x)",
            "a\nb",
            "ä",
            "a/b",
        ] {
            assert!(check_id(id).is_err(), "{id:?}");
        }
    }
}
