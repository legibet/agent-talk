//! Agent CLIs as children of agent-talk, and the local files around them: the session
//! lock and the run log a child writes.

use crate::model::{AgentError, Error, ErrorCode, Receipt, Result, Turn, TurnStatus};
use crate::store::{Store, state_dir};
use rustix::process::{Pid, Signal};
use serde_json::json;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Output, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::time::Instant;

/// Maximum time a one-shot CLI probe (`--version`, `claude agents`, model listing, `ps`) may
/// run when no tighter caller deadline applies. Matches `HANDSHAKE_TIMEOUT` and `LOAD_TIMEOUT`.
pub const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a one-shot CLI probe produced no output.
#[derive(Debug)]
pub enum ProbeError {
    /// Spawning or waiting on the process failed.
    Io(std::io::Error),
    /// The probe exceeded `PROBE_TIMEOUT` (not the caller's deadline).
    ProbeTimeout(Duration),
    /// The caller's deadline passed before the probe finished.
    Deadline,
}

impl std::fmt::Display for ProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProbeError::Io(e) => e.fmt(f),
            ProbeError::ProbeTimeout(d) => write!(f, "timed out after {}s", d.as_secs()),
            ProbeError::Deadline => f.write_str("deadline passed"),
        }
    }
}

/// The environment variables naming the session an agent-talk command runs in, with
/// the agent each one belongs to, in the order the CLI derives its sender from them
/// (docs/behaviour.md#provenance-and-hops).
pub const SESSION_VARS: [(&str, &str); 6] = [
    ("CODEX_THREAD_ID", "codex"),
    ("OPENCODE_SESSION_ID", "opencode"),
    ("GROK_SESSION_ID", "grok"),
    ("ANTIGRAVITY_CONVERSATION_ID", "antigravity"),
    ("PI_SESSION_ID", "pi"),
    ("CLAUDE_CODE_SESSION_ID", "claude"),
];

/// An agent CLI as a child of agent-talk. The environment is passed through except
/// `AGENT_TALK_CALLER` and the session variables: the agent would pass them on to its own
/// shell commands and MCP servers, attributing the child session's messages to the
/// caller of this command. Each agent sets its own variable for its children itself.
/// `AGENT_TALK_HOME` stays, so that the child session's agent-talk commands use this
/// command's state directory (docs/architecture.md#local-state).
pub fn agent_cmd(program: &str) -> Command {
    let mut cmd = Command::new(program);
    cmd.env_remove("AGENT_TALK_CALLER");
    for (var, _) in SESSION_VARS {
        cmd.env_remove(var);
    }
    cmd
}

/// Run a one-shot CLI probe with `stdin(Stdio::null())` and `kill_on_drop(true)`, bounded by
/// the earlier of `PROBE_TIMEOUT` and `deadline`. Detached turn children (`Runs::spawn`) do
/// not use this helper because they must outlive agent-talk.
pub async fn probe(
    program: &str,
    args: &[&str],
    deadline: Option<Instant>,
) -> std::result::Result<Output, ProbeError> {
    probe_bounded(program, args, PROBE_TIMEOUT, deadline).await
}

async fn probe_bounded(
    program: &str,
    args: &[&str],
    cap_duration: Duration,
    deadline: Option<Instant>,
) -> std::result::Result<Output, ProbeError> {
    let now = Instant::now();
    if deadline.is_some_and(|d| d <= now) {
        return Err(ProbeError::Deadline);
    }
    let cap = now + cap_duration;
    let (limit, caller_bound) = match deadline {
        Some(d) if d <= cap => (d, true),
        _ => (cap, false),
    };
    let mut cmd = agent_cmd(program);
    cmd.args(args).stdin(Stdio::null()).kill_on_drop(true);
    match tokio::time::timeout_at(limit, cmd.output()).await {
        Ok(Ok(out)) => Ok(out),
        Ok(Err(e)) => Err(ProbeError::Io(e)),
        Err(_) if caller_bound => Err(ProbeError::Deadline),
        Err(_) => Err(ProbeError::ProbeTimeout(cap_duration)),
    }
}

/// `<program> --version`, or why it cannot run.
pub async fn cli_version(program: &str) -> std::result::Result<String, String> {
    match probe(program, &["--version"], None).await {
        Ok(o) if o.status.success() => Ok(String::from_utf8_lossy(&o.stdout).trim().into()),
        Ok(o) => Err(format!(
            "`{program} --version` failed: {}",
            String::from_utf8_lossy(&o.stderr).trim()
        )),
        Err(ProbeError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            Err(format!("`{program}` is not on PATH"))
        }
        Err(ProbeError::Io(e)) => Err(format!("cannot run `{program}`: {e}")),
        Err(e) => Err(format!("`{program} --version`: {e}")),
    }
}

/// Whether a process with this pid exists (a pid we may not signal counts as alive).
pub fn pid_alive(pid: u32) -> bool {
    let Some(p) = i32::try_from(pid).ok().and_then(Pid::from_raw) else {
        return false;
    };
    match rustix::process::test_kill_process(p) {
        Ok(()) => true,
        Err(e) => e == rustix::io::Errno::PERM,
    }
}

/// The agent child recorded for `receipt_id`, while it runs. A pid can be reused, so the
/// process must also have run as long as the record is old: the child is recorded after its
/// spawn (`ps` counts whole seconds).
pub async fn running_child(store: &Store, receipt_id: &str) -> Result<Option<u32>> {
    let Some((pid, age)) = store.process_age(receipt_id)? else {
        return Ok(None);
    };
    match elapsed(pid).await {
        Some(elapsed) => Ok((elapsed + 2 >= age).then_some(pid)),
        None if pid_alive(pid) => Err(Error::new(
            ErrorCode::Precondition,
            format!(
                "ps does not say how long pid {pid} has run, so it cannot be shown to be the agent process agent-talk started for this turn {age} s ago, and the turn is not stopped"
            ),
        )),
        None => Ok(None),
    }
}

/// Returns once the process `pid` is gone.
pub async fn exited(pid: u32) {
    while pid_alive(pid) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Seconds since the process started, from `ps -o etime=`; `None` when ps does not say.
async fn elapsed(pid: u32) -> Option<u64> {
    let pid = pid.to_string();
    let out = probe("ps", &["-o", "etime=", "-p", &pid], None)
        .await
        .ok()?;
    parse_etime(String::from_utf8_lossy(&out.stdout).trim())
}

/// `[[dd-]hh:]mm:ss` in seconds.
fn parse_etime(etime: &str) -> Option<u64> {
    let (days, clock) = match etime.split_once('-') {
        Some((days, clock)) => (days.parse::<u64>().ok()?, clock),
        None => (0, etime),
    };
    let secs = clock
        .split(':')
        .try_fold(0, |acc, part| Some(acc * 60 + part.parse::<u64>().ok()?))?;
    Some(days * 86400 + secs)
}

/// Non-blocking exclusive OS lock on a session, held for the duration of the command so
/// two agent-talk commands never write to one session at once
/// (docs/architecture.md#local-state): the file `<state dir>/locks/<agent>-<id>`, opened
/// with O_CLOEXEC so an agent child does not inherit it (a run that outlives the command is
/// tracked by pid). `why` says what a second writer would break.
pub fn lock(handle: &str, why: &str) -> Result<File> {
    let dir = state_dir().join("locks");
    std::fs::create_dir_all(&dir).map_err(|e| Error::transport("create lock dir", e))?;
    let path = dir.join(handle.replacen(':', "-", 1));
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(|e| Error::transport(path.display(), e))?;
    match f.try_lock() {
        Ok(()) => Ok(f),
        Err(TryLockError::WouldBlock) => Err(Error::new(
            ErrorCode::Locked,
            format!(
                "another agent-talk command holds {handle} ({}); {why}",
                path.display()
            ),
        )),
        Err(TryLockError::Error(e)) => Err(Error::transport(path.display(), e)),
    }
}

/// Resolves once no agent-talk command holds the session lock: the command that observed a
/// stopped run keeps it until it has reported the turn.
pub async fn unlocked(handle: &str) -> Result<()> {
    loop {
        match lock(handle, "") {
            Ok(_) => return Ok(()),
            Err(e) if e.code == ErrorCode::Locked => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// How long a run log is kept after its last write: long enough for a caller to come back to
/// the receipt. After that the agent's own history answers for the turn
/// (docs/architecture.md#local-state).
const RUN_LOG_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The children of an agent CLI that runs one child per mutation (Claude, Antigravity, pi).
/// Each child writes its stdout to the run log `<state dir>/<agent>-runs/<receipt>.ndjson`,
/// which the command tails and later commands read to recover the receipt, and its stderr
/// to `<receipt>.stderr` next to it (docs/architecture.md#local-state).
pub struct Runs {
    program: &'static str,
    /// `<state dir>/<agent>-runs`
    dir: PathBuf,
    /// The run-log event that ends a turn (`result`, `agent_settled`).
    end_event: &'static str,
    /// Whether a run log holds `end_event`.
    ended: fn(&Path) -> bool,
    /// The signal the CLI treats as an interrupt, which `stop` sends.
    interrupt: Signal,
}

impl Runs {
    pub fn new(
        program: &'static str,
        agent: &str,
        end_event: &'static str,
        ended: fn(&Path) -> bool,
        interrupt: Signal,
    ) -> Runs {
        Runs {
            program,
            dir: state_dir().join(format!("{agent}-runs")),
            end_event,
            ended,
            interrupt,
        }
    }

    /// The run log of the child spawned for `receipt_id`.
    pub fn log(&self, receipt_id: &str) -> PathBuf {
        self.dir.join(format!("{receipt_id}.ndjson"))
    }

    /// Whether the run log of `receipt_id` leaves its turn open: it has no end event yet. A
    /// log that `prune` deleted is that of a child that had exited, whose pid can since belong
    /// to another process.
    fn turn_open(&self, receipt_id: &str) -> bool {
        let log = self.log(receipt_id);
        log.is_file() && !(self.ended)(&log)
    }

    /// Delete the run logs and stderr files last written more than `RUN_LOG_RETENTION` ago,
    /// except those of a child still alive: silent for that long, it can still be running its
    /// turn, and its log is what shows that (`turn_open`). Best effort: a file that cannot be
    /// examined or removed stays for a later spawn.
    fn prune(&self, store: &Store) {
        let Ok(files) = std::fs::read_dir(&self.dir) else {
            return;
        };
        for file in files.flatten() {
            let path = file.path();
            let written = file.metadata().and_then(|m| m.modified());
            let old = written.is_ok_and(|t| t.elapsed().is_ok_and(|age| age > RUN_LOG_RETENTION));
            // Both files of a run are named by its receipt.
            let receipt_id = path.file_stem().unwrap_or_default().to_string_lossy();
            let exited =
                || matches!(store.process(&receipt_id), Ok(pid) if !pid.is_some_and(pid_alive));
            if old && exited() {
                // Another command pruning at the same moment can have removed it.
                let _ = std::fs::remove_file(&path);
            }
        }
    }

    /// Spawn `cmd` (an `agent_cmd` of the program, arguments set) in `cwd` for `receipt_id`:
    /// stdout to its run log, stderr next to it, stdin piped for the message, and in its own
    /// process group so that Ctrl-C on agent-talk stops observing, not the turn. Each spawn
    /// first prunes the old logs, so that they need no clean-up step of their own.
    pub fn spawn(
        &self,
        store: &Store,
        cmd: &mut Command,
        cwd: &str,
        receipt_id: &str,
    ) -> Result<Child> {
        let log = self.log(receipt_id);
        let stderr = log.with_extension("stderr");
        std::fs::create_dir_all(&self.dir).map_err(|e| Error::transport("create run dir", e))?;
        self.prune(store);
        let out = File::create(&log).map_err(|e| Error::transport(log.display(), e))?;
        let err = File::create(&stderr).map_err(|e| Error::transport(stderr.display(), e))?;
        cmd.current_dir(cwd)
            .stdin(Stdio::piped())
            .stdout(out)
            .stderr(err)
            .process_group(0)
            .spawn()
            .map_err(|e| Error::transport(format!("spawn {}", self.program), e))
    }

    /// Write `message` to the child's stdin and close it: Claude and agy then run that one
    /// turn (Claude stays up for background work the turn started), and pi reads stdin to EOF
    /// as its prompt.
    pub async fn deliver(&self, child: &mut Child, message: &[u8]) -> Result<()> {
        let mut stdin = child.stdin.take().expect("stdin is piped");
        match stdin.write_all(message).await {
            // The child exited without reading its stdin (a refused `--model`); `tail`
            // then sees how, and the receipt is rejected (docs/architecture.md#adapters).
            Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => {}
            r => r.map_err(|e| {
                Error::transport(format!("write the message to {}", self.program), e)
            })?,
        }
        // Dropping the handle closes the pipe so the child sees EOF.
        drop(stdin);
        Ok(())
    }

    /// The turn of a run whose process ended without its end event: `interrupted` when `agent-talk stop` signalled it, which early in a
    /// turn ends the process without that event; else `failed` when the exit status says so,
    /// else `unknown`, since the agent's files may still hold a reply (Claude, Antigravity,
    /// pi; for pi only once its session file does not end the turn,
    /// docs/agents/pi.md#sending-and-turn-end).
    pub fn exited_turn(
        &self,
        store: &Store,
        receipt_id: &str,
        handle: String,
        turn_id: String,
        status: Option<ExitStatus>,
    ) -> Result<Turn> {
        let stopped = store.stopped(receipt_id)?;
        let (program, event) = (self.program, self.end_event);
        Ok(Turn {
            handle,
            turn_id,
            status: if stopped {
                TurnStatus::Interrupted
            } else if status.is_some_and(|s| !s.success()) {
                TurnStatus::Failed
            } else {
                TurnStatus::Unknown
            },
            error: Some(json!({
                "message": format!("{program} exited without a {event} event"),
                "exit_code": status.and_then(|s| s.code()),
            })),
            final_text: None,
            duration_ms: None,
            basis: Some(if stopped {
                format!(
                    "agent-talk stop signalled the {program} process agent-talk started, which exited without a {event} event"
                )
            } else {
                format!("the {program} process agent-talk started exited without a {event} event")
            }),
        })
    }

    /// `agent-talk stop` for the run of `receipt` (docs/behaviour.md#stopping): unless the run
    /// log has ended the turn, send its process the interrupt signal and wait until it is gone,
    /// so that the log is complete. A process that runs on after its turn ended (Claude's background
    /// work, docs/agents/claude-code.md#sending-and-turn-end) is left alone. Return once no
    /// command holds the session lock, so that a send can follow.
    pub async fn stop(&self, store: &Store, receipt: &Receipt) -> Result<()> {
        let id = &receipt.receipt_id;
        let Some(pid) = running_child(store, id).await? else {
            return Ok(());
        };
        if self.turn_open(id) {
            // Recorded first: a process signalled early in its turn can exit without an end
            // event, and `exited_turn` then reads why.
            store.insert_stop(id)?;
            // ESRCH: the process is gone since the check above.
            if let Some(p) = i32::try_from(pid).ok().and_then(Pid::from_raw)
                && let Err(e) = rustix::process::kill_process(p, self.interrupt)
                && e != rustix::io::Errno::SRCH
            {
                let what = format!("signal {} (pid {pid})", self.program);
                return Err(Error::transport(what, e));
            }
            exited(pid).await;
        }
        unlocked(&receipt.handle).await
    }

    /// Why the child of `receipt_id` exited before taking the message: its stderr, or how it
    /// exited when it wrote none. `status` is `None` when this command did not see the exit.
    pub fn startup_error(&self, receipt_id: &str, status: Option<ExitStatus>) -> AgentError {
        let stderr = std::fs::read_to_string(self.log(receipt_id).with_extension("stderr"))
            .unwrap_or_default();
        let exited = format!("{} exited before taking the message", self.program);
        AgentError {
            code: status.and_then(|s| s.code()).unwrap_or(-1).into(),
            message: match (stderr.trim(), status) {
                ("", Some(s)) => format!("{exited} ({s})"),
                ("", None) => exited,
                (stderr, _) => stderr.to_string(),
            },
            data: None,
        }
    }

    /// Of the children recorded for a session (`Store::processes`), the pid of one still
    /// running its turn: alive, and its run log without the end event yet.
    pub fn running(&self, procs: &[(String, u32)]) -> Option<u32> {
        procs
            .iter()
            .find(|(receipt_id, pid)| pid_alive(*pid) && self.turn_open(receipt_id))
            .map(|(_, pid)| *pid)
    }
}

/// Feed each line of a child's run log (its stdout, redirected to `log`) to `on_line` as it
/// is written (Claude, Antigravity and pi runs), until the process exits or `on_line` returns
/// `true`: the command has seen what it waits for, the message taken when it does not wait
/// for the turn. Returns the exit status, or `None` when `on_line` ended the tail: the run
/// then goes on without this command, tracked by its pid (docs/architecture.md#local-state).
/// The caller bounds the tail by the deadline.
pub async fn tail(
    child: &mut Child,
    log: &Path,
    mut on_line: impl FnMut(&str) -> Result<bool>,
) -> Result<Option<ExitStatus>> {
    let file = tokio::fs::File::open(log)
        .await
        .map_err(|e| Error::transport(log.display(), e))?;
    let mut reader = tokio::io::BufReader::new(file);
    let mut buf = String::new();
    let mut exited = None;
    loop {
        let n = reader
            .read_line(&mut buf)
            .await
            .map_err(|e| Error::transport("read run log", e))?;
        if n > 0 {
            // A partial line is completed by the next read, unless the process is gone.
            if buf.ends_with('\n') || exited.is_some() {
                let done = !buf.trim().is_empty() && on_line(buf.trim())?;
                buf.clear();
                if done {
                    return Ok(None);
                }
            }
            continue;
        }
        // End of what has been written so far.
        if let Some(status) = exited {
            if !buf.trim().is_empty() && on_line(buf.trim())? {
                return Ok(None);
            }
            return Ok(Some(status));
        }
        match child
            .try_wait()
            .map_err(|e| Error::transport("child process", e))?
        {
            // Read once more: output written just before exit.
            Some(status) => exited = Some(status),
            None => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::Outgoing;
    use crate::model::Caller;
    use crate::store::NewIntent;

    /// Record `pid` as the child spawned for the intent `receipt_id`.
    fn record_child(store: &Store, receipt_id: &str, pid: u32) {
        let message = Outgoing {
            text: "x",
            delivered: "x",
            from: &Caller::UNKNOWN,
            depth: 0,
        };
        store
            .insert_intent(&NewIntent {
                receipt_id,
                handle: "claude:s",
                client_msg_id: receipt_id,
                message: &message,
            })
            .unwrap();
        store.insert_process(receipt_id, "claude:s", pid).unwrap();
    }

    /// A recorded child counts while its process has run at least as long as the record is
    /// old; a process that started later holds a reused pid, and a gone one is no child.
    #[tokio::test]
    async fn recorded_child_is_checked_against_pid_reuse() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = Store::memory();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let pid = child.id().unwrap();
        record_child(&store, "r", pid);
        assert_eq!(running_child(&store, "r").await.unwrap(), Some(pid));
        store.backdate_process("r", 3600);
        assert_eq!(running_child(&store, "r").await.unwrap(), None);
        child.kill().await.unwrap();
        store.backdate_process("r", 0);
        assert_eq!(running_child(&store, "r").await.unwrap(), None);
        assert_eq!(running_child(&store, "unknown").await.unwrap(), None);
    }

    /// Pruning deletes the logs past the retention whose child has exited, and such a child
    /// no longer counts as running a turn, whatever process now has its pid. The old log of
    /// a child still alive stays, and with it the turn it leaves open.
    #[test]
    fn old_run_logs_of_exited_children_are_pruned() {
        let store = Store::memory();
        let runs = Runs {
            program: "claude",
            dir: std::env::temp_dir().join(format!("runs-{}", uuid::Uuid::new_v4())),
            end_event: "result",
            ended: |_| false,
            interrupt: Signal::INT,
        };
        std::fs::create_dir_all(&runs.dir).unwrap();
        let (old, recent) = (RUN_LOG_RETENTION * 2, RUN_LOG_RETENTION / 2);
        for (receipt_id, age) in [("exited", old), ("alive", old), ("recent", recent)] {
            let log = File::create(runs.log(receipt_id)).unwrap();
            log.set_modified(std::time::SystemTime::now() - age)
                .unwrap();
        }
        // This process stands for a live child, and for the one that reuses a pid.
        let pid = std::process::id();
        record_child(&store, "alive", pid);
        runs.prune(&store);
        let running = ["exited", "alive", "recent"].map(|r| runs.running(&[(r.into(), pid)]));
        let kept = ["exited", "alive", "recent"].map(|r| runs.log(r).is_file());
        std::fs::remove_dir_all(&runs.dir).unwrap();

        assert_eq!(kept, [false, true, true]);
        assert_eq!(running, [None, Some(pid), Some(pid)]);
    }

    #[test]
    fn ps_elapsed_time() {
        assert_eq!(parse_etime("00:07"), Some(7));
        assert_eq!(parse_etime("01:02:03"), Some(3723));
        assert_eq!(parse_etime("2-01:02:03"), Some(2 * 86400 + 3723));
        assert_eq!(parse_etime(""), None);
    }

    /// Wait up to `limit` for `pid_file` to hold a spawned pid, returning it.
    async fn wait_for_pid(pid_file: &Path, limit: Duration) -> u32 {
        let start = std::time::Instant::now();
        loop {
            if let Ok(text) = std::fs::read_to_string(pid_file)
                && let Ok(pid) = text.trim().parse::<u32>()
            {
                return pid;
            }
            assert!(
                start.elapsed() < limit,
                "timed out waiting for pid file {}",
                pid_file.display()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Wait up to `limit` for `pid` to exit after kill-on-drop.
    async fn wait_until_dead(pid: u32, limit: Duration) {
        let start = std::time::Instant::now();
        while pid_alive(pid) {
            assert!(
                start.elapsed() < limit,
                "child pid {pid} is still alive after kill-on-drop"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A probe with no tighter caller deadline times out at the probe cap (both when no
    /// caller deadline is given and when the caller deadline is later than the cap) and kills
    /// its stalled child.
    #[tokio::test]
    async fn probe_times_out_at_default_cap() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let cap = Duration::from_millis(150);
        let pid_file = std::env::temp_dir().join(format!("probe-cap-{}", uuid::Uuid::new_v4()));
        let script = format!("echo $$ > '{}'; exec sleep 60", pid_file.display());
        let later = Instant::now() + Duration::from_secs(30);
        let err = probe_bounded("sh", &["-c", &script], cap, Some(later))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ProbeError::ProbeTimeout(d) if d == cap),
            "expected ProbeTimeout({cap:?}), got {err:?}"
        );
        let pid = wait_for_pid(&pid_file, Duration::from_secs(1)).await;
        let _ = std::fs::remove_file(&pid_file);
        wait_until_dead(pid, Duration::from_secs(2)).await;
    }

    /// A caller deadline earlier than `PROBE_TIMEOUT` wins, returns `ProbeError::Deadline`,
    /// and terminates the spawned child. An already-expired deadline fails without spawning.
    #[tokio::test]
    async fn probe_respects_caller_deadline_and_kills_child() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let past = Instant::now() - Duration::from_millis(1);
        let marker = std::env::temp_dir().join(format!("probe-past-{}", uuid::Uuid::new_v4()));
        let err = probe("touch", &[marker.to_str().unwrap()], Some(past))
            .await
            .unwrap_err();
        assert!(matches!(err, ProbeError::Deadline));
        assert!(!marker.exists(), "expired deadline should not spawn child");

        let pid_file = std::env::temp_dir().join(format!("probe-dl-{}", uuid::Uuid::new_v4()));
        let script = format!("echo $$ > '{}'; exec sleep 60", pid_file.display());
        let deadline = Instant::now() + Duration::from_millis(150);
        let err = probe("sh", &["-c", &script], Some(deadline))
            .await
            .unwrap_err();
        assert!(matches!(err, ProbeError::Deadline));
        let pid = wait_for_pid(&pid_file, Duration::from_secs(1)).await;
        let _ = std::fs::remove_file(&pid_file);
        wait_until_dead(pid, Duration::from_secs(2)).await;
    }

    /// Dropping an in-flight probe future (as `bounded` does on timeout) kills its child.
    #[tokio::test]
    async fn probe_kills_child_when_dropped() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let pid_file = std::env::temp_dir().join(format!("probe-drop-{}", uuid::Uuid::new_v4()));
        let script = format!("echo $$ > '{}'; exec sleep 60", pid_file.display());
        let args = ["-c", script.as_str()];
        let pid = {
            let fut = probe("sh", &args, None);
            tokio::pin!(fut);
            let pid = tokio::select! {
                _ = &mut fut => panic!("sleep 60 probe should not finish first"),
                pid = wait_for_pid(&pid_file, Duration::from_secs(2)) => pid,
            };
            assert!(pid_alive(pid));
            pid
        };
        let _ = std::fs::remove_file(&pid_file);
        wait_until_dead(pid, Duration::from_secs(2)).await;
    }
}
