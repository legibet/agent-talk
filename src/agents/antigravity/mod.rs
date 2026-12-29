//! Antigravity CLI adapter (docs/agents/antigravity.md).
//!
//! Each mutation runs one `agy -p "" --input-format stream-json --output-format stream-json`
//! process in the conversation's cwd (`--conversation <id>` for `send`) and writes one user
//! line; its stdout goes to a run log, `<state dir>/antigravity-runs/<receipt>.ndjson`,
//! which this command tails: `init` names the conversation, the `user_input` step update is
//! the acceptance and its step index the turn id, `result` ends the turn. The process keeps
//! running when the command stops observing, and its pid is recorded, as for Claude.
//!
//! History comes from Antigravity's files under `~/.gemini/antigravity-cli/`: the per-
//! conversation `brain/<id>/.system_generated/logs/transcript_full.jsonl` (lossy, see
//! `TRANSCRIPT_LOSSES`), the shared `conversation_summaries.db` (read-only) and
//! `presence/<id>.lock`, which the process that has a conversation open keeps flocked. agy
//! itself ignores that lock, so agent-talk refuses to write while it is held.
//!
//! Approvals: headless agy decides by the user's Agent Mode and permission rules, and denies
//! what would need a prompt, which ends the turn; nothing is pending and there is nothing to
//! answer. The denials arrive as `result.denied_actions` and are recorded as `denied`, each
//! with the tool step it denied.

mod run;
mod transcript;

use self::run::{Run, agent_error, args, decode, wait_init};
use self::transcript::{load, messages, preview, turn_outcome, turn_span, user_input};
use crate::agents::child::{Runs, agent_cmd, cli_version, lock, pid_alive, tail};
use crate::agents::history::{Cut, ReadPage, ReadQuery};
use crate::agents::lifecycle::{
    bounded, note_waiting, record, reject_unstarted, settle, stop_receipt, wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Base, Check, ListFilter, Operation, SendRequest, Settings, StartRequest,
    TurnRef, Wait, keyset_page,
};
use crate::model::{
    self, Approval, Error, ErrorCode, History, Loaded, Model, Observations, Outcome, Page,
    Progress, Result, Role, Session, SessionState, TurnStatus,
};
use crate::store::{NewIntent, Store};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use rustix::process::Signal;
use serde_json::json;
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::Duration;
use tokio::process::Child;
use tokio::time::Instant;

/// Why agent-talk refuses a second writer (docs/agents/antigravity.md#writers-and-liveness).
const SECOND_WRITER: &str = "agy has no lock between writers: a second process on the same conversation overwrites its steps by index and silently drops messages";

/// What the transcript cannot show, attached to every turn derived from it.
const TRANSCRIPT_LOSSES: &str = "steps that never ran and some interrupted steps are absent, a tool step written as RUNNING is never updated, long tool output is cut, steps a TUI rewind removed stay, and two writers or a rewind leave duplicate step indices";

pub struct Antigravity<'a> {
    store: &'a Store,
    /// `~/.gemini/antigravity-cli`
    dir: PathBuf,
    /// `<state dir>/antigravity-runs`
    runs: Runs,
}

fn handle(id: &str) -> String {
    format!("antigravity:{id}")
}

/// Conversation ids are UUIDs; anything else is refused before it reaches a path.
fn check_id(id: &str) -> Result<()> {
    uuid::Uuid::parse_str(id).map(|_| ()).map_err(|_| {
        Error::new(
            ErrorCode::Precondition,
            format!("invalid Antigravity conversation id {id}; expected a UUID"),
        )
    })
}

/// Whether the run log has the `result` that ends its turn.
fn ended(log: &Path) -> bool {
    Run::from_log(log).result.is_some()
}

/// What this command observes of the `agy -p` run it started.
struct RunWatch {
    receipt_id: String,
    run: Run,
}

impl RunWatch {
    /// Apply one run-log line, accepting the receipt on the user step. Whether agy has
    /// taken the message.
    fn on_event(&mut self, store: &Store, line: &str) -> Result<bool> {
        let ev = match decode(line) {
            Ok(ev) => ev,
            Err(e) => {
                tracing::warn!("undecodable line from agy ({e}): {line}");
                return Ok(self.run.taken());
            }
        };
        let accepted = self.run.taken();
        self.run.apply(ev);
        if !accepted && let Some(t) = self.run.turn_id() {
            store.accept(&self.receipt_id, None, Some(&t), None)?;
        }
        Ok(self.run.taken())
    }
}

/// Guards an `agy` child spawned during `Antigravity::start` before `execute` records its
/// pid in `store.db`. Because `Runs::spawn` disables `kill_on_drop` so detached runs survive
/// Ctrl-C, any error or cancellation before `execute` must terminate the child explicitly.
struct StartupChild(Option<Child>);

impl StartupChild {
    fn new(child: Child) -> Self {
        Self(Some(child))
    }

    fn child_mut(&mut self) -> &mut Child {
        self.0.as_mut().expect("startup child already taken")
    }

    /// Close stdin, terminate the child, and reap it. Safe to call after `try_wait` already
    /// observed the child's exit.
    async fn kill(mut self) {
        if let Some(child) = self.0.as_mut() {
            drop(child.stdin.take());
            let _ = child.kill().await;
        }
        self.0 = None;
    }

    /// Disarm the guard and hand the child to `Antigravity::execute`.
    fn into_inner(mut self) -> Child {
        self.0.take().expect("startup child already taken")
    }
}

impl Drop for StartupChild {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            drop(child.stdin.take());
            let _ = child.start_kill();
        }
    }
}

/// One row of `conversation_summaries.db`.
struct Summary {
    id: String,
    title: String,
    /// `YYYY-MM-DD HH:MM:SS.ffffff+00:00`; sorts as text.
    modified: String,
    cwd: Option<String>,
    /// CASCADE_RUN_STATUS_IDLE | CASCADE_RUN_STATUS_RUNNING, or empty (the column's default,
    /// which some rows hold).
    status: String,
}

/// The summary status during a turn; a killed run may leave it
/// (docs/agents/antigravity.md#writers-and-liveness).
const RUNNING: &str = "CASCADE_RUN_STATUS_RUNNING";
/// docs/agents/antigravity.md#limitations
const NO_FORK: &str =
    "Antigravity forks omit inherited messages from the transcripts agent-talk reads";

/// How long after a turn's process freed the presence lock the status can still say RUNNING,
/// with a margin (docs/agents/antigravity.md#sending-and-turn-end).
const STATUS_LAG: Duration = Duration::from_millis(200);

const SUMMARY_COLUMNS: &str = "conversation_id, title, last_modified_time, workspace_uris, status";

fn summary_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Summary> {
    let uris: String = row.get(3)?;
    let cwd = serde_json::from_str::<Vec<String>>(&uris)
        .ok()
        .and_then(|u| u.first().and_then(|u| uri_path(u)));
    Ok(Summary {
        id: row.get(0)?,
        title: row.get(1)?,
        modified: row.get(2)?,
        cwd,
        status: row.get(4)?,
    })
}

/// `file:///a/b%20c` → `/a/b c` (agy percent-encodes the workspace URIs).
fn uri_path(uri: &str) -> Option<String> {
    let path = uri.strip_prefix("file://")?.as_bytes();
    let mut out = Vec::with_capacity(path.len());
    let mut i = 0;
    while i < path.len() {
        let hex = path
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (path[i], hex) {
            (b'%', Some(b)) => {
                out.push(b);
                i += 3;
            }
            (c, _) => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

impl<'a> Antigravity<'a> {
    pub fn new(store: &'a Store) -> Self {
        let home = std::env::home_dir().unwrap_or_default();
        Antigravity {
            store,
            dir: home.join(".gemini/antigravity-cli"),
            // SIGINT ends the turn with a `result` whose `finished_reason` is `interrupted`
            // (docs/agents/antigravity.md#sending-and-turn-end).
            runs: Runs::new("agy", "antigravity", "result", ended, Signal::INT),
        }
    }

    fn transcript_path(&self, id: &str) -> PathBuf {
        self.dir
            .join("brain")
            .join(id)
            .join(".system_generated/logs/transcript_full.jsonl")
    }

    /// `conversation_summaries.db`, read-only in place; `None` when agy never ran.
    fn summaries_db(&self) -> Result<Option<Connection>> {
        let path = self.dir.join("conversation_summaries.db");
        if !path.is_file() {
            return Ok(None);
        }
        let db = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| Error::transport(path.display(), e))?;
        Ok(Some(db))
    }

    /// Every summary row, in no order.
    fn summaries(&self) -> Result<Vec<Summary>> {
        let Some(db) = self.summaries_db()? else {
            return Ok(Vec::new());
        };
        let rows = db
            .prepare(&format!(
                "SELECT {SUMMARY_COLUMNS} FROM conversation_summaries"
            ))
            .and_then(|mut stmt| stmt.query_map([], summary_row)?.collect())
            .map_err(|e| Error::transport("conversation_summaries.db", e))?;
        Ok(rows)
    }

    fn summary(&self, id: &str) -> Result<Option<Summary>> {
        let Some(db) = self.summaries_db()? else {
            return Ok(None);
        };
        let row = db
            .query_row(
                &format!(
                    "SELECT {SUMMARY_COLUMNS} FROM conversation_summaries WHERE conversation_id = ?1"
                ),
                [id],
                summary_row,
            )
            .optional()
            .map_err(|e| Error::transport("conversation_summaries.db", e))?;
        Ok(row)
    }

    /// `send` runs in the conversation's workspace and `read` reads its transcript, so both
    /// require the conversation's database or summary row first.
    fn require_conversation(&self, id: &str) -> Result<Option<Summary>> {
        let summary = self.summary(id)?;
        let db = self.dir.join("conversations").join(format!("{id}.db"));
        if summary.is_none() && !db.is_file() {
            return Err(Error::new(
                ErrorCode::Precondition,
                format!(
                    "no Antigravity conversation {} ({} and its summary row are absent)",
                    handle(id),
                    db.display()
                ),
            ));
        }
        Ok(summary)
    }

    /// The directory a `send` runs agy in. agy makes its process cwd the conversation's
    /// workspace, so one is never picked silently: the cwd agent-talk started the
    /// conversation in, else the summary's workspace while it exists.
    fn conversation_cwd(&self, h: &str, summary: Option<Summary>) -> Result<String> {
        let owned = self.store.owned_cwd(h)?;
        match owned.or_else(|| summary.and_then(|s| s.cwd)) {
            Some(c) if Path::new(&c).is_dir() => Ok(c),
            Some(c) => Err(Error::new(
                ErrorCode::Precondition,
                format!(
                    "the conversation's workspace {c} no longer exists; agy would run it elsewhere"
                ),
            )),
            None => Err(Error::new(
                ErrorCode::Precondition,
                "conversation_summaries.db records no workspace for this conversation",
            )),
        }
    }

    /// Whether some process has the conversation open: a non-blocking flock on
    /// `presence/<id>.lock` fails while agy (TUI or `-p`) holds it. An absent file is
    /// unheld; any other failure is an error, never "held".
    fn presence_held(&self, id: &str) -> Result<bool> {
        let path = self.dir.join("presence").join(format!("{id}.lock"));
        let f = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(Error::transport(path.display(), e)),
        };
        // Released when `f` is dropped.
        match f.try_lock() {
            Ok(()) => Ok(false),
            Err(TryLockError::WouldBlock) => Ok(true),
            Err(TryLockError::Error(e)) => Err(Error::transport(path.display(), e)),
        }
    }

    /// Refuse while anything else has the conversation open. agent-talk's own children are
    /// classified by its `processes` table; flock does not name the holder.
    fn refuse_live(&self, id: &str) -> Result<()> {
        if let Some(pid) = self.runs.running(&self.store.processes(&handle(id))?) {
            return Err(Error::new(
                ErrorCode::Locked,
                format!(
                    "an agy process started by another agent-talk command (pid {pid}) is still running {}; {SECOND_WRITER}",
                    handle(id)
                ),
            ));
        }
        if self.presence_held(id)? {
            return Err(Error::new(
                ErrorCode::ForeignLive,
                format!(
                    "{} is open in an agy process agent-talk did not start (a TUI or another agy -p; its presence lock is held, and flock does not name the holder); {SECOND_WRITER}, so agent-talk only reads this conversation",
                    handle(id)
                ),
            ));
        }
        Ok(())
    }

    /// What the run log of a run that is over (a `result`, or the process gone) means:
    /// without a user step agy never took the message and the receipt is `rejected` with
    /// agy's error (docs/architecture.md#adapters); without a `result` the turn `failed`
    /// when the process exited unsuccessfully, else its outcome is unknown; otherwise the
    /// turn is the `result`, and its denials are recorded. `status` is known when this
    /// command saw the process exit.
    fn finished(
        &self,
        h: &str,
        receipt_id: &str,
        run: &Run,
        status: Option<ExitStatus>,
    ) -> Result<(model::Turn, Vec<Approval>)> {
        let Some(turn_id) = run.turn_id() else {
            let e = agent_error(&self.runs, receipt_id, run, status);
            let e = Error::from_agent(ErrorCode::Precondition, e);
            return Err(reject_unstarted(self.store, receipt_id, e));
        };
        let Some(turn) = run.turn(h.to_string()) else {
            let turn =
                self.runs
                    .exited_turn(self.store, receipt_id, h.to_string(), turn_id, status)?;
            return Ok((turn, Vec::new()));
        };
        let approvals = run.denials(h, receipt_id);
        for a in &approvals {
            record(self.store, a);
        }
        Ok((turn, approvals))
    }

    /// A live agy process can stop writing events while the transcript advances.
    /// A reply there can still be interim (docs/agents/antigravity.md#sending-and-turn-end).
    fn note_reply(&self, id: &str, mut e: Error) -> Error {
        if e.code == ErrorCode::Timeout
            && let Some(turn) = e.receipt.as_ref().and_then(|r| r.turn_id.as_deref())
            && let Ok(lines) = load(&self.transcript_path(id))
            && let Some(start) = user_input(&lines, turn)
        {
            let (end, _) = turn_span(&lines, start);
            if let (TurnStatus::Completed, Some(_)) = turn_outcome(&lines[start..end]) {
                e.message = format!(
                    "{}. The transcript shows a reply for turn {turn}. Use read to inspect it now. Background work can still change the answer.",
                    e.message
                );
            }
        }
        e
    }

    /// Write the message, close stdin, and observe the run to its `result`, until `deadline`
    /// or Ctrl-C, or without a deadline until agy took the message; the process keeps
    /// running after that, tracked by its pid. Then settle the receipt. The caller holds the
    /// conversation lock.
    async fn execute(
        &self,
        id: &str,
        mut child: Child,
        mut watch: RunWatch,
        prompt: &str,
        deadline: Option<Instant>,
    ) -> Result<Outcome> {
        let h = handle(id);
        let log = self.runs.log(&watch.receipt_id);
        if let Some(pid) = child.id() {
            self.store.insert_process(&watch.receipt_id, &h, pid)?;
        }
        let line = json!({"event": "user", "message": {"content": prompt}}).to_string();
        let mut approvals = Vec::new();
        let work = async {
            self.runs
                .deliver(&mut child, format!("{line}\n").as_bytes())
                .await?;
            // Without a deadline the command returns once agy took the message.
            let Some(status) = tail(&mut child, &log, |l| {
                Ok(watch.on_event(self.store, l)? && deadline.is_none())
            })
            .await?
            else {
                return Ok(None);
            };
            let (turn, denied) = self.finished(&h, &watch.receipt_id, &watch.run, Some(status))?;
            approvals = denied;
            Ok(Some(turn))
        };
        let res = bounded(deadline, work).await;
        settle(
            self.store,
            h,
            res,
            Some(&watch.receipt_id),
            approvals,
            Progress::Running,
        )
        .map_err(|e| self.note_reply(id, e))
    }

    /// A turn agent-talk did not run (or whose run log is gone), from the transcript
    /// (docs/agents/antigravity.md#sending-and-turn-end): the USER_INPUT `turn_id` must
    /// exist, and `foreign_end` decides.
    fn foreign_turn(&self, id: &str, turn_id: &str) -> Result<Foreign> {
        // Presence before the transcript: a transcript read after the lock's holder let go
        // has all that holder wrote. Its error matters only for a turn the transcript does
        // not close.
        let held = self.presence_held(id);
        let lines = load(&self.transcript_path(id))?;
        let Some(start) = user_input(&lines, turn_id) else {
            return Err(Error::new(
                ErrorCode::Precondition,
                format!(
                    "turn {turn_id} is not a USER_INPUT step in the transcript of {}",
                    handle(id)
                ),
            ));
        };
        let (end, closed) = turn_span(&lines, start);
        let span = &lines[start..end];
        // The presence lock and the summary count only while no later USER_INPUT closes
        // the turn.
        let (held, status) = if closed {
            (false, String::new())
        } else {
            (
                held?,
                self.summary(id)?.map(|s| s.status).unwrap_or_default(),
            )
        };
        let (transcript_status, text) = turn_outcome(span);
        let turn = model::Turn {
            handle: handle(id),
            turn_id: turn_id.to_string(),
            status: transcript_status,
            error: None,
            final_text: text.map(str::to_owned),
            duration_ms: None,
            basis: None,
        };
        Ok(foreign_end(turn, closed, held, &status))
    }
}

/// Where a turn agent-talk did not run stands.
enum Foreign {
    /// Still open: what the check is waiting for.
    Open(String),
    Ended(model::Turn),
}

/// The rule for a turn agent-talk did not run
/// (docs/agents/antigravity.md#sending-and-turn-end), setting `turn`'s status and basis. A
/// later USER_INPUT ends it (`closed`). Otherwise it is open while some process holds the
/// presence lock. A canceled response records an interruption. A reply completes the turn
/// if it is bounded or the summary does not say RUNNING. This is best effort since
/// `agy acp` holds no lock (docs/agents/antigravity.md#limitations).
fn foreign_end(mut turn: model::Turn, closed: bool, held: bool, status: &str) -> Foreign {
    if !closed && held {
        return Foreign::Open(format!(
            "transcript-derived: waiting for a later USER_INPUT or for the presence lock to be released (held by some agy process; summary status {status:?})"
        ));
    }
    let basis = if turn.status == TurnStatus::Interrupted {
        "transcript-derived: the turn ends with a CANCELED response".into()
    } else if closed {
        "transcript-derived: a later USER_INPUT exists".into()
    } else if turn.status == TurnStatus::Completed && status != RUNNING {
        format!(
            "transcript-derived, best effort: the turn ends with a reply without tool calls, no process holds the presence lock and the summary status is {status:?}"
        )
    } else {
        let ending = if turn.status == TurnStatus::Completed {
            "ends with a reply"
        } else {
            "does not end with a reply"
        };
        turn.status = TurnStatus::Unknown;
        format!(
            "transcript-derived: no process holds the presence lock, the summary status is {status:?} (a killed run may leave RUNNING) and the transcript {ending} (a denied tool ends the turn without a reply)"
        )
    };
    turn.basis = Some(format!(
        "{basis}; the transcript is lossy: {TRANSCRIPT_LOSSES}"
    ));
    Foreign::Ended(turn)
}

/// A conversation's `ls` state and `loaded` (docs/agents/antigravity.md#writers-and-liveness):
/// from agent-talk's own child when one runs it, else from the presence lock (`None` when it
/// could not be checked) and whether the summary status is RUNNING. The status alone proves
/// neither: a killed run leaves RUNNING with the lock released, until the next process that
/// opens the conversation resets it shortly after taking the lock, and that reset also
/// hits a turn another process runs in it, until its next step.
fn session_state(own_run: bool, held: Option<bool>, running: bool) -> (SessionState, Loaded) {
    let state = match (own_run, held, running) {
        (true, ..) | (false, Some(true), true) => SessionState::Running,
        (false, Some(false), false) => SessionState::Idle,
        (false, ..) => SessionState::Unknown,
    };
    let loaded = match (own_run, held) {
        (true, _) | (_, Some(true)) => Loaded::Yes,
        (false, Some(false)) => Loaded::No,
        (false, None) => Loaded::Unknown,
    };
    (state, loaded)
}

/// The `--effort` levels agy accepts (`agy --help`).
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

/// `agy models` output: one line per model and effort, `gemini-4-neon-low\tGemini 4 Neon
/// (Low)`. `--model` takes the alias before the effort suffix, with that `--effort`
/// (docs/agents/antigravity.md#interface), so the lines fold into the alias with its efforts.
/// A line whose parentheses name no effort level (`gemini-pro-orchestrator-neon\tOrchestrator
/// (Neon)`) is a model of its own that takes no `--effort`.
fn parse_models(out: &str) -> Vec<Model> {
    let mut models: Vec<Model> = Vec::new();
    for line in out.lines() {
        let Some((id, name)) = line.split_once('\t') else {
            continue;
        };
        let effort = name
            .trim()
            .rsplit_once(" (")
            .and_then(|(_, e)| e.strip_suffix(')'))
            .map(str::to_lowercase)
            .filter(|e| EFFORTS.contains(&e.as_str()));
        let alias = effort
            .as_deref()
            .and_then(|e| id.strip_suffix(e)?.strip_suffix('-'));
        let (id, efforts) = match (alias, effort) {
            (Some(alias), Some(effort)) => (alias, vec![effort]),
            _ => (id, Vec::new()),
        };
        match models.iter_mut().find(|m| m.id == id) {
            Some(m) => m.efforts.extend(efforts),
            None => models.push(Model {
                id: id.into(),
                efforts,
            }),
        }
    }
    models
}

impl Agent for Antigravity<'_> {
    async fn models(&self) -> Result<Vec<Model>> {
        let out = agent_cmd("agy")
            .arg("models")
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .map_err(|e| Error::transport("cannot run `agy models`", e))?;
        if !out.status.success() {
            return Err(Error::new(
                ErrorCode::Transport,
                format!(
                    "`agy models` failed: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                ),
            ));
        }
        Ok(parse_models(&String::from_utf8_lossy(&out.stdout)))
    }

    async fn status(&self) -> AgentStatus {
        let version = cli_version("agy").await;
        let cli: Check = version.as_ref().map(|_| ()).map_err(String::clone);
        let store: Check = if self.dir.is_dir() {
            Ok(())
        } else {
            Err(format!("{} does not exist", self.dir.display()))
        };
        AgentStatus {
            agent: "antigravity",
            version: version.ok(),
            shared: None,
            operations: vec![
                Operation::new("ls", &store),
                Operation::new("new", &cli),
                Operation::new("send", &cli),
                Operation::new("read", &store),
                Operation::new("wait", &Ok(())),
                Operation::new("stop", &Ok(())),
                Operation::new(
                    "steer",
                    &Err(
                        "agy -p, which agent-talk runs, cannot add a message to a running turn"
                            .into(),
                    ),
                ),
                Operation::new(
                    "name",
                    &Err("Antigravity CLI can name a conversation only in its TUI".into()),
                ),
                Operation::new("fork", &Err(NO_FORK.into())),
            ],
        }
    }

    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>> {
        let mut rows: Vec<Summary> = self
            .summaries()?
            .into_iter()
            .filter(|r| filter.cwd.is_none() || r.cwd.as_deref() == filter.cwd)
            .collect();
        let next_cursor = keyset_page(&mut rows, limit, cursor, |r| (&r.modified, &r.id))?;
        let mut items = Vec::new();
        for row in rows {
            let h = handle(&row.id);
            let owned = self.store.is_owned(&h)?;
            let own_run = self.runs.running(&self.store.processes(&h)?).is_some();
            // A lock error leaves this row unknown rather than failing the whole listing
            // (`send` treats it as fatal).
            let held = self.presence_held(&row.id).ok();
            let (state, loaded) = session_state(own_run, held, row.status == RUNNING);
            let (has_history, first_prompt) = preview(&self.transcript_path(&row.id));
            items.push(Session {
                handle: h,
                agent: "antigravity",
                cwd: row.cwd,
                name: (!row.title.is_empty()).then_some(row.title),
                preview: first_prompt,
                observations: Observations {
                    history: if has_history {
                        History::Visible
                    } else {
                        History::Absent
                    },
                    loaded,
                    origin: if owned { "agent-talk" } else { "antigravity" }.into(),
                },
                state,
                owned,
                id: row.id,
            });
        }
        Ok(Page { items, next_cursor })
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        let Base::Dir(cwd) = req.base else {
            return Err(Error::new(ErrorCode::Unsupported, NO_FORK));
        };
        if req.name.is_some() {
            return Err(Error::new(
                ErrorCode::Unsupported,
                "Antigravity has no title interface outside its TUI (/rename); start without a name",
            ));
        }
        let receipt_id = uuid::Uuid::new_v4().to_string();
        let args = args(None, req.settings);
        // No intent yet, so a spawn failure has no receipt to settle.
        let mut child = StartupChild::new(self.runs.spawn(
            self.store,
            agent_cmd("agy").args(&args),
            cwd,
            &receipt_id,
        )?);
        // The conversation id exists only once agy reports it; the intent is written then,
        // before the message is.
        let id = match bounded(
            deadline,
            wait_init(child.child_mut(), &self.runs, &receipt_id),
        )
        .await
        {
            Ok(id) => id,
            Err(mut e) => {
                child.kill().await;
                if matches!(e.code, ErrorCode::Timeout | ErrorCode::Interrupted) {
                    e.message = format!(
                        "agy did not report a conversation id before the deadline; no message was sent (agy may leave an empty conversation; run log {})",
                        self.runs.log(&receipt_id).display()
                    );
                }
                return Err(e);
            }
        };
        // The id reaches the lock and brain paths.
        let _lock = match (|| -> Result<_> {
            check_id(&id)?;
            let h = handle(&id);
            let lock = lock(&h, SECOND_WRITER)?;
            self.store.insert_owned(&h, cwd, req.settings)?;
            self.store.insert_intent(&NewIntent {
                receipt_id: &receipt_id,
                handle: &h,
                // No client message id reaches agy; the receipt id stands in.
                client_msg_id: &receipt_id,
                message: &req.message,
            })?;
            Ok(lock)
        })() {
            Ok(lock) => lock,
            Err(e) => {
                child.kill().await;
                return Err(e);
            }
        };
        let watch = RunWatch {
            receipt_id,
            run: Run::default(),
        };
        self.execute(
            &id,
            child.into_inner(),
            watch,
            req.message.delivered,
            deadline,
        )
        .await
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        check_id(id)?;
        let h = handle(id);
        let summary = self.require_conversation(id)?;
        let _lock = lock(&h, SECOND_WRITER)?;
        self.refuse_live(id)?;
        let cwd = self.conversation_cwd(&h, summary)?;
        // A resumed conversation keeps none of its settings, so they all pass again.
        let args = args(Some(id), req.settings.unwrap_or(&Settings::default()));
        let receipt_id = uuid::Uuid::new_v4().to_string();
        self.store.insert_intent(&NewIntent {
            receipt_id: &receipt_id,
            handle: &h,
            client_msg_id: &receipt_id,
            message: &req.message,
        })?;
        let child = self
            .runs
            .spawn(self.store, agent_cmd("agy").args(&args), &cwd, &receipt_id)
            .map_err(|e| reject_unstarted(self.store, &receipt_id, e))?;
        let watch = RunWatch {
            receipt_id,
            run: Run::default(),
        };
        self.execute(id, child, watch, req.message.delivered, deadline)
            .await
    }

    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage> {
        check_id(id)?;
        self.require_conversation(id)?;
        let h = handle(id);
        let lines = load(&self.transcript_path(id))?;
        let mut cut = Cut::local(q, messages(&lines), lines.len())?;
        for (_, m) in &mut cut.messages {
            if m.role == Role::User && m.from.is_none() {
                m.from = self.store.sender_by_turn(&h, &m.turn_id)?;
            }
        }
        let raw = lines[cut.records.clone()].iter().map(|l| l.raw.clone());
        Ok(cut.into_page(raw.collect()))
    }

    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        check_id(id)?;
        let h = handle(id);
        let (turn_id, receipt) = match target {
            TurnRef::Turn(t) => (Some(t.clone()), self.store.receipt_by_turn(&h, t)?),
            TurnRef::Receipt(r) => {
                let rec = wait_receipt(self.store, &h, r)?;
                (rec.turn_id.clone(), Some(rec))
            }
        };
        self.require_conversation(id)?;
        // The sending command stopped observing before the user step: accept the receipt
        // here, once, when the run log shows it.
        let mut unaccepted = receipt.as_ref().is_some_and(|r| r.turn_id.is_none());
        let receipt_id = receipt.map(|r| r.receipt_id);
        let run_log = receipt_id.as_deref().map(|r| (r, self.runs.log(r)));
        // What the last poll was waiting for, reported at the deadline.
        let mut waiting_for = String::new();
        let work = async {
            loop {
                // 1. Own run: its log is authoritative.
                if let Some((r, log)) = &run_log
                    && log.is_file()
                {
                    // Liveness before the log: once the process is gone, the log read
                    // after that is complete.
                    let pid = self.store.process(r)?.filter(|&p| pid_alive(p));
                    let run = Run::from_log(log);
                    if unaccepted && let Some(t) = run.turn_id() {
                        self.store.accept(r, None, Some(&t), None)?;
                        unaccepted = false;
                    }
                    if run.result.is_some() || pid.is_none() {
                        // This command did not start the process: no exit code.
                        return self.finished(&h, r, &run, None);
                    }
                    waiting_for = format!(
                        "waiting for the result event of the agy process agent-talk started (pid {})",
                        pid.unwrap_or_default()
                    );
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    continue;
                }
                // 2. Anything else: the transcript rule.
                let Some(t) = &turn_id else {
                    return Err(Error::new(
                        ErrorCode::Precondition,
                        "the receipt has no turn id and no run log; its outcome cannot be recovered",
                    ));
                };
                let mut end = self.foreign_turn(id, t)?;
                // agy writes IDLE a moment after it frees the lock, so an unknown end is
                // observed once more (docs/agents/antigravity.md#sending-and-turn-end).
                if matches!(&end, Foreign::Ended(turn) if turn.status == TurnStatus::Unknown) {
                    tokio::time::sleep(STATUS_LAG).await;
                    end = self.foreign_turn(id, t)?;
                }
                match end {
                    Foreign::Ended(turn) => return Ok((turn, Vec::new())),
                    Foreign::Open(w) => waiting_for = w,
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let (res, approvals) = match bounded(Some(deadline), work).await {
            Ok((turn, approvals)) => (Ok(Some(turn)), approvals),
            Err(e) => (Err(note_waiting(e, &waiting_for)), Vec::new()),
        };
        settle(
            self.store,
            h,
            res,
            receipt_id.as_deref(),
            approvals,
            Progress::Running,
        )
        .map_err(|e| self.note_reply(id, e))
    }

    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()> {
        check_id(id)?;
        let receipt = stop_receipt(self.store, &handle(id), target)?;
        self.runs.stop(self.store, &receipt).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run that never took the message rejects its receipt; one that took it but has no
    /// `result` failed when the process exited unsuccessfully, else its outcome is unknown.
    #[test]
    fn finished_runs() {
        use crate::agents::Outgoing;
        use crate::model::{Caller, ReceiptState};
        use std::os::unix::process::ExitStatusExt;

        let store = Store::memory();
        let agy = Antigravity::new(&store);
        let receipt_id = uuid::Uuid::new_v4().to_string();
        let message = Outgoing {
            text: "x",
            delivered: "x",
            from: &Caller::UNKNOWN,
            depth: 0,
        };
        store
            .insert_intent(&NewIntent {
                receipt_id: &receipt_id,
                handle: "antigravity:x",
                client_msg_id: &receipt_id,
                message: &message,
            })
            .unwrap();
        let mut run = Run::default();
        let exit = |code| Some(ExitStatus::from_raw(code << 8));

        let e = agy
            .finished("antigravity:x", &receipt_id, &run, exit(1))
            .unwrap_err();
        assert_eq!(e.code, ErrorCode::Precondition);
        let state = store.receipt(&receipt_id).unwrap().unwrap().state;
        assert_eq!(state, ReceiptState::Rejected);

        let user =
            r#"{"event":"step_update","step_update":{"step_index":0,"step_type":"user_input"}}"#;
        run.apply(decode(user).unwrap());
        let status = |exit| {
            let (turn, _) = agy.finished("antigravity:x", "r", &run, exit).unwrap();
            assert_eq!(turn.turn_id, "0");
            turn.status
        };
        assert_eq!(status(exit(1)), TurnStatus::Failed);
        assert_eq!(status(exit(0)), TurnStatus::Unknown);
        // `wait` did not see the process exit.
        assert_eq!(status(None), TurnStatus::Unknown);
    }

    /// The decision table of a turn agent-talk did not run.
    #[test]
    fn foreign_turn_rule() {
        use TurnStatus::{Completed, Interrupted, Unknown};

        const IDLE: &str = "CASCADE_RUN_STATUS_IDLE";
        let end = |closed, transcript_status, held, status| {
            let turn = model::Turn {
                handle: "antigravity:x".into(),
                turn_id: "0".into(),
                status: transcript_status,
                error: None,
                final_text: None,
                duration_ms: None,
                basis: None,
            };
            match foreign_end(turn, closed, held, status) {
                Foreign::Ended(t) => Some(t.status),
                Foreign::Open(_) => None,
            }
        };
        // A later USER_INPUT ends the turn, whoever holds the lock.
        assert_eq!(end(true, Completed, true, RUNNING), Some(Completed));
        assert_eq!(end(true, Interrupted, true, RUNNING), Some(Interrupted));
        assert_eq!(end(true, Unknown, false, ""), Some(Unknown));
        // Open while some process holds the presence lock.
        assert_eq!(end(false, Completed, true, IDLE), None);
        assert_eq!(end(false, Interrupted, true, IDLE), None);
        // The lock is free: a reply completes it unless the summary says RUNNING.
        assert_eq!(end(false, Completed, false, IDLE), Some(Completed));
        assert_eq!(end(false, Completed, false, ""), Some(Completed));
        assert_eq!(end(false, Completed, false, RUNNING), Some(Unknown));
        assert_eq!(end(false, Interrupted, false, RUNNING), Some(Interrupted));
        assert_eq!(end(false, Unknown, false, IDLE), Some(Unknown));
    }

    #[tokio::test]
    async fn canceled_foreign_reply_stays_with_its_turn() {
        use crate::model::Phase;
        use std::fs;
        use std::io::Write;

        let store = Store::memory();
        let mut agy = Antigravity::new(&store);
        let id = uuid::Uuid::new_v4().to_string();
        agy.dir = std::env::temp_dir().join(format!("agy-{id}"));
        let db = agy.dir.join("conversations").join(format!("{id}.db"));
        fs::create_dir_all(db.parent().unwrap()).unwrap();
        File::create(db).unwrap();
        let transcript = agy.transcript_path(&id);
        fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        // agy 1.6.1 records a streamed reply that SIGINT cut off as CANCELED.
        fs::write(
            &transcript,
            r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Count to 4000"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"Starting now"}
{"step_index":2,"source":"MODEL","type":"PLANNER_RESPONSE","status":"CANCELED","content":"1\n2\n3"}
"#,
        )
        .unwrap();
        let wait = async |step: &str| {
            agy.wait(
                &id,
                &TurnRef::Turn(step.to_owned()),
                Instant::now() + Duration::from_secs(3),
            )
            .await
            .unwrap()
            .turn
            .unwrap()
        };
        let interrupted = wait("0").await;
        fs::OpenOptions::new()
            .append(true)
            .open(&transcript)
            .unwrap()
            .write_all(
                br#"{"step_index":3,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","content":"Say OK"}
{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"OK"}
"#,
            )
            .unwrap();
        let earlier = wait("0").await;
        let next = wait("3").await;
        let query = ReadQuery {
            limit: 10,
            cursor: None,
            all: false,
        };
        let chat = agy.read(&id, &query).await.unwrap().messages.items;
        let all = agy
            .read(&id, &ReadQuery { all: true, ..query })
            .await
            .unwrap()
            .messages
            .items;
        fs::remove_dir_all(&agy.dir).unwrap();

        for turn in [interrupted, earlier] {
            assert_eq!(turn.status, TurnStatus::Interrupted);
            assert_eq!(turn.final_text.as_deref(), Some("1\n2\n3"));
        }
        assert_eq!(next.status, TurnStatus::Completed);
        assert_eq!(next.final_text.as_deref(), Some("OK"));
        assert_eq!(
            chat.iter().map(|m| m.text.as_str()).collect::<Vec<_>>(),
            ["Count to 4000", "Say OK", "OK"]
        );
        let partial = all.iter().find(|m| m.text == "1\n2\n3").unwrap();
        assert_eq!(
            (partial.turn_id.as_str(), partial.phase),
            ("0", Phase::Commentary)
        );
    }

    #[test]
    fn session_states() {
        use {Loaded as L, SessionState as S};
        assert_eq!(
            session_state(true, Some(false), false),
            (S::Running, L::Yes)
        );
        assert_eq!(session_state(true, None, false), (S::Running, L::Yes));
        assert_eq!(session_state(false, Some(true), true), (S::Running, L::Yes));
        // An idle TUI, or a running turn whose status another process reset on opening it.
        assert_eq!(
            session_state(false, Some(true), false),
            (S::Unknown, L::Yes)
        );
        // A killed run leaves RUNNING with the lock released.
        assert_eq!(session_state(false, Some(false), true), (S::Unknown, L::No));
        assert_eq!(session_state(false, Some(false), false), (S::Idle, L::No));
        assert_eq!(session_state(false, None, false), (S::Unknown, L::Unknown));
    }

    #[test]
    fn models_fold_efforts_into_aliases() {
        // Literal `agy models` stdout (agy 1.5.21).
        let out = "gemini-4-neon-high\tGemini 4 Neon (High)\ngemini-4-neon-xhigh\tGemini 4 Neon (XHigh)\ngemini-4-neon-medium\tGemini 4 Neon (Medium)\ngemini-4-neon-low\tGemini 4 Neon (Low)\ngemini-4-carbon-medium\tGemini 4 Carbon (Medium)\ngemini-4-carbon-high\tGemini 4 Carbon (High)\ngemini-4-carbon-low\tGemini 4 Carbon (Low)\ngemini-4-hydrogen-high\tGemini 4 Hydrogen (High)\ngemini-4-hydrogen-xhigh\tGemini 4 Hydrogen (XHigh)\ngemini-4-hydrogen-medium\tGemini 4 Hydrogen (Medium)\ngemini-4-hydrogen-low\tGemini 4 Hydrogen (Low)\ngemini-pro-orchestrator-neon\tOrchestrator (Neon)\ngemini-pro-orchestrator\tOrchestrator (Carbon)\ngemini-pro-orchestrator-argon\tOrchestrator (Argon)\nclaude-opus-5-5-low\tClaude Opus 5.5 (Low)\nclaude-opus-5-5-medium\tClaude Opus 5.5 (Medium)\nclaude-opus-5-5-high\tClaude Opus 5.5 (High)\nclaude-sonnet-5-5-low\tClaude Sonnet 5.5 (Low)\nclaude-sonnet-5-5-medium\tClaude Sonnet 5.5 (Medium)\nclaude-sonnet-5-5-high\tClaude Sonnet 5.5 (High)\n";
        let models: Vec<(String, Vec<String>)> = parse_models(out)
            .into_iter()
            .map(|m| (m.id, m.efforts))
            .collect();
        let row = |id: &str, efforts: &[&str]| {
            (
                id.to_string(),
                efforts.iter().map(ToString::to_string).collect(),
            )
        };
        assert_eq!(
            models,
            [
                row("gemini-4-neon", &["high", "xhigh", "medium", "low"]),
                row("gemini-4-carbon", &["medium", "high", "low"]),
                row("gemini-4-hydrogen", &["high", "xhigh", "medium", "low"]),
                row("gemini-pro-orchestrator-neon", &[]),
                row("gemini-pro-orchestrator", &[]),
                row("gemini-pro-orchestrator-argon", &[]),
                row("claude-opus-5-5", &["low", "medium", "high"]),
                row("claude-sonnet-5-5", &["low", "medium", "high"]),
            ]
        );
    }

    #[test]
    fn workspace_uri_is_decoded() {
        assert_eq!(
            uri_path("file:///Users/me/projects/dir%20with%20space").as_deref(),
            Some("/Users/me/projects/dir with space")
        );
        assert_eq!(uri_path("/no/scheme"), None);
    }

    /// Explicit cleanup terminates and reaps a live startup child, and is a safe no-op if
    /// the child already exited and was reaped by `try_wait`.
    #[tokio::test]
    async fn startup_child_kill_terminates_and_reaps() {
        use std::process::Stdio;
        use tokio::process::Command;

        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let child = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        assert!(pid_alive(pid));
        let guard = StartupChild::new(child);
        guard.kill().await;
        assert!(!pid_alive(pid));

        // Already-exited child reaped before cleanup must not error or panic.
        let mut exited_child = Command::new("true")
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        exited_child.wait().await.unwrap();
        let guard = StartupChild::new(exited_child);
        guard.kill().await;
    }

    /// Dropping an armed startup guard (e.g. when `Antigravity::start` is cancelled) kills
    /// the spawned child instead of leaving it running untracked.
    #[tokio::test]
    async fn startup_child_drop_kills_child() {
        use std::process::Stdio;
        use tokio::process::Command;

        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let child = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        assert!(pid_alive(pid));
        let guard = StartupChild::new(child);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(5), crate::agents::child::exited(pid))
            .await
            .expect("dropped startup child should exit");
        assert!(!pid_alive(pid));
    }

    /// Disarming the guard with `into_inner` leaves the child alive for `execute`.
    #[tokio::test]
    async fn startup_child_into_inner_leaves_child_alive() {
        use std::process::Stdio;
        use tokio::process::Command;

        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let child = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::piped())
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let guard = StartupChild::new(child);
        let mut child = guard.into_inner();
        assert!(child.try_wait().unwrap().is_none());
        assert!(pid_alive(pid));
        child.kill().await.unwrap();
        assert!(!pid_alive(pid));
    }
}
