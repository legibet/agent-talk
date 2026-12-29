//! Claude Code adapter.
//!
//! Each mutation runs one `claude -p --input-format stream-json` process (`new` with
//! `--session-id`, `send` with `--resume`) and writes one user line carrying agent-talk's
//! uuid, which becomes the transcript `user.uuid` and so the turn id. The process's stdout
//! goes to a run log, `<state dir>/claude-runs/<receipt>.ndjson`, which this command
//! tails; the process keeps running when the command stops observing (deadline, Ctrl-C, or
//! the message taken without one), and its pid is recorded so later commands know the run
//! is still alive. History, turn boundaries and listings come from the transcripts under
//! `~/.claude/projects` and from `claude agents --json --all`. See docs/agents/claude-code.md.
//!
//! Approvals: without `--permission-prompt-tool stdio` claude never asks the host; it
//! denies on its own, and the denials are recorded (docs/agents/claude-code.md#approvals).

mod process;
mod stream;
mod transcript;

use self::process::{AgentEntry, AgentsError, TurnArgs, agents};
use self::stream::{Run, StreamEvent};
use self::transcript::{TurnEnd, head, live_branch, load, slug, transcript_turn, turn_end};
use crate::agents::child::{Runs, cli_version, exited, lock, pid_alive, tail};
use crate::agents::history::{Cut, ReadPage, ReadQuery};
use crate::agents::lifecycle::{
    ApprovalPolicy, bounded, note_waiting, record, reject_unstarted, settle, stop_receipt,
    wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Base, Check, ListFilter, Operation, Outgoing, SendRequest, Settings,
    StartRequest, TurnRef, Wait, keyset_page, ms_key,
};
use crate::model::{
    self, Approval, Error, ErrorCode, History, Loaded, Model, Observations, Outcome, Page,
    Progress, Result, Session, SessionState, TurnStatus,
};
use crate::store::{NewIntent, Store};
use rustix::process::Signal;
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::{Duration, UNIX_EPOCH};
use tokio::process::Command;
use tokio::time::{Instant, timeout};

/// Why agent-talk refuses a second writer (docs/agents/claude-code.md#writers-and-liveness).
const SECOND_WRITER: &str = "a concurrent --resume would fork the transcript and silently drop one branch of the conversation";

/// How long a send waits for a process whose turn has ended to exit. Without background work it
/// takes about a second; with it, the process can stay up for as long as that work runs
/// (docs/agents/claude-code.md#sending-and-turn-end).
const EXIT_GRACE: Duration = Duration::from_secs(3);

/// Claude Code has no listing interface; `--model` takes an alias for the latest model of a
/// family (`claude --help`, plus `haiku`) and `--effort` one of these levels. The one model
/// list agent-talk carries itself (docs/agents/claude-code.md#interface).
const MODELS: [&str; 4] = ["fable", "opus", "sonnet", "haiku"];
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

pub struct Claude<'a> {
    store: &'a Store,
    /// `$CLAUDE_CONFIG_DIR/projects`, default `~/.claude/projects`.
    projects: PathBuf,
    /// `<state dir>/claude-runs`
    runs: Runs,
}

fn handle(id: &str) -> String {
    format!("claude:{id}")
}

/// Session ids are UUIDs; anything else is refused before it reaches a path.
fn check_id(id: &str) -> Result<()> {
    uuid::Uuid::parse_str(id).map(|_| ()).map_err(|_| {
        Error::new(
            ErrorCode::Precondition,
            format!("invalid Claude session id {id}; expected a UUID"),
        )
    })
}

/// A session `ls` found in a transcript folder, in `claude agents`, or in both.
struct Row {
    id: String,
    agent: Option<AgentEntry>,
    file: Option<PathBuf>,
    /// The newer of the transcript's mtime and the process start, as `ms_key`.
    recency: String,
}

/// Add the sessions `claude agents` lists to the transcript rows; one without a transcript
/// only when it runs in `cwd` (any directory without it).
fn add_agents(rows: &mut HashMap<String, Row>, agents: Vec<AgentEntry>, cwd: Option<&str>) {
    for a in agents {
        let Some(id) = a.session_id.clone() else {
            continue;
        };
        let started = ms_key(a.started_at.unwrap_or(0));
        if let Some(row) = rows.get_mut(&id) {
            if started > row.recency {
                row.recency = started;
            }
            // A session is listed twice when a background run of it ended and a live
            // process holds it (2.1.311); the live entry wins whatever the order.
            if a.pid.is_some() || row.agent.is_none() {
                row.agent = Some(a);
            }
        } else {
            if cwd.is_some() && a.cwd.as_deref() != cwd {
                continue;
            }
            rows.insert(
                id.clone(),
                Row {
                    id,
                    agent: Some(a),
                    file: None,
                    recency: started,
                },
            );
        }
    }
}

/// Who, besides this command, is running the session right now.
enum Live {
    /// A claude process agent-talk spawned (by an earlier, possibly finished, command).
    /// `turn_ended`: its run log has the turn's `result`, and it is exiting or kept up by
    /// background work.
    Own { pid: u32, turn_ended: bool },
    /// A process listed by `claude agents --json` that agent-talk did not spawn.
    Foreign(AgentEntry),
}

/// Whether the run log has the `result` that ends its turn.
fn ended(log: &Path) -> bool {
    Run::from_log(log).result.is_some()
}

/// What this command observes of the `claude -p` turn it started.
struct RunWatch {
    id: String,
    receipt_id: String,
    /// The input line's uuid, which becomes the transcript `user.uuid`.
    turn_id: String,
    run: Run,
    approvals: Vec<Approval>,
}

impl RunWatch {
    /// Apply one run-log line: accept the receipt when the run starts and record each
    /// permission denial of the turn once, as the run reports it.
    fn on_event(&mut self, store: &Store, line: &str) -> Result<()> {
        let ev = match stream::decode(line) {
            Ok(ev) => ev,
            Err(e) => {
                tracing::warn!("undecodable line from claude ({e}): {line}");
                return Ok(());
            }
        };
        let started = self.run.started();
        if let StreamEvent::Init(init) = &ev
            && !started
            && init.session_id.as_deref() != Some(self.id.as_str())
        {
            tracing::warn!(
                "system/init reports session {:?}, expected {}",
                init.session_id,
                self.id
            );
        }
        self.run.apply(ev);
        // Accepted on the init of the input's turn, or on a result without any init: either
        // means claude took the input.
        if !started && self.run.started() {
            // The turn's `result` is matched by the uuid init lists, which is agent-talk's
            // own (docs/agents/claude-code.md#sending-and-turn-end).
            if let Some(listed) = self.run.prompt()
                && listed != self.turn_id
            {
                tracing::warn!(
                    "system/init lists input {listed}, expected {}",
                    self.turn_id
                );
            }
            store.accept(
                &self.receipt_id,
                None,
                Some(&self.turn_id),
                Some(&self.turn_id),
            )?;
        }
        for a in self
            .run
            .denials(&handle(&self.id), &self.turn_id)
            .skip(self.approvals.len())
        {
            record(store, &a);
            self.approvals.push(a);
        }
        Ok(())
    }
}

impl<'a> Claude<'a> {
    pub fn new(store: &'a Store) -> Self {
        let config_dir = match std::env::var_os("CLAUDE_CONFIG_DIR") {
            Some(d) if !d.is_empty() => PathBuf::from(d),
            _ => std::env::home_dir().unwrap_or_default().join(".claude"),
        };
        Claude {
            store,
            projects: config_dir.join("projects"),
            // SIGINT ends a `claude -p` turn as Esc does in its TUI, with a `result`
            // (docs/agents/claude-code.md#sending-and-turn-end).
            runs: Runs::new("claude", "claude", "result", ended, Signal::INT),
        }
    }

    /// Any process running this session, classified by agent-talk's pid records,
    /// never by `kind`.
    async fn live(&self, id: &str, deadline: Option<Instant>) -> Result<Option<Live>> {
        let procs = self.store.processes(&handle(id))?;
        if let Some(pid) = self.runs.running(&procs) {
            return Ok(Some(Live::Own {
                pid,
                turn_ended: false,
            }));
        }
        let agents = agents(deadline).await.map_err(|e| {
            let code = match e {
                AgentsError::Deadline => ErrorCode::Timeout,
                _ => ErrorCode::CapMissing,
            };
            Error::new(
                code,
                format!("cannot check whether the session is live: {e}"),
            )
        })?;
        Ok(agents.into_iter().find_map(|a| {
            let pid = a.pid.filter(|_| a.session_id.as_deref() == Some(id))?;
            Some(if procs.iter().any(|(_, p)| *p == pid) {
                Live::Own {
                    pid,
                    turn_ended: true,
                }
            } else {
                Live::Foreign(a)
            })
        }))
    }

    /// Refuse when anything else runs the session: the agent has no lock and a
    /// second writer forks the transcript. `wait` and `send --wait` return at the turn's
    /// `result`, so a process that is only exiting is waited for.
    async fn refuse_live(&self, id: &str, deadline: Option<Instant>) -> Result<()> {
        let mut live = self.live(id, deadline).await?;
        if let Some(Live::Own {
            pid,
            turn_ended: true,
        }) = live
        {
            let grace = match deadline {
                Some(d) => EXIT_GRACE.min(d.saturating_duration_since(Instant::now())),
                None => EXIT_GRACE,
            };
            if timeout(grace, exited(pid)).await.is_ok() {
                live = self.live(id, deadline).await?;
            }
        }
        match live {
            None => Ok(()),
            Some(Live::Own { pid, turn_ended }) => {
                let holds = if turn_ended {
                    "has ended its turn but still holds"
                } else {
                    "is still running"
                };
                Err(Error::new(
                    ErrorCode::Locked,
                    format!(
                        "a claude process started by another agent-talk command (pid {pid}) {holds} {}; {SECOND_WRITER}",
                        handle(id)
                    ),
                ))
            }
            Some(Live::Foreign(a)) => {
                let status = match (a.status.as_deref(), a.waiting_for.as_deref()) {
                    (Some(s), Some(w)) => format!("{s}: {w}"),
                    (s, _) => s.unwrap_or("unknown").to_string(),
                };
                Err(Error::new(
                    ErrorCode::ForeignLive,
                    format!(
                        "{} is live in claude process pid {} (status {status}), which agent-talk did not start; {SECOND_WRITER}, so agent-talk only reads this session",
                        handle(id),
                        a.pid.unwrap_or_default(),
                    ),
                ))
            }
        }
    }

    /// Transcript by session id across every project folder: resume keeps the
    /// original folder, a fork writes under the forking cwd's folder.
    fn transcript(&self, id: &str) -> Option<PathBuf> {
        let file = format!("{id}.jsonl");
        std::fs::read_dir(&self.projects)
            .ok()?
            .flatten()
            .map(|d| d.path().join(&file))
            .find(|p| p.is_file())
    }

    /// The directory session `h` runs in, whose transcript is `path`: where agent-talk
    /// started it, else what the transcript records. Resuming from another directory runs the
    /// turn there, so one is never picked silently
    /// (docs/agents/claude-code.md#sessions-and-history).
    fn session_cwd(&self, h: &str, path: &Path) -> Result<String> {
        match self.store.owned_cwd(h)?.or_else(|| head(path).cwd) {
            Some(c) if Path::new(&c).is_dir() => Ok(c),
            Some(c) => Err(Error::new(
                ErrorCode::Precondition,
                format!(
                    "the session's directory {c} no longer exists; claude -p --resume would run it elsewhere"
                ),
            )),
            None => Err(Error::new(
                ErrorCode::Precondition,
                "the transcript records no working directory for this session",
            )),
        }
    }

    fn require_transcript(&self, id: &str) -> Result<PathBuf> {
        self.transcript(id).ok_or_else(|| {
            Error::new(
                ErrorCode::Precondition,
                format!(
                    "no transcript for {} under {}",
                    handle(id),
                    self.projects.display()
                ),
            )
        })
    }

    /// Transcripts under the project folder of `cwd` (every folder without it), by session id.
    fn transcripts(&self, cwd: Option<&str>) -> HashMap<String, Row> {
        let want_slug = cwd.map(slug);
        let mut rows = HashMap::new();
        for dir in std::fs::read_dir(&self.projects)
            .into_iter()
            .flatten()
            .flatten()
        {
            if let Some(s) = &want_slug
                && dir.file_name().to_string_lossy() != *s
            {
                continue;
            }
            for f in std::fs::read_dir(dir.path())
                .into_iter()
                .flatten()
                .flatten()
            {
                let path = f.path();
                if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                    continue;
                }
                let Some(id) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if uuid::Uuid::parse_str(id).is_err() {
                    continue;
                }
                let mtime = f
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
                let mtime = ms_key(mtime);
                rows.insert(
                    id.to_string(),
                    Row {
                        id: id.to_string(),
                        agent: None,
                        file: Some(path),
                        recency: mtime,
                    },
                );
            }
        }
        rows
    }

    /// The `ls` entry of a row. `agents_ok`: `claude agents` answered, so a session it does
    /// not list is not loaded.
    fn session(&self, row: Row, agents_ok: bool) -> Result<Session> {
        let h = handle(&row.id);
        let owned = self.store.is_owned(&h)?;
        let head = row.file.as_deref().map(head).unwrap_or_default();
        let agent = row.agent.as_ref();
        let live_pid = agent.and_then(|a| a.pid);
        let procs = self.store.processes(&h)?;
        let own_pid = self.runs.running(&procs);
        let origin = if owned {
            "agent-talk".to_string()
        } else {
            // Where the session came from is the transcript's `entrypoint`. The kind
            // `claude agents` gives a session without a transcript yet says less:
            // `interactive` covers TUI sessions and running claude -p processes alike.
            match head
                .entrypoint
                .as_deref()
                .or(agent.and_then(|a| a.kind.as_deref()))
            {
                Some(k) => format!("claude-{k}"),
                None => "claude".into(),
            }
        };
        let state = if own_pid.is_some() {
            SessionState::Running
        } else if live_pid.is_some() {
            match agent.and_then(|a| a.status.as_deref()) {
                Some("busy") => SessionState::Running,
                Some("waiting") => SessionState::Waiting,
                Some("idle") => SessionState::Idle,
                _ => SessionState::Unknown,
            }
        } else if agents_ok {
            // No process holds the session (docs/behaviour.md#sessions).
            SessionState::Idle
        } else {
            SessionState::Unknown
        };
        Ok(Session {
            handle: h,
            agent: "claude",
            cwd: agent.and_then(|a| a.cwd.clone()).or(head.cwd),
            name: agent.and_then(|a| a.name.clone()).or(head.name),
            preview: head.preview,
            observations: Observations {
                history: if row.file.is_some() {
                    History::Visible
                } else {
                    History::Absent
                },
                loaded: if live_pid.is_some() || own_pid.is_some() {
                    Loaded::Yes
                } else if agents_ok {
                    Loaded::No
                } else {
                    Loaded::Unknown
                },
                origin,
            },
            state,
            owned,
            id: row.id,
        })
    }

    /// Record the intent to deliver `message` to session `id`, and the watch over the run
    /// that will deliver it.
    fn intent(&self, id: &str, message: &Outgoing<'_>) -> Result<RunWatch> {
        let receipt_id = uuid::Uuid::new_v4().to_string();
        // The input line's uuid: becomes the transcript user.uuid, i.e. the turn id.
        let client_msg_id = uuid::Uuid::new_v4().to_string();
        self.store.insert_intent(&NewIntent {
            receipt_id: &receipt_id,
            handle: &handle(id),
            client_msg_id: &client_msg_id,
            message,
        })?;
        Ok(RunWatch {
            id: id.to_string(),
            receipt_id,
            turn_id: client_msg_id,
            run: Run::default(),
            approvals: Vec::new(),
        })
    }

    /// Run one `claude -p` turn and observe it to its `result`, until `deadline` or Ctrl-C, or
    /// without a deadline until claude took the message; the process keeps running after
    /// that, tracked by its pid, also for background work the turn left running
    /// (docs/agents/claude-code.md#sending-and-turn-end). Then settle the receipt. The caller
    /// holds the session lock.
    async fn execute(
        &self,
        cwd: &str,
        mut cmd: Command,
        mut watch: RunWatch,
        prompt: &str,
        deadline: Option<Instant>,
    ) -> Result<Outcome> {
        let h = handle(&watch.id);
        let log = self.runs.log(&watch.receipt_id);
        let mut child = self
            .runs
            .spawn(self.store, &mut cmd, cwd, &watch.receipt_id)
            .map_err(|e| reject_unstarted(self.store, &watch.receipt_id, e))?;
        if let Some(pid) = child.id() {
            self.store.insert_process(&watch.receipt_id, &h, pid)?;
        }
        // The input uuid becomes the transcript user.uuid: the turn id, known before the
        // run (docs/agents/claude-code.md#sessions-and-history).
        let line = json!({
            "type": "user",
            "uuid": watch.turn_id,
            "message": {"role": "user", "content": prompt},
        })
        .to_string();
        let work = async {
            self.runs
                .deliver(&mut child, format!("{line}\n").as_bytes())
                .await?;
            // The tail ends at the turn's `result` when this command waits for the turn, at
            // acceptance when it does not, and with the exit status if the process exits
            // first: after its `result` it can stay up for background work
            // (docs/agents/claude-code.md#sending-and-turn-end).
            let to_result = deadline.is_some();
            let exit = tail(&mut child, &log, |l| {
                watch.on_event(self.store, l)?;
                Ok(if to_result {
                    watch.run.result.is_some()
                } else {
                    watch.run.started()
                })
            })
            .await?;
            if !to_result && exit.is_none() {
                return Ok(None);
            }
            self.finished(
                &watch.id,
                &watch.receipt_id,
                &watch.turn_id,
                &watch.run,
                exit,
                deadline,
            )
            .await
            .map(Some)
        };
        let res = bounded(deadline, work).await;
        settle(
            self.store,
            h,
            res,
            Some(&watch.receipt_id),
            watch.approvals,
            Progress::Running,
        )
    }

    /// The turn `turn_id` of a run of session `id` that ended: its `result` event; without
    /// one, what the transcript, the other record of the turn, shows of it
    /// (docs/behaviour.md#reading-and-waiting), else how the process exited (`status` is
    /// `None` when this command did not see the exit). A run that never took the message,
    /// by its events and by the transcript, rejects the receipt
    /// (docs/architecture.md#adapters).
    async fn finished(
        &self,
        id: &str,
        receipt_id: &str,
        turn_id: &str,
        run: &Run,
        status: Option<ExitStatus>,
        deadline: Option<Instant>,
    ) -> Result<model::Turn> {
        if let Some(r) = &run.result {
            return Ok(r.turn(handle(id), turn_id.into()));
        }
        if !run.started() {
            // The events did not show the input taken. Its line in the transcript is the
            // delivery itself, whatever the events said.
            let delivered = self
                .transcript(id)
                .and_then(|path| load(&path).ok())
                .is_some_and(|entries| {
                    entries
                        .iter()
                        .any(|e| e.uuid() == Some(turn_id) && e.is_prompt())
                });
            if !delivered {
                let e = self.runs.startup_error(receipt_id, status);
                let e = Error::from_agent(ErrorCode::Precondition, e);
                return Err(reject_unstarted(self.store, receipt_id, e));
            }
            self.store
                .accept(receipt_id, None, Some(turn_id), Some(turn_id))?;
        }
        if let Ok(Ok(turn)) = self.turn_in_transcript(id, turn_id, deadline).await
            && turn.status != TurnStatus::Unknown
        {
            return Ok(turn);
        }
        self.runs
            .exited_turn(self.store, receipt_id, handle(id), turn_id.into(), status)
    }

    /// The turn `turn_id` of session `id` as its transcript shows it
    /// (docs/agents/claude-code.md#sending-and-turn-end): ended, or what it is still waiting for.
    async fn turn_in_transcript(
        &self,
        id: &str,
        turn_id: &str,
        deadline: Option<Instant>,
    ) -> Result<std::result::Result<model::Turn, String>> {
        // Liveness before the transcript: a transcript read after every writer is gone
        // is complete.
        let live = self.live(id, deadline).await;
        let entries = load(&self.require_transcript(id)?)?;
        let branch = live_branch(&entries);
        // Only the live branch is read: a prompt superseded by a resume from an earlier
        // point has no answer of its own there.
        let found = entries
            .iter()
            .position(|e| e.uuid() == Some(turn_id) && e.is_prompt());
        let Some(start) = found.filter(|i| branch.contains(i)) else {
            return Err(Error::new(
                ErrorCode::Precondition,
                match found {
                    Some(_) => {
                        format!("turn {turn_id} is on a superseded branch of this transcript")
                    }
                    None => format!("turn {turn_id} is not a user message in this transcript"),
                },
            ));
        };
        let end = turn_end(&entries, &branch, start);
        // `claude agents` decides only a turn the transcript does not close; for a closed
        // one it merely annotates the basis.
        let live = match end {
            Some(_) => live.unwrap_or_default(),
            None => live?,
        };
        let agent_status = match &live {
            Some(Live::Foreign(a)) => a.status.as_deref(),
            _ => None,
        };
        // A transcript marker or a later prompt closes the turn; so does the end of every
        // process that could still write it.
        let end = match (end, &live) {
            (Some(end), _) => end,
            (None, None) => TurnEnd::ProcessGone,
            (None, Some(Live::Own { pid, .. })) => {
                return Ok(Err(format!(
                    "waiting for the result event of the claude process agent-talk started (pid {pid})"
                )));
            }
            (None, Some(Live::Foreign(a))) => {
                return Ok(Err(format!(
                    "transcript-derived: waiting for system/turn_duration, an interrupt line or a later user message after the prompt (best effort; claude -p sessions write no turn marker); claude agents: pid {} status {}",
                    a.pid.unwrap_or_default(),
                    a.status.as_deref().unwrap_or("unknown")
                )));
            }
        };
        Ok(Ok(transcript_turn(
            handle(id),
            &entries,
            &branch,
            start,
            end,
            agent_status,
        )))
    }
}

impl Agent for Claude<'_> {
    async fn models(&self) -> Result<Vec<Model>> {
        Ok(MODELS
            .iter()
            .map(|id| Model {
                id: (*id).into(),
                efforts: EFFORTS.map(String::from).into(),
            })
            .collect())
    }

    async fn status(&self) -> AgentStatus {
        let (version, agents_res) = tokio::join!(cli_version("claude"), agents(None));
        let cli: Check = version.as_ref().map(|_| ()).map_err(String::clone);
        // `send` refuses unless `claude agents` can tell whether the session is open elsewhere.
        let agents: Check = match agents_res {
            Ok(_) => Ok(()),
            Err(e) => Err(format!("cannot check whether the session is live: {e}")),
        };
        let transcripts: Check = if self.projects.is_dir() {
            Ok(())
        } else {
            Err(format!("{} does not exist", self.projects.display()))
        };
        AgentStatus {
            agent: "claude",
            version: version.ok(),
            shared: None,
            operations: vec![
                Operation::new("ls", &transcripts),
                Operation::new("new", &cli),
                Operation::new("send", &cli.clone().and(agents)),
                Operation::new("read", &transcripts),
                Operation::new("wait", &Ok(())),
                Operation::new("stop", &Ok(())),
                Operation::new(
                    "steer",
                    &Err(
                        "Claude Code's inbox socket joins a running turn but gives no receipt"
                            .into(),
                    ),
                ),
                Operation::new("name", &cli),
                Operation::new("fork", &cli),
            ],
        }
    }

    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>> {
        let (agents, agents_ok) = match agents(None).await {
            Ok(a) => (a, true),
            // Without Claude Code `ls` lists its transcripts quietly, as for the other agents.
            Err(AgentsError::Missing) => (Vec::new(), false),
            Err(e) => {
                tracing::warn!("{e}");
                (Vec::new(), false)
            }
        };
        let mut rows = self.transcripts(filter.cwd);
        add_agents(&mut rows, agents, filter.cwd);
        let mut rows: Vec<Row> = rows.into_values().collect();
        let next_cursor = keyset_page(&mut rows, limit, cursor, |r| (&r.recency, &r.id))?;
        let items = rows
            .into_iter()
            .map(|row| self.session(row, agents_ok))
            .collect::<Result<_>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        let id = uuid::Uuid::new_v4().to_string();
        let h = handle(&id);
        let (cwd, session) = match req.base {
            Base::Dir(cwd) => (cwd.to_string(), vec!["--session-id", &id]),
            // A resume of the source that writes a transcript of its own and leaves the
            // source's alone, whoever holds it (docs/agents/claude-code.md#sessions-and-history).
            // The source is looked up here: claude answers an unknown one with a `result` and
            // no init.
            Base::Fork(source) => {
                check_id(source)?;
                let path = self.require_transcript(source)?;
                let cwd = self.session_cwd(&handle(source), &path)?;
                let session = vec!["--resume", source, "--fork-session", "--session-id", &id];
                (cwd, session)
            }
        };
        let _lock = lock(&h, SECOND_WRITER)?;
        self.store.insert_owned(&h, &cwd, req.settings)?;
        let watch = self.intent(&id, &req.message)?;
        let cmd = process::command(&TurnArgs {
            session: &session,
            name: req.name,
            model: req.settings.model.as_deref(),
            effort: req.settings.effort.as_deref(),
            full_access: req.settings.full_access,
            policy: ApprovalPolicy::Deny,
        });
        self.execute(&cwd, cmd, watch, req.message.delivered, deadline)
            .await
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        check_id(id)?;
        let h = handle(id);
        let _lock = lock(&h, SECOND_WRITER)?;
        // Liveness first: a session an agent-talk child still runs is `E_LOCKED`, also before
        // its transcript is found.
        self.refuse_live(id, deadline).await?;
        let path = self.require_transcript(id)?;
        let cwd = self.session_cwd(&h, &path)?;
        let watch = self.intent(id, &req.message)?;
        // Claude restores the model from the transcript, so only a send given one passes it;
        // effort and permission mode are per process and come from the session's settings
        // (docs/agents/claude-code.md#settings). Only a session agent-talk started has settings,
        // and agent-talk denies its approvals.
        let unset = Settings::default();
        let settings = req.settings.unwrap_or(&unset);
        let cmd = process::command(&TurnArgs {
            session: &["--resume", id],
            name: None,
            model: req.change.model.as_deref(),
            effort: settings.effort.as_deref(),
            full_access: settings.full_access,
            policy: if req.settings.is_some() {
                ApprovalPolicy::Deny
            } else {
                ApprovalPolicy::Observe
            },
        });
        self.execute(&cwd, cmd, watch, req.message.delivered, deadline)
            .await
    }

    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage> {
        check_id(id)?;
        let entries = load(&self.require_transcript(id)?)?;
        let branch = live_branch(&entries);
        // (line index, message), oldest first.
        let messages = transcript::messages(&entries, &branch);
        let mut cut = Cut::local(q, messages, entries.len())?;
        for (i, m) in &mut cut.messages {
            if m.from.is_none() && entries[*i].is_prompt() {
                m.from = self.store.sender_of(&m.item_id)?;
            }
        }
        // Every line in the span, orphaned branches and sub-agent lines included.
        let raw = entries[cut.records.clone()].iter().map(|e| e.raw.clone());
        Ok(cut.into_page(raw.collect()))
    }

    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        check_id(id)?;
        let h = handle(id);
        let (turn_id, receipt) = match target {
            TurnRef::Turn(t) => (t.clone(), self.store.receipt_by_turn(&h, t)?),
            TurnRef::Receipt(r) => {
                let rec = wait_receipt(self.store, &h, r)?;
                // The input line's uuid is the turn id
                // (docs/agents/claude-code.md#sessions-and-history).
                (rec.client_msg_id.clone(), Some(rec))
            }
        };
        // The sending command stopped observing before its run started: accept the
        // receipt here, once, when the run log shows the start.
        let mut unaccepted = receipt.as_ref().is_some_and(|r| r.turn_id.is_none());
        let receipt_id = receipt.map(|r| r.receipt_id);
        let run_log = receipt_id.as_deref().map(|r| (r, self.runs.log(r)));
        let mut approvals = Vec::new();
        // What the last poll was waiting for, reported at the deadline.
        let mut waiting_for = String::new();
        let work = async {
            loop {
                // The run agent-talk started: its log is authoritative.
                if let Some((r, log)) = &run_log
                    && log.is_file()
                {
                    // Liveness before the log: once the process is gone, the log read
                    // after that is complete.
                    let pid = self.store.process(r)?.filter(|&p| pid_alive(p));
                    let run = Run::from_log(log);
                    if unaccepted && run.started() {
                        self.store.accept(r, None, Some(&turn_id), Some(&turn_id))?;
                        unaccepted = false;
                    }
                    // Denials as the log shows them, so a deadline reports those seen so far
                    // (docs/behaviour.md#receipts). The log only grows: each is recorded once.
                    for a in run.denials(&h, &turn_id).skip(approvals.len()) {
                        record(self.store, &a);
                        approvals.push(a);
                    }
                    if run.result.is_some() || pid.is_none() {
                        // This command did not start the process: no exit status.
                        return self
                            .finished(id, r, &turn_id, &run, None, Some(deadline))
                            .await;
                    }
                    waiting_for = format!(
                        "waiting for the result event of the claude process agent-talk started (pid {})",
                        pid.unwrap_or_default()
                    );
                } else {
                    // Anything else: the transcript rule. It fails unless the transcript has
                    // the prompt, which is the delivery of a receipt whose run log is gone.
                    let end = self
                        .turn_in_transcript(id, &turn_id, Some(deadline))
                        .await?;
                    if unaccepted && let Some(r) = receipt_id.as_deref() {
                        self.store.accept(r, None, Some(&turn_id), Some(&turn_id))?;
                        unaccepted = false;
                    }
                    match end {
                        Ok(turn) => return Ok(turn),
                        Err(w) => waiting_for = w,
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let res = bounded(Some(deadline), work)
            .await
            .map(Some)
            .map_err(|e| note_waiting(e, &waiting_for));
        settle(
            self.store,
            h,
            res,
            receipt_id.as_deref(),
            approvals,
            Progress::Running,
        )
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
    use crate::model::{ApprovalOutcome, Caller, ReceiptState};

    // From a `claude -p --resume --permission-mode default` run (claude 2.1.333; tools, usage,
    // cost and other long fields trimmed, the path anonymized).
    const SESSION: &str = "1a9d490a-3383-4830-b206-f2a8d57da073";
    const INIT: &str = r#"{"type":"system","subtype":"init","cwd":"/Users/me/projects/demo","session_id":"1a9d490a-3383-4830-b206-f2a8d57da073","tools":["Bash","Agent"],"mcp_servers":[],"model":"claude-sonnet-5-5","permissionMode":"default","claude_code_version":"2.1.333","user_message_uuids":["a7ed0972-3dfa-41c7-ae8c-50a3c9635394"],"uuid":"8105e029-58ae-4b6a-8120-e7aeed9575da"}"#;
    const PERMISSION_DENIED: &str = r#"{"type":"system","subtype":"permission_denied","tool_name":"Bash","tool_use_id":"toolu_01S2vd4yFJ6JLbcJzASsmujb","message":"touch in '/Users/me/projects/demo/probe-c.txt' needs approval. The path is inside the working directories for this session ('/Users/me/projects/demo'), and Claude Code asks before a shell command creates, changes or removes files there.","uuid":"3c5378e9-a45e-4772-ae5b-aacba9b342e1","session_id":"1a9d490a-3383-4830-b206-f2a8d57da073"}"#;
    const RESULT: &str = r#"{"type":"result","subtype":"success","is_error":false,"result":"denied","num_turns":2,"duration_ms":4920,"stop_reason":"end_turn","terminal_reason":"completed","permission_denials":[{"tool_name":"Bash","tool_use_id":"toolu_01S2vd4yFJ6JLbcJzASsmujb","tool_input":{"command":"touch probe-c.txt","description":"Create empty file probe-c.txt"}}],"api_error_status":null,"session_id":"1a9d490a-3383-4830-b206-f2a8d57da073","uuid":"ad30d3c7-3767-4268-8fec-73d237234baa","user_message_uuid":"a7ed0972-3dfa-41c7-ae8c-50a3c9635394","user_message_uuids":["a7ed0972-3dfa-41c7-ae8c-50a3c9635394"],"result_index":0}"#;

    /// The watch over a run delivering a fresh intent.
    fn watch(store: &Store) -> RunWatch {
        let message = Outgoing {
            text: "x",
            delivered: "x",
            from: &Caller::UNKNOWN,
            depth: 0,
        };
        Claude::new(store).intent(SESSION, &message).unwrap()
    }

    fn state(store: &Store, w: &RunWatch) -> ReceiptState {
        store.receipt(&w.receipt_id).unwrap().unwrap().state
    }

    /// `line` with the fixture's input uuid replaced by the watch's own.
    fn ours(line: &str, w: &RunWatch) -> String {
        line.replace("a7ed0972-3dfa-41c7-ae8c-50a3c9635394", &w.turn_id)
    }

    #[test]
    fn run_watch_accepts_once_started_and_records_each_denial_once() {
        let s = Store::memory();
        let mut w = watch(&s);
        assert_eq!(state(&s, &w), ReceiptState::Pending);
        w.on_event(&s, &ours(INIT, &w)).unwrap();
        let r = s.receipt(&w.receipt_id).unwrap().unwrap();
        assert_eq!(r.state, ReceiptState::Accepted);
        assert_eq!(r.turn_id.as_deref(), Some(w.turn_id.as_str()));
        // The result lists the denial the live event already reported: one approval, as the
        // event reported it.
        w.on_event(&s, PERMISSION_DENIED).unwrap();
        w.on_event(&s, &ours(RESULT, &w)).unwrap();
        assert!(w.run.result.is_some());
        assert_eq!(w.approvals.len(), 1);
        let a = &w.approvals[0];
        assert_eq!(
            (a.kind.as_str(), a.outcome),
            ("permission_denial", ApprovalOutcome::Denied)
        );
        assert!(
            a.summary
                .starts_with("denied: [tool_use Bash] touch in '/Users/me/projects/demo/probe-c.txt' needs approval."),
            "{}",
            a.summary
        );
        // A denial after the turn's result is the background turn's, not this one's.
        let later = PERMISSION_DENIED.replace("toolu_01S2vd4yFJ6JLbcJzASsmujb", "toolu_later");
        w.on_event(&s, &later).unwrap();
        assert_eq!(w.approvals.len(), 1);

        // A result without init: accepted, and the result reports the denial.
        let mut w = watch(&s);
        w.on_event(&s, &ours(RESULT, &w)).unwrap();
        assert_eq!(state(&s, &w), ReceiptState::Accepted);
        assert_eq!(w.approvals.len(), 1);
        let a = &w.approvals[0];
        assert_eq!(
            (a.kind.as_str(), a.summary.as_str(), a.outcome),
            (
                "permission_denial",
                "denied: [tool_use Bash] touch probe-c.txt",
                ApprovalOutcome::Denied
            )
        );
    }
}
