//! Claude Code adapter.
//!
//! Each mutation runs one `claude -p --input-format stream-json` process (`new` with
//! `--session-id`, `send` with `--resume`) and writes one user line carrying agent-talk's
//! uuid, which becomes the transcript `user.uuid` and so the turn id. The process's stdout
//! goes to a run log, `~/.agent-talk/claude-runs/<receipt>.ndjson`, which this command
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

use self::process::{AgentEntry, TurnArgs, agents};
use self::stream::{Run, StreamEvent, System};
use self::transcript::{TurnEnd, head, live_branch, load, slug, transcript_turn, turn_end};
use crate::agents::child::{Runs, cli_version, lock, pid_alive, tail};
use crate::agents::history::{ReadPage, ReadQuery, cut, first_line};
use crate::agents::lifecycle::{
    ApprovalPolicy, bounded, note_waiting, record, reject_unstarted, settle, stop_receipt,
    wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Check, ListFilter, Operation, Outgoing, SendRequest, Settings,
    StartRequest, TurnRef, Wait,
};
use crate::model::{
    self, Approval, ApprovalOutcome, Error, ErrorCode, History, Loaded, Model, Observations,
    Outcome, Page, Progress, Result, Session, SessionState,
};
use crate::store::{NewIntent, Store};
use rustix::process::Signal;
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::{Duration, UNIX_EPOCH};
use tokio::process::Command;
use tokio::time::Instant;

/// Why agent-talk refuses a second writer (docs/agents/claude-code.md#writers-and-liveness).
const SECOND_WRITER: &str = "a concurrent --resume would fork the transcript and silently drop one branch of the conversation";

/// Claude Code has no listing interface; `--model` takes an alias for the latest model of a
/// family (`claude --help`, plus `haiku`) and `--effort` one of these levels. The one model
/// list agent-talk carries itself (docs/agents/claude-code.md#interface).
const MODELS: [&str; 4] = ["fable", "opus", "sonnet", "haiku"];
const EFFORTS: [&str; 5] = ["low", "medium", "high", "xhigh", "max"];

pub struct Claude<'a> {
    store: &'a Store,
    /// `~/.claude/projects`
    projects: PathBuf,
    /// `~/.agent-talk/claude-runs`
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
    /// The newer of the transcript's mtime and the process start, in ms.
    recency_ms: i64,
}

/// Add the sessions `claude agents` lists to the transcript rows; one without a transcript
/// only when it runs in `cwd` (any directory without it).
fn add_agents(rows: &mut HashMap<String, Row>, agents: Vec<AgentEntry>, cwd: Option<&str>) {
    for a in agents {
        let Some(id) = a.session_id.clone() else {
            continue;
        };
        let started = a.started_at.unwrap_or(0);
        if let Some(row) = rows.get_mut(&id) {
            row.recency_ms = row.recency_ms.max(started);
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
                    recency_ms: started,
                },
            );
        }
    }
}

/// The page of `rows` at `cursor` (an offset), newest first, and the next page's cursor.
fn page(
    mut rows: Vec<Row>,
    limit: u32,
    cursor: Option<&str>,
) -> Result<(Vec<Row>, Option<String>)> {
    rows.sort_by(|a, b| b.recency_ms.cmp(&a.recency_ms).then(a.id.cmp(&b.id)));
    let offset: usize = match cursor {
        Some(c) => c
            .parse()
            .map_err(|_| Error::new(ErrorCode::Precondition, format!("invalid cursor {c}")))?,
        None => 0,
    };
    let end = offset.saturating_add(limit as usize).min(rows.len());
    let next_cursor = (end < rows.len()).then(|| end.to_string());
    let rows = rows.into_iter().skip(offset).take(limit as usize).collect();
    Ok((rows, next_cursor))
}

/// Who, besides this command, is running the session right now.
enum Live {
    /// A claude process agent-talk spawned (by an earlier, possibly finished, command).
    Own(u32),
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
    /// Apply one run-log line: accept the receipt when the run starts and record the
    /// agent's permission denials. Whether claude has taken the message.
    fn on_event(&mut self, store: &Store, line: &str) -> Result<bool> {
        let ev = match stream::decode(line) {
            Ok(ev) => ev,
            Err(e) => {
                tracing::warn!("undecodable line from claude ({e}): {line}");
                return Ok(self.run.started());
            }
        };
        let started = self.run.started();
        match &ev {
            StreamEvent::System(System::Init { session_id }) if !self.run.init => {
                if session_id.as_deref() != Some(self.id.as_str()) {
                    tracing::warn!(
                        "system/init reports session {session_id:?}, expected {}",
                        self.id
                    );
                }
            }
            StreamEvent::System(System::PermissionDenied {
                tool_name,
                tool_use_id,
                message,
            }) => {
                let a = Approval {
                    handle: handle(&self.id),
                    turn_id: Some(self.turn_id.clone()),
                    item_id: tool_use_id.clone(),
                    request_id: json!(tool_use_id),
                    kind: "system/permission_denied".into(),
                    summary: match (tool_name, message) {
                        (Some(t), Some(m)) => format!("{t}: {}", first_line(m, 160)),
                        (Some(t), None) => t.clone(),
                        _ => "permission-related event".into(),
                    },
                    outcome: ApprovalOutcome::Denied,
                    // The whole event, as the approval's raw record.
                    raw: serde_json::from_str(line).unwrap_or_default(),
                };
                record(store, &a);
                self.approvals.push(a);
            }
            StreamEvent::Result(r) => {
                for a in r.denials(&handle(&self.id), &self.turn_id) {
                    // A denial already reported live (`system/permission_denied`) stays as
                    // recorded.
                    if a.item_id.is_some() && self.approvals.iter().any(|x| x.item_id == a.item_id)
                    {
                        continue;
                    }
                    record(store, &a);
                    self.approvals.push(a);
                }
            }
            _ => {}
        }
        self.run.apply(ev);
        // Accepted on the first init, or on a result without init: either means claude
        // took the input.
        if !started && self.run.started() {
            store.accept(
                &self.receipt_id,
                None,
                Some(&self.turn_id),
                Some(&self.turn_id),
            )?;
        }
        Ok(self.run.started())
    }
}

impl<'a> Claude<'a> {
    pub fn new(store: &'a Store) -> Self {
        let home = std::env::home_dir().unwrap_or_default();
        Claude {
            store,
            projects: home.join(".claude/projects"),
            runs: Runs::new("claude", "claude"),
        }
    }

    /// Of the claude processes recorded for the session, the pid of one still running its
    /// turn: its run log has no `result` yet.
    fn own_run(&self, procs: &[(String, u32)]) -> Option<u32> {
        self.runs.running(procs, ended)
    }

    /// Any process running this session, classified by agent-talk's pid records,
    /// never by `kind`.
    async fn live(&self, id: &str) -> Result<Option<Live>> {
        let procs = self.store.processes(&handle(id))?;
        if let Some(pid) = self.own_run(&procs) {
            return Ok(Some(Live::Own(pid)));
        }
        let agents = agents().await.map_err(|e| {
            Error::new(
                ErrorCode::CapMissing,
                format!("cannot check whether the session is live: {e}"),
            )
        })?;
        Ok(agents.into_iter().find_map(|a| {
            let pid = a.pid.filter(|_| a.session_id.as_deref() == Some(id))?;
            Some(if procs.iter().any(|(_, p)| *p == pid) {
                Live::Own(pid)
            } else {
                Live::Foreign(a)
            })
        }))
    }

    /// Refuse when anything else runs the session: the agent has no lock and a
    /// second writer forks the transcript.
    async fn refuse_live(&self, id: &str) -> Result<()> {
        match self.live(id).await? {
            None => Ok(()),
            Some(Live::Own(pid)) => Err(Error::new(
                ErrorCode::Locked,
                format!(
                    "a claude process started by another agent-talk command (pid {pid}) is still running {}; {SECOND_WRITER}",
                    handle(id)
                ),
            )),
            Some(Live::Foreign(a)) => Err(Error::new(
                ErrorCode::ForeignLive,
                format!(
                    "{} is live in claude process pid {} (status {}), which agent-talk did not start; {SECOND_WRITER}, so agent-talk only reads this session",
                    handle(id),
                    a.pid.unwrap_or_default(),
                    a.status.as_deref().unwrap_or("unknown")
                ),
            )),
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
                rows.insert(
                    id.to_string(),
                    Row {
                        id: id.to_string(),
                        agent: None,
                        file: Some(path),
                        recency_ms: mtime,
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
        let own_pid = self.own_run(&procs);
        let ours = live_pid.is_some_and(|l| procs.iter().any(|(_, p)| *p == l));
        let origin = if owned || ours {
            "agent-talk".to_string()
        } else {
            // `interactive` covers TUI sessions and running claude -p processes alike.
            match agent
                .and_then(|a| a.kind.as_deref())
                .or(head.entrypoint.as_deref())
            {
                Some(k) => format!("claude-{k}"),
                None => "claude".into(),
            }
        };
        let status = agent.and_then(|a| a.status.as_deref().or(a.state.as_deref()));
        let state = if own_pid.is_some() {
            SessionState::Running
        } else if live_pid.is_some() {
            match status {
                Some("busy") => SessionState::Running,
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

    /// Run one `claude -p` turn and observe it to its end, until `deadline` or Ctrl-C, or
    /// without a deadline until claude took the message; the process keeps running after
    /// that, tracked by its pid. Then settle the receipt. The caller holds the session lock.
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
            .spawn(&mut cmd, cwd, &watch.receipt_id)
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
            let Some(status) = tail(&mut child, &log, deadline, |l| {
                watch.on_event(self.store, l)
            })
            .await?
            else {
                return Ok(None);
            };
            self.finished(
                &watch.id,
                &watch.receipt_id,
                &watch.turn_id,
                &watch.run,
                Some(status),
            )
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

    /// The turn `turn_id` of a run of session `id` that ended: its `result` event, or how the
    /// process exited without one (`status` is `None` when this command did not see the
    /// exit). A run that never took the message rejects the receipt
    /// (docs/architecture.md#adapters).
    fn finished(
        &self,
        id: &str,
        receipt_id: &str,
        turn_id: &str,
        run: &Run,
        status: Option<ExitStatus>,
    ) -> Result<model::Turn> {
        if !run.started() {
            let e = self.runs.startup_error(receipt_id, status);
            let e = Error::from_agent(ErrorCode::Precondition, e);
            return Err(reject_unstarted(self.store, receipt_id, e));
        }
        match &run.result {
            Some(r) => Ok(r.turn(handle(id), turn_id.into())),
            None => self.runs.exited_turn(
                self.store,
                receipt_id,
                handle(id),
                turn_id.into(),
                "result",
                status,
            ),
        }
    }

    /// The turn `turn_id` of session `id` as its transcript shows it
    /// (docs/agents/claude-code.md#sending-and-turn-end): ended, or what it is still waiting for.
    async fn turn_in_transcript(
        &self,
        id: &str,
        turn_id: &str,
    ) -> Result<std::result::Result<model::Turn, String>> {
        // Liveness before the transcript: a transcript read after every writer is gone
        // is complete.
        let live = self.live(id).await;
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
            (None, Some(Live::Own(pid))) => {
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
        let version = cli_version("claude").await;
        let cli: Check = version.as_ref().map(|_| ()).map_err(String::clone);
        // `send` refuses unless `claude agents` can tell whether the session is open elsewhere.
        let agents: Check = match agents().await {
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
                    &Err("Claude Code cannot add a message to a running turn".into()),
                ),
                Operation::new("name", &cli),
            ],
        }
    }

    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>> {
        let (agents, agents_ok) = match agents().await {
            Ok(a) => (a, true),
            Err(e) => {
                tracing::warn!("{e}");
                (Vec::new(), false)
            }
        };
        let mut rows = self.transcripts(filter.cwd);
        add_agents(&mut rows, agents, filter.cwd);
        let (rows, next_cursor) = page(rows.into_values().collect(), limit, cursor)?;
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
        let _lock = lock(&h, SECOND_WRITER)?;
        self.store.insert_owned(&h, req.cwd, req.settings)?;
        let watch = self.intent(&id, &req.message)?;
        let cmd = process::command(&TurnArgs {
            session: ["--session-id", &id],
            name: req.name,
            model: req.settings.model.as_deref(),
            effort: req.settings.effort.as_deref(),
            full_access: req.settings.full_access,
            policy: ApprovalPolicy::Deny,
        });
        self.execute(req.cwd, cmd, watch, req.message.delivered, deadline)
            .await
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        check_id(id)?;
        let h = handle(id);
        let path = self.require_transcript(id)?;
        let _lock = lock(&h, SECOND_WRITER)?;
        self.refuse_live(id).await?;
        // Resuming from another directory runs the turn there, so the directory is never
        // picked silently (docs/agents/claude-code.md#sessions-and-history).
        let cwd = match self.store.owned_cwd(&h)? {
            Some(c) => c,
            None => match head(&path).cwd {
                Some(c) if Path::new(&c).is_dir() => c,
                Some(c) => {
                    return Err(Error::new(
                        ErrorCode::Precondition,
                        format!(
                            "the session's directory {c} no longer exists; claude -p --resume would run it elsewhere"
                        ),
                    ));
                }
                None => {
                    return Err(Error::new(
                        ErrorCode::Precondition,
                        "the transcript records no working directory for this session",
                    ));
                }
            },
        };
        let watch = self.intent(id, &req.message)?;
        // Claude restores the model from the transcript, so only a send given one passes it;
        // effort and permission mode are per process and come from the session's settings
        // (docs/agents/claude-code.md#settings). Only a session agent-talk started has settings,
        // and agent-talk denies its approvals.
        let unset = Settings::default();
        let settings = req.settings.unwrap_or(&unset);
        let cmd = process::command(&TurnArgs {
            session: ["--resume", id],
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
        let mut cut = cut(q, q.cursor.as_deref(), messages, entries.len(), false)?;
        for (i, m) in &mut cut.messages {
            if m.from.is_none() && entries[*i].is_prompt() {
                m.from = self.store.sender_of(&m.item_id)?;
            }
        }
        Ok(ReadPage {
            messages: Page {
                next_cursor: cut.cursor_item().map(|(_, m)| m.item_id.clone()),
                items: cut.messages.into_iter().map(|(_, m)| m).collect(),
            },
            // Every line in the span, orphaned branches and sub-agent lines included.
            raw: entries[cut.records].iter().map(|e| e.raw.clone()).collect(),
        })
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
                    if run.result.is_some() || pid.is_none() {
                        // This command did not start the process: no exit status.
                        let turn = self.finished(id, r, &turn_id, &run, None)?;
                        if let Some(result) = &run.result {
                            approvals = result.denials(&h, &turn_id);
                            for a in &approvals {
                                record(self.store, a);
                            }
                        }
                        return Ok(turn);
                    }
                    waiting_for = format!(
                        "waiting for the result event of the claude process agent-talk started (pid {})",
                        pid.unwrap_or_default()
                    );
                } else {
                    // Anything else: the transcript rule.
                    match self.turn_in_transcript(id, &turn_id).await? {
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

    /// SIGINT to the `claude -p` process of the turn: Claude ends the turn as Esc does in
    /// its TUI, with a `result` (docs/agents/claude-code.md#sending-and-turn-end).
    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()> {
        check_id(id)?;
        let receipt = stop_receipt(self.store, &handle(id), target)?;
        self.runs
            .stop(self.store, &receipt, Signal::INT, ended)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Caller, ReceiptState};

    // From a `claude -p` run log of agent-talk (claude 2.1.29x; tools, usage, cost and
    // sub-agent fields trimmed, the reply shortened, the path anonymized).
    const SESSION: &str = "0a0c3984-fba5-4c1f-9113-5881b430bce4";
    const INIT: &str = r#"{"type":"system","subtype":"init","cwd":"/Users/me/projects/demo","session_id":"0a0c3984-fba5-4c1f-9113-5881b430bce4","tools":["Task","Bash"],"mcp_servers":[],"model":"claude-sonnet-5-5","permissionMode":"default"}"#;
    const PERMISSION_DENIED: &str = r#"{"type":"system","subtype":"permission_denied","tool_name":"Bash","tool_use_id":"toolu_016xLoVCqChMMsF8Nuh8xx18","message":"Output redirection to '/Users/me/projects/demo/probe.txt' needs approval.","uuid":"5c4648b1-088c-4c55-95ed-177354468ed4","session_id":"0a0c3984-fba5-4c1f-9113-5881b430bce4"}"#;
    const RESULT: &str = r#"{"duration_api_ms":17555,"stop_reason":"end_turn","session_id":"0a0c3984-fba5-4c1f-9113-5881b430bce4","permission_denials":[{"tool_name":"Bash","tool_use_id":"toolu_016xLoVCqChMMsF8Nuh8xx18","tool_input":{"command":"echo hi > probe.txt","description":"Write \"hi\" to probe.txt"}}],"terminal_reason":"completed","is_error":false,"num_turns":2,"subtype":"success","api_error_status":null,"result":"The command did not run.","type":"result","duration_ms":6327,"uuid":"5a3c14e1-59fa-401a-8eee-c43175a2be64","queued_turn_count":0,"result_index":0}"#;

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

    #[test]
    fn run_watch_accepts_once_started_and_records_each_denial_once() {
        let s = Store::memory();
        let mut w = watch(&s);
        assert_eq!(state(&s, &w), ReceiptState::Pending);
        w.on_event(&s, INIT).unwrap();
        let r = s.receipt(&w.receipt_id).unwrap().unwrap();
        assert_eq!(r.state, ReceiptState::Accepted);
        assert_eq!(r.turn_id.as_deref(), Some(w.turn_id.as_str()));
        // The result lists the denial the live event already reported: one approval.
        w.on_event(&s, PERMISSION_DENIED).unwrap();
        w.on_event(&s, RESULT).unwrap();
        assert_eq!(w.approvals.len(), 1);
        assert_eq!(w.approvals[0].kind, "system/permission_denied");

        // A result without init: accepted, and the result reports the denial.
        let mut w = watch(&s);
        w.on_event(&s, RESULT).unwrap();
        assert_eq!(state(&s, &w), ReceiptState::Accepted);
        assert_eq!(w.approvals.len(), 1);
        let a = &w.approvals[0];
        assert_eq!(
            (a.kind.as_str(), a.summary.as_str(), a.outcome),
            (
                "permission_denial",
                "denied: [tool_use Bash] echo hi > probe.txt",
                ApprovalOutcome::Denied
            )
        );
    }
}
