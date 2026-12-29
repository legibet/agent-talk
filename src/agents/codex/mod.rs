//! Codex adapter: talks to the shared app-server daemon over its control socket.

mod protocol;
mod transport;

use self::protocol::{
    ALL_SOURCE_KINDS, AgentMessage, AgentPhase, CursorPage, DEFAULT_SOURCE_KINDS, Item,
    ItemNotification, ModelInfo, QueuedEntry, Thread, ThreadQueueAddResponse, ThreadStartResponse,
    ThreadStatus, TurnCompletedNotification, TurnResponse, TurnStartParams, deny_response,
    history_not_ready, not_active, nothing_dormant, resume_error, resume_latest_turn, text_input,
    turns_newest_first,
};
use self::transport::{Conn, Event, ServerRequest, decode};
use crate::agents::child::{cli_version, probe};
use crate::agents::history::{ReadPage, ReadQuery, RemoteHistory, first_line};
use crate::agents::lifecycle::{
    ApprovalPolicy, approval_policy, bounded, not_started_here, record, resolve, settle,
    submit_failed, wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Base, Check, ListFilter, Operation, SendRequest, Settings, StartRequest,
    TurnRef, Wait, strip_provenance,
};
use crate::model::{
    self, Approval, ApprovalOutcome, Error, ErrorCode, History, Loaded, Message, Model,
    Observations, Outcome, Page, Phase, Progress, Result, Role, Session, SessionState, TurnStatus,
};
use crate::store::{NewIntent, Store};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::time::Duration;
use tokio::time::Instant;

const DUMMY_THREAD: &str = "00000000-0000-0000-0000-000000000000";
/// How often and how far apart `subscribe` retries `thread/resume` while a just-started
/// thread's history is not readable yet: the window lasts some tens of milliseconds
/// (docs/agents/codex.md#sessions-and-history), and twenty retries 100 ms apart, two seconds
/// of sleep besides the requests themselves, cover it many times.
const RESUME_RETRIES: u32 = 20;
const RESUME_RETRY_INTERVAL: Duration = Duration::from_millis(100);
/// How long `send` waits for a `turn/started` after `thread/queue/add` on an idle thread
/// before it starts the submission itself (`start_if_dormant`).
const DORMANT_WINDOW: Duration = Duration::from_secs(2);

pub struct Codex<'a> {
    store: &'a Store,
    socket: PathBuf,
}

/// What a command is waiting for. A queued submission has no turn id until the
/// daemon consumes it, so it is matched by its client message id first.
enum Target {
    Turn(String),
    Client {
        client_id: String,
        receipt_id: String,
        /// Known to be sitting in the thread's queue.
        queued: bool,
    },
}

impl Target {
    /// Progress reported when the outcome is not known yet.
    fn progress(&self) -> Progress {
        match self {
            Target::Turn(_) => Progress::Running,
            Target::Client { queued: true, .. } => Progress::Pending,
            Target::Client { queued: false, .. } => Progress::Unknown,
        }
    }
}

enum Lookup {
    Done(model::Turn),
    Running(protocol::Turn),
    /// No match yet. A turn with no items cannot be matched by client id.
    Absent {
        starting: bool,
    },
}

/// Per-command observation state on one connection.
struct Watch<'t> {
    thread_id: &'t str,
    policy: ApprovalPolicy,
    approvals: Vec<Approval>,
}

impl<'t> Watch<'t> {
    fn new(thread_id: &'t str, policy: ApprovalPolicy) -> Self {
        Watch {
            thread_id,
            policy,
            approvals: Vec::new(),
        }
    }
}

fn handle(thread_id: &str) -> String {
    format!("codex:{thread_id}")
}

fn approval_summary(method: &str, params: &Value) -> String {
    match method {
        "item/commandExecution/requestApproval" => params["command"]
            .as_str()
            .map_or_else(|| "run a command".into(), |c| format!("run: {c}")),
        "item/fileChange/requestApproval" => params["reason"]
            .as_str()
            .map_or_else(|| "file change".into(), |r| format!("file change: {r}")),
        "item/permissions/requestApproval" => "additional permissions".into(),
        "item/tool/requestUserInput" => "user input requested".into(),
        "mcpServer/elicitation/request" => format!(
            "MCP elicitation from {}",
            params["serverName"].as_str().unwrap_or("?")
        ),
        other => other.to_string(),
    }
}

impl<'a> Codex<'a> {
    pub fn new(store: &'a Store) -> Self {
        let socket = std::env::home_dir()
            .unwrap_or_default()
            .join(".codex/app-server-control/app-server-control.sock");
        Codex { store, socket }
    }

    /// Connect to the daemon; the handshake ends at `deadline` at the latest.
    async fn connect(&self, deadline: Option<Instant>) -> Result<Conn> {
        transport::connect(&self.socket, deadline).await
    }

    /// Subscribe to the thread's events (`thread/resume`, which also loads a not-loaded
    /// thread) and return its newest turn, without items. For a moment after `new`
    /// the thread's history is not readable yet and the daemon cannot resume it; that is
    /// retried every `RESUME_RETRY_INTERVAL`, at most `RESUME_RETRIES` times, within the
    /// caller's deadline.
    /// A thread another app-server process holds is `E_FOREIGN_LIVE` (`resume_error`).
    async fn subscribe(&self, conn: &Conn, thread_id: &str) -> Result<Option<protocol::Turn>> {
        let mut params = resume_latest_turn(thread_id);
        let settings = self.store.settings(&handle(thread_id))?;
        if settings.is_some_and(|s| s.full_access) {
            // A cold resume can restore the daemon's sandbox (docs/agents/codex.md#settings).
            params["sandbox"] = json!("danger-full-access");
        }
        let mut retries = 0;
        let resumed: protocol::ThreadResumeResponse = loop {
            match conn.call("thread/resume", &params).await {
                Err(e) if history_not_ready(&e) && retries < RESUME_RETRIES => {
                    retries += 1;
                    tokio::time::sleep(RESUME_RETRY_INTERVAL).await;
                }
                r => break r.map_err(resume_error)?,
            }
        };
        Ok(resumed
            .initial_turns_page
            .and_then(|p| p.data.into_iter().next()))
    }

    /// `turn/start`, accepted with the turn it started. What `settings` sets becomes the
    /// thread's setting for its later turns too (docs/agents/codex.md#settings).
    async fn start_turn(
        &self,
        conn: &Conn,
        thread_id: &str,
        intent: &NewIntent<'_>,
        settings: &Settings,
    ) -> Result<Target> {
        let params = TurnStartParams {
            thread_id,
            input: text_input(intent.message.delivered),
            client_user_message_id: intent.client_msg_id,
            model: settings.model.as_deref(),
            effort: settings.effort.as_deref(),
            sandbox_policy: settings
                .full_access
                .then(|| json!({"type": "dangerFullAccess"})),
        };
        let started: TurnResponse = conn
            .call("turn/start", params)
            .await
            .map_err(|e| submit_failed(self.store, intent.receipt_id, e))?;
        self.store
            .accept(intent.receipt_id, None, Some(&started.turn.id), None)?;
        Ok(Target::Turn(started.turn.id))
    }

    /// `thread/queue/add`, accepted with the queue id. On an `idle` thread this also runs
    /// `start_if_dormant`, without --wait too, so a plain send to an interrupted thread
    /// runs: the command stays connected up to `DORMANT_WINDOW` longer for it.
    async fn queue(
        &self,
        conn: &mut Conn,
        w: &mut Watch<'_>,
        intent: &NewIntent<'_>,
        idle: bool,
    ) -> Result<Target> {
        let params = json!({
            "threadId": w.thread_id,
            "clientUserMessageId": intent.client_msg_id,
            "input": text_input(intent.message.delivered),
        });
        let added: ThreadQueueAddResponse = conn
            .call("thread/queue/add", params)
            .await
            .map_err(|e| submit_failed(self.store, intent.receipt_id, e))?;
        let queue_id = added.queued_submission.id;
        self.store
            .accept(intent.receipt_id, Some(&queue_id), None, None)?;
        let queued = if idle {
            match self
                .start_if_dormant(conn, w, &queue_id, intent.receipt_id)
                .await?
            {
                Some(turn_id) => return Ok(Target::Turn(turn_id)),
                // A turn started, maybe a dormant one queued ahead, or nothing was dormant.
                // Until a `userMessage` ties a turn to this message, seconds later on a cold
                // thread, whether it runs or waits is unknown
                // (docs/agents/codex.md#sending-and-turn-end).
                None => false,
            }
        } else {
            // Behind the running turn.
            true
        };
        Ok(Target::Client {
            client_id: intent.client_msg_id.into(),
            receipt_id: intent.receipt_id.into(),
            queued,
        })
    }

    /// Start a submission `thread/queue/add` left dormant: on an idle thread whose last turn
    /// was interrupted (or hit a budget limit) nothing starts it
    /// (docs/agents/codex.md#sending-and-turn-end). Waits `DORMANT_WINDOW` for a
    /// `turn/started`, else calls `thread/queue/start`.
    /// Returns the turn when it started the submission itself; `None` when some turn started
    /// on its own or nothing was dormant.
    async fn start_if_dormant(
        &self,
        conn: &mut Conn,
        w: &mut Watch<'_>,
        queue_id: &str,
        receipt_id: &str,
    ) -> Result<Option<String>> {
        let end = Instant::now() + DORMANT_WINDOW;
        loop {
            match tokio::time::timeout_at(end, conn.next_event()).await {
                Err(_) => break,
                Ok(None) => {
                    return Err(Error::new(
                        ErrorCode::Transport,
                        "daemon connection lost after queueing; outcome unknown",
                    ));
                }
                Ok(Some(Event::Request(r))) => self.on_request(conn, w, r).await?,
                Ok(Some(Event::Notification { method, params })) => {
                    if method == "turn/started" && params["threadId"] == w.thread_id {
                        return Ok(None);
                    }
                }
            }
        }
        let params = json!({"threadId": w.thread_id, "queuedSubmissionId": queue_id});
        match conn
            .call::<TurnResponse>("thread/queue/start", params)
            .await
        {
            Ok(started) => {
                self.store
                    .accept(receipt_id, None, Some(&started.turn.id), None)?;
                Ok(Some(started.turn.id))
            }
            Err(e) if nothing_dormant(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// A server request reached this connection (live or replayed after resume; a
    /// replay of one already seen is ignored). It is recorded as an approval: under
    /// `deny`, approval requests get `deny_response` and become `declined`; everything
    /// else stays unanswered and `pending`.
    async fn on_request(&self, conn: &Conn, w: &mut Watch<'_>, r: ServerRequest) -> Result<()> {
        let ServerRequest { id, method, params } = r;
        let item_id = params["itemId"].as_str().map(String::from);
        if w.approvals
            .iter()
            .any(|a| a.request_id == id && a.item_id == item_id)
        {
            return Ok(());
        }
        let outcome = match (w.policy, deny_response(&method)) {
            (ApprovalPolicy::Deny, Some(body)) => {
                conn.respond(&id, body).await?;
                ApprovalOutcome::Declined
            }
            _ => ApprovalOutcome::Pending,
        };
        let a = Approval {
            handle: handle(params["threadId"].as_str().unwrap_or(w.thread_id)),
            turn_id: params["turnId"].as_str().map(String::from),
            item_id,
            request_id: id,
            summary: approval_summary(&method, &params),
            kind: method,
            outcome,
            raw: params,
        };
        record(self.store, &a);
        w.approvals.push(a);
        Ok(())
    }

    /// Handle server requests still buffered on the socket (`on_request`), close the
    /// connection, then settle the receipt with `progress` as the unknown-outcome state.
    async fn finish(
        &self,
        mut conn: Conn,
        res: Result<Option<model::Turn>>,
        receipt_id: Option<&str>,
        mut w: Watch<'_>,
        progress: Progress,
    ) -> Result<Outcome> {
        for r in conn.drain_requests() {
            if let Err(e) = self.on_request(&conn, &mut w, r).await {
                tracing::warn!("{e}");
            }
        }
        conn.close().await;
        settle(
            self.store,
            handle(w.thread_id),
            res,
            receipt_id,
            w.approvals,
            progress,
        )
    }

    /// What `wait` or `stop` looks for on the thread, and the receipt that names it.
    fn target(&self, handle: &str, target: &TurnRef) -> Result<(Target, Option<String>)> {
        Ok(match target {
            TurnRef::Turn(t) => (
                Target::Turn(t.clone()),
                self.store.receipt_by_turn(handle, t)?.map(|r| r.receipt_id),
            ),
            TurnRef::Receipt(r) => {
                let rec = wait_receipt(self.store, handle, r)?;
                let target = match rec.turn_id {
                    Some(t) => Target::Turn(t),
                    None => Target::Client {
                        client_id: rec.client_msg_id,
                        receipt_id: rec.receipt_id.clone(),
                        queued: false,
                    },
                };
                (target, Some(rec.receipt_id))
            }
        })
    }

    /// Search persisted history for the target, newest turn first (full items), until it
    /// is found or history ends (docs/architecture.md#adapters). A client id found in
    /// history is resolved to its turn.
    async fn lookup(&self, conn: &Conn, thread_id: &str, target: &mut Target) -> Result<Lookup> {
        let mut pages = conn.pages("thread/turns/list", turns_newest_first(thread_id));
        let mut starting = None;
        loop {
            let turns = match pages.next::<protocol::Turn>().await {
                Ok(Some(turns)) => turns,
                Ok(None) => {
                    return Ok(Lookup::Absent {
                        starting: starting.unwrap_or(true),
                    });
                }
                Err(e) if history_not_ready(&e) => return Ok(Lookup::Absent { starting: true }),
                Err(e) => return Err(e),
            };
            for turn in turns {
                // Only the newest turn can still be starting. An empty history can
                // also be the brief window before the first turn appears.
                starting.get_or_insert_with(|| {
                    turn.status == protocol::TurnStatus::InProgress && turn.items.is_empty()
                });
                let found = match &*target {
                    Target::Turn(id) => *id == turn.id,
                    Target::Client {
                        client_id,
                        receipt_id,
                        ..
                    } => {
                        let item = turn.items.iter().find_map(|i| match i {
                            Item::User(u) if u.client_id.as_deref() == Some(client_id) => {
                                Some(&u.id)
                            }
                            _ => None,
                        });
                        if let Some(item_id) = item {
                            self.store
                                .accept(receipt_id, None, Some(&turn.id), Some(item_id))?;
                        }
                        item.is_some()
                    }
                };
                if found {
                    *target = Target::Turn(turn.id.clone());
                    return Ok(match turn.status {
                        protocol::TurnStatus::InProgress => Lookup::Running(turn),
                        _ => Lookup::Done(to_turn(thread_id, turn)),
                    });
                }
            }
        }
    }

    /// Consume events until the target turn completes. The connection must
    /// already be subscribed to the thread.
    async fn observe(
        &self,
        conn: &mut Conn,
        w: &mut Watch<'_>,
        target: &mut Target,
    ) -> Result<model::Turn> {
        let thread_id = w.thread_id;
        loop {
            if conn.take_overflow() {
                tracing::warn!("event buffer overflowed; reconciling from history");
                if let Lookup::Done(t) = self.lookup(conn, thread_id, target).await? {
                    return Ok(t);
                }
            }
            let Some(ev) = conn.next_event().await else {
                return Err(Error::new(
                    ErrorCode::Transport,
                    "daemon connection lost while waiting; outcome unknown",
                ));
            };
            let (method, params) = match ev {
                Event::Request(r) => {
                    self.on_request(conn, w, r).await?;
                    continue;
                }
                Event::Notification { method, params } => (method, params),
            };
            if params["threadId"] != thread_id {
                continue;
            }
            if method == "serverRequest/resolved" {
                // Someone answered; a pending approval is no longer pending.
                let id = &params["requestId"];
                resolve(self.store, &mut w.approvals, |a| a.request_id == *id);
                continue;
            }
            match (method.as_str(), &*target) {
                (
                    "item/started" | "item/completed",
                    Target::Client {
                        client_id,
                        receipt_id,
                        ..
                    },
                ) => {
                    // An item that does not decode is not the one looked for.
                    if let Ok(ItemNotification {
                        turn_id,
                        item: Item::User(u),
                    }) = decode::<ItemNotification>(&method, &params)
                        && u.client_id.as_deref() == Some(client_id)
                    {
                        self.store
                            .accept(receipt_id, None, Some(&turn_id), Some(&u.id))?;
                        *target = Target::Turn(turn_id);
                    }
                }
                // Other turns' completions are skipped undecoded.
                ("turn/completed", Target::Turn(turn_id))
                    if params["turn"]["id"] == turn_id.as_str() =>
                {
                    let n: TurnCompletedNotification = decode(&method, &params)?;
                    return Ok(to_turn(&n.thread_id, n.turn));
                }
                _ => {}
            }
        }
    }

    /// Whether the daemon knows `method`, probed on a dummy thread: only a missing
    /// capability makes it unavailable; any other refusal means the method exists.
    async fn probe(&self, conn: &Conn, method: &str, params: Value) -> Check {
        match conn.request(method, params).await {
            Err(e) if matches!(e.code, ErrorCode::CapMissing | ErrorCode::Unsupported) => {
                Err(e.message)
            }
            _ => Ok(()),
        }
    }
}

/// Normalized messages of Codex turns (full items), each with the index of its turn, and the
/// client message id of each prompt that has one, by item id.
fn messages(turns: &[Value]) -> (Vec<(usize, Message)>, HashMap<String, String>) {
    let mut messages = Vec::new();
    let mut client_ids = HashMap::new();
    for (i, turn) in turns.iter().enumerate() {
        // A turn without an id cannot be named; the rest of the page still reads.
        let turn = match protocol::Turn::deserialize(turn) {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!("codex: skipped a turn: {e}");
                continue;
            }
        };
        // An item without its own time gets its turn's
        // (docs/agents/codex.md#sessions-and-history).
        let started = timestamp(turn.started_at);
        let completed = timestamp(turn.completed_at).or_else(|| started.clone());
        let at = |ms: Option<i64>, turn_time: &Option<String>| {
            ms.and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
                .map(|t| t.to_string())
                .or_else(|| turn_time.clone())
        };
        // A reply without a phase is the turn's reply only once the turn has ended.
        let ended = !matches!(
            turn.status,
            protocol::TurnStatus::InProgress | protocol::TurnStatus::Unknown
        );
        let reply_id = reply(&turn.items).filter(|_| ended).map(|a| a.id.clone());
        for item in turn.items {
            let message = match item {
                Item::User(u) => {
                    if let Some(c) = &u.client_id {
                        client_ids.insert(u.id.clone(), c.clone());
                    }
                    Message {
                        turn_id: turn.id.clone(),
                        role: Role::User,
                        phase: Phase::Prompt,
                        text: u.text(),
                        from: None,
                        timestamp: at(u.started_at_ms, &started),
                        item_id: u.id,
                    }
                }
                Item::Agent(a) => Message {
                    turn_id: turn.id.clone(),
                    role: Role::Assistant,
                    phase: match a.phase {
                        Some(AgentPhase::FinalAnswer) => Phase::Final,
                        Some(AgentPhase::Commentary | AgentPhase::PartialAnswer) => {
                            Phase::Commentary
                        }
                        None if reply_id.as_deref() == Some(a.id.as_str()) => Phase::Final,
                        _ => Phase::Other,
                    },
                    item_id: a.id,
                    text: a.text,
                    from: None,
                    timestamp: at(a.completed_at_ms, &completed),
                },
                Item::Tool(t) => Message {
                    turn_id: turn.id.clone(),
                    item_id: t.id,
                    role: Role::Assistant,
                    phase: Phase::Other,
                    text: t.text,
                    from: None,
                    timestamp: at(t.completed_at_ms, &completed),
                },
                Item::Other => continue,
            };
            messages.push((i, message));
        }
    }
    (messages, client_ids)
}

/// The queue id of a client message still waiting in the thread's queue.
async fn queue_id(conn: &Conn, thread_id: &str, client_id: &str) -> Result<Option<String>> {
    let mut pages = conn.pages("thread/queue/list", json!({"threadId": thread_id}));
    while let Some(entries) = pages.next::<QueuedEntry>().await? {
        if let Some(e) = entries
            .into_iter()
            .find(|e| e.client_user_message_id.as_deref() == Some(client_id))
        {
            return Ok(Some(e.id));
        }
    }
    Ok(None)
}

/// Unix seconds as an RFC 3339 timestamp.
fn timestamp(secs: Option<i64>) -> Option<String> {
    secs.and_then(|s| jiff::Timestamp::from_second(s).ok())
        .map(|t| t.to_string())
}

/// The message taken as a turn's reply, in a `turn/completed` summary as in history: the last
/// non-blank `final_answer`, else the last non-blank agent message without a phase
/// (docs/agents/codex.md#sessions-and-history).
fn reply(items: &[Item]) -> Option<&AgentMessage> {
    let last = |phase| {
        items.iter().rev().find_map(|i| match i {
            Item::Agent(a) if a.phase == phase && !a.text.trim().is_empty() => Some(a),
            _ => None,
        })
    };
    last(Some(AgentPhase::FinalAnswer)).or_else(|| last(None))
}

/// Build the normalized turn from a decoded Codex turn (summary or full items); the final
/// text is its `reply`.
fn to_turn(thread_id: &str, t: protocol::Turn) -> model::Turn {
    let final_text = reply(&t.items).map(|a| a.text.clone());
    model::Turn {
        handle: handle(thread_id),
        turn_id: t.id,
        status: match t.status {
            protocol::TurnStatus::Completed => TurnStatus::Completed,
            protocol::TurnStatus::Failed => TurnStatus::Failed,
            protocol::TurnStatus::Interrupted => TurnStatus::Interrupted,
            protocol::TurnStatus::InProgress | protocol::TurnStatus::Unknown => TurnStatus::Unknown,
        },
        error: t.error,
        final_text,
        duration_ms: t.duration_ms,
        basis: None,
    }
}

fn session_state(s: &ThreadStatus) -> SessionState {
    match s {
        ThreadStatus::Idle => SessionState::Idle,
        ThreadStatus::Active { active_flags } if !active_flags.is_empty() => SessionState::Waiting,
        ThreadStatus::Active { .. } => SessionState::Running,
        ThreadStatus::Unknown => SessionState::Unknown,
    }
}

impl Agent for Codex<'_> {
    async fn models(&self) -> Result<Vec<Model>> {
        let conn = self.connect(None).await?;
        let mut models = Vec::new();
        let mut pages = conn.pages("model/list", json!({"limit": 100}));
        while let Some(page) = pages.next::<ModelInfo>().await? {
            models.extend(page.into_iter().map(|m| {
                Model {
                    id: m.model,
                    efforts: m
                        .supported_reasoning_efforts
                        .into_iter()
                        .map(|e| e.reasoning_effort)
                        .collect(),
                }
            }));
        }
        conn.close().await;
        Ok(models)
    }

    async fn status(&self) -> AgentStatus {
        let daemon_status = async {
            match self.connect(None).await {
                Ok(conn) => {
                    let queue = self
                        .probe(
                            &conn,
                            "thread/queue/list",
                            json!({"threadId": DUMMY_THREAD}),
                        )
                        .await;
                    conn.close().await;
                    // The daemon's version can differ from the CLI's: it updates itself, and a
                    // running daemon keeps its version until restarted.
                    let server = probe("codex", &["app-server", "daemon", "version"], None)
                        .await
                        .ok()
                        .filter(|out| out.status.success())
                        .and_then(|out| serde_json::from_slice::<Value>(&out.stdout).ok())
                        .and_then(|v| v["appServerVersion"].as_str().map(String::from));
                    let shared = match server {
                        Some(v) => format!("daemon running (app-server {v})"),
                        None => "daemon running".into(),
                    };
                    (shared, Ok(()), queue)
                }
                Err(e) => {
                    let shared = match e.code {
                        ErrorCode::NoDaemon => "daemon not running",
                        _ => "daemon not reachable",
                    };
                    let daemon: Check = Err(e.message);
                    (shared.into(), daemon.clone(), daemon)
                }
            }
        };
        let (version, (shared, daemon, queue)) = tokio::join!(cli_version("codex"), daemon_status);
        let version = version.ok();
        AgentStatus {
            agent: "codex",
            version,
            shared: Some(shared),
            operations: vec![
                Operation::new("ls", &daemon),
                Operation::new("new", &daemon),
                Operation::new("send", &queue),
                Operation::new("read", &daemon),
                Operation::new("wait", &daemon),
                Operation::new("stop", &daemon),
                // Steer is turn/start, which `new` uses too.
                Operation::new("steer", &daemon),
                Operation::new("name", &daemon),
                Operation::new("fork", &daemon),
            ],
        }
    }

    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>> {
        let conn = self.connect(None).await?;
        let mut params = json!({
            "limit": limit,
            "sourceKinds": if filter.all { ALL_SOURCE_KINDS } else { DEFAULT_SOURCE_KINDS },
        });
        if let Some(c) = cursor {
            params["cursor"] = json!(c);
        }
        if let Some(cwd) = filter.cwd {
            params["cwd"] = json!(cwd);
        }
        let threads: CursorPage<Thread> = conn.call("thread/list", params).await?;
        let mut loaded = HashSet::new();
        let mut pages = conn.pages("thread/loaded/list", json!({"limit": 200}));
        while let Some(ids) = pages.next::<String>().await? {
            loaded.extend(ids);
        }
        conn.close().await;
        let mut items = Vec::new();
        let mut seen = HashSet::new();
        for t in threads.data {
            // The default listing scans rollout files and lists a thread once per file
            // (a thread resumed into a new file has several); the first row is the newest.
            if !seen.insert(t.id.clone()) {
                continue;
            }
            let h = handle(&t.id);
            let owned = self.store.is_owned(&h)?;
            // The daemon labels every thread it creates with its first client's name, which
            // can be agent-talk's on a thread it did not start
            // (docs/agents/codex.md#sessions-and-history).
            let origin = if owned {
                "agent-talk".to_string()
            } else {
                t.originator
                    .filter(|o| o != "agent-talk")
                    .unwrap_or_else(|| match t.source {
                        Value::String(s) => s,
                        other => other.to_string(),
                    })
            };
            items.push(Session {
                handle: h,
                agent: "codex",
                cwd: t.cwd,
                name: t.name,
                preview: t
                    .preview
                    .as_deref()
                    .map(|p| first_line(strip_provenance(p), 200)),
                observations: Observations {
                    history: History::Visible,
                    loaded: if loaded.contains(&t.id) {
                        Loaded::Yes
                    } else {
                        Loaded::No
                    },
                    origin,
                },
                state: session_state(&t.status),
                owned,
                id: t.id,
            });
        }
        Ok(Page {
            items,
            next_cursor: threads.next_cursor,
        })
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        let mut conn = self.connect(deadline).await?;
        // Nobody answers approvals on a thread agent-talk started: what needs one fails
        // and the model is told (docs/agents/codex.md#approvals). A sandbox or model not
        // given is the daemon's. A fork would take its source's approval policy, and answers
        // like `thread/start`, the connection subscribed to the new thread
        // (docs/agents/codex.md#sessions-and-history).
        let (method, mut params) = match req.base {
            Base::Dir(cwd) => ("thread/start", json!({"cwd": cwd})),
            Base::Fork(source) => (
                "thread/fork",
                json!({"threadId": source, "excludeTurns": true}),
            ),
        };
        params["approvalPolicy"] = json!("never");
        if let Some(m) = &req.settings.model {
            params["model"] = json!(m);
        }
        if req.settings.full_access {
            params["sandbox"] = json!("danger-full-access");
        }
        let started: ThreadStartResponse = conn.call(method, params).await?;
        let thread_id = started.thread.id;
        let handle = handle(&thread_id);
        let cwd = match req.base {
            Base::Dir(cwd) => cwd,
            Base::Fork(_) => started.thread.cwd.as_deref().unwrap_or_default(),
        };
        if let Some(name) = req.name {
            // Before turn/start, so that a failed naming sends nothing
            // (docs/agents/codex.md#sessions-and-history).
            let params = json!({"threadId": thread_id, "name": name});
            conn.call::<Value>("thread/name/set", params)
                .await
                .map_err(|mut e| {
                    if matches!(req.base, Base::Fork(_)) {
                        e.message = format!(
                            "{}; the fork {handle} got no message and is not used",
                            e.message
                        );
                    }
                    e
                })?;
        }
        // Recorded once the thread will get its first turn: a new thread whose naming failed
        // has no rollout and is listed nowhere, and a fork stays a copy that the error named.
        self.store.insert_owned(&handle, cwd, req.settings)?;
        let mut w = Watch::new(&thread_id, ApprovalPolicy::Deny);
        let receipt_id = uuid::Uuid::new_v4().to_string();
        let client_msg_id = uuid::Uuid::new_v4().to_string();
        let intent = NewIntent {
            receipt_id: &receipt_id,
            handle: &handle,
            client_msg_id: &client_msg_id,
            message: &req.message,
        };
        // thread/start took the model and sandbox but takes no effort.
        let effort = Settings {
            effort: req.settings.effort.clone(),
            ..Settings::default()
        };
        // Set once the agent accepted the submission.
        let mut target = None;
        let work = async {
            self.store.insert_intent(&intent)?;
            let submitted = self.start_turn(&conn, &thread_id, &intent, &effort).await?;
            let target = target.insert(submitted);
            if deadline.is_none() {
                return Ok(None);
            }
            // thread/start already subscribed this connection.
            self.observe(&mut conn, &mut w, target).await.map(Some)
        };
        // Without a deadline only a signal ends the work early; the receipt then becomes
        // `unknown` like after a deadline.
        let res = bounded(deadline, work).await;
        let progress = target.as_ref().map_or(Progress::Unknown, Target::progress);
        self.finish(conn, res, Some(&receipt_id), w, progress).await
    }

    async fn send(&self, thread_id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        let deadline = wait.deadline();
        let handle = handle(thread_id);
        let receipt_id = uuid::Uuid::new_v4().to_string();
        let client_msg_id = uuid::Uuid::new_v4().to_string();
        let intent = NewIntent {
            receipt_id: &receipt_id,
            handle: &handle,
            client_msg_id: &client_msg_id,
            message: &req.message,
        };
        let mut w = Watch::new(thread_id, approval_policy(self.store, &handle)?);
        let mut conn = self.connect(deadline).await?;
        // Set once the message is recorded: a send refused before that has no receipt.
        let mut receipt = None;
        // Set once the agent accepted the submission.
        let mut target = None;
        let work = async {
            // Always resume (subscribe) before submitting, on every path:
            // - on a not-loaded thread, thread/queue/add is accepted but stays dormant
            //   (no load, no turn) until some client resumes
            //   (docs/agents/codex.md#sending-and-turn-end);
            // - with --wait, no event of the resulting turn may be missed;
            // - the response carries the newest turn: whether the thread is idle (queue
            //   then checks for a dormant submission, a settings change needs it idle).
            let idle = self
                .subscribe(&conn, thread_id)
                .await?
                .is_none_or(|t| t.status != protocol::TurnStatus::InProgress);
            // A settings change needs turn/start: thread/queue/add ignores those fields
            // and a busy turn/start would join the running turn
            // (docs/agents/codex.md#settings).
            let change = !req.change.is_empty();
            if change && !idle {
                return Err(Error::new(
                    ErrorCode::Precondition,
                    "thread is running a turn and a queued message cannot carry model, effort \
                     or full access; send the change when the thread is idle",
                ));
            }
            self.store.insert_intent(&intent)?;
            receipt = Some(receipt_id.as_str());
            // turn/start joins the running turn or starts one on an idle thread, which is
            // what --steer asks for (docs/agents/codex.md#sending-and-turn-end). A sandbox
            // change can be lost at unload, so subscribe passes it again
            // (docs/agents/codex.md#settings).
            let submitted = if req.steer || change {
                self.start_turn(&conn, thread_id, &intent, req.change)
                    .await?
            } else {
                self.queue(&mut conn, &mut w, &intent, idle).await?
            };
            let target = target.insert(submitted);
            if deadline.is_none() {
                return Ok(None);
            }
            self.observe(&mut conn, &mut w, target).await.map(Some)
        };
        // Without a deadline only a signal ends the work early (as in `start`).
        let res = bounded(deadline, work).await;
        let progress = target.as_ref().map_or(Progress::Unknown, Target::progress);
        self.finish(conn, res, receipt, w, progress).await
    }

    async fn read(&self, thread_id: &str, q: &ReadQuery) -> Result<ReadPage> {
        let conn = self.connect(None).await?;
        let fetch = async |cursor: Option<&str>| {
            let mut params = turns_newest_first(thread_id);
            if let Some(c) = cursor {
                params["cursor"] = json!(c);
            }
            // In the window after a thread's first turn history is not readable yet
            // (docs/agents/codex.md#sessions-and-history): an empty page, as `lookup`
            // treats it.
            let page: CursorPage<Value> = match conn.call("thread/turns/list", params).await {
                Err(e) if history_not_ready(&e) => return Ok((Vec::new(), None)),
                r => r?,
            };
            Ok((page.data, page.next_cursor))
        };
        let history = RemoteHistory::fetch(q, fetch, |turns| Ok(messages(turns).0)).await?;
        conn.close().await;
        let (messages, client_ids) = messages(history.records());
        let mut page = history.page(q, messages)?;
        // Senders only for the prompts the page returns.
        for m in &mut page.messages.items {
            if let Some(c) = client_ids.get(&m.item_id) {
                m.from = self.store.sender_of(c)?;
            }
        }
        Ok(page)
    }

    async fn wait(&self, thread_id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        let handle = handle(thread_id);
        let (mut target, receipt_id) = self.target(&handle, target)?;
        let mut w = Watch::new(thread_id, approval_policy(self.store, &handle)?);
        let mut conn = self.connect(Some(deadline)).await?;
        let work = async {
            // History first: the turn may already be complete.
            if let Lookup::Done(t) = self.lookup(&conn, thread_id, &mut target).await? {
                return Ok(Some(t));
            }
            // A client message not in history may still sit in the queue, which proves the
            // daemon took it. Never resubmit.
            if let Target::Client {
                client_id,
                receipt_id,
                queued,
            } = &mut target
                && let Some(queue_id) = queue_id(&conn, thread_id, client_id).await?
            {
                self.store.accept(receipt_id, Some(&queue_id), None, None)?;
                *queued = true;
            }
            // Subscribe. This loads a not-loaded thread, whose queue the daemon then
            // drains unless its last turn was interrupted, and replays pending approvals;
            // both are buffered and handled by `observe`.
            self.subscribe(&conn, thread_id).await?;
            // Check again now that events are buffered, closing the gap before the subscription.
            // A turn id nobody vouches for is refused; one an accepted receipt names is
            // observed even while its rollout is still empty.
            match self.lookup(&conn, thread_id, &mut target).await? {
                Lookup::Done(t) => return Ok(Some(t)),
                Lookup::Absent { .. } if receipt_id.is_none() => {
                    return Err(Error::new(
                        ErrorCode::Precondition,
                        "turn not found in this thread",
                    ));
                }
                _ => {}
            }
            self.observe(&mut conn, &mut w, &mut target).await.map(Some)
        };
        let res = bounded(Some(deadline), work).await;
        let progress = target.progress();
        self.finish(conn, res, receipt_id.as_deref(), w, progress)
            .await
    }

    /// `turn/interrupt` names the turn, so the daemon itself leaves any other turn alone
    /// (docs/agents/codex.md#sending-and-turn-end).
    async fn stop(&self, thread_id: &str, target: &TurnRef) -> Result<()> {
        let (mut target, receipt) = self.target(&handle(thread_id), target)?;
        // `stop` is bounded by its caller (docs/behaviour.md#stopping).
        let conn = self.connect(None).await?;
        let res = async {
            // A queued message has no turn to stop. Once it leaves the queue its
            // client id may take seconds to appear in history.
            if let Target::Client { client_id, .. } = &target
                && queue_id(&conn, thread_id, client_id).await?.is_some()
            {
                return Err(Error::new(
                    ErrorCode::Precondition,
                    "the message is still queued; stop ends a running turn",
                ));
            }
            let turn = loop {
                match self.lookup(&conn, thread_id, &mut target).await? {
                    Lookup::Done(_) => return Ok(()),
                    Lookup::Running(turn) if receipt.is_some() && turn.items.is_empty() => {}
                    Lookup::Running(turn) => break turn,
                    Lookup::Absent { starting: true } if receipt.is_some() => {}
                    Lookup::Absent { .. } if receipt.is_some() => {
                        return Err(Error::new(
                            ErrorCode::Precondition,
                            "no turn of this thread has taken the message yet; stop ends a running turn",
                        ));
                    }
                    Lookup::Absent { .. } => {
                        return Err(Error::new(
                            ErrorCode::Precondition,
                            "turn not found in this thread",
                        ));
                    }
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            };
            // The turn's first user message started it; one that joined later (a steer) does
            // not make the turn agent-talk's.
            let starter = turn.items.iter().find_map(|i| match i {
                Item::User(u) => Some(u),
                _ => None,
            });
            let started_here = match starter.and_then(|u| u.client_id.as_deref()) {
                Some(client_id) => self.store.sender_of(client_id)?.is_some(),
                None => false,
            };
            if !started_here {
                return Err(not_started_here(&handle(thread_id), &turn.id));
            }
            let params = json!({"threadId": thread_id, "turnId": turn.id});
            match conn.request("turn/interrupt", params).await {
                // The turn ended since the lookup; `wait` reports how.
                Err(e) if not_active(&e) => Ok(()),
                r => r.map(|_| ()),
            }
        }
        .await;
        conn.close().await;
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A full-items turn in the shape of `thread/turns/list` (codex-cli 0.162.1): a
    // commentary, a tool call, the final answer, then a malformed and a phase-less agent
    // message.
    const FULL_TURN: &str = r#"{"id":"01a13552-4235-74b1-8363-86f62efed88f","items":[{"type":"userMessage","id":"01a13552-4236-7a52-8b0c-1f2e3d4c5b6a","clientId":null,"startedAtMs":1791895945123,"completedAtMs":1791895945124,"content":[{"type":"text","text":"check the build","text_elements":[]},{"type":"image","url":"data:,"}]},{"type":"agentMessage","id":"msg_1","text":"Running the build.","phase":"commentary","startedAtMs":1791895946000,"completedAtMs":1791895947500,"memoryCitation":null,"delivery":null,"questions":null},{"type":"commandExecution","id":"call_1","command":"cargo build","status":"completed","startedAtMs":1791895948000,"completedAtMs":1791895955250},{"type":"agentMessage","id":"msg_2","text":"The build passes.","phase":"final_answer","completedAtMs":null,"memoryCitation":null,"delivery":null,"questions":null},{"type":"agentMessage","text":"no id"},{"type":"agentMessage","id":"msg_3","text":"One more note.","phase":null,"completedAtMs":"soon"}],"itemsView":"full","status":"completed","error":null,"startedAt":1791895945,"completedAt":1791895962,"durationMs":16416}"#;

    fn turn(frame: &str) -> protocol::Turn {
        serde_json::from_str(frame).unwrap()
    }

    /// The final text is the last `final_answer`, else the last message without a phase,
    /// never commentary, in history and in the `turn/completed` summary alike.
    #[test]
    fn final_text_is_codex_final_message() {
        let t = to_turn("t", turn(FULL_TURN));
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("The build passes."));
        assert!(t.error.is_none());

        // A turn interrupted after its commentary (app-server 0.172.0): history holds the
        // commentary, the `turn/completed` summary no item; neither has a final text.
        let history = r#"{"id":"01a231db-bf76-7981-a8e8-1b426d3518c0","items":[{"type":"agentMessage","id":"msg_1","text":"I’ll run `sleep 30` in the shell, then reply as requested.","phase":"commentary"}],"status":"interrupted","error":null}"#;
        let summary = r#"{"id":"01a231db-bf76-7981-a8e8-1b426d3518c0","items":[],"itemsView":"notLoaded","status":"interrupted","error":null}"#;
        for frame in [history, summary] {
            let t = to_turn("t", turn(frame));
            assert_eq!(t.status, TurnStatus::Interrupted);
            assert_eq!(t.final_text, None, "{frame}");
        }

        // A model that sets no phase: its last message is the reply.
        let phaseless = r#"{"id":"t1","items":[{"type":"agentMessage","id":"msg_1","text":"Looking.","phase":"commentary"},{"type":"agentMessage","id":"msg_2","text":"Done.","phase":null}],"status":"completed","error":null}"#;
        assert_eq!(
            to_turn("t", turn(phaseless)).final_text.as_deref(),
            Some("Done.")
        );
    }

    /// A message carries its item's time, the start for a prompt and the end for a reply or
    /// tool call, or its turn's when the item has no readable one. The agent's phase decides
    /// the message phase, a tool call is an `other` message, and items that do not decode
    /// are skipped.
    #[test]
    fn messages_map_items_and_phases() {
        let raw: Value = serde_json::from_str(FULL_TURN).unwrap();
        let (messages, _) = messages(&[raw]);
        let got: Vec<_> = messages
            .iter()
            .map(|(i, m)| (*i, m.item_id.as_str(), m.role, m.phase, m.text.as_str()))
            .collect();
        let prompt_id = "01a13552-4236-7a52-8b0c-1f2e3d4c5b6a";
        assert_eq!(
            got,
            [
                (0, prompt_id, Role::User, Phase::Prompt, "check the build"),
                (
                    0,
                    "msg_1",
                    Role::Assistant,
                    Phase::Commentary,
                    "Running the build."
                ),
                (
                    0,
                    "call_1",
                    Role::Assistant,
                    Phase::Other,
                    "[commandExecution] completed cargo build"
                ),
                (
                    0,
                    "msg_2",
                    Role::Assistant,
                    Phase::Final,
                    "The build passes."
                ),
                (0, "msg_3", Role::Assistant, Phase::Other, "One more note."),
            ]
        );
        let (_, prompt) = &messages[0];
        assert_eq!(prompt.turn_id, "01a13552-4235-74b1-8363-86f62efed88f");
        let times: Vec<_> = messages
            .iter()
            .map(|(_, m)| m.timestamp.as_deref().unwrap())
            .collect();
        assert_eq!(
            times,
            [
                "2026-10-13T12:52:25.123Z",
                "2026-10-13T12:52:27.5Z",
                "2026-10-13T12:52:35.25Z",
                "2026-10-13T12:52:42Z",
                "2026-10-13T12:52:42Z",
            ]
        );
    }

    /// A model that sets no phase: the last message is `final` once the turn has ended, as
    /// `wait` reports it, and not while the turn runs.
    #[test]
    fn a_reply_without_a_phase_is_final_once_the_turn_ended() {
        let phases = |status: &str| {
            let raw = json!({"id": "t1", "status": status, "items": [
                {"type": "agentMessage", "id": "m1", "text": "Looking."},
                {"type": "agentMessage", "id": "m2", "text": "Done."},
            ]});
            let (turn, _) = messages(&[raw]);
            turn.iter().map(|(_, m)| m.phase).collect::<Vec<_>>()
        };
        assert_eq!(phases("completed"), [Phase::Other, Phase::Final]);
        assert_eq!(phases("inProgress"), [Phase::Other, Phase::Other]);
    }
}
