//! Mistral Vibe adapter (docs/agents/vibe.md).
//!
//! Every command runs one `vibe-app-server` child and speaks Vibe's app-server protocol on
//! its stdio. A child that opens a session holds Vibe's lease on it until it exits, and Vibe
//! refuses a second opener (`session_busy`), which agent-talk maps to `E_LOCKED` (its own
//! child) or `E_FOREIGN_LIVE`; agent-talk takes no lock of its own. A turn cut off with its
//! child stays saved as running, and the next opener would run it again. So a command
//! observes its turn to the end even without `--wait`, ends it with `turn/interrupt` at a
//! deadline, and opens a session with `interruptLeftTurn`. Every open is `headless`, as
//! `vibe -p` runs: the session starts no scheduled loop or goal while agent-talk holds it.
//!
//! agent-talk's client message id becomes the id of the user entry, and the turn id is
//! Vibe's. `ls`, `read`, `wait` and `models` use a child that opens no session: it reads any
//! session, whoever holds it (`history.rs` normalizes the entries).

mod history;

use crate::agents::acp::{self, Conn, Event};
use crate::agents::child::{agent_cmd, cli_version, running_child};
use crate::agents::history::{ReadPage, ReadQuery, RemoteHistory, first_line};
use crate::agents::lifecycle::{
    bounded, note_waiting, record, request_stop, settle, stop_receipt, stop_requested,
    submit_failed, wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Base, Check, ListFilter, Operation, Outgoing, SendRequest, Settings,
    StartRequest, TurnRef, Wait,
};
use crate::model::{
    self, Approval, Error, ErrorCode, Loaded, Model, Observations, Outcome, Page, Phase, Progress,
    Result, Session, SessionState, TurnStatus,
};
use crate::store::{NewIntent, Store};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

/// How long a command keeps the child for `turn/completed` after `turn/interrupt`, which
/// Vibe sends within a second (docs/agents/vibe.md#sending-and-turn-end).
const WIND_DOWN: Duration = Duration::from_secs(10);
/// How often `wait` reads the state of a turn that another process runs.
const POLL: Duration = Duration::from_secs(1);
/// History entries per request, for `read`.
const ENTRIES: u32 = 200;
/// History entries per request when looking for one turn or message: Vibe's largest page.
const SEARCH_PAGE: u32 = 500;
/// How long `models` waits for the server to load the model catalogue
/// (docs/agents/vibe.md#settings).
const CATALOGUE_WAIT: Duration = Duration::from_secs(5);
/// The approval policy that is full access (docs/agents/vibe.md#approvals).
const FULL_ACCESS: &str = "auto-approve";

pub struct Vibe<'a> {
    store: &'a Store,
}

fn handle(id: &str) -> String {
    format!("vibe:{id}")
}

/// A `vibe-app-server` child after the protocol's handshake. It advertises no callback
/// kind, so Vibe itself denies whatever needs approval (docs/agents/vibe.md#approvals).
/// Sessions run in their own working directory, wherever the server was started.
async fn connect() -> Result<Conn> {
    let mut cmd = agent_cmd("vibe-app-server");
    cmd.current_dir(std::env::temp_dir());
    let conn = acp::connect(cmd, "vibe-app-server")?;
    let client = json!({"name": "agent-talk", "version": env!("CARGO_PKG_VERSION"), "entrypoint": "programmatic"});
    conn.request("initialize", json!({"clientInfo": client}))
        .await?;
    conn.notify("initialized", json!({})).await?;
    Ok(conn)
}

/// The protocol's code of a refused request, and the error's `data`. The codes are strings
/// (`conflict`, `not_found`, `invalid_params`), so `AgentError` holds the whole error object
/// as its data.
fn refusal(e: &Error) -> (&str, &Value) {
    let raw = e.agent_error.as_ref().and_then(|a| a.data.as_ref());
    match raw {
        Some(raw) => (raw["code"].as_str().unwrap_or_default(), &raw["data"]),
        None => ("", &Value::Null),
    }
}

/// `session/read`: the session's state with its latest turn, asked without history. The
/// host answers it for any session, whoever holds it; an id Vibe does not know is refused.
async fn session_state(conn: &Conn, id: &str) -> Result<Value> {
    let params = json!({"sessionId": id, "history": null});
    match conn.request("session/read", params).await {
        Ok(mut v) => Ok(v["state"].take()),
        Err(mut e) => {
            if refusal(&e).0 == "not_found" {
                e.message = format!("unknown Vibe session {id}");
            }
            Err(e)
        }
    }
}

/// The session's working directory, which must still exist: its turns run there.
fn session_cwd(id: &str, state: &Value) -> Result<String> {
    let cwd = state["session"]["cwd"].as_str().unwrap_or_default();
    if !Path::new(cwd).is_dir() {
        return Err(Error::new(
            ErrorCode::Precondition,
            format!(
                "the directory {cwd:?} of {} no longer exists; Vibe would have nowhere to run it",
                handle(id)
            ),
        ));
    }
    Ok(cwd.to_string())
}

/// `config/model/write` on the open session `id`, for this session only: without
/// `sessionOnly` Vibe makes the values the user's default (docs/agents/vibe.md#settings).
async fn set_model(conn: &Conn, id: &str, model: Option<&str>, effort: Option<&str>) -> Result<()> {
    if model.is_none() && effort.is_none() {
        return Ok(());
    }
    let mut params = json!({"sessionId": id, "sessionOnly": true});
    if let Some(m) = model {
        params["modelAlias"] = json!(m);
    }
    if let Some(e) = effort {
        params["reasoningEffort"] = json!(e);
    }
    // Vibe can refuse the write inside a successful response.
    let written = conn.request("config/model/write", params).await?;
    let failures = written["failures"]
        .as_array()
        .map_or(&[][..], Vec::as_slice);
    if written["rejected"] == true || !failures.is_empty() {
        let why: Vec<&str> = failures.iter().filter_map(Value::as_str).collect();
        let why = match written["reason"].as_str() {
            Some(reason) => reason.to_string(),
            None => why.join("; "),
        };
        return Err(Error::new(
            ErrorCode::Precondition,
            format!("Vibe refused the model or level: {why}"),
        ));
    }
    Ok(())
}

async fn set_policy(conn: &Conn, id: &str, policy: &str) -> Result<()> {
    let params = json!({"sessionId": id, "approvalPolicy": policy});
    conn.request("session/approvalPolicy/update", params)
        .await?;
    Ok(())
}

/// Visit the session's history from its newest entry back, a page at a time, until `visit`
/// returns false or the history ends. `session/history/list` cannot filter for this: it
/// applies a turn filter to a window of the newest entries only, 500 at first
/// (docs/agents/vibe.md#sessions-and-history).
async fn walk_back(conn: &Conn, id: &str, mut visit: impl FnMut(&Value) -> bool) -> Result<()> {
    let mut cursor: Option<String> = None;
    loop {
        let mut params = json!({"sessionId": id, "page": {"limit": SEARCH_PAGE}});
        if let Some(c) = &cursor {
            params["page"]["cursor"] = json!(c);
        }
        let page = conn.request("session/history/list", params).await?;
        let entries = page["items"].as_array().into_iter().flatten();
        if !entries.rev().all(&mut visit) {
            return Ok(());
        }
        match page["nextCursor"].as_str() {
            Some(c) if cursor.as_deref() != Some(c) => cursor = Some(c.to_string()),
            _ => return Ok(()),
        }
    }
}

/// Events until `turn/completed` reports the end of the turn `turn_id`; its `turn`.
async fn completed(conn: &mut Conn, turn_id: &str) -> Result<Value> {
    loop {
        match conn.next_event().await {
            Some(Event::Notification { method, mut params })
                if method == "turn/completed" && params["turn"]["id"] == turn_id =>
            {
                return Ok(params["turn"].take());
            }
            Some(_) => {}
            None => {
                return Err(Error::new(
                    ErrorCode::Transport,
                    "vibe-app-server exited while agent-talk was observing; outcome unknown",
                ));
            }
        }
    }
}

/// End the running turn Vibe's way, with `turn/interrupt`, and return it as `turn/completed`
/// reports it: `interrupted`, or as it ended when it ended first, which refuses the interrupt
/// (docs/agents/vibe.md#sending-and-turn-end).
async fn interrupt(conn: &mut Conn, id: &str, turn_id: &str) -> Result<Value> {
    let ended = async {
        let params = json!({"sessionId": id, "expectedTurnId": turn_id});
        let _ = conn.request("turn/interrupt", params).await;
        completed(conn, turn_id).await
    };
    tokio::time::timeout(WIND_DOWN, ended)
        .await
        .unwrap_or_else(|_| {
            Err(Error::new(
                ErrorCode::Timeout,
                "vibe-app-server did not end the turn after turn/interrupt",
            ))
        })
}

impl<'a> Vibe<'a> {
    pub fn new(store: &'a Store) -> Self {
        Vibe { store }
    }

    /// `e`, a refused `session/resume` or `session/fork` of `id`, as agent-talk's error:
    /// `session_busy` names the app server that holds the lease, which is `E_LOCKED` when it
    /// is a child agent-talk recorded for the session and `E_FOREIGN_LIVE` otherwise
    /// (docs/agents/vibe.md#writers-and-liveness). The agent's error is kept.
    fn open_error(&self, id: &str, mut e: Error) -> Error {
        let data = refusal(&e).1;
        if data["harnessCode"] != "session_busy" {
            return e;
        }
        let pid = data["details"]["process_id"].as_u64();
        let h = handle(id);
        let ours = pid.is_some_and(|p| {
            self.store
                .processes(&h)
                .is_ok_and(|procs| procs.iter().any(|(_, q)| u64::from(*q) == p))
        });
        let holder = pid.map_or_else(|| "a process".into(), |p| format!("pid {p}"));
        (e.code, e.message) = if ours {
            (
                ErrorCode::Locked,
                format!(
                    "a vibe-app-server started by another agent-talk command ({holder}) still holds {h}; Vibe lets one process open a session at a time"
                ),
            )
        } else {
            (
                ErrorCode::ForeignLive,
                format!(
                    "{h} is open in another process ({holder}: a Vibe TUI, vibe -p or another client); Vibe lets one process open a session at a time, so agent-talk only reads it until that process exits"
                ),
            )
        };
        e
    }

    /// Copy the session `source` into a new one, which the connection then holds, and make
    /// it the caller's: Vibe gives a fork its source's approval policy, model and level and
    /// no title (docs/agents/vibe.md#sessions-and-history). Returns the fork's id and
    /// working directory.
    async fn fork(
        &self,
        conn: &Conn,
        source: &str,
        name: Option<&str>,
        settings: &Settings,
    ) -> Result<(String, String)> {
        // Read before the fork exists, so that the calls left to fail after it are the ones
        // that give it its own access.
        let cwd = session_cwd(source, &session_state(conn, source).await?)?;
        let policy = if settings.full_access {
            FULL_ACCESS.to_string()
        } else {
            let config = conn.request("config/read", json!({"cwd": cwd})).await?;
            let default = config["config"]["defaultApprovalPolicy"].as_str();
            default.map(String::from).ok_or_else(|| {
                Error::new(
                    ErrorCode::Transport,
                    "config/read named no default approval policy",
                )
            })?
        };
        let params = json!({"sourceSessionId": source, "agentConfig": {"headless": true}});
        let forked = conn.request("session/fork", params).await.map_err(|e| {
            let mut e = self.open_error(source, e);
            if matches!(e.code, ErrorCode::Locked | ErrorCode::ForeignLive) {
                e.message
                    .push_str("; Vibe copies only a session that no process has open");
            } else if e.message.contains("a turn is still running") {
                // A process left the turn behind (docs/agents/vibe.md#limitations).
                e.message.push_str(
                    " No process runs that turn any more: a send to the session ends it, and the fork then works.",
                );
            }
            e
        })?;
        let id = forked["state"]["session"]["id"].as_str().ok_or_else(|| {
            Error::new(
                ErrorCode::Transport,
                format!("session/fork returned no session id: {forked}"),
            )
        })?;
        // The fork has its source's approval policy until the first call is taken. Opened
        // headless it runs nothing before its first message, and agent-talk deletes nothing,
        // so a refusal names the copy left behind.
        let own = async {
            set_policy(conn, id, &policy).await?;
            set_model(
                conn,
                id,
                settings.model.as_deref(),
                settings.effort.as_deref(),
            )
            .await?;
            if let Some(title) = name {
                let params = json!({"sessionId": id, "title": title});
                conn.request("session/rename", params).await?;
            }
            Ok(())
        };
        own.await.map_err(|mut e: Error| {
            e.message = format!(
                "{}; the fork {id} got no message, is not used and may have its source's approval policy",
                e.message
            );
            e
        })?;
        Ok((id.to_string(), cwd))
    }

    /// The ended turn `turn` (Vibe's `PublicTurn`) of the session `id` as agent-talk reports
    /// it. Its reply and the tool calls Vibe denied in it come from its entries, which are
    /// read back from the newest to the entry of an earlier turn; the denials are recorded. A
    /// turn without entries is not one of the session's.
    async fn ended(
        &self,
        conn: &Conn,
        id: &str,
        turn: &Value,
        basis: &str,
    ) -> Result<(model::Turn, Vec<Approval>)> {
        let h = handle(id);
        let turn_id = turn["id"].as_str().unwrap_or_default();
        let mut entries = Vec::new();
        let in_turn = |e: &Value| {
            if e["turnId"] == turn_id {
                entries.push(e.clone());
                return true;
            }
            entries.is_empty() || !e["turnId"].is_string()
        };
        walk_back(conn, id, in_turn).await?;
        if entries.is_empty() {
            return Err(Error::new(
                ErrorCode::Precondition,
                format!("{h} has no turn {turn_id}"),
            ));
        }
        entries.reverse();
        let (turn, denied) = history::turn(&h, turn, &entries, basis);
        for a in &denied {
            record(self.store, a);
        }
        Ok((turn, denied))
    }

    /// Record the intent, start its turn on the session `id`, which `conn` holds, and
    /// observe it until it ends or `wait`'s deadline passes, then settle the receipt. The
    /// turn needs this connection until it ends, so without a deadline it is still observed
    /// to its end, and no turn is reported; a keeper (the MCP server) gets the outcome at
    /// acceptance. The caller closes `conn`.
    async fn run(
        &self,
        conn: &mut Conn,
        id: &str,
        message: &Outgoing<'_>,
        wait: Wait,
    ) -> Result<Outcome> {
        let h = handle(id);
        let receipt_id = uuid::Uuid::new_v4().to_string();
        // Vibe stores it as the id of the user entry, which finds the turn again when the
        // answer to `turn/start` was lost (docs/agents/vibe.md#sessions-and-history).
        let client_msg_id = uuid::Uuid::new_v4().to_string();
        self.store.insert_intent(&NewIntent {
            receipt_id: &receipt_id,
            handle: &h,
            client_msg_id: &client_msg_id,
            message,
        })?;
        // The child holds the session until it exits; a later command tells it from a
        // foreign holder by its pid.
        if let Some(pid) = conn.pid() {
            self.store.insert_process(&receipt_id, &h, pid)?;
        }
        let deadline = wait.deadline();
        let keeper = match wait {
            Wait::Accepted(keeper) => keeper,
            Wait::Turn(_) => None,
        };
        let mut accepted = false;
        let mut approvals = Vec::new();
        let res = async {
            let params = json!({
                "sessionId": id,
                "message": [{"type": "text", "text": message.delivered}],
                "clientUserMessageId": client_msg_id,
            });
            let started = conn.request("turn/start", params).await;
            let turn_id = started
                .and_then(|v| {
                    v["turn"]["id"].as_str().map(String::from).ok_or_else(|| {
                        Error::new(
                            ErrorCode::Transport,
                            format!("turn/start returned no turn id: {v}"),
                        )
                    })
                })
                .map_err(|e| submit_failed(self.store, &receipt_id, e))?;
            self.store
                .accept(&receipt_id, None, Some(&turn_id), Some(&client_msg_id))?;
            accepted = true;
            if let Some(keeper) = keeper {
                let at_acceptance = settle(
                    self.store,
                    h.clone(),
                    Ok(None),
                    Some(&receipt_id),
                    Vec::new(),
                    Progress::Running,
                );
                match at_acceptance {
                    Ok(o) => {
                        let _ = keeper.send(o);
                    }
                    Err(e) => tracing::warn!("{e}"),
                }
            }
            // `agent-talk stop` reaches the turn through this command, which holds its
            // connection (docs/architecture.md#adapters). An end that came with the stop
            // request is taken first.
            let observed = tokio::select! {
                biased;
                res = bounded(deadline, completed(conn, &turn_id)) => Some(res),
                () = stop_requested(self.store, &receipt_id) => None,
            };
            let ended = match observed {
                Some(Ok(turn)) => turn,
                Some(Err(mut e)) => {
                    if matches!(e.code, ErrorCode::Timeout | ErrorCode::Interrupted) {
                        // The child dies with this command, and Vibe would keep the turn as
                        // running for the next opener to run again.
                        e.message.push_str(match interrupt(conn, id, &turn_id).await {
                            Ok(_) => "; no Vibe process outlives the command, so agent-talk ended the turn with turn/interrupt unless it finished first; wait with its receipt reads how it ended",
                            Err(_) => "; no Vibe process outlives the command, and Vibe did not confirm agent-talk's turn/interrupt: the turn may be left unfinished, which agent-talk's next send to the session ends and another Vibe client may run again",
                        });
                    }
                    return Err(e);
                }
                None => interrupt(conn, id, &turn_id).await?,
            };
            let (turn, denied) = self
                .ended(conn, id, &ended, "turn/completed event")
                .await?;
            approvals = denied;
            Ok(deadline.is_some().then_some(turn))
        }
        .await;
        let progress = if accepted {
            Progress::Running
        } else {
            Progress::Unknown
        };
        settle(self.store, h, res, Some(&receipt_id), approvals, progress)
    }

    /// An `ls` row; none for an item without an id. `held` are the sessions some process
    /// has open (docs/agents/vibe.md#writers-and-liveness).
    fn session(&self, item: &Value, held: &HashSet<&str>) -> Result<Option<Session>> {
        let Some(id) = item["id"].as_str() else {
            return Ok(None);
        };
        let h = handle(id);
        let owned = self.store.is_owned(&h)?;
        let status = item["status"]["type"].as_str().unwrap_or_default();
        let (state, loaded) = match (held.contains(id), status) {
            (true, "running") => (SessionState::Running, Loaded::Yes),
            (true, "blocked") => (SessionState::Waiting, Loaded::Yes),
            // An idle TUI holds its session too.
            (true, _) => (SessionState::Unknown, Loaded::Yes),
            // The holder went away between the listing and the leases.
            (false, "running" | "blocked") => (SessionState::Unknown, Loaded::Unknown),
            (false, _) => (SessionState::Idle, Loaded::No),
        };
        Ok(Some(Session {
            handle: h,
            agent: "vibe",
            id: id.to_string(),
            cwd: item["cwd"].as_str().map(String::from),
            name: item["title"].as_str().map(String::from),
            preview: item["preview"].as_str().map(preview),
            observations: Observations {
                history: model::History::Visible,
                loaded,
                origin: if owned { "agent-talk" } else { "vibe" }.into(),
            },
            state,
            owned,
        }))
    }
}

/// Vibe's preview of a first prompt for `ls`. Vibe turns line breaks into spaces, so a
/// provenance header ends at its bracket rather than at a blank line.
fn preview(text: &str) -> String {
    let body = text
        .split_once("] ")
        .filter(|(head, _)| head.starts_with("[from ") && head.contains(" via agent-talk"))
        .map_or(text, |(_, body)| body);
    first_line(body, 200)
}

/// Vibe's home, where it keeps its sessions and configuration.
fn vibe_home() -> PathBuf {
    match std::env::var_os("VIBE_HOME") {
        Some(d) => PathBuf::from(d),
        None => std::env::home_dir().unwrap_or_default().join(".vibe"),
    }
}

impl Agent for Vibe<'_> {
    async fn models(&self) -> Result<Vec<Model>> {
        let mut conn = connect().await?;
        let res = async {
            // Right after the handshake the server knows only the local default model; it
            // announces the catalogue to a subscriber once it has loaded it
            // (docs/agents/vibe.md#settings).
            conn.request("config/subscribe", json!({})).await?;
            let loaded = async {
                while let Some(ev) = conn.next_event().await {
                    if matches!(&ev, Event::Notification { method, .. } if method == "config/changed") {
                        return;
                    }
                }
            };
            let _ = tokio::time::timeout(CATALOGUE_WAIT, loaded).await;
            let read = conn.request("config/read", json!({})).await?;
            let models = read["config"]["models"].as_array().into_iter().flatten();
            Ok(models
                .filter_map(|m| {
                    Some(Model {
                        id: m["alias"].as_str()?.to_string(),
                        efforts: m["thinkingLevels"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|l| l.as_str().map(String::from))
                            .collect(),
                    })
                })
                .collect())
        }
        .await;
        conn.close().await;
        res
    }

    async fn status(&self) -> AgentStatus {
        let version = cli_version("vibe").await;
        let cli: Check = version.as_ref().map(|_| ()).map_err(String::clone);
        AgentStatus {
            agent: "vibe",
            version: version.ok(),
            shared: None,
            operations: vec![
                Operation::new("ls", &cli),
                Operation::new("new", &cli),
                Operation::new("send", &cli),
                Operation::new("read", &cli),
                Operation::new("wait", &cli),
                Operation::new("stop", &Ok(())),
                Operation::new(
                    "steer",
                    &Err("Vibe joins a message into a running turn only on the connection that runs it, and its session lease keeps every other process out".into()),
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
        // Without its home Vibe has no session to list, as when it is not installed.
        if !vibe_home().is_dir() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor: None,
            });
        }
        let conn = connect().await?;
        let res = async {
            // Vibe lists root sessions, newest first, and pages them with its own cursor.
            let mut params = json!({"limit": limit.min(500)});
            if let Some(c) = filter.cwd {
                params["cwd"] = json!(c);
            }
            if let Some(c) = cursor {
                params["cursor"] = json!(c);
            }
            let listed = conn.request("session/list", params).await?;
            let leases = conn.request("session/lease/subscribe", json!({})).await?;
            let held: HashSet<&str> = leases["held"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|l| l["sessionId"].as_str())
                .collect();
            let mut items = Vec::new();
            for item in listed["items"].as_array().into_iter().flatten() {
                items.extend(self.session(item, &held)?);
            }
            Ok(Page {
                items,
                next_cursor: listed["nextCursor"].as_str().map(String::from),
            })
        }
        .await;
        conn.close().await;
        res
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        let mut conn = connect().await?;
        let res = async {
            let s = req.settings;
            let (id, cwd) = match req.base {
                Base::Dir(cwd) => {
                    // A client-chosen id; Vibe saves the session at its first turn, so a
                    // refused start leaves nothing (docs/agents/vibe.md#sessions-and-history).
                    let id = uuid::Uuid::new_v4().to_string();
                    let config = json!({"cwd": cwd, "headless": true});
                    let mut params =
                        json!({"sessionId": id, "agentConfig": config, "sessionOnly": true});
                    if s.full_access {
                        params["agentConfig"]["approvalPolicy"] = json!(FULL_ACCESS);
                    }
                    if let Some(m) = &s.model {
                        params["model"] = json!(m);
                    }
                    if let Some(e) = &s.effort {
                        params["reasoningEffort"] = json!(e);
                    }
                    if let Some(n) = req.name {
                        params["title"] = json!(n);
                    }
                    conn.request("session/start", params).await?;
                    (id, cwd.to_string())
                }
                Base::Fork(source) => self.fork(&conn, source, req.name, s).await?,
            };
            self.store.insert_owned(&handle(&id), &cwd, s)?;
            self.run(&mut conn, &id, &req.message, wait).await
        }
        .await;
        conn.close().await;
        res
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        let h = handle(id);
        let mut conn = connect().await?;
        let res = async {
            session_cwd(id, &session_state(&conn, id).await?)?;
            // A turn that a process left running would run again on this connection before
            // the new one, repeating what it did; Vibe ends it instead
            // (docs/agents/vibe.md#sending-and-turn-end).
            let params = json!({
                "sessionId": id,
                "interruptLeftTurn": true,
                "agentConfig": {"headless": true},
            });
            let resumed = conn
                .request("session/resume", params)
                .await
                .map_err(|e| self.open_error(id, e))?;
            // Vibe imports a session of its older store format under a new id as it opens
            // it; the handle then names a session that takes no message
            // (docs/agents/vibe.md#limitations).
            if let Some(now) = resumed["state"]["session"]["id"].as_str()
                && now != id
            {
                return Err(Error::new(
                    ErrorCode::Precondition,
                    format!(
                        "Vibe imported {h}, a session of its older store format, as {}; send to that session",
                        handle(now)
                    ),
                ));
            }
            // Vibe keeps model, level and policy with the session, so only the values the
            // send was given are applied, before anything is recorded. A model brings its own
            // level, so the level the session's settings hold goes with it. Vibe saves the
            // policy at once, and the model and level when the turn starts
            // (docs/agents/vibe.md#settings).
            if let Some(settings) = req.settings {
                let change = req.change;
                let effort = match change.model {
                    Some(_) => settings.effort.as_deref(),
                    None => change.effort.as_deref(),
                };
                set_model(&conn, id, change.model.as_deref(), effort).await?;
                if change.full_access {
                    set_policy(&conn, id, FULL_ACCESS).await?;
                    self.store.update_settings(&h, |s| s.full_access = true)?;
                }
            }
            self.run(&mut conn, id, &req.message, wait).await
        }
        .await;
        conn.close().await;
        res
    }

    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage> {
        let conn = connect().await?;
        let res = async {
            let state = session_state(&conn, id).await?;
            let active = state["session"]["status"]["activeTurnId"].as_str();
            let fetch = async |cursor: Option<&str>| {
                let mut page = json!({"limit": ENTRIES});
                if let Some(c) = cursor {
                    page["cursor"] = json!(c);
                }
                let params = json!({"sessionId": id, "page": page});
                let mut v = conn.request("session/history/list", params).await?;
                let mut items = v["items"]
                    .as_array_mut()
                    .map(std::mem::take)
                    .unwrap_or_default();
                items.reverse();
                Ok((items, v["nextCursor"].as_str().map(String::from)))
            };
            let normalize = |entries: &[Value]| Ok(history::messages(entries, active));
            let fetched = RemoteHistory::fetch(q, fetch, normalize).await?;
            let mut messages = history::messages(fetched.records(), active);
            for (_, m) in &mut messages {
                if m.phase == Phase::Prompt {
                    m.from = self.store.sender_of(&m.item_id)?;
                }
            }
            fetched.page(q, messages)
        }
        .await;
        conn.close().await;
        res
    }

    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        let h = handle(id);
        let (mut turn_id, receipt) = match target {
            TurnRef::Turn(t) => (Some(t.clone()), self.store.receipt_by_turn(&h, t)?),
            TurnRef::Receipt(r) => {
                let rec = wait_receipt(self.store, &h, r)?;
                (rec.turn_id.clone(), Some(rec))
            }
        };
        let conn = connect().await?;
        let mut approvals = Vec::new();
        let work = async {
            // Whether the child that was to start this prompt's turn was found gone on the
            // previous round; the state is read once more after it, since the child may have
            // started the turn in between.
            let mut gone = false;
            loop {
                // Vibe reports one turn with a status, the session's latest
                // (docs/agents/vibe.md#sending-and-turn-end).
                let state = session_state(&conn, id).await?;
                let latest = &state["turns"][0];
                // A receipt without a turn id names its message, the turn's input entry.
                let ours = match (&turn_id, &receipt) {
                    (Some(t), _) => latest["id"] == t.as_str(),
                    (None, Some(r)) => latest["inputEntryId"] == r.client_msg_id.as_str(),
                    (None, None) => false,
                };
                match (&turn_id, &receipt) {
                    _ if ours => {
                        let latest_id = latest["id"].as_str().unwrap_or_default();
                        if turn_id.is_none()
                            && let Some(r) = &receipt
                        {
                            let item = Some(r.client_msg_id.as_str());
                            self.store
                                .accept(&r.receipt_id, None, Some(latest_id), item)?;
                            turn_id = Some(latest_id.to_string());
                        }
                        // Vibe reads a turn whose process is gone as `interrupted`, so a
                        // turn `in_progress` has a live holder.
                        if latest["status"] != "in_progress" {
                            let basis = "session/read: the status of the session's latest turn";
                            let (turn, denied) = self.ended(&conn, id, latest, basis).await?;
                            approvals = denied;
                            return Ok(turn);
                        }
                    }
                    // A session runs one turn at a time, so a turn that has entries and is
                    // not the latest has ended; Vibe no longer says how.
                    (Some(t), _) => {
                        let basis = "session/history/list: a later turn has started";
                        let (mut turn, denied) =
                            self.ended(&conn, id, &json!({"id": t}), basis).await?;
                        turn.error = Some(
                            json!({"message": "Vibe reports the status of a session's latest turn only"}),
                        );
                        approvals = denied;
                        return Ok(turn);
                    }
                    (None, Some(r)) => {
                        if gone {
                            // The turn may have started and been followed by another: the
                            // user entry carries the client message id and names its turn.
                            let mut found = None;
                            let by_id = |e: &Value| {
                                if e["id"] != r.client_msg_id.as_str() {
                                    return true;
                                }
                                found = e["turnId"].as_str().map(String::from);
                                false
                            };
                            walk_back(&conn, id, by_id).await?;
                            if let Some(t) = found {
                                let item = Some(r.client_msg_id.as_str());
                                self.store.accept(&r.receipt_id, None, Some(&t), item)?;
                                turn_id = Some(t);
                                continue;
                            }
                            return Ok(model::Turn {
                                handle: h.clone(),
                                turn_id: r.client_msg_id.clone(),
                                status: TurnStatus::Unknown,
                                error: Some(json!({"message": "Vibe's history holds no message for this prompt"})),
                                final_text: None,
                                duration_ms: None,
                                basis: Some(
                                    "session/read; the vibe-app-server agent-talk started for this prompt has exited"
                                        .into(),
                                ),
                            });
                        }
                        gone = running_child(self.store, &r.receipt_id).await?.is_none();
                        if gone {
                            continue;
                        }
                    }
                    (None, None) => unreachable!("a turn target carries its id"),
                }
                tokio::time::sleep(POLL).await;
            }
        };
        let res = bounded(Some(deadline), work).await.map(Some).map_err(|e| {
            note_waiting(
                e,
                "waiting for the turn to end in Vibe's store (session/read, polled every second)",
            )
        });
        conn.close().await;
        let receipt_id = receipt.map(|r| r.receipt_id);
        settle(
            self.store,
            h,
            res,
            receipt_id.as_deref(),
            approvals,
            Progress::Running,
        )
    }

    /// The command that sent the turn holds its connection and interrupts it
    /// (docs/agents/vibe.md#sending-and-turn-end).
    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()> {
        let receipt = stop_receipt(self.store, &handle(id), target)?;
        request_stop(self.store, &receipt.receipt_id).await?;
        Ok(())
    }
}
