//! Grok CLI adapter (docs/agents/grok.md).
//!
//! Every mutation runs one `grok agent … stdio` child speaking ACP: `--leader`, a proxy
//! into the user's shared leader, when the leader socket answers a connect, else
//! `--no-leader`, an in-process agent that holds the session only while the command runs.
//! `--leader` is never passed without a live socket, since it spawns a persistent leader
//! when none listens (docs/agents/grok.md#interface).
//!
//! agent-talk's `promptId` (the intent's client message id) becomes the persisted
//! `turn_completed.prompt_id`, so it is the turn id. History, turn ends after the
//! command and listings come from the session store (`sessions.rs`, `updates.rs`).

mod sessions;
mod updates;
mod watch;

use self::sessions::{Active, Summary};
use self::updates::{History, first_prompt};
use self::watch::{End, Watch};
use crate::agents::acp::{self, Conn};
use crate::agents::child::{agent_cmd, cli_version, lock, pid_alive, unlocked};
use crate::agents::history::{Cut, ReadPage, ReadQuery, first_line};
use crate::agents::lifecycle::{
    ApprovalPolicy, approval_policy, bounded, not_started_here, note_waiting, reject_unstarted,
    request_stop, settle, stop_requested, submit_failed, wait_receipt,
};
use crate::agents::{
    Agent, AgentStatus, Base, Check, ListFilter, Operation, SendRequest, Settings, StartRequest,
    TurnRef, Wait, keyset_page, strip_provenance,
};
use crate::model::{
    self, Error, ErrorCode, Loaded, Model, Observations, Outcome, Page, Progress, Receipt,
    ReceiptState, Result, Session, SessionState, TurnStatus,
};
use crate::store::{NewIntent, Store};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

/// Why agent-talk refuses a second writer (docs/agents/grok.md#writers-and-liveness).
const SECOND_WRITER: &str = "Grok has no lock between processes: a second writer marks the running turn interrupted and the two processes' memories of the session diverge";
/// How long a command whose deadline passed keeps the direct-mode child to end the
/// turn cleanly after `session/cancel`.
const WIND_DOWN: Duration = Duration::from_secs(10);

pub struct Grok<'a> {
    store: &'a Store,
    /// `$GROK_HOME`, default `~/.grok`.
    home: PathBuf,
    /// `$GROK_LEADER_SOCKET`, passed on as `--leader-socket`.
    leader_socket: Option<PathBuf>,
}

fn handle(id: &str) -> String {
    format!("grok:{id}")
}

/// Session ids are UUIDs; anything else is refused before it reaches a path.
fn check_id(id: &str) -> Result<()> {
    uuid::Uuid::parse_str(id).map(|_| ()).map_err(|_| {
        Error::new(
            ErrorCode::Precondition,
            format!("invalid Grok session id {id}; expected a UUID"),
        )
    })
}

/// `params` with `_meta.yoloMode: true` when the session gets full access: on `session/new`,
/// on the load of a fork, and on a direct-mode `session/load`, for this process's session only
/// (docs/agents/grok.md#settings).
fn with_yolo(mut params: Value, full_access: bool) -> Value {
    if full_access {
        params["_meta"] = json!({"yoloMode": true});
    }
    params
}

/// `session/set_config_option`: `config` (`model`, `reasoning_effort`) of the session,
/// which Grok applies at once and saves with it (docs/agents/grok.md#settings). Returns the
/// session's effort after the change as Grok reports it, `None` when its model has no efforts.
async fn set_config(conn: &Conn, id: &str, config: &str, value: &str) -> Result<Option<String>> {
    let params = json!({"sessionId": id, "configId": config, "value": value});
    match conn.request("session/set_config_option", params).await {
        Ok(r) => Ok(r["configOptions"]
            .as_array()
            .and_then(|o| o.iter().find(|o| o["id"] == "reasoning_effort"))
            .and_then(|o| o["currentValue"].as_str())
            .map(str::to_string)),
        Err(mut e) => {
            e.message = format!("{config} {value} refused: {}", e.message);
            Err(e)
        }
    }
}

/// Set the model, then the effort, of `settings` on session `id` (handle `h`): Grok refuses an
/// effort the current model does not offer (docs/agents/grok.md#settings). Grok keeps each
/// value it takes even when the next one is refused, so each is stored for a session
/// agent-talk started as soon as Grok takes it, a model with the effort Grok reports after it
/// (docs/behaviour.md#settings).
async fn configure(
    conn: &Conn,
    store: &Store,
    h: &str,
    id: &str,
    settings: &Settings,
) -> Result<()> {
    if let Some(m) = &settings.model {
        let effort = set_config(conn, id, "model", m).await?;
        store.update_settings(h, |s| {
            s.model = Some(m.clone());
            s.effort = effort;
        })?;
    }
    if let Some(e) = &settings.effort {
        set_config(conn, id, "reasoning_effort", e).await?;
        store.update_settings(h, |s| s.effort = Some(e.clone()))?;
    }
    Ok(())
}

/// `_x.ai/session/info` through the leader: the session's state while the leader holds it,
/// `None` when it does not. This attaches the connection to a resident session without
/// loading a dormant one (docs/agents/grok.md#writers-and-liveness).
async fn held(conn: &Conn, id: &str) -> Result<Option<Value>> {
    let v = conn
        .request("_x.ai/session/info", json!({"sessionId": id}))
        .await?;
    held_state(v, id)
}

/// The answer of `_x.ai/session/info` for session `id`. Only the empty object means the
/// leader does not hold the session; anything else that is not its state is an error, since
/// the direct route would then open a second writer beside the leader.
fn held_state(v: Value, id: &str) -> Result<Option<Value>> {
    // The state sits under a nested `result`.
    let state = match v {
        Value::Object(mut o) => o.remove("result"),
        _ => None,
    };
    match state {
        Some(Value::Object(s)) if s.is_empty() => Ok(None),
        Some(Value::Object(s))
            if s.get("sessionId").and_then(Value::as_str) == Some(id)
                && s.get("runningPromptId")
                    .is_none_or(|p| p.is_null() || p.is_string()) =>
        {
            Ok(Some(Value::Object(s)))
        }
        state => Err(Error::new(
            ErrorCode::Transport,
            format!(
                "the Grok leader answered _x.ai/session/info for {id} with {}; agent-talk cannot tell whether the leader holds the session",
                state.map_or_else(
                    || "no result".to_string(),
                    |s| first_line(&s.to_string(), 200)
                )
            ),
        )),
    }
}

/// A session as `_x.ai/sessions/list` describes it, for `ls`. `resident` and `activity`
/// describe the process that answers, so they mean something only through a leader
/// (docs/agents/grok.md#writers-and-liveness).
struct Listed {
    session_id: String,
    resident: bool,
    /// `working`, `needs_input` (a permission request waits), `idle`, `dormant`; `unknown`
    /// when the row names none.
    activity: String,
}

impl Listed {
    /// A row of the list; none without a session id. A `resident` or `activity` that does
    /// not fit keeps the row, so that `ls` still shows what the row says.
    fn new(row: &Value) -> Option<Listed> {
        Some(Listed {
            session_id: row["sessionId"].as_str()?.to_string(),
            resident: row["resident"] == true,
            activity: row["activity"].as_str().unwrap_or("unknown").to_string(),
        })
    }
}

/// How the `grok agent` child is started.
struct Spawn<'a> {
    /// `--leader` (a proxy into the live leader) instead of `--no-leader`.
    leader: bool,
    /// `--leader-socket`, passed only when `GROK_LEADER_SOCKET` is set.
    leader_socket: Option<&'a Path>,
}

impl Spawn<'_> {
    /// The child's command in `cwd`. GROK_HOME and GROK_LEADER_SOCKET are honoured by the
    /// child as by agent-talk.
    fn command(&self, cwd: &Path) -> tokio::process::Command {
        let mut cmd = agent_cmd("grok");
        // `grok agent` has no --no-auto-update (only `grok agent leader` does), so the
        // environment switch instead (docs/agents/grok.md#interface).
        cmd.env("GROK_DISABLE_AUTOUPDATER", "1").arg("agent");
        cmd.arg(if self.leader {
            "--leader"
        } else {
            "--no-leader"
        });
        if let Some(p) = self.leader_socket {
            cmd.arg("--leader-socket").arg(p);
        }
        cmd.arg("stdio").current_dir(cwd);
        cmd
    }
}

/// The leader as seen at the start of this command: its socket answered a connect.
struct Leader {
    /// The pid in `leader.lock` at the probe, to report a leader Grok spawned since.
    pid: Option<u32>,
}

/// How this command reaches a session (docs/agents/grok.md#interface).
enum Route {
    /// Through the live leader, which holds the session; clients of one leader do not
    /// exclude each other. `running`: a turn of the session runs there, which a steer joins.
    Leader { leader: Leader, running: bool },
    /// A `--no-leader` child that holds the session while the command runs, under
    /// agent-talk's lock.
    Direct { _lock: File },
}

impl<'a> Grok<'a> {
    pub fn new(store: &'a Store) -> Self {
        let home_dir = std::env::home_dir().unwrap_or_default();
        let home =
            std::env::var_os("GROK_HOME").map_or_else(|| home_dir.join(".grok"), PathBuf::from);
        Grok {
            store,
            home,
            leader_socket: std::env::var_os("GROK_LEADER_SOCKET").map(PathBuf::from),
        }
    }

    /// `$GROK_LEADER_SOCKET`, default `<home>/leader.sock`.
    fn socket(&self) -> PathBuf {
        self.leader_socket
            .clone()
            .unwrap_or_else(|| self.home.join("leader.sock"))
    }

    /// The pid in the leader's lock file, which sits next to its socket (`leader.sock`,
    /// `leader.lock`; a custom socket `x.sock` has `x.lock`).
    fn leader_pid(&self) -> Option<u32> {
        std::fs::read_to_string(self.socket().with_extension("lock"))
            .ok()?
            .trim()
            .parse()
            .ok()
    }

    /// Connect to the leader socket. Only a missing socket, a refused connection (a
    /// stale socket file, e.g. after the leader died) or a path too long for a Unix
    /// socket (macOS: 104 bytes, where Grok cannot listen either) means "no leader"
    /// (docs/agents/grok.md#interface).
    fn leader(&self) -> Result<Option<Leader>> {
        let pid = self.leader_pid();
        let socket = self.socket();
        match std::os::unix::net::UnixStream::connect(&socket) {
            Ok(_) => Ok(Some(Leader { pid })),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::NotFound
                        | std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::InvalidInput
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(Error::new(
                ErrorCode::Transport,
                format!(
                    "cannot probe the Grok leader socket {}: {e}. A sandbox that blocks local network access fails this way; agent-talk needs to reach the socket to tell whether a leader runs",
                    socket.display()
                ),
            )),
        }
    }

    /// A note when `leader.lock` names another pid than at the probe: the leader that
    /// answered exited in between and the `--leader` child spawned a new one.
    fn leader_change(&self, leader: &Leader) -> Option<String> {
        let before = leader.pid;
        let after = self.leader_pid();
        (before != after).then(|| {
            let note = format!(
                "the Grok leader pid changed during this command ({before:?} -> {after:?}): the leader that answered the probe exited and grok agent --leader spawned a new one, which keeps running"
            );
            tracing::warn!("{note}");
            note
        })
    }

    /// A `grok agent` child in `cwd`, initialized: `--leader` (only after `leader()`
    /// found a live socket) or `--no-leader`.
    async fn connect(&self, cwd: &Path, leader: bool) -> Result<Conn> {
        let opts = Spawn {
            leader,
            leader_socket: self.leader_socket.as_deref(),
        };
        acp::spawn(opts.command(cwd), "grok agent").await
    }

    /// The leader's own view of the sessions (`_x.ai/sessions/list`), when one runs; what
    /// cannot be read is left out with a warning.
    async fn leader_sessions(&self) -> Vec<Listed> {
        match self.leader() {
            Ok(Some(_)) => {}
            Ok(None) => return Vec::new(),
            Err(e) => {
                tracing::warn!("{e}");
                return Vec::new();
            }
        }
        // The client process needs some cwd; `_x.ai/sessions/list` covers all.
        let conn = match self.connect(&std::env::temp_dir(), true).await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!("leader client: {e}");
                return Vec::new();
            }
        };
        let listed = match conn.request("_x.ai/sessions/list", json!({})).await {
            // The sessions sit under a nested `result`.
            Ok(v) => v["result"]["sessions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Listed::new)
                .collect(),
            Err(e) => {
                tracing::warn!("leader sessions/list: {e}");
                Vec::new()
            }
        };
        conn.close().await;
        listed
    }

    /// A recorded child of the session that is still alive and whose turn has
    /// no `turn_completed` yet in the session directory `dir` (a pid alone may have been
    /// reused).
    fn own_run(&self, id: &str, dir: &Path) -> Result<Option<u32>> {
        let alive: Vec<_> = self
            .store
            .processes(&handle(id))?
            .into_iter()
            .filter(|(_, pid)| pid_alive(*pid))
            .collect();
        if alive.is_empty() {
            return Ok(None);
        }
        let history = History::new(updates::load(&dir.join("updates.jsonl"))?);
        for (receipt_id, pid) in alive {
            let ended = self.store.receipt(&receipt_id)?.is_some_and(|r| {
                history
                    .find(&r.client_msg_id)
                    .is_some_and(|s| history.spans[s].end.is_some())
            });
            if !ended {
                return Ok(Some(pid));
            }
        }
        Ok(None)
    }

    /// Refuse a direct-mode write while another process holds the session: a TUI
    /// listed in `active_sessions.json` (no leader holds the session, or the leader path
    /// would have been taken), or a grok agent another agent-talk command
    /// started.
    fn refuse_live(&self, id: &str, dir: &Path) -> Result<()> {
        if let Some(a) = sessions::active(&self.home)?
            .into_iter()
            .find(|a| a.session_id == id && pid_alive(a.pid))
        {
            return Err(Error::new(
                ErrorCode::ForeignLive,
                format!(
                    "{} is open in a Grok TUI (pid {}, active_sessions.json) that runs it in process, outside any leader; {SECOND_WRITER}, so agent-talk only reads this session. Exit the TUI, or run it with --leader so agent-talk can join it through the leader",
                    handle(id),
                    a.pid
                ),
            ));
        }
        if let Some(pid) = self.own_run(id, dir)? {
            return Err(Error::new(
                ErrorCode::Locked,
                format!(
                    "a grok agent started by another agent-talk command (pid {pid}) is still running {}; {SECOND_WRITER}",
                    handle(id)
                ),
            ));
        }
        Ok(())
    }

    /// How a send reaches the session, and the connection: through the leader only when
    /// the leader holds the session (a session it does not hold may be held in process by
    /// a TUI); otherwise directly, under agent-talk's lock and only while no other process
    /// holds the session.
    async fn route(&self, id: &str, dir: &Path, cwd: &Path) -> Result<(Route, Conn)> {
        if let Some(leader) = self.leader()? {
            let conn = self.connect(cwd, true).await?;
            match held(&conn, id).await {
                Ok(Some(state)) => {
                    // A turn waiting on a permission request runs too: an interject joins
                    // it (docs/agents/grok.md#sending-and-turn-end).
                    let running = !state["runningPromptId"].is_null();
                    return Ok((Route::Leader { leader, running }, conn));
                }
                Ok(None) => conn.close().await,
                Err(e) => {
                    conn.close().await;
                    return Err(e);
                }
            }
        }
        let lock = lock(&handle(id), SECOND_WRITER)?;
        self.refuse_live(id, dir)?;
        let conn = self.connect(cwd, false).await?;
        Ok((Route::Direct { _lock: lock }, conn))
    }

    /// The turn `wait` or `stop` names, and the receipt of the message that became it.
    fn target(&self, h: &str, target: &TurnRef) -> Result<(String, Option<Receipt>)> {
        match target {
            TurnRef::Turn(t) => Ok((t.clone(), self.store.receipt_by_turn(h, t)?)),
            TurnRef::Receipt(r) => {
                let rec = wait_receipt(self.store, h, r)?;
                let turn_id = match (&rec.turn_id, rec.state) {
                    (Some(t), _) => t.clone(),
                    // Only a steer message is accepted without a turn: Grok stores its
                    // `interjectionId` nowhere, so nothing in updates.jsonl names it
                    // (docs/agents/grok.md#sending-and-turn-end).
                    (None, ReceiptState::Accepted) => {
                        return Err(Error::new(
                            ErrorCode::Precondition,
                            format!(
                                "steer receipt {r} was accepted but the turn it joined was not seen; read {h} to find it"
                            ),
                        ));
                    }
                    // The promptId, recorded as the client message id before submission.
                    (None, _) => rec.client_msg_id.clone(),
                };
                Ok((turn_id, Some(rec)))
            }
        }
    }

    /// The session's working directory, from `summary.json`; it must still exist.
    fn session_cwd(dir: &Path) -> Result<String> {
        match sessions::summary(dir)?.info.cwd {
            Some(c) if Path::new(&c).is_dir() => Ok(c),
            Some(c) => Err(Error::new(
                ErrorCode::Precondition,
                format!(
                    "the session's directory {c} no longer exists; session/load would run it elsewhere"
                ),
            )),
            None => Err(Error::new(
                ErrorCode::Precondition,
                "summary.json records no working directory for this session",
            )),
        }
    }

    /// Record the intent, submit its text as a prompt on the loaded session and observe
    /// it until it ends or `wait`'s deadline passes, then settle the receipt. Without a
    /// deadline the outcome goes to `wait`'s keeper, if any, once the prompt is accepted.
    /// The caller closes `conn`.
    async fn run(
        &self,
        conn: &mut Conn,
        id: &str,
        intent: &NewIntent<'_>,
        policy: ApprovalPolicy,
        wait: Wait,
        route: &Route,
    ) -> Result<Outcome> {
        self.store.insert_intent(intent)?;
        // Direct mode: the child is the session's writer until it exits; later commands
        // tell it from a foreign writer by its pid.
        if let Route::Direct { .. } = route
            && let Some(pid) = conn.pid()
        {
            self.store
                .insert_process(intent.receipt_id, intent.handle, pid)?;
        }
        let response = conn
            .submit(
                "session/prompt",
                json!({
                    "sessionId": id,
                    "prompt": [{"type": "text", "text": intent.message.delivered}],
                    "_meta": {"promptId": intent.client_msg_id},
                }),
            )
            .await
            .map_err(|e| reject_unstarted(self.store, intent.receipt_id, e))?;
        let shared = matches!(route, Route::Leader { .. });
        let mut w = Watch::prompt(
            self.store,
            id,
            intent.receipt_id,
            intent.client_msg_id,
            response,
            policy,
            shared,
        );
        // Without a deadline the turn is still observed to its end, on both routes, and no
        // turn is reported; only a signal ends it early. A direct-mode turn needs this
        // connection until it ends, and through a leader only an observing command declines
        // the requests of sessions agent-talk started (docs/agents/grok.md#sending-and-turn-end).
        // A keeper (the MCP server) gets the outcome at acceptance.
        let deadline = wait.deadline();
        let observe = async {
            if let Wait::Accepted(Some(keeper)) = wait {
                if let Some(end) = w.until_accepted(conn).await? {
                    return Ok(end);
                }
                match settle(
                    self.store,
                    handle(id),
                    Ok(None),
                    Some(intent.receipt_id),
                    w.approvals.clone(),
                    w.progress(),
                ) {
                    Ok(o) => {
                        let _ = keeper.send(o);
                    }
                    Err(e) => tracing::warn!("{e}"),
                }
            }
            w.finish(conn).await
        };
        // `agent-talk stop` reaches a direct-mode turn through this command, which holds its
        // connection; in a leader it cancels the turn there (docs/architecture.md#adapters).
        let observed = tokio::select! {
            res = bounded(deadline, observe) => Some(res),
            () = stop_requested(self.store, intent.receipt_id), if !shared => None,
        };
        let unfinished = |e: &Error| matches!(e.code, ErrorCode::Timeout | ErrorCode::Interrupted);
        let (res, note) = match (observed, route) {
            // A stop that came as the response did finds the turn over.
            (None, _) if w.ended() => (w.finish(conn).await, None),
            (None, _) => (cancel(&mut w, conn, id).await, None),
            (Some(mut res), Route::Leader { leader, .. }) => {
                if let Err(e) = &mut res
                    && unfinished(e)
                {
                    e.message
                        .push_str("; the turn continues in the Grok leader");
                }
                (res, self.leader_change(leader))
            }
            // The child dies with this command and would take the turn down mid-step.
            (Some(mut res), Route::Direct { .. }) => {
                if let Err(e) = &mut res
                    && unfinished(e)
                {
                    // A deadline that fell while the drain after the response ran finds the
                    // turn over.
                    if !w.ended() {
                        let _ = cancel(&mut w, conn, id).await;
                    }
                    e.message.push_str("; in direct mode no process outlives the command, so agent-talk ended the turn with session/cancel unless it finished first; wait with its receipt reads how it ended from updates.jsonl");
                }
                (res, None)
            }
        };
        let h = handle(id);
        let res = res.and_then(|end| match end.result {
            Ok(v) => Ok(w.turn(
                h.clone(),
                end.turn_id,
                &v,
                "session/prompt response",
                note.as_deref(),
            )),
            // A refusal of the prompt itself; an error after acceptance is a failed turn,
            // except a lost connection, whose outcome is unknown (docs/behaviour.md#receipts).
            Err(e) if !w.accepted() => Err(submit_failed(self.store, intent.receipt_id, e)),
            Err(e) if e.code == ErrorCode::Transport => Err(e),
            Err(e) => Ok(model::Turn {
                handle: h.clone(),
                turn_id: end.turn_id,
                status: TurnStatus::Failed,
                error: Some(json!({"message": e.message, "agent_error": e.agent_error})),
                final_text: w.final_text(),
                duration_ms: None,
                basis: Some("session/prompt error response".into()),
            }),
        });
        let progress = w.progress();
        settle(
            self.store,
            h,
            res.map(|t| deadline.is_some().then_some(t)),
            Some(intent.receipt_id),
            w.approvals,
            progress,
        )
    }

    /// `session/load` (replays the history as notifications before its response;
    /// they are discarded) and the load result.
    async fn session_load(
        &self,
        conn: &mut Conn,
        id: &str,
        cwd: &str,
        full_access: bool,
    ) -> Result<Value> {
        let params = with_yolo(
            json!({"sessionId": id, "cwd": cwd, "mcpServers": []}),
            full_access,
        );
        let r = conn.request("session/load", params).await?;
        conn.discard_notifications();
        Ok(r)
    }

    /// `send --steer` on a session whose turn runs in the leader: `_x.ai/interject` joins
    /// it, or starts a fallback turn if it ended meanwhile
    /// (docs/agents/grok.md#sending-and-turn-end). The caller closes `conn`.
    async fn steer(
        &self,
        conn: &mut Conn,
        id: &str,
        cwd: &str,
        req: &SendRequest<'_>,
        deadline: Option<Instant>,
        leader: &Leader,
    ) -> Result<Outcome> {
        let h = handle(id);
        let policy = approval_policy(self.store, &h)?;
        let loaded = self.session_load(conn, id, cwd, false).await?;
        let running = loaded["_meta"]["x.ai/runningPromptId"]
            .as_str()
            .map(String::from);
        let receipt_id = uuid::Uuid::new_v4().to_string();
        let client_msg_id = uuid::Uuid::new_v4().to_string();
        self.store.insert_intent(&NewIntent {
            receipt_id: &receipt_id,
            handle: &h,
            client_msg_id: &client_msg_id,
            message: &req.message,
        })?;
        // Grok echoes `interjectionId` in `_x.ai/session/interjection` to every attached
        // client and stores it nowhere (docs/agents/grok.md#sending-and-turn-end).
        let params = json!({
            "sessionId": id,
            "text": req.message.delivered,
            "interjectionId": client_msg_id,
        });
        // Bounded like the observation below: a deadline or a signal leaves the receipt
        // `unknown` instead of `pending`.
        // The ack (`status: queued`) is the acceptance; the turn it joined comes with
        // `_x.ai/session/interjection`. A store failure after the ack leaves the receipt with
        // the error, as a lost ack does.
        let submitted = bounded(deadline, conn.request("_x.ai/interject", params))
            .await
            .map_err(|e| submit_failed(self.store, &receipt_id, e))
            .and_then(|_| self.store.accept(&receipt_id, None, None, None));
        if let Err(e) = submitted {
            return settle(
                self.store,
                h,
                Err(e),
                Some(&receipt_id),
                Vec::new(),
                Progress::Unknown,
            );
        }
        let mut w = Watch::steer(self.store, id, &receipt_id, &client_msg_id, running, policy);
        let observe = async {
            if deadline.is_some() {
                w.finish(conn).await.map(Some)
            } else {
                // Without --wait: only until the joined turn is known.
                let joined = w.until_running(conn);
                let _ = tokio::time::timeout(Duration::from_secs(5), joined).await;
                Ok(None)
            }
        };
        let res = bounded(deadline, observe).await;
        let note = self.leader_change(leader);
        // A steer message's turn ends with the joined turn's
        // `_x.ai/session/prompt_complete`, or a fallback turn's `turn_completed`, never
        // an error.
        let res = res.map(|end| match end {
            Some(End {
                turn_id,
                result: Ok(v),
            }) => Some(w.turn(
                h.clone(),
                turn_id,
                &v,
                "the joined turn's end, reported by the leader",
                note.as_deref(),
            )),
            _ => None,
        });
        let progress = w.progress();
        settle(self.store, h, res, Some(&receipt_id), w.approvals, progress)
    }

    /// An `ls` row for the session in `dir`.
    fn session(
        &self,
        dir: &Path,
        s: Summary,
        active: &[Active],
        listed: &[Listed],
    ) -> Result<Session> {
        let id = s.info.id;
        let h = handle(&id);
        let owned = self.store.is_owned(&h)?;
        let tui = active
            .iter()
            .any(|a| a.session_id == id && pid_alive(a.pid));
        let resident = listed
            .iter()
            .find(|l| l.session_id == id)
            .filter(|l| l.resident);
        let own_pid = self.own_run(&id, dir)?;
        let state = match (own_pid, resident.map(|l| l.activity.as_str())) {
            (Some(_), _) | (None, Some("working")) => SessionState::Running,
            (None, Some("needs_input")) => SessionState::Waiting,
            (None, Some("idle")) => SessionState::Idle,
            _ => SessionState::Unknown,
        };
        let loaded = own_pid.is_some() || tui || resident.is_some();
        let updates_path = dir.join("updates.jsonl");
        Ok(Session {
            handle: h,
            agent: "grok",
            cwd: s.info.cwd,
            name: s.generated_title,
            preview: first_prompt(&updates_path).map(|p| first_line(strip_provenance(&p), 200)),
            observations: Observations {
                history: if updates_path.is_file() {
                    model::History::Visible
                } else {
                    model::History::Absent
                },
                loaded: if loaded { Loaded::Yes } else { Loaded::No },
                origin: if owned {
                    "agent-talk".into()
                } else if s.session_kind.as_deref() == Some("headless") {
                    "headless".into()
                } else {
                    "grok".into()
                },
            },
            state,
            owned,
            id,
        })
    }
}

/// End a direct-mode prompt Grok's way, so that updates.jsonl records `turn_completed`
/// (stop_reason cancelled): `session/cancel`, which also ends a prompt that has not started
/// to run (docs/agents/grok.md#sending-and-turn-end), then `cancelled` to the permission
/// requests still open, as ACP requires after a cancel (docs/behaviour.md#approvals). The
/// prompt's end follows.
async fn cancel(w: &mut Watch<'_>, conn: &mut Conn, id: &str) -> Result<End> {
    let _ = conn
        .notify("session/cancel", json!({"sessionId": id}))
        .await;
    w.cancel(conn).await;
    tokio::time::timeout(WIND_DOWN, w.finish(conn))
        .await
        .unwrap_or_else(|_| {
            Err(Error::new(
                ErrorCode::Timeout,
                "grok agent did not end the turn after session/cancel",
            ))
        })
}

impl Agent for Grok<'_> {
    async fn models(&self) -> Result<Vec<Model>> {
        // A direct child's `initialize` response lists the account's models with their
        // effort choices; no session is opened (docs/agents/grok.md#interface).
        let conn = self.connect(&self.home, false).await?;
        let models = conn.init["_meta"]["modelState"]["availableModels"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| {
                Some(Model {
                    id: m["modelId"].as_str()?.to_string(),
                    efforts: m["_meta"]["reasoningEfforts"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|e| e["value"].as_str())
                        .map(String::from)
                        .collect(),
                })
            })
            .collect();
        // Dropping kills the child: no session was opened, so there is nothing to flush.
        drop(conn);
        Ok(models)
    }

    async fn status(&self) -> AgentStatus {
        let version = cli_version("grok").await;
        let cli: Check = version.as_ref().map(|_| ()).map_err(String::clone);
        let (shared, leader): (&str, Check) = match self.leader() {
            Ok(Some(_)) => ("leader running", Ok(())),
            Ok(None) => (
                "no leader running",
                Err("joining a running turn needs a running Grok leader".into()),
            ),
            Err(e) => ("leader not reachable", Err(e.message)),
        };
        let dir = sessions::sessions_dir(&self.home);
        let store: Check = if dir.is_dir() {
            Ok(())
        } else {
            Err(format!("{} does not exist", dir.display()))
        };
        AgentStatus {
            agent: "grok",
            version: version.ok(),
            shared: Some(shared.into()),
            operations: vec![
                Operation::new("ls", &store),
                Operation::new("new", &cli),
                Operation::new("send", &cli),
                Operation::new("read", &store),
                Operation::new("wait", &Ok(())),
                Operation::new("stop", &Ok(())),
                Operation::new("steer", &cli.clone().and(leader)),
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
        let mut rows = sessions::summaries(&self.home);
        rows.retain(|(_, s)| filter.cwd.is_none() || s.info.cwd.as_deref() == filter.cwd);
        let next_cursor = keyset_page(&mut rows, limit, cursor, |(_, s)| (s.at(), &s.info.id))?;
        if rows.is_empty() {
            return Ok(Page {
                items: Vec::new(),
                next_cursor,
            });
        }
        let active = sessions::active(&self.home).unwrap_or_else(|e| {
            tracing::warn!("{e}");
            Vec::new()
        });
        let listed = self.leader_sessions().await;
        let items = rows
            .into_iter()
            .map(|(dir, s)| self.session(&dir, s, &active, &listed))
            .collect::<Result<_>>()?;
        Ok(Page { items, next_cursor })
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        let leader = self.leader()?;
        // A fork runs where its source does; `summary.json`'s cwd, verbatim, is also what
        // locates the source for Grok (docs/agents/grok.md#sessions-and-history).
        let (cwd, source) = match req.base {
            Base::Dir(cwd) => (cwd.to_string(), None),
            Base::Fork(source) => {
                check_id(source)?;
                let dir = sessions::require(&self.home, source)?;
                (Self::session_cwd(&dir)?, Some(source))
            }
        };
        let mut conn = self.connect(Path::new(&cwd), leader.is_some()).await?;
        let res = async {
            let yolo = req.settings.full_access;
            let id_in = |reply: &Value, key: &str| {
                reply[key].as_str().map(String::from).ok_or_else(|| {
                    Error::new(
                        ErrorCode::Transport,
                        format!("Grok returned no {key} for the new session: {reply}"),
                    )
                })
            };
            let id = match source {
                None => {
                    let params = with_yolo(json!({"cwd": cwd, "mcpServers": []}), yolo);
                    id_in(&conn.request("session/new", params).await?, "sessionId")?
                }
                // Grok copies the source's files as they are on disk, whoever holds it.
                Some(source) => {
                    let params =
                        json!({"sourceSessionId": source, "sourceCwd": cwd, "newCwd": cwd});
                    let forked = conn.request("_x.ai/session/fork", params).await?;
                    id_in(&forked, "newSessionId")?
                }
            };
            let id = id.as_str();
            let h = handle(id);
            // In direct mode this child is the session's writer from here on.
            let route = match leader {
                Some(leader) => Route::Leader {
                    leader,
                    running: false,
                },
                None => Route::Direct {
                    _lock: lock(&h, SECOND_WRITER)?,
                },
            };
            // Model and effort are set on the session, not as `grok agent -m` or
            // `--reasoning-effort`: an unknown `-m` silently runs the default model, and a
            // leader proxy ignores `--reasoning-effort` (docs/agents/grok.md#settings). A
            // refusal leaves the new session unused; agent-talk deletes nothing, so the error
            // names it.
            let configured = async {
                if source.is_some() {
                    // Grok leaves a fork unloaded.
                    self.session_load(&mut conn, id, &cwd, yolo).await?;
                }
                // Recorded with what the session took so far; `configure` adds each setting
                // as Grok takes it.
                let taken = Settings {
                    full_access: yolo,
                    ..Settings::default()
                };
                self.store.insert_owned(&h, &cwd, &taken)?;
                configure(&conn, self.store, &h, id, req.settings).await?;
                if let Some(name) = req.name {
                    let params = json!({"sessionId": id, "title": name});
                    conn.request("_x.ai/session/rename", params)
                        .await
                        .map_err(|mut e| {
                            e.message = format!("name {name:?} refused: {}", e.message);
                            e
                        })?;
                }
                Ok(())
            };
            configured.await.map_err(|mut err: Error| {
                let _ = write!(
                    err.message,
                    "; the new session {id} got no message and is not used (`grok sessions delete {id}` removes it)"
                );
                err
            })?;
            let receipt_id = uuid::Uuid::new_v4().to_string();
            // The promptId: becomes turn_completed.prompt_id, i.e. the turn id.
            let prompt_id = uuid::Uuid::new_v4().to_string();
            let intent = NewIntent {
                receipt_id: &receipt_id,
                handle: &h,
                client_msg_id: &prompt_id,
                message: &req.message,
            };
            self.run(
                &mut conn,
                id,
                &intent,
                ApprovalPolicy::Deny,
                wait,
                &route,
            )
            .await
        }
        .await;
        conn.close().await;
        res
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        check_id(id)?;
        let h = handle(id);
        let dir = sessions::require(&self.home, id)?;
        let cwd = Self::session_cwd(&dir)?;
        let (route, mut conn) = self.route(id, &dir, Path::new(&cwd)).await?;
        let res = async {
            // Only a turn running in the leader can be joined; otherwise a steer starts a
            // turn like any send (docs/behaviour.md#sending).
            if req.steer
                && let Route::Leader {
                    leader,
                    running: true,
                } = &route
            {
                return self
                    .steer(&mut conn, id, &cwd, req, wait.deadline(), leader)
                    .await;
            }
            let policy = approval_policy(self.store, &h)?;
            let direct = matches!(route, Route::Direct { .. });
            // yoloMode only in direct mode: on a session the leader holds it would reach every
            // client's turns until a later load turns it off
            // (docs/agents/grok.md#settings).
            if !direct && req.change.full_access {
                return Err(Error::new(
                    ErrorCode::Unsupported,
                    format!(
                        "full access cannot be given to {h} while the Grok leader holds it; send without full access"
                    ),
                ));
            }
            let yolo = direct && req.settings.is_some_and(|s| s.full_access);
            self.session_load(&mut conn, id, &cwd, yolo).await?;
            // The response confirms the live settings before Grok writes them to disk
            // (docs/agents/grok.md#settings).
            configure(&conn, self.store, &h, id, req.change).await?;
            let receipt_id = uuid::Uuid::new_v4().to_string();
            let prompt_id = uuid::Uuid::new_v4().to_string();
            let intent = NewIntent {
                receipt_id: &receipt_id,
                handle: &h,
                client_msg_id: &prompt_id,
                message: &req.message,
            };
            self.run(&mut conn, id, &intent, policy, wait, &route)
                .await
        }
        .await;
        conn.close().await;
        res
    }

    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage> {
        check_id(id)?;
        let dir = sessions::require(&self.home, id)?;
        let history = History::new(updates::load(&dir.join("updates.jsonl"))?);
        let messages = history.messages();
        // Each prompt's id by its item id, so that only the page's senders are looked up.
        let prompt_ids: HashMap<String, &str> = messages
            .iter()
            .filter(|m| m.prompt)
            .filter_map(|m| {
                let p = history.spans[m.span?].id.as_deref()?;
                Some((m.message.item_id.clone(), p))
            })
            .collect();
        let messages = messages.into_iter().map(|m| (m.line, m.message)).collect();
        let mut cut = Cut::local(q, messages, history.lines.len())?;
        for (_, m) in &mut cut.messages {
            if let Some(p) = prompt_ids.get(&m.item_id) {
                m.from = self.store.sender_of(p)?;
            }
        }
        // Every line in the span (thoughts, tool updates, hooks included).
        let raw = history.lines[cut.records.clone()]
            .iter()
            .map(|l| l.raw.clone());
        Ok(cut.into_page(raw.collect()))
    }

    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        check_id(id)?;
        let h = handle(id);
        let (turn_id, receipt) = self.target(&h, target)?;
        let dir = sessions::require(&self.home, id)?;
        let path = dir.join("updates.jsonl");
        let mut unaccepted = receipt
            .as_ref()
            .is_some_and(|r| matches!(r.state, ReceiptState::Pending | ReceiptState::Unknown));
        // The direct-mode child that ran the receipt's prompt; once it is gone nothing
        // will write the turn's end.
        let child = match &receipt {
            Some(r) => self.store.process(&r.receipt_id)?,
            None => None,
        };
        let work = async {
            loop {
                // Liveness before the file: once the child is gone, what the file holds
                // after that is complete.
                let child_gone = child.is_some_and(|pid| !pid_alive(pid));
                let history = History::new(updates::load(&path)?);
                let span = history.find(&turn_id);
                if let (Some(_), Some(r)) = (span, &receipt)
                    && unaccepted
                {
                    self.store
                        .accept(&r.receipt_id, Some(&turn_id), Some(&turn_id), None)?;
                    unaccepted = false;
                }
                if let Some(s) = span
                    && let Some(t) = history.turn(h.clone(), s, &history.messages())
                {
                    return Ok(t);
                }
                if span.is_none() && receipt.is_none() {
                    return Err(Error::new(
                        ErrorCode::Precondition,
                        format!("turn {turn_id} is not in {}", path.display()),
                    ));
                }
                if let Some(pid) = child
                    && child_gone
                {
                    let (status, message) = match span {
                        Some(_) => (
                            TurnStatus::Interrupted,
                            "the turn started but has no turn_completed; Grok marks it interrupted when the session is next loaded",
                        ),
                        None => (
                            TurnStatus::Unknown,
                            "updates.jsonl names no turn for this prompt",
                        ),
                    };
                    return Ok(model::Turn {
                        handle: h.clone(),
                        turn_id: turn_id.clone(),
                        status,
                        error: Some(json!({"message": message})),
                        final_text: None,
                        duration_ms: None,
                        basis: Some(format!(
                            "updates.jsonl; the grok agent agent-talk started for this prompt (pid {pid}) has exited, and in direct mode nothing else continues it"
                        )),
                    });
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let res = bounded(Some(deadline), work).await.map(Some).map_err(|e| {
            note_waiting(
                e,
                &format!(
                    "waiting for turn_completed of {turn_id} in updates.jsonl (polled every second)"
                ),
            )
        });
        let receipt_id = receipt.map(|r| r.receipt_id);
        settle(
            self.store,
            h,
            res,
            receipt_id.as_deref(),
            Vec::new(),
            Progress::Running,
        )
    }

    /// A direct-mode turn is cancelled by the command that holds its connection. In a leader
    /// any client can cancel, but `session/cancel` names no prompt, so the running prompt is
    /// checked first (docs/agents/grok.md#sending-and-turn-end).
    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()> {
        check_id(id)?;
        let h = handle(id);
        let (turn_id, receipt) = self.target(&h, target)?;
        let Some(receipt) = receipt else {
            // A turn whose user line has no agent line yet has only a positional id, which no
            // receipt names (docs/agents/grok.md#limitations).
            if turn_id.starts_with("line-") {
                return Err(Error::new(
                    ErrorCode::Precondition,
                    format!(
                        "turn {turn_id} of {h} has no permanent id yet; read the session again and pass the turn_id it then shows"
                    ),
                ));
            }
            return Err(not_started_here(&h, &turn_id));
        };
        if request_stop(self.store, &receipt.receipt_id).await? {
            return unlocked(&h).await;
        }
        if self.leader()?.is_none() {
            return Ok(());
        }
        // The client process needs some cwd; `_x.ai/session/info` reads a resident session
        // without loading it.
        let conn = self.connect(&std::env::temp_dir(), true).await?;
        let info = json!({"sessionId": id});
        let res = async {
            let Some(state) = held(&conn, id).await? else {
                return Ok(());
            };
            let queued = state["heldPrompts"]["queued"].as_array();
            if queued.is_some_and(|q| q.iter().any(|p| p == turn_id.as_str())) {
                return Err(Error::new(
                    ErrorCode::Precondition,
                    "the message still waits in the session's queue; stop ends a running turn",
                ));
            }
            if state["runningPromptId"].as_str() != Some(turn_id.as_str()) {
                return Ok(());
            }
            if self.store.sender_of(&turn_id)?.is_none() {
                return Err(not_started_here(&h, &turn_id));
            }
            conn.notify("session/cancel", info.clone()).await?;
            // A round trip, so that the leader has read the cancel before this client leaves.
            conn.request("_x.ai/session/info", info).await?;
            Ok(())
        }
        .await;
        conn.close().await;
        res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener;

    fn grok(store: &Store, socket: PathBuf) -> Grok<'_> {
        Grok {
            store,
            home: socket.parent().unwrap().to_path_buf(),
            leader_socket: Some(socket),
        }
    }

    /// Direct mode only on a missing socket or a refused connect (a stale socket file
    /// such as one a dead leader left); a socket agent-talk may not reach is an error,
    /// never "no leader" (that would start a second writer beside a live leader).
    #[test]
    fn leader_probe_classification() {
        let _children = crate::agents::acp::SPAWN_LOCK.blocking_lock();
        let store = Store::memory();
        let dir = std::env::temp_dir().join(format!("bgl-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("l.sock");
        assert!(
            grok(&store, sock.clone()).leader().unwrap().is_none(),
            "ENOENT"
        );
        let listener = UnixListener::bind(&sock).unwrap();
        assert!(
            grok(&store, sock.clone()).leader().unwrap().is_some(),
            "answering"
        );
        drop(listener);
        assert!(sock.exists());
        assert!(
            grok(&store, sock.clone()).leader().unwrap().is_none(),
            "ECONNREFUSED"
        );
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o000)).unwrap();
        let denied = grok(&store, sock).leader();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            denied.err().map(|e| e.code),
            Some(ErrorCode::Transport),
            "EACCES"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Only the empty state routes past the leader; an answer that is neither it nor the
    /// held session's state is an error, never "not held". Shapes from grok 1.0.97.
    #[test]
    fn session_info_decodes_fail_closed() {
        let id = "01a2322d-2f66-7c61-aebf-7d108efb2622";
        let info = |state: &str| -> Value {
            serde_json::from_str(&format!(r#"{{"result":{state}}}"#).replace("$S", id)).unwrap()
        };
        assert_eq!(held_state(info("{}"), id).unwrap(), None);
        // Idle, the state names no running prompt at all.
        let idle = r#"{"sessionId":"$S","model":"grok-4.7","turns":6,"turnIndex":2,"heldPrompts":{"state":"reported","queued":[],"received":[]}}"#;
        let running = idle.replace(r#""turns""#, r#""runningPromptId":"hold-count","turns""#);
        let state = held_state(info(idle), id).unwrap().unwrap();
        assert!(state["runningPromptId"].is_null());
        let state = held_state(info(&running), id).unwrap().unwrap();
        assert_eq!(state["runningPromptId"], "hold-count");
        for odd in [
            json!({}),
            json!(null),
            json!([]),
            json!({"result": null}),
            json!({"result": []}),
            info(r#"{"turnIndex":1}"#),
            info(&idle.replace("$S", "another")),
            info(r#"{"sessionId":"$S","runningPromptId":7}"#),
        ] {
            let e = held_state(odd.clone(), id).unwrap_err();
            assert_eq!(e.code, ErrorCode::Transport, "{odd}");
        }
    }

    /// A leader row whose activity (or residency) does not fit keeps the row.
    #[test]
    fn odd_listed_fields_keep_the_row() {
        let row = |s: &str| Listed::new(&serde_json::from_str::<Value>(s).unwrap());
        let l = row(r#"{"sessionId":"s1","resident":true,"activity":null}"#).unwrap();
        assert!(l.session_id == "s1" && l.resident && l.activity == "unknown");
        let l = row(r#"{"sessionId":"s1","resident":null,"activity":7}"#).unwrap();
        assert!(!l.resident && l.activity == "unknown");
        assert!(row(r#"{"resident":true,"activity":"working"}"#).is_none());
    }
}
