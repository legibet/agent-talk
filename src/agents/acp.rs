//! An agent child speaking ACP (`grok agent … stdio`): line-delimited JSON-RPC 2.0 on its
//! stdin/stdout.
//!
//! One reader task resolves responses to our requests (by id) and queues the rest in
//! arrival order: notifications and server-to-client requests such as
//! `session/request_permission` (their ids overlap with ours). The queue is unbounded: one
//! child serves one command, so it holds at most one session's replay and turn. Order
//! matters: a permission request follows the `tool_call` update it is about, and a watcher
//! that saw the request first would not know the call. The reader never answers server
//! requests; the adapter decides.

use crate::model::{AgentError, Error, ErrorCode, Result};
use rustix::process::{Pid, Signal};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const RPC_TIMEOUT: Duration = Duration::from_secs(120);
/// Bytes of the child's stderr kept for error messages.
const STDERR_TAIL: usize = 4096;

/// A response as the reader delivers it: the result, or the agent's error object.
type Reply = std::result::Result<Value, AgentError>;

#[derive(Debug)]
pub enum Event {
    Notification { method: String, params: Value },
    Request(ServerRequest),
}

/// A request from the agent awaiting an answer (permission requests).
#[derive(Debug)]
pub struct ServerRequest {
    pub id: Value,
    pub method: String,
    pub params: Value,
}

#[derive(Debug, Deserialize)]
struct Incoming {
    id: Option<Value>,
    method: Option<String>,
    #[serde(default)]
    params: Value,
    result: Option<Value>,
    /// Kept raw: an error object that does not fit JSON-RPC's shape still answers its
    /// request (`AgentError::from_value`).
    error: Option<Value>,
}

#[derive(Default)]
struct Pending {
    closed: Option<String>,
    waiters: HashMap<u64, oneshot::Sender<Reply>>,
}

/// What the connection, the reader and the stderr task share.
struct Shared {
    /// The agent's name in error messages (`grok agent`).
    agent: &'static str,
    pending: Mutex<Pending>,
    /// The tail of the child's stderr, for error messages.
    stderr: Mutex<String>,
}

impl Shared {
    /// The error for a connection the reader saw end.
    fn closed(&self) -> Error {
        let reason = self.pending.lock().expect("lock poisoned").closed.clone();
        let stderr = self
            .stderr
            .lock()
            .expect("lock poisoned")
            .trim()
            .to_string();
        let mut msg = format!(
            "{} connection lost: {}",
            self.agent,
            reason.as_deref().unwrap_or("connection closed")
        );
        if !stderr.is_empty() {
            let _ = write!(msg, "; stderr: {stderr}");
        }
        Error::new(ErrorCode::Transport, msg)
    }
}

/// The response to a request `Conn::submit` wrote. Agent errors keep code/message/data; a
/// connection that ends first is a transport error. Dropping it forgets the request, so a
/// response that comes later is discarded.
pub struct Response {
    id: u64,
    rx: oneshot::Receiver<Reply>,
    shared: Arc<Shared>,
}

impl Drop for Response {
    fn drop(&mut self) {
        self.shared
            .pending
            .lock()
            .expect("lock poisoned")
            .waiters
            .remove(&self.id);
    }
}

impl Future for Response {
    type Output = Result<Value>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<Value>> {
        Poll::Ready(match ready!(Pin::new(&mut self.rx).poll(cx)) {
            Ok(Ok(v)) => Ok(v),
            Ok(Err(e)) => Err(Error::from_agent(
                if e.code == -32601 {
                    ErrorCode::Unsupported
                } else {
                    ErrorCode::Precondition
                },
                e,
            )),
            // The reader dropped the waiter: the connection ended.
            Err(_) => Err(self.shared.closed()),
        })
    }
}

pub struct Conn {
    /// The ACP `initialize` response (Grok: `_meta.modelState` lists the account's models).
    pub init: Value,
    child: Child,
    /// Process group ID of `child` (set with `.process_group(0)`), recorded at spawn
    /// because `child.id()` becomes `None` after reaping. Cleared once signaled so
    /// `Drop` never signals the same group twice.
    pgid: Option<Pid>,
    stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    shared: Arc<Shared>,
    next_id: AtomicU64,
    events: mpsc::UnboundedReceiver<Event>,
    /// Server requests `discard_notifications` set aside: delivered before newer events.
    held: VecDeque<ServerRequest>,
    reader: JoinHandle<()>,
    stderr_reader: JoinHandle<()>,
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.reader.abort();
        self.stderr_reader.abort();
        self.kill_group();
    }
}

/// Spawn `cmd`, the agent's command prepared by the adapter (program, arguments, cwd,
/// environment, from `child::agent_cmd`), and run the ACP `initialize` handshake on its
/// stdio. `agent` names it in errors.
pub async fn spawn(mut cmd: Command, agent: &'static str) -> Result<Conn> {
    // Its own process group, so that Ctrl-C reaches agent-talk, which then ends the
    // turn itself, and teardown can signal the whole group; kill_on_drop for a command
    // that unwinds without closing.
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| Error::transport(format!("spawn {agent}"), e))?;
    let pgid = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(Pid::from_raw);
    let stdout = child.stdout.take().expect("stdout is piped");
    let mut err_pipe = child.stderr.take().expect("stderr is piped");
    let shared = Arc::new(Shared {
        agent,
        pending: Mutex::default(),
        stderr: Mutex::default(),
    });
    let tail = Arc::clone(&shared);
    let stderr_reader = tokio::spawn(async move {
        let mut buf = [0u8; 1024];
        while let Ok(n) = err_pipe.read(&mut buf).await
            && n > 0
        {
            let mut t = tail.stderr.lock().expect("lock poisoned");
            t.push_str(&String::from_utf8_lossy(&buf[..n]));
            if t.len() > STDERR_TAIL {
                let cut = t.len() - STDERR_TAIL;
                let cut = (cut..t.len()).find(|i| t.is_char_boundary(*i)).unwrap_or(0);
                t.drain(..cut);
            }
        }
    });
    let (tx, events) = mpsc::unbounded_channel();
    let reader = tokio::spawn(read_loop(stdout, Arc::clone(&shared), tx));
    let mut conn = Conn {
        init: Value::Null,
        stdin: tokio::sync::Mutex::new(child.stdin.take()),
        child,
        pgid,
        shared,
        next_id: AtomicU64::new(1),
        events,
        held: VecDeque::new(),
        reader,
        stderr_reader,
    };
    conn.init = conn
        .request(
            "initialize",
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {"fs": {"readTextFile": false, "writeTextFile": false}, "terminal": false},
                "clientInfo": {"name": "agent-talk", "version": env!("CARGO_PKG_VERSION")},
            }),
        )
        .await?;
    Ok(conn)
}

impl Conn {
    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    /// Write a request and return its response without waiting for it, for requests
    /// that resolve late (`session/prompt` answers at the end of the turn).
    pub async fn submit(&self, method: &str, params: Value) -> Result<Response> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut p = self.shared.pending.lock().expect("lock poisoned");
            if p.closed.is_some() {
                drop(p);
                return Err(self.shared.closed());
            }
            p.waiters.insert(id, tx);
        }
        // The guard owns the waiter from here: a failed or cancelled write removes it.
        let response = Response {
            id,
            rx,
            shared: Arc::clone(&self.shared),
        };
        tracing::debug!(id, method, %params, "send");
        self.write(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await?;
        Ok(response)
    }

    /// Send a request and wait for its response, at most `RPC_TIMEOUT`; after that the
    /// request is forgotten.
    pub async fn request(&self, method: &str, params: Value) -> Result<Value> {
        let response = self.submit(method, params).await?;
        match tokio::time::timeout(RPC_TIMEOUT, response).await {
            Ok(r) => r,
            Err(_) => Err(Error::new(
                ErrorCode::Timeout,
                format!("no response to {method} within {}s", RPC_TIMEOUT.as_secs()),
            )),
        }
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<()> {
        self.write(json!({"jsonrpc": "2.0", "method": method, "params": params}))
            .await
    }

    pub async fn respond(&self, id: &Value, result: Value) -> Result<()> {
        self.write(json!({"jsonrpc": "2.0", "id": id, "result": result}))
            .await
    }

    pub async fn respond_error(&self, id: &Value, code: i64, message: &str) -> Result<()> {
        self.write(json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}}))
            .await
    }

    /// Next event, in arrival order; `None` once the child is gone and the queue is drained.
    pub async fn next_event(&mut self) -> Option<Event> {
        match self.held.pop_front() {
            Some(r) => Some(Event::Request(r)),
            None => self.events.recv().await,
        }
    }

    /// Drop the notifications buffered so far (the history replay of `session/load`,
    /// which arrives before its response). Server requests among them (a pending
    /// permission request) are kept for `next_event`.
    pub fn discard_notifications(&mut self) {
        while let Ok(ev) = self.events.try_recv() {
            if let Event::Request(r) = ev {
                self.held.push_back(r);
            }
        }
    }

    /// The events buffered right now, as `next_event` orders them. The reader pushes a
    /// turn's last notifications before it resolves the `session/prompt` response, so a
    /// watcher that took the response drains them before it ends the turn.
    pub fn drain(&mut self) -> Vec<Event> {
        let mut out: Vec<Event> = self.held.drain(..).map(Event::Request).collect();
        while let Ok(ev) = self.events.try_recv() {
            out.push(ev);
        }
        out
    }

    /// Close stdin, which ends the child (Grok in direct mode exits within about two
    /// seconds; what becomes of a running turn is in docs/agents/grok.md#sending-and-turn-end),
    /// wait up to 10 s for it to exit, then kill its process group and stop the stdio tasks.
    pub async fn close(mut self) {
        drop(self.stdin.lock().await.take());
        let timed_out = tokio::time::timeout(Duration::from_secs(10), self.child.wait())
            .await
            .is_err();
        self.kill_group();
        if timed_out {
            let _ = self.child.kill().await;
        }
        self.reader.abort();
        self.stderr_reader.abort();
        let _ = (&mut self.reader).await;
        let _ = (&mut self.stderr_reader).await;
    }

    fn kill_group(&mut self) {
        if let Some(pgid) = self.pgid.take()
            && let Err(e) = rustix::process::kill_process_group(pgid, Signal::KILL)
            && e != rustix::io::Errno::SRCH
        {
            tracing::debug!(
                pgid = pgid.as_raw_nonzero().get(),
                error = %e,
                "kill process group"
            );
        }
    }

    async fn write(&self, msg: Value) -> Result<()> {
        let mut stdin = self.stdin.lock().await;
        let Some(w) = stdin.as_mut() else {
            let agent = self.shared.agent;
            return Err(Error::new(
                ErrorCode::Transport,
                format!("{agent} stdin closed"),
            ));
        };
        let mut line = msg.to_string();
        line.push('\n');
        w.write_all(line.as_bytes())
            .await
            .map_err(|e| Error::transport(format!("write to {}", self.shared.agent), e))
    }
}

/// The answer that declines a `session/request_permission` once, when the agent offers
/// it (`reject_once`; agent-talk never approves, docs/behaviour.md#approvals).
pub fn reject_once(params: &Value) -> Option<Value> {
    let option = params["options"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|o| o["kind"] == "reject_once" || o["optionId"] == "reject_once")
        .find_map(|o| o["optionId"].as_str())?;
    Some(json!({"outcome": {"outcome": "selected", "optionId": option}}))
}

/// The answer to a `session/request_permission` still open once the client sent
/// `session/cancel`: ACP requires the `cancelled` outcome for every one (prompt turn,
/// Cancellation). It approves nothing (docs/behaviour.md#approvals).
pub fn cancelled() -> Value {
    json!({"outcome": {"outcome": "cancelled"}})
}

/// Held by unit tests that spawn a fake agent, and by the test that drops a listening
/// socket and expects it refused. macOS has no atomic `SOCK_CLOEXEC`: std creates the
/// socket and then sets `FD_CLOEXEC`, and a child forked by another test thread in between
/// inherits the listener, which then survives the drop (seen about one run in five).
#[cfg(test)]
pub static SPAWN_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn read_loop(
    stdout: tokio::process::ChildStdout,
    shared: Arc<Shared>,
    events: mpsc::UnboundedSender<Event>,
) {
    let mut lines = BufReader::new(stdout).lines();
    let reason = loop {
        let line = match lines.next_line().await {
            Ok(Some(l)) => l,
            Ok(None) => break format!("{} exited", shared.agent),
            Err(e) => break e.to_string(),
        };
        if line.trim().is_empty() {
            continue;
        }
        let msg: Incoming = match serde_json::from_str(&line) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("undecodable line from {}: {e}", shared.agent);
                continue;
            }
        };
        match (msg.id, msg.method) {
            (Some(id), Some(method)) => {
                tracing::info!(%id, method, "server request");
                let _ = events.send(Event::Request(ServerRequest {
                    id,
                    method,
                    params: msg.params,
                }));
            }
            (None, Some(method)) => {
                tracing::trace!(method, "notification");
                let _ = events.send(Event::Notification {
                    method,
                    params: msg.params,
                });
            }
            (Some(id), None) => {
                let Some(id) = id.as_u64() else { continue };
                let waiter = shared
                    .pending
                    .lock()
                    .expect("lock poisoned")
                    .waiters
                    .remove(&id);
                if let Some(w) = waiter {
                    let _ = w.send(match msg.error {
                        Some(e) => Err(AgentError::from_value(e)),
                        None => Ok(msg.result.unwrap_or(Value::Null)),
                    });
                }
            }
            (None, None) => {}
        }
    };
    tracing::debug!(reason, "reader stopped");
    let mut p = shared.pending.lock().expect("lock poisoned");
    p.closed = Some(reason);
    // Dropping the waiters wakes their requests with a closed-connection error.
    p.waiters.clear();
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The `reject_once` option is found by kind or id, past a `reject_once` option
    /// without a usable id; without one there is no answer.
    #[test]
    fn reject_once_option() {
        let params = json!({"options": [
            {"kind": "reject_once"},
            {"optionId": 7, "kind": "reject_once"},
            {"optionId": "allow-once", "kind": "allow_once"},
            {"optionId": "reject-once", "kind": "reject_once"},
        ]});
        assert_eq!(
            reject_once(&params),
            Some(json!({"outcome": {"outcome": "selected", "optionId": "reject-once"}}))
        );
        let by_id = json!({"options": [{"optionId": "reject_once"}]});
        assert_eq!(
            reject_once(&by_id).unwrap()["outcome"]["optionId"],
            "reject_once"
        );
        assert_eq!(
            reject_once(&json!({"options": [{"kind": "allow_once"}]})),
            None
        );
        assert_eq!(reject_once(&json!({})), None);
    }

    /// `discard_notifications` drops the notifications buffered so far and keeps the
    /// server requests among them, delivered before anything newer.
    #[tokio::test]
    async fn discarded_notifications_keep_requests_in_order() {
        let _children = SPAWN_LOCK.lock().await;
        let frame = |v: Value| format!("echo '{v}'");
        let notification = |m: &str| json!({"jsonrpc": "2.0", "method": m, "params": {}});
        let response = |id: u64| json!({"jsonrpc": "2.0", "id": id, "result": {}});
        // `initialize`, then a request's events and its response, then another's.
        let script = [
            "read l".into(),
            frame(response(1)),
            "read l".into(),
            frame(notification("a")),
            frame(json!({"jsonrpc": "2.0", "id": 7, "method": "session/request_permission", "params": {}})),
            frame(notification("b")),
            frame(response(2)),
            "read l".into(),
            frame(notification("c")),
            frame(response(3)),
        ]
        .join("; ");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = spawn(cmd, "test agent").await.unwrap();
        // The events of a response are queued before it resolves.
        conn.request("x", json!({})).await.unwrap();
        conn.discard_notifications();
        conn.request("y", json!({})).await.unwrap();
        let order: Vec<String> = conn
            .drain()
            .iter()
            .map(|e| match e {
                Event::Request(r) => format!("request {}", r.id),
                Event::Notification { method, .. } => format!("notification {method}"),
            })
            .collect();
        assert_eq!(order, ["request 7", "notification c"]);
        conn.close().await;
    }

    async fn wait_for(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if cond() {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn spawn_with_grandchild() -> (Conn, u32) {
        // Spawn a background `sleep` grandchild that inherits stderr while closing stdin/stdout,
        // report its PID in the `initialize` response, then wait for stdin EOF.
        let script = [
            "sleep 30 </dev/null >/dev/null &",
            "gpid=$!",
            "read l",
            r#"echo "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"grandchild\":$gpid}}""#,
            "read l",
        ]
        .join("\n");
        let mut cmd = Command::new("sh");
        cmd.args(["-c", &script]);
        let conn = spawn(cmd, "test agent").await.unwrap();
        let grandchild = u32::try_from(conn.init["grandchild"].as_u64().unwrap()).unwrap();
        (conn, grandchild)
    }

    #[tokio::test]
    async fn close_kills_grandchild_and_stops_stderr_reader() {
        let _children = SPAWN_LOCK.lock().await;
        let (conn, grandchild) = spawn_with_grandchild().await;
        let shared = Arc::downgrade(&conn.shared);
        assert!(crate::agents::child::pid_alive(grandchild));
        assert_eq!(shared.strong_count(), 3);

        conn.close().await;

        assert!(
            wait_for(Duration::from_secs(2), || {
                !crate::agents::child::pid_alive(grandchild)
            })
            .await,
            "grandchild {grandchild} still alive after Conn::close"
        );
        assert!(
            wait_for(Duration::from_secs(2), || shared.strong_count() == 0).await,
            "stderr/stdout reader task still holding Shared (strong_count={})",
            shared.strong_count()
        );
    }

    #[tokio::test]
    async fn drop_kills_child_grandchild_and_stops_stderr_reader() {
        let _children = SPAWN_LOCK.lock().await;
        let (conn, grandchild) = spawn_with_grandchild().await;
        let child_pid = conn.pid().unwrap();
        let shared = Arc::downgrade(&conn.shared);
        assert!(crate::agents::child::pid_alive(child_pid));
        assert!(crate::agents::child::pid_alive(grandchild));
        assert_eq!(shared.strong_count(), 3);

        drop(conn);

        assert!(
            wait_for(Duration::from_secs(2), || {
                !crate::agents::child::pid_alive(child_pid)
            })
            .await,
            "direct child {child_pid} still alive after drop(conn)"
        );
        assert!(
            wait_for(Duration::from_secs(2), || {
                !crate::agents::child::pid_alive(grandchild)
            })
            .await,
            "grandchild {grandchild} still alive after drop(conn)"
        );
        assert!(
            wait_for(Duration::from_secs(2), || shared.strong_count() == 0).await,
            "stderr/stdout reader task still holding Shared (strong_count={})",
            shared.strong_count()
        );
    }
}
