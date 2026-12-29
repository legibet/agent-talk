//! HTTP + SSE client of the OpenCode background service: registration, authentication,
//! request timeouts, HTTP status to error code, every endpoint the adapter calls with its
//! response decoded, and the `/api/event` stream.

use crate::agents::child::pid_alive;
use crate::agents::decode::{entries, or_default};
use crate::model::{AgentError, Error, ErrorCode, Result};
use futures_util::StreamExt;
use serde::de::{DeserializeOwned, IgnoredAny};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Rows per history page.
const PAGE: u32 = 50;
/// How long `load_location` waits for a location's plugins; a location loaded in 0.13 to
/// 2.4 s on opencode 2.4.3.
const LOAD_TIMEOUT: Duration = Duration::from_secs(10);
/// The delay between two `plugin.list` reads while a location loads.
const LOAD_POLL: Duration = Duration::from_millis(50);
/// Maximum size in bytes of a single SSE line or accumulated event data payload.
const MAX_SSE_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Deserialize)]
struct Registration {
    url: String,
    pid: u32,
    version: Option<String>,
    password: Option<String>,
}

/// A validated connection to the service.
pub struct Service {
    http: reqwest::Client,
    pub url: String,
    password: Option<String>,
    /// The registration file the url and password came from.
    registration: PathBuf,
    pub pid: u32,
    pub version: String,
}

/// A string field: an empty string, or a value of another type, reads as absent.
fn text<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    Ok(match Value::deserialize(d)? {
        Value::String(s) if !s.is_empty() => Some(s),
        _ => None,
    })
}

/// A stored model: one that does not name both its provider and its id reads as none.
fn model<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<ModelRef>, D::Error> {
    Ok(ModelRef::deserialize(Value::deserialize(d)?)
        .ok()
        .filter(|m| !m.provider.is_empty() && !m.id.is_empty()))
}

/// `Model.Ref`: a model as the service stores it on a session; the variant is the effort,
/// which agent-talk sends but never reads back.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelRef {
    #[serde(rename = "providerID")]
    pub provider: String,
    pub id: String,
    #[serde(skip_deserializing, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

impl ModelRef {
    /// `provider/model`, as `--model` takes it.
    pub fn parse(spec: &str) -> Result<ModelRef> {
        let (provider, id) = spec.split_once('/').ok_or_else(|| {
            Error::new(
                ErrorCode::Precondition,
                format!("an OpenCode model is <providerID>/<modelID>, got {spec}"),
            )
        })?;
        Ok(ModelRef {
            provider: provider.into(),
            id: id.into(),
            variant: None,
        })
    }
}

/// `Session.Info`, as far as agent-talk reads it. Only the id is required: a listed
/// session without one is skipped, since no command could address it.
#[derive(Deserialize)]
pub struct SessionInfo {
    pub id: String,
    #[serde(default, deserialize_with = "text")]
    pub title: Option<String>,
    #[serde(rename = "parentID", default, deserialize_with = "text")]
    pub parent_id: Option<String>,
    #[serde(default, deserialize_with = "text")]
    pub agent: Option<String>,
    #[serde(default, deserialize_with = "model")]
    pub model: Option<ModelRef>,
    #[serde(default, deserialize_with = "or_default")]
    location: Option<Location>,
}

#[derive(Deserialize)]
struct Location {
    #[serde(default, deserialize_with = "text")]
    directory: Option<String>,
}

impl SessionInfo {
    pub fn directory(&self) -> Option<&str> {
        self.location.as_ref()?.directory.as_deref()
    }
}

/// A model of a configured provider, with its variants (efforts). A model without its
/// provider or id is skipped: `--model` could not name it.
#[derive(Deserialize)]
pub struct ApiModel {
    #[serde(rename = "providerID")]
    pub provider: String,
    pub id: String,
    #[serde(default, deserialize_with = "entries")]
    pub variants: Vec<Variant>,
}

#[derive(Deserialize)]
pub struct Variant {
    pub id: String,
}

/// The `/api/event` events agent-talk acts on; every other one is `Other`.
#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum Event {
    #[serde(rename = "permission.asked")]
    /// `Permission.Request`, read where it is answered; it becomes the approval's `raw`.
    PermissionAsked { data: Value },
    #[serde(rename = "permission.replied")]
    PermissionReplied { data: Replied },
    #[serde(rename = "session.inbox.delivered")]
    InboxDelivered { data: Delivered },
    /// An execution ended (`succeeded`, `failed` or `interrupted`).
    #[serde(
        rename = "session.execution.succeeded",
        alias = "session.execution.failed",
        alias = "session.execution.interrupted"
    )]
    ExecutionEnded { data: SessionRef },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
pub struct Replied {
    #[serde(rename = "sessionID")]
    pub session_id: String,
    #[serde(rename = "requestID")]
    pub request_id: String,
}

#[derive(Deserialize)]
pub struct Delivered {
    #[serde(rename = "sessionID")]
    pub session_id: String,
    #[serde(rename = "inboxID")]
    pub inbox_id: String,
}

#[derive(Deserialize)]
pub struct SessionRef {
    #[serde(rename = "sessionID")]
    pub session_id: String,
}

/// `{data}`, the envelope of a response with a body.
#[derive(Deserialize)]
struct Data<T> {
    data: T,
}

/// A list response; `cursor.next` names the next page.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: DeserializeOwned"))]
struct List<T> {
    #[serde(default, deserialize_with = "entries")]
    data: Vec<T>,
    #[serde(default)]
    cursor: Cursor,
}

#[derive(Deserialize, Default)]
struct Cursor {
    #[serde(default, deserialize_with = "text")]
    next: Option<String>,
}

/// An object of which only the id is read.
#[derive(Deserialize)]
struct Id {
    id: String,
}

#[derive(Deserialize)]
struct Info {
    #[serde(default)]
    pid: u64,
    #[serde(default, deserialize_with = "text")]
    version: Option<String>,
}

/// The query of one page of a list, newest first: the first page by `order=desc`, later
/// ones by the previous page's cursor (the service rejects `order` together with `cursor`,
/// observed on opencode 2.0.22).
fn page_query(limit: u32, cursor: Option<&str>) -> Vec<(&'static str, String)> {
    let mut q = vec![("limit", limit.to_string())];
    match cursor {
        Some(c) => q.push(("cursor", c.into())),
        None => q.push(("order", "desc".into())),
    }
    q
}

fn http_error(status: reqwest::StatusCode, body: &str, registration: &Path) -> Error {
    let parsed: Option<Value> = serde_json::from_str(body).ok();
    let field = |k: &str| {
        parsed
            .as_ref()
            .and_then(|v| v[k].as_str())
            .filter(|s| !s.is_empty())
            .map(String::from)
    };
    let message = field("message").unwrap_or_else(|| {
        if body.is_empty() {
            status.to_string()
        } else {
            body.chars().take(300).collect()
        }
    });
    let code = match status.as_u16() {
        401 => ErrorCode::NoDaemon,
        400 | 404 | 409 | 422 => ErrorCode::Precondition,
        _ => ErrorCode::Transport,
    };
    let mut e = Error::from_agent(
        code,
        AgentError {
            code: i64::from(status.as_u16()),
            message: match field("_tag") {
                Some(t) => format!("{t}: {message}"),
                None => message,
            },
            data: parsed,
        },
    );
    if status.as_u16() == 401 {
        e.message = format!(
            "the OpenCode service rejected the registered password (stale {}?); restart the service from an OpenCode client",
            registration.display()
        );
    }
    e
}

impl Service {
    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let b = self
            .http
            .request(method, format!("{}{path}", self.url))
            .timeout(REQUEST_TIMEOUT);
        match &self.password {
            Some(p) => b.basic_auth("opencode", Some(p)),
            None => b,
        }
    }

    /// Send a request; a status other than success is an error.
    async fn send_checked(&self, b: reqwest::RequestBuilder) -> Result<reqwest::Response> {
        let resp = b.send().await.map_err(|e| {
            // reqwest's Display stops at "error sending request"; the io cause below it
            // (connection refused, operation not permitted) is what tells the failures apart.
            let mut message = format!("opencode service: {e}");
            let mut cause = std::error::Error::source(&e);
            while let Some(c) = cause {
                let _ = write!(message, ": {c}");
                cause = c.source();
            }
            Error::new(ErrorCode::Transport, message)
        })?;
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }
        let body = resp
            .text()
            .await
            .map_err(|e| Error::transport("opencode service", e))?;
        Err(http_error(status, &body, &self.registration))
    }

    /// Send a request and decode its JSON body (an empty body reads as `null`).
    async fn call<T: DeserializeOwned>(&self, b: reqwest::RequestBuilder) -> Result<T> {
        let resp = self.send_checked(b).await?;
        let path = resp.url().path().to_owned();
        let body = resp
            .text()
            .await
            .map_err(|e| Error::transport("opencode service", e))?;
        let body = if body.trim().is_empty() {
            "null"
        } else {
            &body
        };
        serde_json::from_str(body).map_err(|e| {
            Error::transport(
                format!("opencode service: unexpected response from {path}"),
                e,
            )
        })
    }

    async fn get<T: DeserializeOwned>(&self, path: &str, query: &[(&str, String)]) -> Result<T> {
        self.call(self.request(reqwest::Method::GET, path).query(query))
            .await
    }

    /// A request whose response body agent-talk does not read.
    async fn send(&self, b: reqwest::RequestBuilder) -> Result<()> {
        self.call::<IgnoredAny>(b).await?;
        Ok(())
    }

    async fn post(&self, path: &str, body: &Value) -> Result<()> {
        self.send(self.request(reqwest::Method::POST, path).json(body))
            .await
    }

    /// One page of a session's history, newest first (`page_query`): the raw rows and the
    /// cursor of the next older page. The page after the last one is empty.
    pub async fn history(
        &self,
        session_id: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Value>, Option<String>)> {
        let page: List<Value> = self
            .get(
                &format!("/api/session/{session_id}/message"),
                &page_query(PAGE, cursor),
            )
            .await?;
        Ok((page.data, page.cursor.next))
    }

    /// The ids of the messages waiting in a session's inbox.
    pub async fn inbox(&self, session_id: &str) -> Result<Vec<String>> {
        let inbox: List<Id> = self
            .get(&format!("/api/session/{session_id}/inbox"), &[])
            .await?;
        Ok(inbox.data.into_iter().map(|i| i.id).collect())
    }

    /// The sessions with a running execution.
    #[expect(
        clippy::zero_sized_map_values,
        reason = "only the keys of the object are read"
    )]
    pub async fn active(&self) -> Result<HashSet<String>> {
        let active: Data<Option<HashMap<String, IgnoredAny>>> =
            self.get("/api/session/active", &[]).await?;
        Ok(active.data.unwrap_or_default().into_keys().collect())
    }

    /// Interrupt the session's running execution, as the user's own client does; an idle
    /// session is left as it is (docs/agents/opencode.md#sending-and-turn-end).
    pub async fn interrupt(&self, session_id: &str) -> Result<()> {
        let path = format!("/api/session/{session_id}/interrupt");
        self.send(self.request(reqwest::Method::POST, &path)).await
    }

    /// The session's pending permission requests, which a new subscription does not replay
    /// (docs/agents/opencode.md#approvals).
    pub async fn permissions(&self, session_id: &str) -> Result<Vec<Value>> {
        let list: List<Value> = self
            .get(&format!("/api/session/{session_id}/permission"), &[])
            .await?;
        Ok(list.data)
    }

    /// Answer a permission request with `reject` and a message for the model.
    pub async fn reject(&self, session_id: &str, request_id: &str, message: &str) -> Result<()> {
        self.post(
            &format!("/api/session/{session_id}/permission/{request_id}/reply"),
            &json!({"decision": "reject", "message": message}),
        )
        .await
    }

    pub async fn prompt(&self, session_id: &str, body: &Value) -> Result<()> {
        self.post(&format!("/api/session/{session_id}/prompt"), body)
            .await
    }

    /// One page of sessions, newest first (`page_query`), and the cursor of the next one.
    /// The service also returns a cursor with the last page, whose next page is empty
    /// (opencode 2.4.3), so a page shorter than `limit` has none.
    pub async fn sessions(
        &self,
        limit: u32,
        cursor: Option<&str>,
        directory: Option<&str>,
        top_level: bool,
    ) -> Result<(Vec<SessionInfo>, Option<String>)> {
        let mut q = page_query(limit, cursor);
        if let Some(d) = directory {
            q.push(("directory", d.into()));
        }
        if top_level {
            q.push(("parentID", "null".into()));
        }
        // Read as `Value`, so that a skipped entry does not shorten the page.
        let page: List<Value> = self.get("/api/session", &q).await?;
        let full = u32::try_from(page.data.len()).map_or(true, |n| n >= limit);
        let next = page.cursor.next.filter(|_| full);
        let sessions = page
            .data
            .into_iter()
            .filter_map(|v| SessionInfo::deserialize(v).ok())
            .collect();
        Ok((sessions, next))
    }

    pub async fn session(&self, session_id: &str) -> Result<SessionInfo> {
        let s: Data<SessionInfo> = self.get(&format!("/api/session/{session_id}"), &[]).await?;
        Ok(s.data)
    }

    /// `session.create`; returns the new session's id.
    pub async fn create_session(&self, body: &Value) -> Result<String> {
        let created: Data<Id> = self
            .call(
                self.request(reqwest::Method::POST, "/api/session")
                    .json(body),
            )
            .await?;
        Ok(created.data.id)
    }

    pub async fn set_model(&self, session_id: &str, model: &ModelRef) -> Result<()> {
        self.post(
            &format!("/api/session/{session_id}/model"),
            &json!({ "model": model }),
        )
        .await
    }

    /// `session.fork`: a new session holding a copy of the whole history of `source`;
    /// returns its id.
    pub async fn fork_session(&self, source: &str) -> Result<String> {
        let path = format!("/api/session/{source}/fork");
        let forked: Data<Id> = self
            .call(self.request(reqwest::Method::POST, &path).json(&json!({})))
            .await?;
        Ok(forked.data.id)
    }

    /// `session.update` with `changes`: the session's `permissions`, its `title`.
    pub async fn update_session(&self, session_id: &str, changes: &Value) -> Result<()> {
        self.send(
            self.request(
                reqwest::Method::PATCH,
                &format!("/api/session/{session_id}"),
            )
            .json(changes),
        )
        .await
    }

    /// Every model of every configured provider.
    pub async fn models(&self) -> Result<Vec<ApiModel>> {
        let models: List<ApiModel> = self.get("/api/model", &[]).await?;
        Ok(models.data)
    }

    /// The user's default model for `directory`.
    pub async fn default_model(&self, directory: &str) -> Result<Option<ModelRef>> {
        #[derive(Deserialize)]
        struct DefaultModel {
            #[serde(default, deserialize_with = "model")]
            data: Option<ModelRef>,
        }
        let default: DefaultModel = self
            .get(
                "/api/model/default",
                &[("location[directory]", directory.into())],
            )
            .await?;
        Ok(default.data)
    }

    /// The rules of the agent a new session in `directory` runs: the default agent, which
    /// the service lists first (docs/agents/opencode.md#approvals; read as `Value`, so that
    /// no entry is skipped before it).
    pub async fn default_agent_rules(&self, directory: &str) -> Result<Vec<Value>> {
        let agents: List<Value> = self
            .get("/api/agent", &[("location[directory]", directory.into())])
            .await?;
        agents
            .data
            .into_iter()
            .next()
            .and_then(|mut a| match a["permissions"].take() {
                Value::Array(rules) => Some(rules),
                _ => None,
            })
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Transport,
                    format!("agent.list returned no default agent rules for {directory}"),
                )
            })
    }

    /// Wait until the plugins of `directory`, or of the service's own location for `None`,
    /// are active, and with them the location's agents and providers: the service answers a
    /// location's first requests before then, and `plugin.list` stays empty until then
    /// (docs/agents/opencode.md#interface). Nothing is created or sent before this returns.
    pub async fn load_location(&self, directory: Option<&str>) -> Result<()> {
        let query: Vec<(&str, String)> = directory
            .map(|d| ("location[directory]", d.to_string()))
            .into_iter()
            .collect();
        // The cap bounds the request in flight too.
        let poll = async {
            loop {
                let plugins: List<IgnoredAny> = self.get("/api/plugin", &query).await?;
                if !plugins.data.is_empty() {
                    return Ok(());
                }
                tokio::time::sleep(LOAD_POLL).await;
            }
        };
        tokio::time::timeout(LOAD_TIMEOUT, poll)
            .await
            .unwrap_or_else(|_| {
                Err(Error::new(
                    ErrorCode::Transport,
                    format!(
                        "the OpenCode service did not finish loading {} within {} s; no session was created and no message was sent",
                        directory.unwrap_or("its own location"),
                        LOAD_TIMEOUT.as_secs()
                    ),
                ))
            })
    }

    pub async fn events(&self) -> Result<Events> {
        let resp = self
            .send_checked(
                self.request(reqwest::Method::GET, "/api/event")
                    .query(&[
                        ("types", "permission.asked"),
                        ("types", "permission.replied"),
                        ("types", "session.inbox.delivered"),
                        ("types", "session.execution.succeeded"),
                        ("types", "session.execution.failed"),
                        ("types", "session.execution.interrupted"),
                    ])
                    .timeout(Duration::from_secs(60 * 60 * 24)),
            )
            .await?;
        Ok(Events::new(Box::pin(resp.bytes_stream())))
    }
}

/// `GET /api/event`: one JSON object per `data:` line, no ids, no replay.
pub struct Events {
    body: Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    pending: bytes::Bytes,
    line: Vec<u8>,
    data: Option<String>,
    pending_cr: bool,
}

impl Events {
    fn new(
        body: Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    ) -> Self {
        Self {
            body,
            pending: bytes::Bytes::new(),
            line: Vec::new(),
            data: None,
            pending_cr: false,
        }
    }

    fn process_line(&mut self) -> Result<Option<Event>> {
        if self.line.is_empty() {
            let Some(payload) = self.data.take() else {
                return Ok(None);
            };
            return match serde_json::from_str::<Value>(&payload) {
                // An event of an unexpected shape is one agent-talk does not act on.
                Ok(v) => Ok(Some(Event::deserialize(&v).unwrap_or(Event::Other))),
                Err(e) => {
                    tracing::warn!("opencode events: undecodable frame: {e}");
                    Ok(None)
                }
            };
        }

        let exceeded = {
            let line = String::from_utf8_lossy(&self.line);
            if let Some(rest) = line.strip_prefix("data:") {
                let value = rest.strip_prefix(' ').unwrap_or(rest);
                let added = usize::from(self.data.is_some()).saturating_add(value.len());
                let current = self.data.as_ref().map_or(0, String::len);
                if current.saturating_add(added) > MAX_SSE_FRAME_BYTES {
                    true
                } else {
                    match &mut self.data {
                        Some(buf) => {
                            buf.push('\n');
                            buf.push_str(value);
                        }
                        None => self.data = Some(value.to_owned()),
                    }
                    false
                }
            } else {
                false
            }
        };
        self.line.clear();
        if exceeded {
            self.data = None;
            return Err(Error::new(
                ErrorCode::Transport,
                format!("opencode events: SSE frame exceeded {MAX_SSE_FRAME_BYTES} bytes"),
            ));
        }
        Ok(None)
    }

    /// Next event, or `None` when the service closed the stream.
    pub async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            while !self.pending.is_empty() {
                if self.pending_cr {
                    self.pending_cr = false;
                    if self.pending[0] == b'\n' {
                        self.pending = self.pending.slice(1..);
                        continue;
                    }
                }
                if let Some(pos) = self.pending.iter().position(|&b| b == b'\r' || b == b'\n') {
                    if self.line.len().saturating_add(pos) > MAX_SSE_FRAME_BYTES {
                        self.line.clear();
                        self.data = None;
                        return Err(Error::new(
                            ErrorCode::Transport,
                            format!(
                                "opencode events: SSE line exceeded {MAX_SSE_FRAME_BYTES} bytes"
                            ),
                        ));
                    }
                    self.line.extend_from_slice(&self.pending[..pos]);
                    let delim = self.pending[pos];
                    if delim == b'\r' {
                        if pos + 1 < self.pending.len() {
                            if self.pending[pos + 1] == b'\n' {
                                self.pending = self.pending.slice(pos + 2..);
                            } else {
                                self.pending = self.pending.slice(pos + 1..);
                            }
                        } else {
                            self.pending.clear();
                            self.pending_cr = true;
                        }
                    } else {
                        self.pending = self.pending.slice(pos + 1..);
                    }
                    if let Some(event) = self.process_line()? {
                        return Ok(Some(event));
                    }
                } else {
                    if self.line.len().saturating_add(self.pending.len()) > MAX_SSE_FRAME_BYTES {
                        self.line.clear();
                        self.data = None;
                        return Err(Error::new(
                            ErrorCode::Transport,
                            format!(
                                "opencode events: SSE line exceeded {MAX_SSE_FRAME_BYTES} bytes"
                            ),
                        ));
                    }
                    self.line.extend_from_slice(&self.pending);
                    self.pending.clear();
                }
            }
            match self.body.next().await {
                Some(Ok(chunk)) => self.pending = chunk,
                Some(Err(e)) => {
                    return Err(Error::transport("opencode events", e));
                }
                None => return Ok(None),
            }
        }
    }
}

/// Read the registration and check it against the live service (`/api/info` pid).
pub async fn connect(registration: &Path) -> Result<Service> {
    let raw = tokio::fs::read_to_string(registration).await.map_err(|e| {
        Error::new(
            ErrorCode::NoDaemon,
            format!(
                "OpenCode background service is not registered ({}: {e}); start it with `opencode service start` or by opening an OpenCode client. agent-talk never starts it",
                registration.display()
            ),
        )
    })?;
    let reg: Registration = serde_json::from_str(&raw).map_err(|e| {
        Error::new(
            ErrorCode::NoDaemon,
            format!("unreadable registration {}: {e}", registration.display()),
        )
    })?;
    let svc = Service {
        http: reqwest::Client::new(),
        url: reg.url.trim_end_matches('/').to_string(),
        password: reg.password,
        registration: registration.to_path_buf(),
        pid: reg.pid,
        version: reg.version.unwrap_or_default(),
    };
    let info: Info = svc.get("/api/info", &[]).await.map_err(|mut e| {
        if e.code == ErrorCode::Transport {
            if pid_alive(reg.pid) {
                e.message = format!(
                    "cannot reach the OpenCode background service at {} although its pid {} is alive: {}. A sandbox that blocks local network access fails this way; agent-talk needs to reach the service's localhost port",
                    svc.url, reg.pid, e.message
                );
            } else {
                e.code = ErrorCode::NoDaemon;
                e.message = format!(
                    "OpenCode background service registered at {} (pid {}) is gone; stale registration {}. It restarts when an OpenCode client starts; agent-talk never starts it",
                    svc.url,
                    reg.pid,
                    registration.display()
                );
            }
        }
        e
    })?;
    if info.pid != u64::from(reg.pid) {
        return Err(Error::new(
            ErrorCode::NoDaemon,
            format!(
                "registration names pid {} but {} is served by pid {}; stale registration",
                reg.pid, svc.url, info.pid
            ),
        ));
    }
    Ok(Service {
        version: info.version.unwrap_or(svc.version),
        ..svc
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events_from(chunks: Vec<bytes::Bytes>) -> Events {
        let stream = futures_util::stream::iter(chunks.into_iter().map(Ok));
        Events::new(Box::pin(stream))
    }

    #[tokio::test]
    async fn sse_frames_are_split_on_blank_lines() {
        let mut ev = events_from(vec![
            bytes::Bytes::from_static(
                b"data: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n: heart",
            ),
            bytes::Bytes::from_static(
                b"beat\n\ndata: {\"id\":\"evt_2\",\"type\":\"session.execution.interrupted\",\"data\":{\"sessionID\":\"ses_x\",\"reason\":\"user\"}}\n\n",
            ),
        ]);
        assert!(matches!(ev.next().await.unwrap(), Some(Event::Other)));
        match ev.next().await.unwrap() {
            Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, "ses_x"),
            _ => panic!("expected an execution end"),
        }
        assert!(ev.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sse_parses_crlf_and_cr_frame_delimiters() {
        let mut ev = events_from(vec![
            bytes::Bytes::from_static(
                b"data: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_crlf\"}}\r\n\r\n",
            ),
            bytes::Bytes::from_static(
                b"data: {\"type\":\"session.execution.failed\",\"data\":{\"sessionID\":\"ses_cr\"}}\r\r",
            ),
        ]);
        match ev.next().await.unwrap() {
            Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, "ses_crlf"),
            _ => panic!("expected CRLF execution end"),
        }
        match ev.next().await.unwrap() {
            Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, "ses_cr"),
            _ => panic!("expected CR execution end"),
        }
        assert!(ev.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sse_handles_crlf_split_across_chunks() {
        let mut ev = events_from(vec![
            bytes::Bytes::from_static(
                b"data: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_1\"}}\r",
            ),
            bytes::Bytes::from_static(b"\n\r"),
            bytes::Bytes::from_static(
                b"\ndata: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_2\"}}\r",
            ),
            bytes::Bytes::from_static(b"\n\n"),
            bytes::Bytes::from_static(
                b"data: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_3\"}}\r",
            ),
            bytes::Bytes::from_static(b"\r"),
        ]);
        for expected in ["ses_1", "ses_2", "ses_3"] {
            match ev.next().await.unwrap() {
                Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, expected),
                _ => panic!("expected execution end for {expected}"),
            }
        }
        assert!(ev.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sse_joins_multiline_data_frames() {
        let mut ev = events_from(vec![bytes::Bytes::from_static(
            b"data: {\"type\":\"session.inbox.delivered\",\r\ndata: \"data\":{\"sessionID\":\"ses_m\",\r\ndata: \"inboxID\":\"msg_1\"}}\r\n\r\n",
        )]);
        match ev.next().await.unwrap() {
            Some(Event::InboxDelivered { data }) => {
                assert_eq!(data.session_id, "ses_m");
                assert_eq!(data.inbox_id, "msg_1");
            }
            _ => panic!("expected inbox delivered event"),
        }
        assert!(ev.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sse_discards_continuous_heartbeat_comments() {
        let comment = bytes::Bytes::from(format!(": {}\r\n", "x".repeat(1024)));
        let count = (MAX_SSE_FRAME_BYTES / comment.len()) + 64;
        let mut chunks: Vec<bytes::Bytes> = std::iter::repeat_n(comment, count).collect();
        chunks.push(bytes::Bytes::from_static(
            b"\r\ndata: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_hb\"}}\r\n\r\n",
        ));
        let mut ev = events_from(chunks);
        match ev.next().await.unwrap() {
            Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, "ses_hb"),
            _ => panic!("expected execution end after heartbeats"),
        }
        assert!(ev.next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn sse_rejects_oversized_line() {
        let oversized = vec![b'a'; MAX_SSE_FRAME_BYTES + 1];
        let mut ev = events_from(vec![bytes::Bytes::from(oversized)]);
        let Err(err) = ev.next().await else {
            panic!("expected transport error for oversized line");
        };
        assert_eq!(err.code, ErrorCode::Transport);
    }

    #[tokio::test]
    async fn sse_rejects_oversized_multiline_frame() {
        let line_payload = "x".repeat(64 * 1024);
        let line = bytes::Bytes::from(format!("data: {line_payload}\r\n"));
        let count = (MAX_SSE_FRAME_BYTES / line_payload.len()) + 2;
        let chunks: Vec<bytes::Bytes> = std::iter::repeat_n(line, count).collect();
        let mut ev = events_from(chunks);
        let Err(err) = ev.next().await else {
            panic!("expected transport error for oversized frame");
        };
        assert_eq!(err.code, ErrorCode::Transport);
    }

    #[tokio::test]
    async fn sse_eof_does_not_dispatch_incomplete_trailing_frame() {
        let mut ev = events_from(vec![bytes::Bytes::from_static(
            b"data: {\"type\":\"session.execution.succeeded\",\"data\":{\"sessionID\":\"ses_eof\"}}\r\n",
        )]);
        assert!(ev.next().await.unwrap().is_none());
    }

    /// Shapes observed on opencode 2.0.22.
    #[test]
    fn permission_asked_carries_the_request() {
        let raw = json!({"id":"evt_1","type":"permission.asked","location":{"directory":"/w"},
            "data":{"id":"per_1","sessionID":"ses_x","action":"edit","resources":["a.txt"],"save":["*"],
                "source":{"type":"tool","messageID":"msg_a","id":"call_1"}}});
        let Event::PermissionAsked { data: req } = Event::deserialize(&raw).unwrap() else {
            panic!("expected a permission request");
        };
        assert_eq!(req, raw["data"]);
    }

    /// An odd entry or field does not fail a listing; an empty string is absent.
    #[test]
    fn lists_tolerate_odd_entries() {
        let sessions: List<SessionInfo> = serde_json::from_value(json!({"data": [
            {"id": "ses_a", "title": "", "model": {"id": "m"}, "location": {"directory": ""}},
            {"title": "no id"},
            {"id": "ses_b", "model": {"providerID": "p", "id": "m", "variant": 3}},
        ], "cursor": {"next": ""}}))
        .unwrap();
        let [a, b] = &sessions.data[..] else {
            panic!("expected two sessions");
        };
        assert!(a.title.is_none() && a.model.is_none() && a.directory().is_none());
        assert_eq!(b.model.as_ref().map(|m| m.id.as_str()), Some("m"));
        assert!(sessions.cursor.next.is_none());
    }
}
