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
        Ok(Events {
            body: Box::pin(resp.bytes_stream()),
            buf: Vec::new(),
        })
    }
}

/// `GET /api/event`: one JSON object per `data:` line, no ids, no replay.
pub struct Events {
    body: Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    buf: Vec<u8>,
}

impl Events {
    /// Next event, or `None` when the service closed the stream.
    pub async fn next(&mut self) -> Result<Option<Event>> {
        loop {
            if let Some(pos) = self.buf.windows(2).position(|w| w == b"\n\n") {
                let frame: Vec<u8> = self.buf.drain(..pos + 2).collect();
                let frame = String::from_utf8_lossy(&frame);
                let data: Vec<&str> = frame
                    .lines()
                    .filter_map(|l| l.strip_prefix("data:"))
                    .map(str::trim_start)
                    .collect();
                if data.is_empty() {
                    continue; // heartbeat comment
                }
                match serde_json::from_str::<Value>(&data.join("\n")) {
                    // An event of an unexpected shape is one agent-talk does not act on.
                    Ok(v) => return Ok(Some(Event::deserialize(&v).unwrap_or(Event::Other))),
                    Err(e) => {
                        tracing::warn!("opencode events: undecodable frame: {e}");
                        continue;
                    }
                }
            }
            match self.body.next().await {
                Some(Ok(chunk)) => self.buf.extend_from_slice(&chunk),
                Some(Err(e)) => {
                    return Err(Error::transport("opencode events", e));
                }
                None => return Ok(None),
            }
        }
    }
}

/// Whether `raw` is an `http` URL pointing at a loopback host (`localhost`, `127.0.0.0/8`,
/// or `[::1]`). The OpenCode service listens on localhost (docs/agents/opencode.md#interface),
/// so other URLs are rejected before sending Basic Auth credentials.
fn is_loopback_http_url(raw: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(raw) else {
        return false;
    };
    if url.scheme() != "http" {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let unbracketed = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    unbracketed
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_loopback())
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
    if !is_loopback_http_url(&reg.url) {
        return Err(Error::new(
            ErrorCode::NoDaemon,
            format!(
                "invalid OpenCode service URL {} in {}: expected an http loopback address",
                reg.url,
                registration.display()
            ),
        ));
    }
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| Error::transport("opencode service", e))?;
    let svc = Service {
        http,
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
    use std::ffi::OsString;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Restores modified environment variables when dropped.
    struct EnvGuard {
        saved: Vec<(&'static str, Option<OsString>)>,
    }

    impl EnvGuard {
        fn set(updates: &[(&'static str, Option<&str>)]) -> Self {
            let mut saved = Vec::with_capacity(updates.len());
            for &(key, value) in updates {
                saved.push((key, std::env::var_os(key)));
                match value {
                    Some(v) => {
                        // SAFETY: Only this test mutates proxy environment variables in the
                        // test process, and `EnvGuard::drop` restores every changed variable.
                        unsafe {
                            std::env::set_var(key, v);
                        }
                    }
                    None => {
                        // SAFETY: Only this test mutates proxy environment variables in the
                        // test process, and `EnvGuard::drop` restores every changed variable.
                        unsafe {
                            std::env::remove_var(key);
                        }
                    }
                }
            }
            Self { saved }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (key, value) in self.saved.drain(..).rev() {
                match value {
                    Some(v) => {
                        // SAFETY: Restoring the original value saved by `EnvGuard::set`.
                        unsafe {
                            std::env::set_var(key, v);
                        }
                    }
                    None => {
                        // SAFETY: Removing a variable that was unset before `EnvGuard::set`.
                        unsafe {
                            std::env::remove_var(key);
                        }
                    }
                }
            }
        }
    }

    async fn serve_once(listener: TcpListener, response: String, hits: Arc<AtomicUsize>) {
        if let Ok((mut stream, _)) = listener.accept().await {
            hits.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0_u8; 4096];
            let _ = stream.read(&mut buf).await;
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        }
    }

    fn write_registration(url: &str, pid: u32) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "agent-talk-opencode-reg-{}.json",
            uuid::Uuid::new_v4()
        ));
        let body = json!({
            "url": url,
            "pid": pid,
            "version": "1.0.0",
            "password": "secret-password",
        });
        std::fs::write(&path, body.to_string()).unwrap();
        path
    }

    #[test]
    fn loopback_http_url_validation() {
        for valid in [
            "http://localhost:4096",
            "http://LOCALHOST:4096/",
            "http://127.0.0.1:4096",
            "http://127.0.0.1:4096/",
            "http://127.0.0.2:4096",
            "http://[::1]:4096",
            "http://[::1]:4096/",
        ] {
            assert!(is_loopback_http_url(valid), "expected valid: {valid}");
        }
        for invalid in [
            "https://127.0.0.1:4096",
            "https://localhost:4096",
            "http://0.0.0.0:4096",
            "http://[::]:4096",
            "http://192.168.1.10:4096",
            "http://example.com:4096",
            "http://localhost.example.com:4096",
            "file:///tmp/service.json",
            "not a url",
            "",
        ] {
            assert!(
                !is_loopback_http_url(invalid),
                "expected invalid: {invalid}"
            );
        }
    }

    #[tokio::test]
    async fn connect_rejects_non_loopback_urls() {
        for bad_url in [
            "https://127.0.0.1:4096",
            "http://0.0.0.0:4096",
            "http://example.com:4096",
            "not-a-url",
        ] {
            let reg_path = write_registration(bad_url, std::process::id());
            let err = connect(&reg_path).await.err().unwrap();
            let _ = std::fs::remove_file(&reg_path);
            assert_eq!(err.code, ErrorCode::NoDaemon, "for url {bad_url}");
            assert!(
                err.message.contains(bad_url),
                "expected URL in error message: {}",
                err.message
            );
            assert!(
                err.message.contains(&reg_path.display().to_string()),
                "expected registration path in error message: {}",
                err.message
            );
        }
    }

    #[tokio::test]
    async fn connect_bypasses_http_proxy() {
        let pid = std::process::id();
        let service_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let service_addr = service_listener.local_addr().unwrap();
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let service_hits = Arc::new(AtomicUsize::new(0));
        let proxy_hits = Arc::new(AtomicUsize::new(0));

        let info_body = json!({"pid": pid, "version": "2.4.3"}).to_string();
        let service_resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{info_body}",
            info_body.len()
        );
        let service_task = tokio::spawn(serve_once(
            service_listener,
            service_resp,
            Arc::clone(&service_hits),
        ));
        let proxy_task = tokio::spawn(serve_once(
            proxy_listener,
            "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
            Arc::clone(&proxy_hits),
        ));

        let proxy_url = format!("http://{proxy_addr}");
        let _env = EnvGuard::set(&[
            ("HTTP_PROXY", Some(proxy_url.as_str())),
            ("http_proxy", Some(proxy_url.as_str())),
            ("NO_PROXY", None),
            ("no_proxy", None),
        ]);

        let reg_path = write_registration(&format!("http://{service_addr}/"), pid);
        let svc = connect(&reg_path).await.unwrap();
        let _ = std::fs::remove_file(&reg_path);

        service_task.await.unwrap();
        proxy_task.abort();

        assert_eq!(svc.url, format!("http://{service_addr}"));
        assert_eq!(svc.pid, pid);
        assert_eq!(svc.version, "2.4.3");
        assert_eq!(service_hits.load(Ordering::SeqCst), 1);
        assert_eq!(proxy_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn connect_rejects_redirect() {
        let pid = std::process::id();
        let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        let target_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = target_listener.local_addr().unwrap();

        let redirect_hits = Arc::new(AtomicUsize::new(0));
        let target_hits = Arc::new(AtomicUsize::new(0));

        let redirect_resp = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{target_addr}/api/info\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let redirect_task = tokio::spawn(serve_once(
            redirect_listener,
            redirect_resp,
            Arc::clone(&redirect_hits),
        ));
        let target_task = tokio::spawn(serve_once(
            target_listener,
            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".into(),
            Arc::clone(&target_hits),
        ));

        let reg_path = write_registration(&format!("http://{redirect_addr}"), pid);
        let err = connect(&reg_path).await.err().unwrap();
        let _ = std::fs::remove_file(&reg_path);

        redirect_task.await.unwrap();
        target_task.abort();

        assert_eq!(err.code, ErrorCode::Transport);
        assert_eq!(redirect_hits.load(Ordering::SeqCst), 1);
        assert_eq!(target_hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn sse_frames_are_split_on_blank_lines() {
        let chunks: Vec<reqwest::Result<bytes::Bytes>> = vec![
            Ok(bytes::Bytes::from_static(b"data: {\"id\":\"evt_1\",\"type\":\"server.connected\",\"data\":{}}\n\n: heart")),
            Ok(bytes::Bytes::from_static(b"beat\n\ndata: {\"id\":\"evt_2\",\"type\":\"session.execution.interrupted\",\"data\":{\"sessionID\":\"ses_x\",\"reason\":\"user\"}}\n\n")),
        ];
        let mut ev = Events {
            body: Box::pin(futures_util::stream::iter(chunks)),
            buf: Vec::new(),
        };
        assert!(matches!(ev.next().await.unwrap(), Some(Event::Other)));
        match ev.next().await.unwrap() {
            Some(Event::ExecutionEnded { data }) => assert_eq!(data.session_id, "ses_x"),
            _ => panic!("expected an execution end"),
        }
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
