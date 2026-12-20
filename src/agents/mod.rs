pub mod acp;
pub mod antigravity;
pub mod child;
pub mod claude;
pub mod codex;
pub mod decode;
pub mod devin;
pub mod grok;
pub mod history;
pub mod lifecycle;
pub mod opencode;
pub mod pi;
pub mod vibe;

use self::history::{ReadPage, ReadQuery};
use crate::model::{Caller, CallerKind, Error, ErrorCode, Model, Outcome, Page, Result, Session};
use crate::store::Store;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use tokio::time::Instant;

/// The text delivered for `text` from `from`: agent senders get a one-line provenance
/// header so the receiving model, and a person watching its session, sees who is
/// talking and that the answer belongs in the turn's final response
/// (docs/behaviour.md#provenance-and-hops). A text that already starts with a header keeps
/// it and gets no second one.
pub fn delivered(from: &Caller, text: &str) -> String {
    match (&from.kind, &from.session) {
        (CallerKind::Agent, Some(h)) if after_provenance(text).is_none() => {
            format!("[from {h} via agent-talk; answer in your final response]\n\n{text}")
        }
        _ => text.to_string(),
    }
}

/// `text` without the provenance header `delivered` adds, for previews: the agent's
/// first-prompt preview would otherwise show only the header.
pub fn strip_provenance(text: &str) -> &str {
    after_provenance(text).unwrap_or(text)
}

/// The body after a provenance header at the start of `text`. The older
/// `[from <handle> via agent-talk]` form, still in session histories, counts too.
fn after_provenance(text: &str) -> Option<&str> {
    let (line, body) = text.split_once("\n\n")?;
    (line.starts_with("[from ") && line.ends_with(']') && line.contains(" via agent-talk"))
        .then_some(body)
}

/// The adapters, dispatched by agent name.
pub enum Adapter<'a> {
    Codex(codex::Codex<'a>),
    Claude(claude::Claude<'a>),
    OpenCode(opencode::OpenCode<'a>),
    Grok(grok::Grok<'a>),
    Antigravity(antigravity::Antigravity<'a>),
    Pi(pi::Pi<'a>),
    Devin(devin::Devin<'a>),
    Vibe(vibe::Vibe<'a>),
}

impl<'a> Adapter<'a> {
    pub fn all(store: &'a Store) -> [Adapter<'a>; 8] {
        [
            Adapter::Codex(codex::Codex::new(store)),
            Adapter::Claude(claude::Claude::new(store)),
            Adapter::OpenCode(opencode::OpenCode::new(store)),
            Adapter::Grok(grok::Grok::new(store)),
            Adapter::Antigravity(antigravity::Antigravity::new(store)),
            Adapter::Pi(pi::Pi::new(store)),
            Adapter::Devin(devin::Devin::new(store)),
            Adapter::Vibe(vibe::Vibe::new(store)),
        ]
    }

    pub fn named(store: &'a Store, name: &str) -> Result<Adapter<'a>> {
        Adapter::all(store)
            .into_iter()
            .find(|a| a.name() == name)
            .ok_or_else(|| {
                Error::new(
                    ErrorCode::Unsupported,
                    format!(
                        "agent {name} is not supported (codex, claude, opencode, grok, antigravity, pi, devin, vibe)"
                    ),
                )
            })
    }

    pub fn name(&self) -> &'static str {
        match self {
            Adapter::Codex(_) => "codex",
            Adapter::Claude(_) => "claude",
            Adapter::OpenCode(_) => "opencode",
            Adapter::Grok(_) => "grok",
            Adapter::Antigravity(_) => "antigravity",
            Adapter::Pi(_) => "pi",
            Adapter::Devin(_) => "devin",
            Adapter::Vibe(_) => "vibe",
        }
    }
}

impl Agent for Adapter<'_> {
    async fn status(&self) -> AgentStatus {
        match self {
            Adapter::Codex(p) => p.status().await,
            Adapter::Claude(p) => p.status().await,
            Adapter::OpenCode(p) => p.status().await,
            Adapter::Grok(p) => p.status().await,
            Adapter::Antigravity(p) => p.status().await,
            Adapter::Pi(p) => p.status().await,
            Adapter::Devin(p) => p.status().await,
            Adapter::Vibe(p) => p.status().await,
        }
    }

    async fn models(&self) -> Result<Vec<Model>> {
        match self {
            Adapter::Codex(p) => p.models().await,
            Adapter::Claude(p) => p.models().await,
            Adapter::OpenCode(p) => p.models().await,
            Adapter::Grok(p) => p.models().await,
            Adapter::Antigravity(p) => p.models().await,
            Adapter::Pi(p) => p.models().await,
            Adapter::Devin(p) => p.models().await,
            Adapter::Vibe(p) => p.models().await,
        }
    }

    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>> {
        match self {
            Adapter::Codex(p) => p.list(filter, limit, cursor).await,
            Adapter::Claude(p) => p.list(filter, limit, cursor).await,
            Adapter::OpenCode(p) => p.list(filter, limit, cursor).await,
            Adapter::Grok(p) => p.list(filter, limit, cursor).await,
            Adapter::Antigravity(p) => p.list(filter, limit, cursor).await,
            Adapter::Pi(p) => p.list(filter, limit, cursor).await,
            Adapter::Devin(p) => p.list(filter, limit, cursor).await,
            Adapter::Vibe(p) => p.list(filter, limit, cursor).await,
        }
    }

    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome> {
        match self {
            Adapter::Codex(p) => p.start(req, wait).await,
            Adapter::Claude(p) => p.start(req, wait).await,
            Adapter::OpenCode(p) => p.start(req, wait).await,
            Adapter::Grok(p) => p.start(req, wait).await,
            Adapter::Antigravity(p) => p.start(req, wait).await,
            Adapter::Pi(p) => p.start(req, wait).await,
            Adapter::Devin(p) => p.start(req, wait).await,
            Adapter::Vibe(p) => p.start(req, wait).await,
        }
    }

    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome> {
        match self {
            Adapter::Codex(p) => p.send(id, req, wait).await,
            Adapter::Claude(p) => p.send(id, req, wait).await,
            Adapter::OpenCode(p) => p.send(id, req, wait).await,
            Adapter::Grok(p) => p.send(id, req, wait).await,
            Adapter::Antigravity(p) => p.send(id, req, wait).await,
            Adapter::Pi(p) => p.send(id, req, wait).await,
            Adapter::Devin(p) => p.send(id, req, wait).await,
            Adapter::Vibe(p) => p.send(id, req, wait).await,
        }
    }

    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage> {
        match self {
            Adapter::Codex(p) => p.read(id, q).await,
            Adapter::Claude(p) => p.read(id, q).await,
            Adapter::OpenCode(p) => p.read(id, q).await,
            Adapter::Grok(p) => p.read(id, q).await,
            Adapter::Antigravity(p) => p.read(id, q).await,
            Adapter::Pi(p) => p.read(id, q).await,
            Adapter::Devin(p) => p.read(id, q).await,
            Adapter::Vibe(p) => p.read(id, q).await,
        }
    }

    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome> {
        match self {
            Adapter::Codex(p) => p.wait(id, target, deadline).await,
            Adapter::Claude(p) => p.wait(id, target, deadline).await,
            Adapter::OpenCode(p) => p.wait(id, target, deadline).await,
            Adapter::Grok(p) => p.wait(id, target, deadline).await,
            Adapter::Antigravity(p) => p.wait(id, target, deadline).await,
            Adapter::Pi(p) => p.wait(id, target, deadline).await,
            Adapter::Devin(p) => p.wait(id, target, deadline).await,
            Adapter::Vibe(p) => p.wait(id, target, deadline).await,
        }
    }

    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()> {
        match self {
            Adapter::Codex(p) => p.stop(id, target).await,
            Adapter::Claude(p) => p.stop(id, target).await,
            Adapter::OpenCode(p) => p.stop(id, target).await,
            Adapter::Grok(p) => p.stop(id, target).await,
            Adapter::Antigravity(p) => p.stop(id, target).await,
            Adapter::Pi(p) => p.stop(id, target).await,
            Adapter::Devin(p) => p.stop(id, target).await,
            Adapter::Vibe(p) => p.stop(id, target).await,
        }
    }
}

/// What `new` and `send` wait for before they return.
pub enum Wait {
    /// The end of the turn, until the deadline passes.
    Turn(Instant),
    /// The agent's acceptance of the message. On agents whose turn needs the command's
    /// connection until it ends (Grok, Devin, Vibe; docs/behaviour.md#sending) the command observes it
    /// to its end all the same; given a keeper (the MCP server, docs/behaviour.md#mcp-server),
    /// the adapter sends it the outcome once the message is accepted and goes on observing in
    /// the background.
    Accepted(Option<oneshot::Sender<Outcome>>),
}

impl Wait {
    pub fn deadline(&self) -> Option<Instant> {
        match self {
            Wait::Turn(d) => Some(*d),
            Wait::Accepted(_) => None,
        }
    }
}

/// The turn `wait` and `stop` name: by its id, or by the receipt of the message that became
/// it. There is no "latest" (docs/behaviour.md#reading-and-waiting).
pub enum TurnRef {
    Turn(String),
    Receipt(String),
}

pub struct ListFilter<'a> {
    pub cwd: Option<&'a str>,
    /// Include sub-sessions too: Codex lists every source kind (sub-agents, unknown), not
    /// only interactive and exec; OpenCode drops its `parentID=null` filter.
    pub all: bool,
}

/// One `ls` page of the agents that list from their own store or files (Claude, Grok,
/// Antigravity, pi, Devin): newest first by the time `key` gives, ties by id ascending. The
/// cursor is `<time>|<id>` of the last row of the previous page; the returned cursor is that
/// of this page's last row when more rows follow.
pub fn keyset_page<T>(
    rows: &mut Vec<T>,
    limit: u32,
    cursor: Option<&str>,
    key: impl Fn(&T) -> (&str, &str),
) -> Result<Option<String>> {
    rows.sort_by(|a, b| {
        let ((at_a, id_a), (at_b, id_b)) = (key(a), key(b));
        at_b.cmp(at_a).then(id_a.cmp(id_b))
    });
    if let Some(c) = cursor {
        let (at, id) = c
            .split_once('|')
            .ok_or_else(|| Error::new(ErrorCode::Precondition, format!("invalid cursor {c}")))?;
        rows.retain(|r| {
            let (r_at, r_id) = key(r);
            r_at < at || (r_at == at && r_id > id)
        });
    }
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    Ok(more
        .then(|| rows.last().map(&key).map(|(at, id)| format!("{at}|{id}")))
        .flatten())
}

/// Unix milliseconds as a `keyset_page` time: fixed width, so it sorts as text.
pub fn ms_key(ms: i64) -> String {
    format!("{ms:020}")
}

/// A session's `--model`, `--effort` and `--full-access`, passed through unvalidated in the
/// agent's syntax (docs/behaviour.md#settings). `new` chooses them; agent-talk stores them for
/// the sessions it started, where a later `send` may set them again. Each adapter passes again
/// only what its agent does not keep between turns (its doc in docs/agents/). As a change, an
/// absent field keeps the current value; full access is only ever turned on.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Settings {
    pub model: Option<String>,
    pub effort: Option<String>,
    pub full_access: bool,
}

impl Settings {
    pub fn is_empty(&self) -> bool {
        *self == Settings::default()
    }

    /// These settings with `change` applied.
    pub fn with(&self, change: &Settings) -> Settings {
        Settings {
            model: change.model.clone().or_else(|| self.model.clone()),
            effort: change.effort.clone().or_else(|| self.effort.clone()),
            full_access: self.full_access || change.full_access,
        }
    }

    /// Apply `change`, made against `read`, field by field, each only where these stored
    /// settings still hold the value of `read`: a value stored since, by the adapter or by a
    /// later send, stays (docs/behaviour.md#settings).
    pub fn apply_unmoved(&mut self, read: &Settings, change: &Settings) {
        if change.model.is_some() && self.model == read.model {
            self.model.clone_from(&change.model);
        }
        if change.effort.is_some() && self.effort == read.effort {
            self.effort.clone_from(&change.effort);
        }
        if change.full_access && self.full_access == read.full_access {
            self.full_access = true;
        }
    }
}

/// A message on its way to a session: what the caller wrote and what reaches the agent.
pub struct Outgoing<'a> {
    /// The caller's text, as recorded in the intent.
    pub text: &'a str,
    /// What reaches the agent: `text`, with a provenance header for agent senders.
    pub delivered: &'a str,
    pub from: &'a Caller,
    /// Hop depth of this message (`Store::hop_depth`).
    pub depth: u32,
}

/// What a new session starts from.
#[derive(Clone, Copy)]
pub enum Base<'a> {
    /// Nothing, in this working directory (`new`).
    Dir(&'a str),
    /// A copy of the history of this session, named by its native id, in that session's
    /// working directory (`fork`, docs/behaviour.md#forking).
    Fork(&'a str),
}

pub struct StartRequest<'a> {
    pub base: Base<'a>,
    /// The first prompt.
    pub message: Outgoing<'a>,
    /// Title the agent stores for the session (Codex `thread/name/set`, Claude `--name`,
    /// OpenCode `title`, Grok `_x.ai/session/rename`, pi `--name`, Devin
    /// `_cognition.ai/session/rename`, Vibe `title`; Antigravity has none and refuses it); `ls`
    /// shows it as `name`.
    pub name: Option<&'a str>,
    pub settings: &'a Settings,
}

pub struct SendRequest<'a> {
    pub message: Outgoing<'a>,
    /// Into the running turn (`send --steer`) instead of queued after it; a turn of its own
    /// when idle.
    pub steer: bool,
    /// The settings this send was given, applied even where they equal the stored ones, since
    /// the user may have changed the session since (docs/behaviour.md#settings); empty unless
    /// the session is one agent-talk started.
    pub change: &'a Settings,
    /// The session's settings, `change` included; `None` for a session agent-talk did not
    /// start, which runs as the agent has it.
    pub settings: Option<&'a Settings>,
}

/// One agent's entry in `status`: the installed version, the state of the shared process
/// agent-talk joins, and which operations can run now (docs/architecture.md#principles).
#[derive(Serialize)]
pub struct AgentStatus {
    pub agent: &'static str,
    /// The agent CLI's `--version` output (OpenCode: the running service's version).
    pub version: Option<String>,
    /// The shared daemon, service or leader, for the agents that have one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shared: Option<String>,
    pub operations: Vec<Operation>,
}

/// Whether one operation can run, and why not.
#[derive(Serialize)]
pub struct Operation {
    pub name: &'static str,
    pub available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// What an operation depends on: `Err` carries the reason it cannot run.
pub type Check = std::result::Result<(), String>;

impl Operation {
    pub fn new(name: &'static str, check: &Check) -> Self {
        Operation {
            name,
            available: check.is_ok(),
            reason: check.clone().err(),
        }
    }
}

/// One adapter per agent. Mutations persist their intent before submitting and
/// return a receipt; `Wait::Turn` makes them observe the resulting turn on the same
/// connection.
pub trait Agent {
    async fn status(&self) -> AgentStatus;
    /// Every model `new --model` takes, in any order.
    async fn models(&self) -> Result<Vec<Model>>;
    async fn list(
        &self,
        filter: &ListFilter<'_>,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Session>>;
    async fn start(&self, req: &StartRequest<'_>, wait: Wait) -> Result<Outcome>;
    async fn send(&self, id: &str, req: &SendRequest<'_>, wait: Wait) -> Result<Outcome>;
    async fn read(&self, id: &str, q: &ReadQuery) -> Result<ReadPage>;
    async fn wait(&self, id: &str, target: &TurnRef, deadline: Instant) -> Result<Outcome>;
    /// Interrupt the turn `target` names if it is still running and an agent-talk message
    /// started it (docs/behaviour.md#stopping). A turn that already ended is left as it is;
    /// `wait` reports the outcome either way. Where an agent-talk child runs the turn, this
    /// returns once the child is gone, so a send can follow, unless the child runs on after its
    /// turn ended (Claude's background work).
    async fn stop(&self, id: &str, target: &TurnRef) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A send that waits stores its change when its turn ends: a value stored since then, by
    /// a later send or by the adapter, is kept.
    #[test]
    fn a_late_change_keeps_what_was_stored_since() {
        let effort = |e: &str| Settings {
            effort: Some(e.into()),
            ..Settings::default()
        };
        let read = Settings::default();
        // A later send stored `low` while this one waited on `high`.
        let mut stored = effort("low");
        stored.apply_unmoved(&read, &effort("high"));
        assert_eq!(stored, effort("low"));
        // Nothing stored since: the change is taken, field by field.
        let mut stored = Settings::default();
        let change = Settings {
            model: Some("m".into()),
            effort: Some("high".into()),
            full_access: true,
        };
        stored.apply_unmoved(&read, &change);
        assert_eq!(stored, change);
    }

    #[test]
    fn keyset_pages_cover_every_row_once() {
        // Two rows share a time, and the first page ends between them.
        let all = [
            ("2026-02", "b"),
            ("2026-01", "x"),
            ("2026-02", "a"),
            ("2026-03", "c"),
        ];
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let mut rows = all.to_vec();
            cursor = keyset_page(&mut rows, 2, cursor.as_deref(), |r| *r).unwrap();
            seen.extend(rows.iter().map(|r| r.1));
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(seen, ["c", "a", "b", "x"]);
    }

    #[test]
    fn provenance_header_only_for_agents() {
        let agent = Caller::agent("codex:01a1029c-17b8-75c1-9e19-0fc6d58b0512");
        let text = delivered(&agent, "what is the word?");
        assert_eq!(
            text,
            "[from codex:01a1029c-17b8-75c1-9e19-0fc6d58b0512 via agent-talk; answer in your final response]\n\nwhat is the word?"
        );
        assert_eq!(strip_provenance(&text), "what is the word?");
        // A header the model wrote itself is not doubled.
        let own = "[from codex:x via agent-talk]\n\nhi";
        assert_eq!(delivered(&agent, own), own);
        assert_eq!(strip_provenance(own), "hi");
        // People and unknown senders: unchanged.
        assert_eq!(delivered(&Caller::UNKNOWN, "hi"), "hi");
        // A text that merely starts with "[from " is not a header and gets one.
        let plain = "[from the top]\n\nagain";
        assert_eq!(strip_provenance(plain), plain);
        assert_eq!(strip_provenance(&delivered(&agent, plain)), plain);
    }
}
