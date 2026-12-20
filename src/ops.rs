//! The operations behind both front-ends (CLI and MCP): handle parsing, sender
//! provenance header, hop limit, agent dispatch, typed output.

use crate::agents::history::ReadQuery;
use crate::agents::lifecycle::bounded;
use crate::agents::{
    Adapter, Agent, AgentStatus, Base, ListFilter, Outgoing, SendRequest, Settings, StartRequest,
    TurnRef, Wait, delivered,
};
use crate::model::{
    Caller, Error, ErrorCode, Message, Model, Outcome, ReceiptState, Result, Session,
};
use crate::store::Store;
use futures_util::future::join_all;
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(600);
/// How long `stop` gives a turn to end once interrupted (docs/behaviour.md#stopping).
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
/// Agent-to-agent hops allowed before a message is refused
/// (docs/behaviour.md#provenance-and-hops).
pub const MAX_HOPS: u32 = 3;
/// A deadline no turn reaches: a hundred years.
const UNREACHED: Duration = Duration::from_secs(100 * 365 * 24 * 3600);
pub const LS_LIMIT: u32 = 25;
pub const READ_LIMIT: usize = 20;
pub const MODELS_LIMIT: usize = 50;

pub struct ModelsArgs {
    pub agent: String,
    /// Only models whose id contains this, case-insensitively.
    pub query: Option<String>,
    pub limit: usize,
    /// The last id of the previous page.
    pub cursor: Option<String>,
}

pub struct LsArgs {
    /// One agent, or every agent's first page.
    pub agent: Option<String>,
    pub cwd: Option<PathBuf>,
    /// Include sub-sessions too (`ListFilter::all`).
    pub all: bool,
    pub limit: u32,
    /// Only with `agent`: cursors belong to one agent.
    pub cursor: Option<String>,
}

pub struct NewArgs {
    pub agent: String,
    pub cwd: PathBuf,
    pub first: FirstArgs,
}

pub struct ForkArgs {
    /// The session whose history the new one starts with.
    pub handle: String,
    pub first: FirstArgs,
}

/// What `new` and `fork` give the session they start.
pub struct FirstArgs {
    pub prompt: String,
    /// Title the agent stores for the new session.
    pub name: Option<String>,
    pub settings: Settings,
    pub wait: Wait,
    pub from: Caller,
}

pub struct SendArgs {
    pub handle: String,
    pub text: String,
    /// Into the running turn instead of queued after it; a turn of its own when idle.
    pub steer: bool,
    /// Settings to apply before the message; only on a session agent-talk started.
    pub settings: Settings,
    pub wait: Wait,
    pub from: Caller,
}

pub struct ReadArgs {
    pub handle: String,
    pub query: ReadQuery,
    /// The agent's raw records instead of normalized messages.
    pub raw: bool,
}

pub struct WaitArgs {
    pub handle: String,
    pub target: TurnRef,
    pub timeout: Duration,
}

pub struct StopArgs {
    pub handle: String,
    pub target: TurnRef,
}

/// Result of `status`: each agent's entry and who this shell's `new` and `send` would be
/// attributed to.
#[derive(Serialize)]
pub struct Status {
    pub agents: Vec<AgentStatus>,
    pub sender: Caller,
}

/// Result of `models`: one page of an agent's models, sorted by id.
#[derive(Debug, Serialize, JsonSchema)]
pub struct Models {
    pub models: Vec<Model>,
    /// Cursor of the next page; absent on the last.
    pub next_cursor: Option<String>,
}

/// Result of `ls`: one page per agent asked; an unavailable agent does not hide
/// the others.
#[derive(Serialize, JsonSchema)]
pub struct Sessions {
    pub sessions: Vec<Session>,
    /// Per agent, the cursor of its next page; null when there is none.
    pub next_cursors: BTreeMap<&'static str, Option<String>>,
    /// Agents that could not be listed.
    pub errors: Vec<ListError>,
}

#[derive(Serialize, JsonSchema)]
pub struct ListError {
    pub agent: &'static str,
    pub error: Error,
}

/// Result of `read`: one page of messages, oldest first.
#[derive(Serialize, JsonSchema)]
pub struct Read {
    pub handle: String,
    /// Cursor of the page of older messages; absent at the start of history.
    pub next_cursor: Option<String>,
    /// Normalized messages (absent with `--raw`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages: Option<Vec<Message>>,
    /// The agent's raw records of the span (with `--raw`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw: Option<Vec<Value>>,
}

pub async fn status(store: &Store, sender: Caller) -> Status {
    let adapters = Adapter::all(store);
    let agents = join_all(adapters.iter().map(Agent::status)).await;
    Status { agents, sender }
}

pub async fn models(store: &Store, a: ModelsArgs) -> Result<Models> {
    let all = Adapter::named(store, &a.agent)?.models().await?;
    page_models(all, &a)
}

pub async fn ls(store: &Store, a: LsArgs) -> Result<Sessions> {
    let cwd = a.cwd.as_deref().map(absolute).transpose()?;
    let filter = ListFilter {
        cwd: cwd.as_deref(),
        all: a.all,
    };
    if let Some(name) = &a.agent {
        let agent = Adapter::named(store, name)?;
        let page = agent.list(&filter, a.limit, a.cursor.as_deref()).await?;
        return Ok(Sessions {
            sessions: page.items,
            next_cursors: BTreeMap::from([(agent.name(), page.next_cursor)]),
            errors: Vec::new(),
        });
    }
    if a.cursor.is_some() {
        return Err(Error::new(
            ErrorCode::Precondition,
            "a cursor belongs to one agent; pass that agent with it",
        ));
    }
    let adapters = Adapter::all(store);
    let pages = join_all(adapters.iter().map(|p| p.list(&filter, a.limit, None))).await;
    let mut sessions = Vec::new();
    let mut next_cursors = BTreeMap::new();
    let mut errors = Vec::new();
    for (p, res) in adapters.iter().zip(pages) {
        match res {
            Ok(page) => {
                sessions.extend(page.items);
                next_cursors.insert(p.name(), page.next_cursor);
            }
            Err(error) => errors.push(ListError {
                agent: p.name(),
                error,
            }),
        }
    }
    Ok(Sessions {
        sessions,
        next_cursors,
        errors,
    })
}

pub async fn new(store: &Store, a: NewArgs) -> Result<Outcome> {
    let agent = Adapter::named(store, &a.agent)?;
    let cwd = absolute(&a.cwd)?;
    start(store, &agent, Base::Dir(&cwd), a.first).await
}

/// Start a session of the same agent from a copy of a session's history
/// (docs/behaviour.md#forking).
pub async fn fork(store: &Store, a: ForkArgs) -> Result<Outcome> {
    let (name, id) = split_handle(&a.handle)?;
    let agent = Adapter::named(store, name)?;
    start(store, &agent, Base::Fork(id), a.first).await
}

async fn start(
    store: &Store,
    agent: &Adapter<'_>,
    base: Base<'_>,
    a: FirstArgs,
) -> Result<Outcome> {
    let delivered = delivered(&a.from, &a.prompt);
    let req = StartRequest {
        base,
        message: Outgoing {
            text: &a.prompt,
            delivered: &delivered,
            from: &a.from,
            depth: hop_depth(store, &a.from)?,
        },
        name: a.name.as_deref(),
        settings: &a.settings,
    };
    let mut o = agent.start(&req, a.wait).await?;
    o.from = Some(a.from);
    Ok(o)
}

pub async fn send(store: &Store, a: SendArgs) -> Result<Outcome> {
    let (name, id) = split_handle(&a.handle)?;
    let agent = Adapter::named(store, name)?;
    // Settings change only on sessions agent-talk started, and for a turn of their own. A
    // given value is applied even when it equals the stored one: the store holds what
    // agent-talk set, not what the user set in their own client since
    // (docs/behaviour.md#settings).
    let current = store.settings(&a.handle)?;
    let change = a.settings;
    if current.is_none() && !change.is_empty() {
        return Err(Error::new(
            ErrorCode::Precondition,
            "model, effort and full access can be changed only on sessions agent-talk started",
        ));
    }
    if a.steer && !change.is_empty() {
        return Err(Error::new(
            ErrorCode::Precondition,
            "a steered message may join a running turn, which a settings change cannot reach; send the change without steer",
        ));
    }
    let depth = hop_depth(store, &a.from)?;
    let settings = current.as_ref().map(|c| c.with(&change));
    let delivered = delivered(&a.from, &a.text);
    let req = SendRequest {
        message: Outgoing {
            text: &a.text,
            delivered: &delivered,
            from: &a.from,
            depth,
        },
        steer: a.steer,
        change: &change,
        settings: settings.as_ref(),
    };
    let res = agent.send(id, &req, a.wait).await.map_err(|mut e| {
        // A steer is refused like any send while another process holds the session
        // (docs/behaviour.md#sending).
        if a.steer && matches!(e.code, ErrorCode::Locked | ErrorCode::ForeignLive) {
            e.message
                .push_str("; a steered message cannot join a turn another process holds");
        }
        e
    });
    // A message the agent took, or may have taken, carried the change to the session. Where
    // a change is a request of its own (OpenCode, Grok, Devin, Vibe's full access), the adapter
    // has already stored each value the agent accepted, which stays when the message is
    // refused; that value, or one a later send stored while this one waited, is kept
    // (docs/behaviour.md#settings).
    let refused = matches!(&res, Err(e) if e.receipt.as_ref().is_none_or(|r| r.state == ReceiptState::Rejected));
    if !refused
        && let Some(read) = &current
        && !change.is_empty()
        && let Err(store_err) = store.update_settings(&a.handle, |s| s.apply_unmoved(read, &change))
    {
        // The send's own outcome is what the caller needs.
        tracing::warn!("settings of {}: {store_err}", a.handle);
    }
    let mut o = res?;
    o.from = Some(a.from);
    Ok(o)
}

pub async fn read(store: &Store, a: ReadArgs) -> Result<Read> {
    let (name, id) = split_handle(&a.handle)?;
    let page = Adapter::named(store, name)?.read(id, &a.query).await?;
    Ok(Read {
        handle: a.handle,
        next_cursor: page.messages.next_cursor,
        messages: (!a.raw).then_some(page.messages.items),
        raw: a.raw.then_some(page.raw),
    })
}

pub async fn wait(store: &Store, a: WaitArgs) -> Result<Outcome> {
    let (name, id) = split_handle(&a.handle)?;
    Adapter::named(store, name)?
        .wait(id, &a.target, deadline(a.timeout))
        .await
}

/// Interrupt the turn if it still runs, then report it as `wait` does
/// (docs/behaviour.md#stopping).
pub async fn stop(store: &Store, a: StopArgs) -> Result<Outcome> {
    let (name, id) = split_handle(&a.handle)?;
    let agent = Adapter::named(store, name)?;
    let deadline = deadline(STOP_TIMEOUT);
    bounded(Some(deadline), agent.stop(id, &a.target)).await?;
    agent.wait(id, &a.target, deadline).await
}

/// The page of `all` after the cursor, among the models matching the query, sorted by id.
fn page_models(mut all: Vec<Model>, a: &ModelsArgs) -> Result<Models> {
    all.sort_by(|x, y| x.id.cmp(&y.id));
    let query = a.query.as_deref().map(str::to_lowercase);
    let mut rest = all.into_iter().filter(|m| {
        query
            .as_ref()
            .is_none_or(|q| m.id.to_lowercase().contains(q))
    });
    if let Some(c) = &a.cursor
        && !rest.by_ref().any(|m| m.id == *c)
    {
        return Err(Error::new(
            ErrorCode::Precondition,
            format!("unknown cursor {c}"),
        ));
    }
    let models: Vec<Model> = rest.by_ref().take(a.limit).collect();
    let next_cursor = rest.next().and(models.last()).map(|m| m.id.clone());
    Ok(Models {
        models,
        next_cursor,
    })
}

/// Split `<agent>:<id>`.
fn split_handle(handle: &str) -> Result<(&str, &str)> {
    match handle.split_once(':') {
        Some((p, id)) if !id.is_empty() => Ok((p, id)),
        _ => Err(Error::new(
            ErrorCode::Precondition,
            format!("invalid handle {handle}; expected <agent>:<id>"),
        )),
    }
}

/// The sender pinned by `explicit` (`--from`, `--caller`), else by AGENT_TALK_CALLER
/// (docs/behaviour.md#provenance-and-hops).
pub fn pinned_caller(explicit: Option<String>) -> Result<Option<Caller>> {
    let Some(h) = explicit.or_else(|| env_var("AGENT_TALK_CALLER")) else {
        return Ok(None);
    };
    split_handle(&h)?;
    Ok(Some(Caller::agent(&h)))
}

/// A non-empty environment variable.
pub fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn absolute(p: &Path) -> Result<String> {
    std::fs::canonicalize(p)
        .map(|p| p.to_string_lossy().into_owned())
        .map_err(|e| Error::new(ErrorCode::Precondition, format!("{}: {e}", p.display())))
}

/// The instant `after` from now. A deadline too far ahead to represent is one no turn
/// reaches, so it becomes `UNREACHED` from now.
pub fn deadline(after: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(after).unwrap_or(now + UNREACHED)
}

/// Hop depth of a new intent, refused above `MAX_HOPS`.
fn hop_depth(store: &Store, from: &Caller) -> Result<u32> {
    let (depth, basis) = store.hop_depth(from)?;
    if depth > MAX_HOPS {
        return Err(Error::new(
            ErrorCode::MaxHops,
            format!(
                "refused: this message would be hop {depth} of an agent-to-agent chain and the limit is {MAX_HOPS} ({basis}). \
                 Do not forward again; answer whoever asked you in your final response."
            ),
        ));
    }
    Ok(depth)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::NewIntent;

    #[test]
    fn models_page_by_id_after_the_cursor_within_the_query() {
        fn ids(p: &Models) -> Vec<&str> {
            p.models.iter().map(|m| m.id.as_str()).collect()
        }
        let all: Vec<Model> = ["b/m2", "a/m1", "b/M1", "c/x"]
            .map(|id| Model {
                id: id.into(),
                efforts: Vec::new(),
            })
            .into();
        let page = |query: Option<&str>, limit, cursor: Option<&str>| {
            page_models(
                all.clone(),
                &ModelsArgs {
                    agent: "codex".into(),
                    query: query.map(String::from),
                    limit,
                    cursor: cursor.map(String::from),
                },
            )
        };
        let p = page(None, 3, None).unwrap();
        assert_eq!(ids(&p), ["a/m1", "b/M1", "b/m2"]);
        assert_eq!(p.next_cursor.as_deref(), Some("b/m2"));
        let p = page(None, 3, Some("b/m2")).unwrap();
        assert_eq!(ids(&p), ["c/x"]);
        assert_eq!(p.next_cursor, None);

        let p = page(Some("M1"), 1, None).unwrap();
        assert_eq!(ids(&p), ["a/m1"]);
        let p = page(Some("M1"), 1, Some("a/m1")).unwrap();
        assert_eq!((ids(&p), p.next_cursor.is_none()), (vec!["b/M1"], true));

        assert_eq!(
            page(Some("M1"), 1, Some("c/x")).unwrap_err().code,
            ErrorCode::Precondition
        );
    }

    #[test]
    fn hop_limit_is_inclusive() {
        let store = Store::memory();
        let agent = Caller::agent("codex:t1");
        let deliver = |id: &str, depth| {
            store
                .insert_intent(&NewIntent {
                    receipt_id: id,
                    handle: "codex:t1",
                    client_msg_id: id,
                    message: &Outgoing {
                        text: "x",
                        delivered: "x",
                        from: &Caller::UNKNOWN,
                        depth,
                    },
                })
                .unwrap();
        };
        // A person's message is not a hop.
        assert_eq!(hop_depth(&store, &Caller::UNKNOWN).unwrap(), 0);
        // An agent acting on a message one hop below the limit may still send.
        deliver("r1", MAX_HOPS - 1);
        assert_eq!(hop_depth(&store, &agent).unwrap(), MAX_HOPS);
        deliver("r2", MAX_HOPS);
        let e = hop_depth(&store, &agent).unwrap_err();
        assert_eq!(e.code, ErrorCode::MaxHops);
    }
}
