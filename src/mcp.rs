//! `agent-talk mcp`: the CLI's models, ls, new, fork, send, read, wait and stop as MCP tools on
//! stdio.
//!
//! Each tool builds the same arguments the CLI builds and calls the same operation in
//! `ops`, so results are exactly what `--json` prints, and refusals are the CLI's error
//! object returned as a tool error (`isError: true`), not a protocol error.

use crate::agents::history::ReadQuery;
use crate::agents::{Settings, TurnRef, Wait};
use crate::model::{self, Caller, Error, ErrorCode, Outcome};
use crate::ops::{
    self, DEFAULT_TIMEOUT, FirstArgs, ForkArgs, LS_LIMIT, LsArgs, MODELS_LIMIT, Models, ModelsArgs,
    NewArgs, READ_LIMIT, Read, ReadArgs, SendArgs, Sessions, StopArgs, WaitArgs, env_var,
    pinned_caller,
};
use crate::store::Store;
use rmcp::handler::server::tool::schema_for_type;
use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
use rmcp::model::{
    CallToolResult, ContentBlock, Implementation, RequestMetaObject, ServerCapabilities,
    ServerConfig,
};
use rmcp::{ServerHandler, ServiceExt, tool, tool_handler, tool_router};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_util::task::TaskTracker;

const INSTRUCTIONS: &str = "\
Tools for sending messages to local agent sessions and reading their replies. The agents are \
codex (Codex), claude (Claude Code), opencode (OpenCode), grok (Grok CLI), antigravity \
(Antigravity CLI) and pi. A session is identified by a handle, <agent>:<id>, which new, fork and \
ls return. agent-talk connects to running shared services (Codex daemon, OpenCode service, Grok \
leader) without starting them.

A turn can take minutes, and new, fork or send with wait=true holds the call until it ends. For \
parallel work across sessions, or when a turn may outlast the client's tool-call time limit, \
call new, fork or send with wait=false to get the handle and receipt once accepted, then call \
wait with receipt. Where the client moves a long call to the background, set timeout_s to cover \
the whole turn and let the call return rather than starting a second wait for the same receipt; \
where the client cancels long calls, keep timeout_s under its limit. Retry wait with the same \
receipt after E_TIMEOUT, E_TRANSPORT or a client timeout. If an antigravity timeout reports \
a reply in the transcript, read it before waiting again. Background work can change it.

Nothing notifies you when a turn ends: before ending your own turn, have a wait running or \
returned for every receipt whose result you still need. A turn that leaves background work \
running (opencode background subagents or shells, claude background commands) ends at its own \
reply without waiting for that work. Once the background work finishes, its result joins the \
turn running at that moment (opencode) or starts a separate turn shown by read (while that reply \
is still running, read with all=true shows the runtime entry's turn_id for wait); on claude, the \
session stays E_LOCKED for send until the background work exits.

While a turn is running, plain send queues after the current reply on codex, opencode and grok \
(when held by a live leader), and steer=true delivers into the running turn at its next step; \
other agents refuse send while a turn runs. Use steer=true for progress, a blocker or an answer \
the running work needs, since a queued message is not read until the current reply ends, which \
can be the end of a long task. When the session is idle, or the running turn or opencode reply \
finishes before delivery, steer=true starts a new turn instead; if sent with wait=false, wait on \
the steer's receipt too when you need its result. To end work that should not continue, call \
stop, then send the corrected request to the same session, which keeps its history and file \
edits. Cancelling a new, fork or send call on the client side does not stop its turn, and a \
pending wait=true call has not returned a receipt yet: locate the session with ls if needed, \
call read for your prompt's turn_id once its turn has started (queued messages are not listed \
yet), and pass turn to stop.

send also continues sessions created outside agent-talk. A session open in another client accepts \
messages when shared (a Codex TUI on the daemon, any OpenCode client, or a Grok TUI on the \
leader); other detectable live clients cause E_FOREIGN_LIVE. In user-started sessions, settings \
cannot be changed and agent-talk never approves requests; on a user-started Grok session outside \
a leader, pass wait=true so an unanswered prompt times out instead of holding the session lock. \
Clients that hold no lock cannot be detected, so send is not refused: an open pi TUI branches \
on its next message, an Antigravity TUI that switched away with /new overwrites added messages \
on /resume, and agy acp, grok -p and direct grok agent also hold no lock.

If new, fork or send times out or loses its connection, the message may already have been \
delivered, and resending can duplicate it: check with wait (using the error's receipt_id when \
present) or ls and read first. A non-error call can still return a failed or interrupted turn in \
turn.status (see turn.error), or a completed turn with final_text null when a denied or \
declined action in approvals stopped the agent.";

#[derive(Clone)]
pub struct Server {
    /// `--caller`, else AGENT_TALK_CALLER: an explicit pin, wins over everything.
    pinned: Option<Caller>,
    /// The session named by this server's environment at startup: `grok:<GROK_SESSION_ID>`,
    /// else `claude:<CLAUDE_CODE_SESSION_ID>`. Grok and Claude Code set their variable for
    /// each MCP server they spawn (one server per session) and send no session id in
    /// `_meta` (docs/behaviour.md#provenance-and-hops). Grok's goes first because Claude's
    /// is also inherited by every shell command.
    env: Option<Caller>,
    /// Shared SQLite store opened once when the server starts.
    store: Arc<Store>,
    /// The operations running, including the Grok turns kept after their call
    /// returned; the server exits once they have ended (docs/behaviour.md#mcp-server).
    tasks: TaskTracker,
    tool_router: ToolRouter<Self>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ModelsParams {
    /// `codex`, `claude`, `opencode`, `grok`, `antigravity` or `pi`.
    agent: String,
    /// Filter model IDs by a case-insensitive substring.
    query: Option<String>,
    /// Models per page (default 50).
    limit: Option<usize>,
    /// `next_cursor` of a previous page.
    cursor: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct LsParams {
    /// Filter by agent: `codex`, `claude`, `opencode`, `grok`, `antigravity` or `pi`. Lists all agents when omitted.
    agent: Option<String>,
    /// Only sessions in this directory, given as an absolute path.
    cwd: Option<String>,
    /// Sessions per agent per page (default 25).
    limit: Option<u32>,
    /// `next_cursors[agent]` from the previous response; requires the same `agent`.
    cursor: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct NewParams {
    /// `codex`, `claude`, `opencode`, `grok`, `antigravity` or `pi`.
    agent: String,
    /// Working directory of the session, given as an absolute path.
    cwd: String,
    /// The first message, including any context needed from the caller's conversation.
    prompt: String,
    /// Model ID from `models` (`pi` can run another model for an unknown ID; defaults to the agent's setting).
    model: Option<String>,
    /// Session title shown by `ls` (unsupported on `antigravity`).
    name: Option<String>,
    /// Effort value for the model, from `models` where listed (`claude` and `pi` silently ignore an invalid one; defaults to the agent's setting).
    effort: Option<String>,
    /// Allow file edits, commands and network access without approval prompts (user deny rules on OpenCode and Antigravity and ask rules on Grok still apply; pi's tools always run unrestricted). Defaults to false, which uses the agent's non-interactive permissions; unattended approval requests are denied or declined.
    full_access: Option<bool>,
    /// Wait for the first turn to end and include `turn` in the result (default false; otherwise pass `receipt.receipt_id` to `wait`).
    wait: Option<bool>,
    /// Seconds to wait when `wait=true` (default 600). On Grok outside a leader, this timeout cancels the turn; use `wait=false` plus `wait` for long turns.
    timeout_s: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ForkParams {
    /// Handle (`<agent>:<id>`) of the session to copy. Only read, so it may belong to the user, be open or have a turn running. An unfinished turn is copied up to what was already saved and does not continue in the fork.
    handle: String,
    /// The first message. The fork knows only the source session's copied history, so include whatever else the task needs.
    prompt: String,
    /// Model ID from `models` (`pi` can run another model for an unknown ID; defaults to the source's model, or the agent's setting on `codex`).
    model: Option<String>,
    /// Session title shown by `ls` (defaults to the agent's title for a fork).
    name: Option<String>,
    /// Effort value for the model, from `models` where listed (`claude` and `pi` silently ignore an invalid one; defaults to the source's effort on `grok` and `pi`, and on `opencode` without `model`; otherwise the agent's setting).
    effort: Option<String>,
    /// Allow file edits, commands and network access without approval prompts (user deny rules on OpenCode and Antigravity and ask rules on Grok still apply; pi's tools always run unrestricted). Defaults to false (not inherited from the source); unattended approval requests are denied or declined.
    full_access: Option<bool>,
    /// Wait for the first turn to end and include `turn` in the result (default false; otherwise pass `receipt.receipt_id` to `wait`).
    wait: Option<bool>,
    /// Seconds to wait when `wait=true` (default 600). On Grok outside a leader, this timeout cancels the turn; use `wait=false` plus `wait` for long turns.
    timeout_s: Option<u64>,
}

/// What `new` and `send` wait for: with wait=true the end of the turn, until the timeout;
/// otherwise the acceptance of the message, with a keeper for a turn that needs agent-talk
/// until it ends (Grok): its outcome arrives on the receiver at acceptance,
/// and the turn goes on in the server (docs/behaviour.md#mcp-server).
fn wait_for(wait: Option<bool>, timeout_s: Option<u64>) -> (Wait, oneshot::Receiver<Outcome>) {
    let (keeper, kept) = oneshot::channel();
    let wait = if wait.unwrap_or(false) {
        let timeout = timeout_s.map_or(DEFAULT_TIMEOUT, Duration::from_secs);
        Wait::Turn(ops::deadline(timeout))
    } else {
        Wait::Accepted(Some(keeper))
    };
    (wait, kept)
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct SendParams {
    /// Session handle (`<agent>:<id>`) from `ls`, `new` or `fork`.
    handle: String,
    /// The message.
    text: String,
    /// Deliver into the running turn at its next step instead of queuing after the current reply (`codex`, `opencode`, and `grok` in a live leader). Starts a new turn when idle, or on `opencode` when the current reply has already finished. Defaults to false.
    steer: Option<bool>,
    /// Switch the session to this model ID (from `models`). Sessions started by `agent-talk` only. `codex` refuses a change of model, effort or full access while a turn runs; on `opencode` it also applies to the running turn.
    model: Option<String>,
    /// Switch the session to this effort value. Sessions started by `agent-talk` only.
    effort: Option<String>,
    /// Set true to enable full access on a session started without it. Sessions started by `agent-talk` only; cannot be turned off (`false` leaves it unchanged). Refused on a session a Grok leader holds.
    full_access: Option<bool>,
    /// Wait for the turn to end and include `turn` in the result (default false; otherwise pass `receipt.receipt_id` to `wait`).
    wait: Option<bool>,
    /// Seconds to wait when `wait=true` (default 600). On Grok outside a leader, this timeout cancels the turn; use `wait=false` plus `wait` for long turns on sessions `agent-talk` started.
    timeout_s: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct ReadParams {
    /// Session handle (`<agent>:<id>`).
    handle: String,
    /// Messages per page (default 20). Use small pages for `all=true`, long replies or parallel reads that share a result limit.
    limit: Option<usize>,
    /// `next_cursor` of a previous page, for older messages.
    cursor: Option<String>,
    /// Include intermediate commentary, tool calls and runtime messages (default false: prompts and final replies only). On `opencode`, long background shell and Code Mode outputs are shortened to their start and end.
    all: Option<bool>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct WaitParams {
    /// Session handle (`<agent>:<id>`).
    handle: String,
    /// Turn ID from a returned turn or `read`. Mutually exclusive with `receipt`.
    turn: Option<String>,
    /// `receipt_id` from `new`, `fork`, `send`, or a timeout/transport error. Mutually exclusive with `turn`.
    receipt: Option<String>,
    /// Seconds to wait (default 600).
    timeout_s: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StopParams {
    /// Session handle (`<agent>:<id>`).
    handle: String,
    /// Turn ID from a returned turn or `read` (on Grok, wait until `turn_id` is no longer `line-<n>`). Mutually exclusive with `receipt`.
    turn: Option<String>,
    /// `receipt_id` from `new`, `fork` or `send`. Mutually exclusive with `turn`.
    receipt: Option<String>,
}

/// The turn `wait` or `stop` names: exactly one of its id and a receipt.
fn turn_ref(turn: Option<String>, receipt: Option<String>) -> Result<TurnRef, CallToolResult> {
    match (turn, receipt) {
        (Some(t), None) => Ok(TurnRef::Turn(t)),
        (None, Some(r)) => Ok(TurnRef::Receipt(r)),
        _ => Err(tool_error(&Error::new(
            ErrorCode::Precondition,
            "pass exactly one of receipt (the receipt_id from new, fork or send) or turn (a turn_id from a returned turn or read)",
        ))),
    }
}

/// A `cwd` argument, which must be absolute: the server's working directory is not the
/// caller's (docs/behaviour.md#mcp-server).
fn absolute(cwd: String) -> Result<PathBuf, CallToolResult> {
    let path = PathBuf::from(cwd);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(tool_error(&Error::new(
            ErrorCode::Precondition,
            format!("cwd {} is not an absolute path", path.display()),
        )))
    }
}

fn tool_error(e: &Error) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(json!({ "error": e }).to_string())])
}

fn tool_result<T: Serialize>(
    res: Result<model::Result<T>, tokio::task::JoinError>,
) -> CallToolResult {
    match res {
        Ok(Ok(out)) => {
            CallToolResult::structured(serde_json::to_value(&out).expect("serializable"))
        }
        Ok(Err(e)) => tool_error(&e),
        Err(e) => tool_error(&Error::transport("command failed", e)),
    }
}

impl Server {
    fn new(pinned: Option<Caller>, env: Option<Caller>, store: Arc<Store>) -> Self {
        Server {
            pinned,
            env,
            store,
            tasks: TaskTracker::new(),
            tool_router: Self::tool_router(),
        }
    }

    /// Sender of one call, explicit pins first, then what the agent says
    /// (docs/behaviour.md#provenance-and-hops):
    /// 1. `--caller`, else AGENT_TALK_CALLER;
    /// 2. the calling Codex thread from the request's `_meta` (`threadId`, else
    ///    `x-codex-turn-metadata.thread_id`), with its turn id. Checked before the
    ///    environment: a Codex daemon started from a Claude shell carries an unrelated
    ///    CLAUDE_CODE_SESSION_ID;
    /// 3. the calling OpenCode session from `_meta["ai.opencode/sessionID"]` (read in
    ///    OpenCode's source, may be absent). One stdio server serves every session of a
    ///    directory, so the environment says nothing about the caller;
    /// 4. the calling Antigravity conversation from `_meta["antigravity.google/conversation_id"]`
    ///    (sent on every tools/call);
    /// 5. the Grok or Claude session from this server's environment (`env`), with
    ///    `claudecode/toolUseId` from `_meta` as a correlation hint when present (only
    ///    Claude sends it);
    /// 6. unknown.
    fn sender(&self, meta: &RequestMetaObject) -> Caller {
        if let Some(c) = &self.pinned {
            return c.clone();
        }
        let meta = &meta.0.0;
        let text = |v: Option<&serde_json::Value>| {
            v.and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(String::from)
        };
        let turn_meta = meta.get("x-codex-turn-metadata");
        let thread =
            text(meta.get("threadId")).or_else(|| text(turn_meta.and_then(|t| t.get("thread_id"))));
        if let Some(t) = thread {
            return Caller {
                turn: text(turn_meta.and_then(|t| t.get("turn_id"))),
                ..Caller::agent(&format!("codex:{t}"))
            };
        }
        if let Some(s) = text(meta.get("ai.opencode/sessionID")) {
            return Caller::agent(&format!("opencode:{s}"));
        }
        if let Some(c) = text(meta.get("antigravity.google/conversation_id")) {
            return Caller::agent(&format!("antigravity:{c}"));
        }
        match &self.env {
            Some(c) => Caller {
                turn: text(meta.get("claudecode/toolUseId")),
                ..c.clone()
            },
            None => Caller::UNKNOWN,
        }
    }

    /// Start one operation.
    fn spawn<T, F>(&self, op: impl FnOnce(Arc<Store>) -> F) -> JoinHandle<model::Result<T>>
    where
        T: Send + 'static,
        F: Future<Output = model::Result<T>> + Send + 'static,
    {
        let store = Arc::clone(&self.store);
        self.tasks.spawn(op(store))
    }

    /// Run one operation and return what `--json` would print.
    async fn exec<T, F>(&self, op: impl FnOnce(Arc<Store>) -> F) -> CallToolResult
    where
        T: Serialize + Send + 'static,
        F: Future<Output = model::Result<T>> + Send + 'static,
    {
        tool_result(self.spawn(op).await)
    }

    /// Run `new` or `send`: the outcome a kept turn hands over at acceptance, while the
    /// operation goes on, else the operation's own (`from` is what `ops` would set).
    async fn mutate<F>(
        &self,
        kept: oneshot::Receiver<Outcome>,
        from: Caller,
        op: impl FnOnce(Arc<Store>) -> F,
    ) -> CallToolResult
    where
        F: Future<Output = model::Result<Outcome>> + Send + 'static,
    {
        let task = self.spawn(op);
        match kept.await {
            Ok(o) => {
                // The result is answered; what goes wrong later is only logged.
                self.tasks.spawn(async move {
                    if let Ok(Err(e)) = task.await {
                        tracing::warn!("kept turn: {e}");
                    }
                });
                tool_result(Ok(Ok(Outcome {
                    from: Some(from),
                    ..o
                })))
            }
            Err(_) => tool_result(task.await),
        }
    }
}

#[tool_router]
impl Server {
    #[tool(
        title = "List models",
        output_schema = schema_for_type::<Models>(),
        annotations(read_only_hint = true, open_world_hint = false),
        description = "List model IDs and supported effort values for new, fork and send, sorted by model ID. OpenCode and pi use provider/model IDs (use query to narrow large provider lists). Pass next_cursor as cursor with the same query for the next page."
    )]
    async fn models(&self, Parameters(p): Parameters<ModelsParams>) -> CallToolResult {
        let args = ModelsArgs {
            agent: p.agent,
            query: p.query,
            limit: p.limit.unwrap_or(MODELS_LIMIT),
            cursor: p.cursor,
        };
        self.exec(|store| async move { ops::models(&store, args).await })
            .await
    }

    #[tool(
        title = "List sessions",
        output_schema = schema_for_type::<Sessions>(),
        annotations(read_only_hint = true, open_world_hint = false),
        description = "List sessions on this machine, newest first per agent, with handle, cwd, state, owned (true when agent-talk started it), and title or first-prompt preview. Pass next_cursors[agent] as cursor with that agent selected for its next page."
    )]
    async fn ls(&self, Parameters(p): Parameters<LsParams>) -> CallToolResult {
        let cwd = match p.cwd.map(absolute).transpose() {
            Ok(c) => c,
            Err(e) => return e,
        };
        let args = LsArgs {
            agent: p.agent,
            cwd,
            all: false,
            limit: p.limit.unwrap_or(LS_LIMIT),
            cursor: p.cursor,
        };
        self.exec(|store| async move { ops::ls(&store, args).await })
            .await
    }

    #[tool(
        name = "new",
        title = "New session",
        output_schema = schema_for_type::<Outcome>(),
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false),
        description = "Start a new agent session in cwd and send its first message. The session does not inherit the caller's conversation history. Returns handle and receipt, plus turn (with the reply in turn.final_text) and approvals when wait=true."
    )]
    async fn new_session(
        &self,
        meta: RequestMetaObject,
        Parameters(p): Parameters<NewParams>,
    ) -> CallToolResult {
        let cwd = match absolute(p.cwd) {
            Ok(c) => c,
            Err(e) => return e,
        };
        let (wait, kept) = wait_for(p.wait, p.timeout_s);
        let from = self.sender(&meta);
        let first = FirstArgs {
            prompt: p.prompt,
            name: p.name,
            settings: Settings {
                model: p.model,
                effort: p.effort,
                full_access: p.full_access.unwrap_or(false),
            },
            wait,
            from: from.clone(),
        };
        let args = NewArgs {
            agent: p.agent,
            cwd,
            first,
        };
        self.mutate(
            kept,
            from,
            |store| async move { ops::new(&store, args).await },
        )
        .await
    }

    #[tool(
        title = "Fork session",
        output_schema = schema_for_type::<Outcome>(),
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false),
        description = "Start a new session from a copy of another session's history and send its first message, leaving the source session unchanged (supported on codex, claude, opencode, grok and pi; E_UNSUPPORTED on antigravity). Use it for a side question, an alternative approach or parallel follow-ups that need the source session's context. The fork runs unattended in the source's working directory, on the same files (only the history is copied). Returns the new session's handle and receipt, plus turn (with the reply in turn.final_text) and approvals when wait=true."
    )]
    async fn fork(
        &self,
        meta: RequestMetaObject,
        Parameters(p): Parameters<ForkParams>,
    ) -> CallToolResult {
        let (wait, kept) = wait_for(p.wait, p.timeout_s);
        let from = self.sender(&meta);
        let first = FirstArgs {
            prompt: p.prompt,
            name: p.name,
            settings: Settings {
                model: p.model,
                effort: p.effort,
                full_access: p.full_access.unwrap_or(false),
            },
            wait,
            from: from.clone(),
        };
        let args = ForkArgs {
            handle: p.handle,
            first,
        };
        self.mutate(
            kept,
            from,
            |store| async move { ops::fork(&store, args).await },
        )
        .await
    }

    #[tool(
        title = "Send message",
        output_schema = schema_for_type::<Outcome>(),
        annotations(read_only_hint = false, destructive_hint = false, idempotent_hint = false),
        description = "Continue an existing session by sending a message. Sessions started by agent-talk keep their prior settings unless model, effort or full_access=true is set (settings changes are refused on user-started sessions and with steer=true). Returns receipt, plus turn (reply in turn.final_text) and approvals when wait=true."
    )]
    async fn send(
        &self,
        meta: RequestMetaObject,
        Parameters(p): Parameters<SendParams>,
    ) -> CallToolResult {
        let (wait, kept) = wait_for(p.wait, p.timeout_s);
        let from = self.sender(&meta);
        let args = SendArgs {
            handle: p.handle,
            text: p.text,
            steer: p.steer.unwrap_or(false),
            settings: Settings {
                model: p.model,
                effort: p.effort,
                full_access: p.full_access.unwrap_or(false),
            },
            wait,
            from: from.clone(),
        };
        self.mutate(
            kept,
            from,
            |store| async move { ops::send(&store, args).await },
        )
        .await
    }

    #[tool(
        title = "Read history",
        output_schema = schema_for_type::<Read>(),
        annotations(read_only_hint = true, open_world_hint = false),
        description = "Read a session's newest messages, oldest first (prompts and final replies by default). Pass next_cursor as cursor for older messages."
    )]
    async fn read(&self, Parameters(p): Parameters<ReadParams>) -> CallToolResult {
        let args = ReadArgs {
            handle: p.handle,
            query: ReadQuery {
                limit: p.limit.unwrap_or(READ_LIMIT),
                cursor: p.cursor,
                all: p.all.unwrap_or(false),
            },
            raw: false,
        };
        self.exec(|store| async move { ops::read(&store, args).await })
            .await
    }

    #[tool(
        title = "Wait for turn",
        output_schema = schema_for_type::<Outcome>(),
        annotations(read_only_hint = true, open_world_hint = false),
        description = "Retrieve the result of a turn, waiting if it is still queued or running, or returning immediately if it has ended. Pass handle and exactly one of receipt or turn. Returns turn (reply in turn.final_text) and approvals. Unlike timeout_s on new, fork or send, E_TIMEOUT here never cancels a turn; call wait again with the same arguments after E_TIMEOUT or E_TRANSPORT."
    )]
    async fn wait(&self, Parameters(p): Parameters<WaitParams>) -> CallToolResult {
        let target = match turn_ref(p.turn, p.receipt) {
            Ok(t) => t,
            Err(e) => return e,
        };
        let args = WaitArgs {
            handle: p.handle,
            target,
            timeout: p.timeout_s.map_or(DEFAULT_TIMEOUT, Duration::from_secs),
        };
        self.exec(|store| async move { ops::wait(&store, args).await })
            .await
    }

    #[tool(
        title = "Stop turn",
        output_schema = schema_for_type::<Outcome>(),
        annotations(read_only_hint = false, destructive_hint = true, idempotent_hint = true, open_world_hint = false),
        description = "Interrupt a running turn that a message from new, fork or send started. Once stop succeeds, the session keeps its history and file edits and accepts a follow-up send at once (unless an already-ended Claude turn still has background work holding E_LOCKED). Pass handle and exactly one of receipt or turn. Returns the ended turn like wait (interrupted, or its earlier outcome if already finished). Refused with E_PRECONDITION for active turns started in the user's client (even if steered into) and for messages still queued. On Codex, stop can wait a few seconds for a new turn's prompt to appear in history and leaves background terminals running; on OpenCode, the interrupt targets the session, so a turn starting right as the named turn finishes can be interrupted instead. After E_TIMEOUT (30s), call wait with the same selector."
    )]
    async fn stop(&self, Parameters(p): Parameters<StopParams>) -> CallToolResult {
        let target = match turn_ref(p.turn, p.receipt) {
            Ok(t) => t,
            Err(e) => return e,
        };
        let args = StopArgs {
            handle: p.handle,
            target,
        };
        self.exec(|store| async move { ops::stop(&store, args).await })
            .await
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for Server {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("agent-talk", env!("CARGO_PKG_VERSION")))
            .with_instructions(INSTRUCTIONS.to_string())
    }
}

/// Serve until the client closes stdin, then exit once the operations still running,
/// kept turns included, have ended (docs/behaviour.md#mcp-server).
pub async fn serve(caller_arg: Option<String>) -> model::Result<()> {
    // Reject a malformed handle or relative AGENT_TALK_HOME before accepting requests.
    let pinned = pinned_caller(caller_arg)?;
    let store = Arc::new(Store::open()?);
    let env = [
        ("GROK_SESSION_ID", "grok"),
        ("CLAUDE_CODE_SESSION_ID", "claude"),
    ]
    .into_iter()
    .find_map(|(var, agent)| env_var(var).map(|s| Caller::agent(&format!("{agent}:{s}"))));
    tracing::info!("agent-talk mcp: pinned {pinned:?}, env {env:?}");
    let server = Server::new(pinned, env, store);
    let tasks = server.tasks.clone();
    let running = server
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| Error::transport("mcp", e))?;
    running
        .waiting()
        .await
        .map_err(|e| Error::transport("mcp", e))?;
    tasks.close();
    tasks.wait().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(v: serde_json::Value) -> RequestMetaObject {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn sender_resolution_order() {
        // `_meta` shapes captured from codex-cli 0.160.0 and claude 2.1.288, trimmed.
        let codex = meta(serde_json::json!({
            "progressToken": 1,
            "threadId": "01a10287-b62c",
            "x-codex-turn-metadata": {"thread_id": "01a10287-b62c", "turn_id": "01a10287-f47a"},
        }));
        let nested_only = meta(serde_json::json!({
            "x-codex-turn-metadata": {"thread_id": "t2", "turn_id": "u2"},
        }));
        let claude = meta(serde_json::json!({
            "claudecode/toolUseId": "toolu_01GLvvh7",
            "progressToken": 4,
        }));
        let pin = Caller::agent("claude:pinned");
        let env = Caller::agent("claude:env");

        let store = Arc::new(Store::memory());

        // 1. A pin wins over _meta and the environment, and carries no turn hint.
        let pinned = Server::new(Some(pin.clone()), Some(env.clone()), Arc::clone(&store));
        assert_eq!(pinned.sender(&codex), pin);
        assert_eq!(pinned.sender(&claude), pin);

        // 2. Codex _meta wins over CLAUDE_CODE_SESSION_ID (a daemon may inherit an unrelated one).
        let b = Server::new(None, Some(env.clone()), Arc::clone(&store));
        let c = b.sender(&codex);
        assert_eq!(c.session.as_deref(), Some("codex:01a10287-b62c"));
        assert_eq!(c.turn.as_deref(), Some("01a10287-f47a"));
        assert_eq!(b.sender(&nested_only).session.as_deref(), Some("codex:t2"));

        // 3. OpenCode: `_meta["ai.opencode/sessionID"]` (source-derived key),
        //    before the Claude environment the shared server may have inherited.
        let opencode = meta(serde_json::json!({"ai.opencode/sessionID": "ses_abc"}));
        assert_eq!(
            b.sender(&opencode).session.as_deref(),
            Some("opencode:ses_abc")
        );

        // 4. Antigravity: `_meta["antigravity.google/conversation_id"]`.
        let agy = meta(serde_json::json!({"antigravity.google/conversation_id": "a1b2"}));
        assert_eq!(b.sender(&agy).session.as_deref(), Some("antigravity:a1b2"));

        // 5. The environment (Grok or Claude), with the tool-use id as hint.
        let c = b.sender(&claude);
        assert_eq!(c.session.as_deref(), Some("claude:env"));
        assert_eq!(c.turn.as_deref(), Some("toolu_01GLvvh7"));
        assert_eq!(b.sender(&meta(serde_json::json!({}))), env);

        // 6. Nothing: unknown.
        let bare = Server::new(None, None, store);
        assert_eq!(bare.sender(&claude), Caller::UNKNOWN);
    }

    #[tokio::test]
    async fn mutate_tracks_kept_turn_until_shutdown_drains() {
        let store = Arc::new(Store::memory());
        let server = Server::new(None, None, store);
        let (keeper, kept) = oneshot::channel();
        let (release, released) = oneshot::channel::<()>();
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished_flag = Arc::clone(&finished);

        let result = server
            .mutate(
                kept,
                Caller::agent("claude:caller"),
                move |_store| async move {
                    let outcome = Outcome {
                        handle: "grok:s1".into(),
                        from: None,
                        receipt: None,
                        turn: None,
                        approvals: vec![],
                    };
                    let _ = keeper.send(outcome.clone());
                    let _ = released.await;
                    finished_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(outcome)
                },
            )
            .await;

        assert_ne!(result.is_error, Some(true));
        assert!(!finished.load(std::sync::atomic::Ordering::SeqCst));

        // Closing the TaskTracker waits for the kept turn to complete.
        server.tasks.close();
        let wait = tokio::spawn({
            let tasks = server.tasks.clone();
            async move { tasks.wait().await }
        });
        let _ = release.send(());
        wait.await.unwrap();
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
    }
}
