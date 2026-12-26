# Codex

Each command connects to the shared app-server daemon's control socket, subscribes to a
thread, submits, observes and disconnects; the turn goes on in the daemon. Verified on codex-cli
0.180.0 with the daemon on 0.180.0. The daemon updates itself and can run another version than
the CLI; `status` reports both.

## Interface

The socket `~/.codex/app-server-control/app-server-control.sock` speaks JSON-RPC over WebSocket
over AF_UNIX, with no local auth. An absent or refusing socket is `E_NO_DAEMON`; agent-talk never
starts the daemon ([architecture.md](../architecture.md#processes-and-connections)). In a sandbox
without local network access the socket fails with EPERM while the daemon is fine: `E_TRANSPORT`.
The queue methods need `experimentalApi` at `initialize` (`E_CAP_MISSING` otherwise). `-32600`
covers many unrelated refusals, so errors are told apart by method and message. The connection,
the WebSocket upgrade and `initialize` must finish by the command's deadline and within 10
seconds; a daemon that accepts the socket and then stalls is `E_TRANSPORT`, since nothing has
been sent yet.

## Sessions and history

- `new` is `thread/start` with `approvalPolicy: never`, which inherits the daemon's sandbox, MCP
  servers and hooks, then `turn/start`. `--name` is set between the two, so a failed naming sends
  nothing, and the thread is recorded as owned only once naming succeeded: a thread with no turn
  is listed nowhere. Naming also writes the thread's rollout, so a named thread has no window of
  unreadable history (below).
- `fork` is `thread/fork {threadId, excludeTurns: true}` in place of `thread/start`, and `new`'s
  path from there: the response has the same shape and leaves the connection subscribed to the
  new thread. The fork's rollout refers to the source's instead of copying it, so the turns keep
  their turn ids, item ids and `clientId`s, and the fork stays readable when the source is
  archived. Codex hands a fork the source's name, cwd and approval policy, so `approvalPolicy:
  never` is passed as on `new`. It does not hand on the model or the effort, which are the
  configuration's defaults unless given, and of the sandbox only `read-only`, which
  `--full-access` replaces. The source is not written to and may be unloaded or held by a TUI. A
  turn in progress in it is copied as `interrupted`, with the items saved so far. A thread
  without a rollout (neither named nor run) and an archived one are refused (`E_PRECONDITION`).
- History (`thread/turns/list`) needs no resume. For some tens of milliseconds after the first
  `turn/start` of a thread without a name it can be unreadable: `thread/turns/list` fails with
  `-32601 "list_turns is not supported yet"` while the thread has no state-DB row, and the
  daemon fails with `-32603 "... rollout at <path> is empty"` on a rollout without its first
  record. agent-talk retries `thread/resume` up to 20 times, 100 ms apart, within the caller's
  deadline. `read` and turn lookup treat the window as an empty history.
- `read` maps `agentMessage` phases: `final_answer` is `final`, `commentary` and
  `partial_answer` ("answer text that more output or tools may follow") are `commentary`. A
  message without a phase is `other`, except the one that is an ended turn's `final_text`
  (below), which is `final`. It shows each tool call item as one `other` message: commands,
  file changes, MCP, dynamic and collaboration tool calls, web searches, image views and image
  generations. Reasoning, plans, hook prompts, sub-agent activity and review and compaction
  markers are skipped. A prompt's time is its item's start, a reply's or tool call's its item's
  end; an item without them gets its turn's start or end. A prompt's sender is looked up by
  `userMessage.clientId`, which holds the `clientUserMessageId` of the `turn/start` or
  `thread/queue/add` that delivered the message.
- A turn's `final_text` is the message Codex itself reports as the turn's reply in the
  `turn/completed` summary: the last non-blank `final_answer`, else the last non-blank message
  without a phase. Commentary and partial answers never count, so a turn interrupted before its
  answer has none. `send --wait` reads the summary and `wait` reads history; the same rule makes
  them agree.
- `thread/list` returns only interactive sources unless source kinds are named (`ls --all` adds
  sub-agent and unknown kinds). It has one row per rollout file, so a thread resumed into a new
  file repeats and only its newest row counts. The state-DB-only listing avoids the repeats but
  has null `originator` and stale `updatedAt` on most rows. A thread that is not loaded shows
  `state: unknown` (Limitations).
- `origin` is the thread's `originator`, else its `source`. The daemon gives every thread it
  creates the `clientInfo.name` of the first client that connected after it started, whoever
  created the thread, so for a daemon thread the label does not say which client made it. A
  standalone process labels its own threads: `codex-tui` for a TUI outside the daemon,
  `codex_exec` for `codex exec`. agent-talk shows `agent-talk` only on threads it started and
  falls back to `source` when the daemon put that name on another client's thread. A TUI names
  its thread itself after the first prompt, so `name` is set on threads the user never named.

## Writers and liveness

- The TUI uses the daemon when it can. Options that require a local app-server include
  `--no-daemon`, `--profile`, `--strict-config`, most configuration overrides, and `--oss`
  with a custom endpoint from the environment. Within the daemon every client shares the
  loaded thread and gets identical events, so a turn agent-talk starts shows live in the user's
  TUI; a queued message shows there only once its turn starts.
- `codex exec` and a TUI outside the daemon are standalone; the ChatGPT desktop app and the VS Code
  extension run their own app-server. `codex exec --remote unix://` runs in the daemon, where
  agent-talk sees its thread like any other. Remote exec can resume by thread ID and override
  the model with `--model` and effort with `--effort` (since 0.180.0). A process holds a
  per-thread writer lock for as long as it has the thread loaded, idle or running, `codex exec`
  for its whole run, and `thread/resume` from another process fails with `-32600 "thread <id>
  already has an active writer"` until the holder lets go: `E_FOREIGN_LIVE`, refused before an
  intent is recorded.
- "Not loaded" cannot tell a stopped thread from one running in a standalone process; agent-talk
  proceeds through the daemon.
- `thread/resume` loads a thread and rejoins a loaded one without replaying earlier
  notifications, except pending server requests. A thread unloads `thread_unload_delay_secs`
  after the later of its last subscriber leaving and its last turn ending (default 60 s); a
  connected subscriber holds it loaded. A running thread keeps running and drains its queue with
  nobody subscribed.

## Sending and turn end

Every send resumes the thread first: an add to a thread that is not loaded stays dormant until
some client resumes, and the response's newest turn tells whether the thread is idle. The native
`codex queue` command tries to resume the thread after enqueueing when given `--resume`.

- **Queue** is `thread/queue/add`, drained FIFO as separate turns. Correlation is the client's
  `clientUserMessageId`, found as `userMessage.clientId` in the containing turn.
- **Dormant items.** On an idle loaded thread an add starts a turn at once, unless the last turn
  was interrupted (or hit a budget limit): the thread then stays `Interrupted`, also across a
  reload, and nothing runs the item until `thread/queue/start` (read in codex-rs source). So
  `send` waits briefly for the turn to start, then calls `thread/queue/start`, which refuses
  harmlessly (`"queued submission not found: <id>"`, `"thread already has an active or pending
  turn"`) when nothing is dormant.
- A message is `pending` only while it is known to wait in the queue: added behind a running
  turn, or found in `thread/queue/list`. After an add on an idle thread, a `turn/started` may
  belong to a dormant item queued ahead, and on a cold thread the `userMessage` that ties a turn
  to the message comes seconds after `turn/started` (hooks run first; 0.165.0); until then the
  state is `unknown`.
- **Steer** is `turn/start` without settings. On a busy thread, `turn/start` is not refused and
  creates no turn. It returns the active turn's id, and the message joins that turn at the next
  model step. On an idle thread, `turn/start` starts a turn. agent-talk does not use
  `turn/steer {expectedTurnId}`, because that method refuses an idle thread and a stale turn id
  (`E_PRECONDITION`). A turn that ended between the resume and the steer would then refuse the
  message.
- The settings of a busy `turn/start` apply at once, to the running turn. A turn that starts
  between the resume and a settings `turn/start` is joined; that window is not closed.
- A turn ends at `turn/completed` with matching thread and turn id; the `idle` status change
  before it is not a turn end. `wait` observes a turn an accepted receipt names even while
  history is still empty, and refuses a turn id nobody vouches for.
- **Stop** is `turn/interrupt {threadId, turnId}`, which the daemon takes from any connection for
  a loaded thread, without a `thread/resume`. `stop` reads the turn first: it must be in
  progress, and its first user message must carry the `clientId` of an agent-talk message.
  A plain send can leave the queue before its user message appears. `stop` refuses a
  message still in the queue. For a receipt whose message has left the queue or which
  already names a turn, it retries every 250 ms within the stop deadline while history
  is unavailable, empty or shows a starting turn with no items. A receipt alone cannot
  prove ownership: a steer can name a turn started by the user. The daemon checks `turnId`
  against the running turn and refuses a stale ID (`-32600`, `"no active turn to interrupt"`
  or `"expected active turn id ..."`). `stop` then reports the outcome from history.
- An interrupt ends the turn but leaves already-running background terminals alive. Their
  command items are appended to the originating turn when they exit. Messages queued behind the
  turn stay queued and dormant (see above). The next `send` starts its own item by id, ahead of
  the older ones, which drain after it.

## Approvals

Policy: [behaviour.md](../behaviour.md#approvals). Threads agent-talk started run with
`approvalPolicy: never`; a request that still arrives gets `decline` (or the request kind's
equivalent refusal), never `cancel`, which would also interrupt the turn. Only the command
`decline` was exercised; the answers for other kinds follow the schema.

Codex 0.180.0 defaults eligible `workspace-write` threads to `approvalsReviewer: auto_review`.
A caller creating a thread can set `approvalsReviewer: user` to route requests to subscribers.

Every subscribed connection gets the same request id, and any answer resolves it for all
(`serverRequest/resolved`); an unanswered one can still be pending after 40 s. Closing a
connection is not an answer; a later resume replays the request, so requests
are recorded once by request and item id. In 0.179.0 a declined command is saved in history with
`status: declined` and no exit code. A TUI offers the request's `availableDecisions`: where
`decline` is missing, as for an escalated command, the user's only refusal there is `cancel`,
which interrupts the turn.

## Settings

Rules: [behaviour.md](../behaviour.md#settings). `new` puts model and sandbox on `thread/start`
and effort, which it does not take, on `turn/start`. Full access is the `danger-full-access`
sandbox. Effort is a model-specific string; an invalid value fails the turn, not the submission.

What `turn/start` sets (`model`, `effort`, `sandboxPolicy`, `approvalPolicy`) becomes the thread's
setting for later turns. Model, effort and approval policy survive unloading. Codex can restore
a saved permission profile, including built-in read-only, but a legacy `sandboxPolicy` of
`workspaceWrite` on `turn/start` can revert to the daemon's sandbox on a cold resume. agent-talk
passes the full-access sandbox on every resume of a full-access thread; a resume that rejoins
a running thread does not apply that override. `thread/queue/add` takes none of the four fields, so
a send given a model, effort or full access goes through `turn/start` and is refused
(`E_PRECONDITION`) while a turn is running.

## Caller identity

MCP `tools/call` carries `_meta.threadId` and, in `_meta["x-codex-turn-metadata"]`, the thread and
turn ids (verified for threads started over the daemon socket only); MCP server environments
carry no `CODEX_*` variable. Shell commands see `CODEX_THREAD_ID`, and whatever the daemon
inherited from the shell that started it ([sender order](../behaviour.md#provenance-and-hops)).
Under approval policy `never`, Codex fails MCP tool calls unless the server entry sets
`default_tools_approval_mode = "approve"` or the thread's sandbox is `danger-full-access`.

## Limitations

- [Codex's 0.180.0 queue tests](https://github.com/openai/codex/pull/68646) show that a
  Daybreak message stays at the head of the queue when the active account or model cannot
  run it. agent-talk does not surface the daemon's warning.
- A fork of a full-access source took the narrower sandbox of a `config.sandbox_mode` passed
  with `thread/fork` (0.179.0), so the source's full access is not handed on. The same under a
  daemon whose own configuration is narrower was not tried: the configuration here is full
  access.
- `wait --turn` on a steered turn attaches the newest receipt on that turn (steered messages
  share the turn id).
- `ls` shows a thread the daemon has not loaded as `unknown`: it may be stopped, or held by
  another process (`codex exec`, a TUI outside the daemon, the desktop app, VS Code), which
  agent-talk learns only when `thread/resume` is refused. Codex's per-thread lock files would
  tell the two apart, but agent-talk does not query them: the query is a macOS-only `fcntl` on
  files internal to Codex.
- `stop` does not close background terminals. The experimental terminal list gives an item ID
  but no turn ID; a client that joins late cannot look up the command item while it runs, and
  termination cannot check that the process ID still belongs to the expected item.
- A message queued behind an interrupted turn runs only after the next `send`, behind that
  send's message.
- Only `send` starts a dormant queued item; `wait --receipt` on one left dormant earlier reports
  it `pending`.
- A connection lost mid-`wait` ends with `E_TRANSPORT` without a history re-read.
- `status` marks a method unavailable only when the daemon reports it missing.
