# Codex

Each command connects to the shared app-server daemon, subscribes to a thread, submits, observes
and disconnects; the turn goes on in the daemon. Verified on codex-cli and daemon 0.180.0. The
daemon updates itself and can run another version than the CLI; `status` reports both.

## Interface

- The daemon's control socket, `~/.codex/app-server-control/app-server-control.sock`, speaks
  JSON-RPC over WebSocket, without authorization. An absent or refusing socket is `E_NO_DAEMON`.
- In a sandbox without local network access the socket fails with EPERM while the daemon is fine,
  so that is `E_TRANSPORT`. So is a daemon that accepts the socket and then stalls: connection and
  handshake must finish within 10 seconds, and nothing has been sent yet.
- The queue methods are experimental and need `experimentalApi` at `initialize`.
- `-32600` covers many unrelated refusals, so errors are told apart by their message. A Codex
  release that rewords one breaks the mapping without a type error.

## Sessions and history

- **Naming comes before the first turn.** `new` runs `thread/start`, sets the name, records the
  thread as owned and then starts the turn. A failed naming thus sends nothing and leaves nothing
  owned; `thread/list` does not show a thread without a turn. Naming an unnamed thread right after
  `turn/start` can fail, because its rollout is still empty.
- **Forking.** `fork` replaces `thread/start` with `thread/fork` and goes on as `new` does: the
  response has the same shape and the connection is subscribed to the new thread. The fork's rollout
  refers to the source's instead of copying it: turn ids, item ids and `clientId`s are the same in
  both, and the fork stays readable when the source is archived. A fork inherits the source's
  approval policy, so `never` is passed explicitly. It does not inherit the model or the effort,
  which are the configuration's defaults unless given, and of the sandbox only `read-only`. A turn
  running in the source is copied as `interrupted`. A thread neither named nor run, and an archived
  one, are refused (`E_PRECONDITION`).
- **Unreadable history.** History needs no resume. For some tens of milliseconds after the first
  `turn/start` of an unnamed thread, though, reading or resuming it can fail with `-32601
  "list_turns is not supported yet"` or `-32603 "... rollout at <path> is empty"`. Neither is an
  error of the thread, so a resume that fails this way is retried, and `read` and turn lookup take
  it as an empty history. Separately, on any thread a new turn can show for about two seconds
  without its first message.
- **Phases.** `partial_answer` ("answer text that more output or tools may follow") reads as
  `commentary`. A message without a phase is `other`, unless it is the reply of an ended turn. Tool
  calls are `other` messages; reasoning, plans and other internal items are left out.
- **Times.** A prompt has its item's start time, a reply or tool call its item's end time. Items
  without them, such as those written by Codex before 0.167, get their turn's.
- **`final_text`** is the last non-blank `final_answer`, else the last non-blank message without a
  phase. Commentary never counts, so a turn interrupted before its answer has none. That is how
  Codex picks the reply of a saved turn. Its `turn/completed` summary, which `send --wait` reads,
  takes the last message of either kind, and would differ only if a message without a phase
  followed a `final_answer`; no such turn has been seen.
- **Listing.** `thread/list` has one row per rollout file, so a thread resumed into a new file
  repeats, and its newest row counts. The faster state-DB listing is not used: most of its rows have
  no `originator`, and many a stale `updatedAt`.
- **`origin`** is the thread's `originator`, else its `source`. The daemon stamps every thread it
  creates with the name of the first client that connected after it started, so for a daemon thread
  the label does not tell which client made it. `ls` therefore shows `agent-talk` on the threads
  agent-talk started and on no others; one that the daemon stamped with that name shows its
  `source`. A TUI names its thread itself after the first prompt, so a `name` does not mean that the
  user chose one.

## Writers and liveness

- Clients of the daemon share the loaded thread, so a turn agent-talk starts shows live in the
  user's TUI. A queued message shows there only once its turn starts. `codex exec --remote unix://`
  runs in the daemon too.
- A TUI runs outside the daemon with `--no-daemon`, `--profile`, `--strict-config` and most `-c`
  overrides. So do `codex exec` without `--remote`, the ChatGPT desktop app and the VS Code
  extension.
- A process holds a per-thread writer lock for as long as it has the thread loaded, idle or running.
  `thread/resume` from another process then fails with `-32600 "thread <id> already has an active
  writer"`: `E_FOREIGN_LIVE`, before an intent is recorded.
- A thread unloads 60 s (`thread_unload_delay_secs`) after its last subscriber left and its last
  turn ended. With nobody subscribed, a running thread still finishes its turn and drains its queue.
- A resume does not replay earlier notifications, only pending server requests. `wait` therefore
  reads history again after subscribing.

## Sending and turn end

Every send resumes the thread first. An add to a thread that is not loaded waits until some client
resumes it, and the resume response tells whether the thread is idle.

- **Queue** is `thread/queue/add`; each entry becomes a turn of its own, in order. A message is tied
  to its turn by the client id agent-talk chose, which Codex saves as `userMessage.clientId`.
- **Dormant items.** After an interrupted turn, or one that hit a budget limit, nothing in the queue
  runs, not even across a reload, until some turn starts. A queued `send` therefore gives its item a
  moment to start and then calls `thread/queue/start` for it, which runs it ahead of older items;
  those drain after it. The call refuses harmlessly when the item was not dormant: `"queued
  submission not found: <id>"` when it already ran, `"thread already has an active or pending turn"`
  when it waits behind a turn.
- **`pending` or `unknown`.** A message is `pending` only while it is known to be in the queue.
  After an add on an idle thread, a `turn/started` may belong to a dormant item queued ahead, and on
  a thread that was just loaded the message itself comes seconds after `turn/started`, since hooks
  run first. Until then the state is `unknown`.
- **Steer** is `turn/start` without settings. On a busy thread it creates no turn: it returns the
  running turn's id, and the message joins at the next model step. On an idle thread it starts a
  turn. `turn/steer {expectedTurnId}` is not used, because it would refuse the message when the turn
  ended between the resume and the steer.
- **Turn end** is `turn/completed` with matching thread and turn id. The change to `idle` that comes
  just before names no turn, and queued work can follow it.
- **Stop** is `turn/interrupt {threadId, turnId}`, which the daemon takes from any connection. The
  turn's first message must be agent-talk's: a receipt alone does not prove who started the turn,
  since a steer can name a turn the user started. That message can take seconds to appear in
  history, so for a receipt whose turn is just starting `stop` waits for it. The daemon checks
  `turnId` itself and refuses one that no longer runs (`"no active turn to interrupt"`, `"expected
  active turn id ..."`), so another turn is never hit.
- **After an interrupt**, shell commands the turn started run on as background terminals, and their
  items are added to the turn when they exit. Messages queued behind it are dormant.

## Approvals

Policy: [behaviour.md](../behaviour.md#approvals).

- agent-talk's threads run with `approvalPolicy: never`. A request that still arrives gets `decline`
  or the refusal its kind has, never `cancel`, which would also interrupt the turn. Only the command
  `decline` has been exercised; the answers to other kinds follow the schema.
- Every subscriber gets a request under the same id, and `serverRequest/resolved` tells the others
  that it was answered. Closing a connection is not an answer: a later resume replays the request,
  so requests are recorded once.
- A TUI offers only the decisions the request lists. Where `decline` is missing, as for an escalated
  command, the user can refuse only with `cancel`.
- Codex defaults `workspace-write` threads with `on-request` approvals to `approvalsReviewer:
  auto_review`. To see requests on a thread of your own, set `approvalsReviewer: user`.

## Settings

Rules: [behaviour.md](../behaviour.md#settings).

- What `turn/start` sets becomes the thread's setting. On a busy thread it applies at once, although
  the message only joins the running turn, and `thread/queue/add` ignores settings. A `send` with
  settings is therefore refused while a turn runs. A turn that starts between that check and the
  `turn/start` is still joined; this window is not closed.
- Model, effort and approval policy survive unloading. A sandbox set by `turn/start` can fall back
  to the daemon's configured one, so every resume of a full-access thread passes full access again.
  A resume that rejoins a running thread ignores it.
- An invalid effort fails the turn, not the submission.

## Caller identity

- An MCP `tools/call` carries the calling thread and turn in `_meta` (checked for threads started
  over the socket only); an MCP server's environment has no `CODEX_*` variable. Shell commands see
  `CODEX_THREAD_ID`, and whatever the daemon inherited from the shell that started it
  ([sender order](../behaviour.md#provenance-and-hops)).
- Under approval policy `never`, as on the threads agent-talk starts, Codex fails MCP calls unless
  the server entry sets `default_tools_approval_mode = "approve"` or the thread has full access.

## Limitations

- `ls` gives a thread the daemon has not loaded the state `unknown`: it may be stopped, or held by
  another process, which agent-talk learns only when `thread/resume` is refused. Codex's lock files
  would tell the two apart, but querying them needs a macOS-only `fcntl` on files internal to Codex.
- A message the active account or model cannot run (Codex's Daybreak check) stays at the head of the
  queue. The daemon only sends a warning, which agent-talk does not surface
  ([openai/codex#68646](https://github.com/openai/codex/pull/68646)).
- A message left dormant behind an interrupted turn waits until another turn starts in the thread;
  agent-talk wakes the queue only on `send`, and `wait --receipt` on the message reports `pending`.
- `stop` does not close background terminals. The experimental terminal list names an item but no
  turn, a running command's item is not in history yet, and terminating by process id cannot check
  that the id still belongs to the same command.
- `wait --turn` on a steered turn attaches the newest receipt on that turn.
- `fork` was not tried under a daemon whose configured sandbox is narrower than full access.
