# Grok CLI

agent-talk speaks ACP (line-delimited JSON-RPC over stdio) to one `grok agent ... stdio` child per
command: a proxy into the user's shared leader when one runs, otherwise an in-process agent
(direct mode). Rechecked the ACP shell route on Grok CLI 1.0.116 (d45bc0d81417), with the
TUI observations from 1.0.97. Grok updates itself, so behaviour can change under an installation.

## Interface

- When the leader socket accepts a connection, the child is `grok agent --leader stdio`, and
  sessions in the leader behave like Codex threads in the daemon. Otherwise it is `grok agent
  --no-leader stdio`, which holds the session only while the command runs.
- The socket is `$GROK_LEADER_SOCKET`, else `<GROK_HOME>/leader.sock` (`GROK_HOME` defaults to
  `~/.grok`).
- `--leader` with no live socket spawns a persistent leader, so agent-talk passes it only after a
  connect succeeded ([architecture.md](../architecture.md#processes-and-connections)). If the
  leader exits in between, Grok spawns a new one; agent-talk compares the leader's pid (in the
  lock file next to the socket) before and after and reports a change.
- Only a missing socket, a refused connection (a stale socket) and a path too long for a Unix
  socket select direct mode. `EPERM` or `EACCES` (a sandbox) is `E_TRANSPORT`, since direct mode
  beside a live leader would make a second writer.
- The child gets `GROK_DISABLE_AUTOUPDATER=1` (`grok agent` has no `--no-auto-update`).
- `initialize` returns the available models with their reasoning efforts and writes no session,
  so `models` reads them from a direct child.

## Sessions and history

The store is `<GROK_HOME>/sessions/<urlencoded cwd>/<id>/`, one format for TUI, `-p`, ACP and
leader sessions.

- `updates.jsonl` is the conversation. A turn opens with `user_message_chunk
  {_meta.promptIndex}` and closes with `turn_completed {prompt_id, stop_reason}`; agent lines
  carry `params._meta.promptId`. A prompt cancelled within milliseconds gets a `turn_completed`
  and no user line, and reads as a turn of its own.
- `session/prompt` takes the client's `_meta.promptId`, which Grok persists as
  `turn_completed.prompt_id`: agent-talk's client message id is the turn id.
- `fork` is `_x.ai/session/fork {sourceSessionId, sourceCwd, newCwd}`, on a direct child or
  through the leader as `new` routes, then `session/load` of the new session, which Grok leaves
  unloaded; `new`'s path follows. `sourceCwd` locates the source in the store and must be the
  `cwd` of its `summary.json` verbatim; agent-talk passes that for both, so the fork runs where
  the source does. Grok copies the files as they are on disk, whoever holds the source, and does
  not write to it. `updates.jsonl` keeps its prompt ids, so copied turns keep their ids, and
  `summary.json` keeps title, model and effort. A turn still running in the source is copied as
  an open prompt without a reply. Grok tells the model in the fork's first prompt that the
  session is a fork.
- A steer message that joined a running turn is a user line with `interjection: true` inside that
  turn. Its text is wrapped in instructions to the model; `read` shows the original
  (`content._meta.displayText`).
- `summary.json` has id, cwd, title and `session_kind` (`headless` for `-p`, absent for TUI, ACP
  and leader sessions alike), so `ls` shows origin `headless` or `grok`.

## Writers and liveness

Grok has no lock between processes: a second writer marks the running turn `interrupted` on disk,
both keep appending (a prompt can get two `turn_completed`; the last counts), and their memories
diverge. Lines are attributed to turns by prompt id where they carry one.

Inside one leader all clients share one in-memory session: `session/load` attaches live, a busy
`session/prompt` queues a separate turn, `_x.ai/interject` joins the running turn, events fan out to
every client, and a turn survives its client's disconnect. A TUI started with `--leader`, or with
`[cli] use_leader = true` in its configuration, is joinable the same way and shows the other
clients' turns as they run. The `activity` and `resident` of `_x.ai/sessions/list` describe the
answering process, so they mean something only through a leader. The list leaves out a `-p`
session that a leader client loaded, also while the leader runs a turn in it.
`_x.ai/session/info {sessionId}` through the leader covers every session the leader holds: it
returns the session's state (`sessionId`, `heldPrompts`, and `runningPromptId` while a turn runs;
the key is absent when idle) while the leader holds it and `{}` otherwise. It does not load
a dormant session. On 1.0.112 and 1.0.116, querying a resident session attaches the querying
client even without `session/load`: it receives live events, including permission requests,
and keeps an idle session resident until it disconnects.
Only `{}` lets `send` take the direct route; any other answer that is not the session's state is
`E_TRANSPORT`, since a leader-only session has no `active_sessions.json` row and a direct child
would load it beside the leader.

The only holder markers are the leader's `_x.ai/session/info` and
`<GROK_HOME>/active_sessions.json`, which lists live TUIs with pid (`kill -9` leaves a row, so pids
are checked; `-p`, ACP and leader-only sessions never appear). A TUI without a leader keeps a row
for every session it has loaded: after `/new` the old session stays loaded and listed until the
TUI exits. agent-talk refuses `E_FOREIGN_LIVE` when a live TUI row names the session and the
leader does not hold it, and `E_LOCKED` while its own direct child runs an unfinished turn. It
takes its own lock only in direct mode, since clients of one leader do not exclude each other
([architecture.md](../architecture.md#local-state)).

In `ls` a session is `running` while agent-talk's child runs it or the leader lists it `working`,
`waiting` when the leader lists it `needs_input` (a permission request is open), `idle` when the
leader lists it `idle`, else `unknown`.

## Sending and turn end

- `new` is `session/new`, the settings, `_x.ai/session/rename` for `--name`, then
  `session/prompt`.
- Queue is `session/load` plus `session/prompt`, through a leader only when its
  `_x.ai/session/info` shows that it holds the session: a session the leader does not hold may be
  held in process by a TUI.
- Acceptance is the first `_x.ai/queue/changed` listing the prompt, then `runningPromptId` naming
  it. The `session/prompt` response ends the turn, possibly before `turn_completed` is persisted,
  so the reply comes from the prompt's live message chunks. A permission cancellation is an
  accepted prompt whose turn ended `cancelled`.
- Steer is `_x.ai/interject` when the leader holds the session and its `_x.ai/session/info` names
  a running prompt (`runningPromptId`), which includes a turn that waits on a permission request.
  The interjection joins a waiting turn as well. If the request is then rejected, the turn ends
  cancelled, and the model reads the steered text in the next turn (1.0.77). If a client instead
  cancels the waiting turn with `session/cancel`, Grok can leave the accepted interjection out of
  the conversation log (1.0.116). When no running leader prompt is visible, agent-talk sends the
  steer as a `session/prompt`, like a message without `--steer`, and on an idle session the prompt
  starts a turn at once. An interject on an idle session would also start a turn, but as a
  fallback turn without agent-talk's prompt id. Interject takes an `interjectionId`, which
  agent-talk sets to the message's client id; the leader echoes it in
  `_x.ai/session/interjection` to every attached client and stores it nowhere. It has no
  expected-turn check: the ack is acceptance, the command recognises its
  interjection by the id and takes the turn it joined from the running prompt, and if the turn
  ended meanwhile Grok starts a fallback turn that the receipt then names. The steer message's
  turn ends at the joined turn's `_x.ai/session/prompt_complete`, and a fallback turn at its
  `turn_completed` notification, since Grok sends no `prompt_complete` for it. A steer receipt
  accepted before the interjection was seen names no turn, and `wait --receipt` on it is refused
  (`E_PRECONDITION`, pointing at `read`), since nothing in the session store carries its id.
- In direct mode the turn dies with the child: closing stdin makes Grok cancel it and write
  `turn_completed {stop_reason: cancelled}`. So agent-talk observes the turn to its end even
  without `--wait`, in the command or in the MCP server
  ([behaviour.md](../behaviour.md#mcp-server)). When a deadline or signal ends observation, it
  sends `session/cancel`, answers the prompt's pending permission requests `cancelled` and waits
  for the `cancelled` response. A cancel sent right after the prompt, before Grok runs it, ends
  it too, with a `turn_completed` and no user line.
- Through a leader the turn continues after the command. The command and the MCP server still
  observe it to its end without `--wait`, so requests on sessions agent-talk started are declined.
- `stop` takes only a turn that a receipt names; any other turn of the session is not
  agent-talk's.
- `stop` cannot cancel a direct-mode turn itself: the cancel works only on the connection of the
  command that holds the turn. `stop` records a request in agent-talk's store, which that
  command reads within a second; it cancels as it does at a deadline, and `stop` returns once the
  `grok agent` child has exited and the session lock is free. A signal to the child is not used,
  although SIGTERM ends the turn `cancelled` too (1.0.92): only the ACP cancel lets the holding
  command answer a pending permission request `cancelled`, as ACP requires; at a shutdown Grok
  withdraws the request itself (see [Approvals](#approvals)).
- `stop` on a turn in a leader is `session/cancel {sessionId}` from a client of its own, which
  need not load the session (1.0.92). The leader ends the running prompt within milliseconds,
  kills its tool process and withdraws a pending permission request without an answer; every
  attached client gets the `cancelled` end. The cancel names no prompt, so `stop` first reads
  `_x.ai/session/info`, which needs no load either: `runningPromptId` must be the turn's prompt
  id, and that id must belong to an agent-talk message. A prompt listed in `heldPrompts.queued`
  is refused as queued. Prompts queued behind the cancelled one run at once, as their own turns.
- After a cancel mid-reply the partial text is in `updates.jsonl`, so `read` shows it, but not in
  the model's context; a cancelled tool call is reported to the model as not executed, whatever
  it had done (1.0.92).
- `wait` on a turn agent-talk is not observing polls `updates.jsonl` for its `turn_completed`; a
  direct child that exited without one leaves the turn `interrupted` or `unknown`.

## Approvals

The user's `permission_mode` applies to ACP sessions, and agent-talk keeps it; Grok has no
session-level setting that stops it asking. `session/request_permission` goes to every attached
client with one id, and the first answer wins. An unanswered request was still pending after
25 s.

- On sessions agent-talk started it answers `reject_once` to its own prompt's requests, matched by
  tool call (through a leader other clients' turns raise requests too); `reject_once` ends the
  turn `cancelled`.
- After agent-talk's direct-mode cancel, each pending request is answered `cancelled`
  ([behaviour.md](../behaviour.md#approvals)). Grok then reports `interaction_resolved`, writes
  `permission_resolved {decision: cancelled}` to `events.jsonl` and ends the prompt `cancelled`
  within 10 ms. A `cancelled` answer without a cancel ends the turn too (`PermissionCancelled`),
  and one after the turn ended is dropped silently.
- An unanswered request is withdrawn by Grok itself when a client cancels the turn or the child
  shuts down (SIGTERM or a closed stdin): Grok reports `interaction_resolved` with only the tool
  call id, writes no `permission_resolved` and does not run the tool. In direct mode no other
  client can have answered, so agent-talk records such a request by how the prompt ended:
  `cancelled` when the end carries `cancelTrigger: shutdown`, else `resolved`.
- Which commands prompt with yolo off is Grok's choice. On 1.0.70, without a rule, Grok resolved
  requests `allow` itself without reaching the client, while an `ask` rule in its configuration
  (`[permission] ask = ["Bash(touch *)"]`) made it ask every time. With that rule Grok also
  asked with yolo on, for a command it could not split into simple ones (`sleep 20; echo
  $VAR`), so full access does not silence the user's `ask` rules.

## Settings

- Model and effort are set with `session/set_config_option`, never as `grok agent -m` or
  `--reasoning-effort`: an unknown `-m` silently runs the default model, and a leader proxy
  ignores `--reasoning-effort`. Grok refuses a model it does not list and an effort the session's
  current model does not offer (`-32602`), so the model goes first.
- A model change keeps the effort; a model without efforts drops it, and the next model starts at
  its default. The response lists `reasoning_effort` only while the model has efforts, so after a
  model change agent-talk stores the effort Grok reports, or none.
- Grok applies the value to the live session when it responds and writes it to `summary.json`
  separately. On 1.0.116, an immediate disk read after an effort change still saw the old value.
  Later sends load the saved values without setting them again; through a leader a change applies
  to the next prompt of every attached client. A refused value fails with `E_PRECONDITION`
  before the message is recorded; on `new` the empty session stays on disk and the error names
  it.
- **Full access** sends `_meta.yoloMode: true` on `session/new`, on the load of a fork, and on
  a direct-mode `session/load`. It holds for that process only and is never stored, so every
  direct-mode send passes it again. On a session the leader holds it turns full access on for
  the whole session, for every client's turns, until a later load passes `false` or the session
  is unloaded, so `send --full-access` there is refused (`E_UNSUPPORTED`).

## Caller identity

`GROK_SESSION_ID` is set in shell commands and in each MCP server's environment (one server per
session); `tools/call` `_meta` carries no session
([behaviour.md](../behaviour.md#provenance-and-hops)). Grok also loads MCP servers from
`~/.claude.json`, so a Grok session starts `agent-talk mcp` if the user registered it there.

## Limitations

- A foreign `-p` or direct ACP writer leaves no marker, so a send is not refused while one runs.
- A turn that continues in a leader after observation stopped waits for another client to answer
  a permission request it raises.
- A steer receipt whose outcome is unknown and that names no turn is not refused by `wait
  --receipt`: it polls the session to the deadline.
- `read` shows a steer message that joined a running turn without `from`: the leader stores its
  interjection id nowhere, so nothing in `updates.jsonl` ties the line to agent-talk's message.
- `ls` shows a `-p` session that a leader client loaded as `loaded: no`, `state: unknown` while
  the leader holds it, since `_x.ai/sessions/list` leaves it out. `send` and `stop` find it
  through `_x.ai/session/info`.
- agent-talk routes a steer by the running prompt that `_x.ai/session/info` reports just before
  the send. If another client starts a turn between that call and the `session/prompt` of a steer
  to an idle session, the steered message queues behind that turn. An interject on idle sessions
  would close this window, but it would lose the prompt id that lets `wait --receipt` recover the
  message.
- `stop` in a leader checks the running prompt and then cancels the session, in two messages. If
  the turn ends in between, the cancel ends the prompt queued behind it; Grok has no cancel that
  names a prompt.
- A fallback turn that a steer started (`interject-fallback-<uuid>`) carries no agent-talk prompt
  id, so `stop` refuses it.
- The user line that opens a turn carries no prompt id, so until the turn writes an agent line,
  `read` shows it under a temporary id (`line-<n>`). `stop` refuses that id and asks the caller to
  read again for the permanent one. The receipt names the turn from the start.
- Unverified: session storage, liveness and ACP routing when Grok uses its daemon route
  (Grok Build 2.0); leader behaviour with a grok.com subscription login (it may open a relay);
  whether `/new` in a leader TUI keeps the old session resident; the effect of
  `GROK_DISABLE_AUTOUPDATER` on a stdio agent.
