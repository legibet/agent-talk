# Grok CLI

agent-talk speaks ACP (line-delimited JSON-RPC over stdio) to one `grok agent ... stdio` child per
command: a proxy into the user's shared leader when one runs, otherwise an in-process agent (direct
mode). Verified on Grok CLI 1.0.116, and on 1.0.97 for the TUI. Grok updates itself, so behaviour
can change under an installation.

## Interface

- When the leader socket accepts a connection, the child is `grok agent --leader stdio`, and the
  sessions it loads live in the leader. Otherwise it is `grok agent --no-leader stdio`, which holds
  the session only while the command runs.
- `--leader` without a live socket spawns a persistent leader, so agent-talk passes it only after a
  connect succeeded ([architecture.md](../architecture.md#processes-and-connections)). When the
  leader exits while the child is attached, the child spawns a new one. That cannot be prevented, so
  agent-talk compares the leader's pid before and after and reports a change.
- Only a missing socket, a refused connection (a stale socket) and a path too long for a Unix socket
  select direct mode. `EPERM` or `EACCES` (a sandbox) is `E_TRANSPORT`, since direct mode beside a
  live leader would make a second writer.
- `grok agent` has no `--no-auto-update`, so the child gets `GROK_DISABLE_AUTOUPDATER=1`.
- `initialize` returns the available models with their efforts and writes no session, so `models`
  reads them from a direct child.

## Sessions and history

The store is `<GROK_HOME>/sessions/<urlencoded cwd>/<id>/`, one format for TUI, `-p`, ACP and leader
sessions.

- **The turn id is agent-talk's own.** `session/prompt` takes a `promptId` from the client, and Grok
  stores it as `turn_completed.prompt_id` in `updates.jsonl`.
- **Turns in `updates.jsonl`.** A user line opens a turn and carries no prompt id; the agent's lines
  and `turn_completed` do ([Limitations](#limitations)). Streamed text is saved in stretches, one
  line each, not chunk by chunk. A prompt cancelled within milliseconds leaves a `turn_completed`
  without a user line, which reads as a turn of its own.
- **Forking.** `fork` calls `_x.ai/session/fork`, then loads the new session, which Grok leaves
  unloaded, and goes on as `new` does. `sourceCwd` locates the source in the store, so it must be
  the `cwd` of its `summary.json` verbatim; a mismatch fails and leaves an empty directory behind.
  Grok copies the files as they are on disk, whoever holds the source, and does not write to it.
  Prompt ids, title, model and effort are kept. A turn still running in the source is copied as far
  as it was saved, often only its prompt, and stays without an end in the fork. In the fork's first
  prompt, Grok tells the model that the session is a fork.
- **Steered messages.** Grok wraps the text of a steer that joined a turn in instructions to the
  model; `read` shows the original, which Grok keeps beside it.
- **`origin`** of a session agent-talk did not start is `headless` when `grok -p` made it and `grok`
  otherwise: Grok records no difference between TUI, ACP and leader sessions.

## Writers and liveness

**Between processes** Grok has no lock. A second process that loads a session marks its running turn
`interrupted` on disk, both keep appending, and their memories diverge. One prompt can therefore
have two `turn_completed` lines, of which the last counts, and lines are attributed to turns by
prompt id where they carry one.

**Inside one leader** all clients share one session in memory: loading attaches to the running turn,
a prompt sent meanwhile queues as a turn of its own, every client sees the events, and a turn
survives its client's disconnect. A TUI joins the leader when started with `--leader` (or, on
1.0.77, with `[cli] use_leader = true` in its configuration), and then shows the other clients'
turns as they run. Clients of one leader do not exclude each other, so agent-talk takes its own lock
only in direct mode ([architecture.md](../architecture.md#local-state)).

**Who holds a session** is visible in two places:

- `_x.ai/session/info` through the leader returns the session's state while the leader holds it, and
  `{}` otherwise. `_x.ai/sessions/list` cannot decide this, because it leaves out sessions made by
  `grok -p`, even while the leader runs a turn in one. Only `{}` lets `send` take the direct route.
  Any other answer that is not the session's state is `E_TRANSPORT`, since a direct child would load
  the session beside the leader. The query attaches the client: it receives the session's events and
  permission requests, and keeps an idle session loaded until it disconnects.
- `<GROK_HOME>/active_sessions.json` lists the sessions open in TUIs with the TUI's pid. `kill -9`
  leaves a row behind, so the pid is checked. After `/new`, a TUI without a leader keeps the old
  session loaded and listed until it exits. `-p`, ACP and leader-only sessions never appear.

A session that a live TUI lists and the leader does not hold is `E_FOREIGN_LIVE`. One in which
agent-talk's own direct child runs an unfinished turn is `E_LOCKED`.

`ls` takes the state from agent-talk's own child or from the leader's list, where `needs_input` (an
open permission request) is `waiting`. A session in neither is `unknown`.

## Sending and turn end

- **Acceptance** is the first `_x.ai/queue/changed` that lists the prompt, because the response to
  `session/prompt` comes only at the end of the turn. That response can arrive before
  `turn_completed` is on disk, so the reply is taken from the live message chunks.
- **Queue.** A plain `send` goes through the leader when the leader holds the session, and Grok
  queues it behind a running turn.
- **Steer** is `_x.ai/interject` when the leader runs a prompt in the session, one waiting for a
  permission included. Otherwise the message is sent as a `session/prompt`: an interject on an idle
  session also starts a turn, but under an id of Grok's (`interject-fallback-<uuid>`), which would
  lose the link to the receipt.
  - The method takes no expected turn. agent-talk sends its message id as `interjectionId`, which
    the leader echoes to attached clients, and takes the turn it joined from the running prompt. If
    the turn ended meanwhile, the receipt names the fallback turn that Grok starts.
  - The joined turn ends at its `_x.ai/session/prompt_complete`. Grok sends none for a fallback
    turn, which ends at its `turn_completed` notification.
  - The leader stores the `interjectionId` nowhere. If observation ends after the acknowledgement
    but before the echo, the receipt names no turn, and `wait --receipt` refuses it
    (`E_PRECONDITION`, pointing at `read`).
- **Direct mode** ties the turn to the child: when its stdin closes, Grok cancels the turn.
  agent-talk therefore observes the turn to its end even without `--wait`
  ([behaviour.md](../behaviour.md#sending)), and ends it with `session/cancel` when a deadline or a
  signal stops the observation.
- **Through a leader** the turn goes on without agent-talk. The command and the MCP server still
  observe it to its end, so that permission requests on sessions agent-talk started are declined.
- **`stop` in direct mode** asks the command that holds the turn to cancel it
  ([architecture.md](../architecture.md#adapters)). SIGTERM to the child would also end the turn
  `cancelled`, but only the holding command can answer a pending permission request, as ACP requires
  after a cancel.
- **`stop` in a leader** is `session/cancel` from a client of its own, which need not load the
  session. The cancel names no prompt, so `stop` first checks with `_x.ai/session/info` that the
  turn is the running one, and that an agent-talk message started it. The leader kills the turn's
  tool process, withdraws a pending permission request, and runs the prompts queued behind the turn
  at once.
- **After a cancel mid-reply** `read` shows the partial text, but the model's context does not have
  it. A cancelled tool call is reported to the model as not executed, whatever it had done.
- **`wait`** on a turn that another command observes polls `updates.jsonl` for its `turn_completed`.
  A direct child that exited without one leaves the turn `interrupted`, or `unknown` when the file
  does not name the prompt.

## Approvals

- The user's `permission_mode` applies to ACP sessions, and agent-talk keeps it. In its default mode
  Grok asks for commands it does not consider harmless, such as `rm`, `curl` or `python3 -c`.
- **A decline ends the turn.** On sessions agent-talk started it answers `reject_once`, after which
  Grok ends the turn `cancelled` instead of letting the model go on.
- A leader sends each request to every attached client, whichever one's turn raised it, and the
  first answer wins. agent-talk therefore answers only requests for tool calls of its own prompt.
- After agent-talk's own cancel in direct mode, it answers pending requests `cancelled`
  ([behaviour.md](../behaviour.md#approvals)). Without an answer, Grok withdraws the request within
  milliseconds and records no decision.
- Grok also withdraws a request when the child shuts down (SIGTERM, a closed stdin), and reports
  that like an answer by another client. In direct mode there is no other client, so agent-talk goes
  by the end of the turn: with `cancelTrigger: shutdown` the approval is `cancelled`, else
  `resolved`.
- Full access does not silence the user's `ask` rules (`[permission] ask` in Grok's configuration):
  Grok still asks for a command that matches one, and agent-talk declines.

## Settings

- Model and effort are set with `session/set_config_option`, never as `grok agent -m` or
  `--reasoning-effort`: an unknown `-m` silently runs the default model, and a leader proxy ignores
  `--reasoning-effort`. Grok refuses a model it does not list, and an effort the session's current
  model does not offer, so the model goes first.
- A model change keeps the effort. A model without efforts drops it, and the next model starts at
  its default. After a model change agent-talk therefore stores the effort Grok reports, or none.
- Grok applies a value before it writes it to `summary.json`, so agent-talk relies on the response
  and does not check the file. Grok keeps the values with the session, and later sends do not set
  them again. Through a leader a change applies to the next prompt of every attached client.
- A refused value fails with `E_PRECONDITION` before the message is recorded. On `new` and `fork`
  the new session stays on disk, unused, and the error names it.
- **Full access** is `_meta.yoloMode: true` on `session/new` or `session/load`. Grok does not store
  it, so every direct-mode send passes it again. On a session the leader holds it would turn full
  access on for every client's turns, until a load passes `false` or the session unloads, so `send
  --full-access` is refused there (`E_UNSUPPORTED`), and other sends leave the field out, which
  keeps what is set.

## Caller identity

`GROK_SESSION_ID` is set in shell commands and in the environment of each MCP server, which Grok
starts once per session. `tools/call` `_meta` names no session
([behaviour.md](../behaviour.md#provenance-and-hops)). Grok also loads MCP servers from
`~/.claude.json`, so a Grok session starts `agent-talk mcp` if the user registered it there.

## Limitations

- Until a turn has written an agent line, `read` shows it under a temporary id (`line-<n>`), which
  `stop` refuses. The receipt names the turn from the start.
- A foreign `grok -p` or direct ACP writer leaves no marker, so a send is not refused while one
  runs.
- **A steer into a turn that waits for a permission can miss it.** When the request is then
  rejected, the waiting turn ends, and Grok answers the steered message in a fallback turn that
  follows. The receipt still names the waiting turn, so `wait` returns `interrupted`; `read` shows
  the reply. When the turn is cancelled before it took the steered message, waiting or not, Grok
  drops the message.
- A turn that continues in a leader after observation stopped waits for another client to answer a
  permission request it raises.
- `wait --receipt` on a steer whose outcome is unknown and that names no turn is not refused: it
  polls the session to the deadline.
- `read` shows a steered message that joined a running turn without `from`, since nothing in the
  session store ties the line to agent-talk's message.
- `ls` shows a `-p` session that the leader holds as `loaded: no`, `state: unknown` (unless a TUI
  has it open), because the leader's list leaves it out. `send` and `stop` do find it.
- If another client starts a turn between the check for a running prompt and the `session/prompt` of
  a steer to an idle session, the message queues behind that turn. An interject would close this
  window at the cost of the prompt id that lets `wait --receipt` find the message.
- `stop` in a leader checks the running prompt and then cancels, in two messages. If the turn ends
  in between, the cancel ends the prompt queued behind it.
- `stop` refuses a fallback turn that a steer started, since its id is not an agent-talk message's.
- Unverified: everything about Grok's daemon route (the background service of Grok Build 2.0);
  leader behaviour with a grok.com subscription login, where it may open a relay; whether `/new` in
  a leader TUI keeps the old session loaded; whether `GROK_DISABLE_AUTOUPDATER` holds back a stdio
  agent.
