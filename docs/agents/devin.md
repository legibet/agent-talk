# Devin CLI

agent-talk drives local Devin sessions over ACP, one `devin acp` child per command, and reads
history from Devin's SQLite session store. Checked on Devin CLI 3000.18.13. Devin can update itself
in the background (`auto_update`).

## Interface

The child is `devin acp --process-model in-process`, speaking line-delimited JSON-RPC over stdio. It
uses the CLI's stored login; no `authenticate` call is needed.

Devin can also run local sessions in a background `devin daemon` that its clients share. A command's
process model comes from `--process-model`, the `process_model` setting, and otherwise from the
user's Devin account. agent-talk pins `in-process`: the daemon starts on demand and outlives the
command, and starting shared processes is left to the user
([architecture.md](../architecture.md#processes-and-connections)). What this document says about
locks and dying turns holds for in-process sessions.

Listing uses the ordinary agent too. `--agent-type lister`, the agent behind `devin ls`, returns the
same entries and lock fields and starts no faster in practice; in both modes no MCP server or plugin
starts before a session is opened.

`devin -p` is not used: it prints assistant text without a session id, rejects every permission
request itself, and rewrites a resumed session's `working_directory` to the caller's directory.

## Sessions and history

- The TUI, `-p` and ACP share one store, `sessions.db` (SQLite, WAL), which agent-talk opens
  read-only. It is in `$DEVIN_SESSIONS_DIR/cli/` when that override is set, otherwise in
  `~/.local/share/devin/cli/`.
- The conversation is the `parent_node_id` chain of `message_nodes` from `sessions.main_chain_id`.
  Devin copies the system prefix into a new root when it changes, so one logical message can appear
  in several chains, under the same `message_id` and tool call ids. Item ids are built from those.
- `session/prompt` takes a client message id as `_meta["cognition.ai/clientMessageId"]`. Devin
  echoes it and stores it with the user node, so it is the turn id. It must be a UUID: Devin ignores
  anything else without an error, and the echo that marks the prompt accepted does not come. The TUI
  sets one too; `-p` sets none, and the turn id is then the node's `message_id`.
- A turn starts at a user node with `is_user_input` and ends at the first of these nodes after it:
  - the final reply: an assistant node with `finish_reason: stop` and no tool calls;
  - a tool node marked `Canceled`, left by a cancel during a tool call or while its permission
    request waits;
  - a system node "[Response interrupted by user]" (`telemetry.source: response_interrupted`), left
    by a cancel during a reply, after the partial text;
  - a tool node the user denied in the TUI (`Rejected {interactive: true}`). After a rejection over
    ACP or in `-p` (`interactive: false`) the model goes on.
- A prompt that comes before any of them leaves the earlier turn `unknown`. Either the process that
  ran it died, or Devin answered both prompts together (a prompt sent on the holding connection
  during a turn joins it), and the chain does not tell which.
- Devin writes the session row only at the first prompt. When `new` fails on a refused setting or
  name, only a lock file is left, and the error says so.
- `--name` is `_cognition.ai/session/rename`, sent before the first prompt. Devin keeps that title
  over the one it generates.
- `ls` reports `origin: devin` for every session agent-talk did not start: TUI, `-p` and ACP
  sessions look the same.

## Writers and liveness

A process holds `session_locks/<id>.lock` from opening a session until it exits or, in the TUI,
moves to another session (`/clear`, `/resume`), idle or not. A second opener is refused:
`session/load` fails with `-32015`, `cognition.ai/errorKind: session_locked` and the holder's pid.
agent-talk reports `E_LOCKED` when the pid is a child it recorded for the session, else
`E_FOREIGN_LIVE`. A session a daemon holds is refused in the same way, with the daemon's pid
(3000.17.20).

agent-talk does not probe the lock file. A probe takes Devin's lock for an instant, and a Devin
process opening the session at that moment would fail.

`session/list` names the holder (`cognition.ai/isLocked`, `cognition.ai/lockHolderPid`), and clears
it once the holder exited, while the lock file keeps the old pid. `ls` and `wait` rely on the
listing rather than on a recorded pid being alive, because pids are reused. It has to come from
another process: for its own sessions the holder reports `isLocked: false`. In `ls` a session is

- `running` while the holder is a child agent-talk recorded and that child's turn has no end in the
  chain;
- `unknown` with `loaded: yes` while anything else holds it, an idle TUI included;
- `idle` when the listing says that no process holds it, and `unknown` when it does not say.

## Sending and turn end

- `session/load` replays the session's history before its response; agent-talk discards the replay.
  `send` refuses a session whose directory no longer exists, since a load would run it in another
  one.
- There is no queue: a send while a turn runs is refused by the lock, steered or not. A second
  `session/prompt` on the holding connection would join the running turn, but no later command can
  reach that connection.
- The echoed client message id is the acceptance. The `session/prompt` response ends the turn, and
  the reply is the agent text after the last tool call.
- The turn dies with its child, so a command observes its turn to the end even without `--wait`
  ([behaviour.md](../behaviour.md#sending)). At a deadline or signal it ends the turn with
  `session/cancel` instead of only closing the child. Devin answers the prompt `cancelled` at once,
  and a cancel during a tool call or a reply leaves a marker in the chain, the `Canceled` tool node
  or the "[Response interrupted by user]" system node ([Sessions and
  history](#sessions-and-history)). A killed child can leave nothing but the user node.
- A cancel before the turn's first step leaves only the user node as well. Once a later prompt
  follows, `wait` can call that turn `interrupted` only when `stop` cancelled it, which agent-talk
  has on record.
- `stop` goes through the command that holds the turn
  ([architecture.md](../architecture.md#adapters)), because `session/cancel` works only on the
  connection that prompted. A signal to the child is not used: it would leave the turn's permission
  requests unanswered, and after a SIGINT the chain has no marker and a running shell command lives
  on.
- `wait` on a turn no command is observing polls the store, since Devin offers no events for it,
  until the turn ends or nothing can write its end any more:
  - for a receipt agent-talk ran, when its child exited or no longer holds the session. The turn is
    `interrupted`, or `unknown` when its user node is missing;
  - for any other turn, when `session/list` says that no process holds the session. The turn is
    `unknown`, since a killed turn and one that ended without a final reply leave the same chain.

  A listing that does not name the lock state proves nothing. Each `session/list` starts a `devin
  acp`, so it is asked less often than the store.

## Approvals

`session/new` opens every session in `accept-edits`, whatever the user's default mode,
`DEVIN_PERMISSION_MODE` or configuration, and `devin acp` takes no `--permission-mode`. In that mode
workspace edits run, other commands and MCP calls ask, and the user's `permissions.allow` rules
apply. So sessions agent-talk starts run in `accept-edits` rather than in the user's default.

ACP offers `accept-edits`, `smart`, `ask`, `plan` and `bypass`, but neither `normal`, the CLI's
default, nor `autonomous`. It opens a session stored in one of those two as `accept-edits`. The load
alone does not change the stored mode, but a prompt stores `accept-edits` with the session (seen for
`normal`; a prompt to an `autonomous` session was not tried). `send` therefore prompts a session
agent-talk did not start only when the mode `session/load` reports equals the stored one, and
otherwise refuses with `E_UNSUPPORTED`. It compares after the load, when the lock keeps every other
writer out. The refused load can still append Devin's own system nodes to the chain; it adds no
message. `read` and `wait` work on every session.

`session/set_mode` cannot be used to find out whether a mode exists: Devin answers an unknown one
with success and stays in the current mode.

On sessions agent-talk started it answers `session/request_permission` with `reject_once` (Devin
offers no reject-always). The tool fails, the model goes on, and the turn ends normally.

When agent-talk cancels a turn, the `cancelled` answers ([behaviour.md](../behaviour.md#approvals))
must follow the `session/cancel`. Devin reads one that comes first as "User skipped this tool call",
and the model goes on. After the cancel the turn ends the same way with or without the answer: when
none has come, Devin withdraws the request with `$/cancel_request`, and it ignores a later answer.

Full access is `session/set_mode {modeId: "bypass"}`. Devin stores it with the session, and every
later load keeps it, including one in the user's TUI.

## Settings

Devin checks a value when it is set, without a prompt, and keeps model, effort and mode with the
session, so `send` applies only the values it is given. A session whose stored model the account no
longer offers is the exception: it loads with the default model.

- The model is `set_config_option model`, which accepts exactly the values its options list, mostly
  one variant id per family (`swe-2-high`), and refuses anything else (`E_PRECONDITION`). `devin acp
  --model` is not used: it applies to `session/new` only, matches names loosely and ignores an
  unknown one.
- The effort is `thought_level`. A model change resets it to the family's default, so agent-talk
  sets it after the model, and after a model change applies again the effort it has recorded for the
  session.
- `models` lists the options of a `session/new` in a temporary directory, without a prompt, which
  leaves a lock file but no session row. `devin models list` can show models that ACP refuses, and
  does not tell which variant stands for a family. The list depends on the user's account and can
  shrink to a few models. Efforts are left empty: `thought_level` describes only the session's
  current model, and some models do not offer it.

## Caller identity

Devin sets no variable that names the session in shell commands or MCP server environments, and
sends no session in `tools/call` `_meta`. It imports MCP servers from other agents' configuration
(`~/.claude.json`), so every Devin session starts `agent-talk mcp` when the user registered it
there. Such a caller is `unknown`, or attributed to the agent whose variable Devin inherited, unless
it is pinned ([behaviour.md](../behaviour.md#provenance-and-hops)).

## Limitations

- `fork` is not offered. Devin has no documented method for it, but its ACP extension
  `_cognition.ai/revert/forkFromStep` can copy a whole conversation when given the chain's last node
  as `targetNodeId`, without a model call and also while another process holds the source
  (3000.18.13). agent-talk does not use it yet. Given a `stepId` instead, the copy ends before that
  step's prompt.
- agent-talk does not join sessions a daemon holds. Sending, cancelling and approvals through the
  daemon are unverified.
- A turn killed before a cancel could mark it leaves only its user node. A reader without the lock
  cannot tell it from a running turn, nor from one that ended without a final reply.
- Nobody can answer a pending approval on the user's session while agent-talk's child holds the
  lock. `send --wait` waits for its deadline and then cancels the turn; `send` without `--wait`
  observes until it is interrupted; an MCP call with `wait=false` keeps the turn, and the lock, for
  as long as the server runs.
- Each `devin acp` run leaves a log file under `~/.local/share/devin/cli/logs/`, those of `ls`,
  `models` and `wait` included; `models` also leaves a lock file.
- Unverified: errors from the model service over ACP.
