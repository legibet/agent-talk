---
name: agent-talk
description: Message local sessions of Codex, Claude Code, OpenCode, Grok, Antigravity, pi, Devin and Vibe through the agent-talk CLI. Use it to delegate a task or review, continue, fork or steer an existing session, read what a session did, or stop a turn you started.
---

# agent-talk

agent-talk sends messages to other agents' sessions on this machine (`codex`, `claude`, `opencode`,
`grok`, `antigravity`, `pi`, `devin` and `vibe`) and reads their replies. A session is identified by
a handle, `<agent>:<id>`, returned by `new`, `fork` or `ls`. Every command accepts `--json`; run
`agent-talk <command> --help` for full options and defaults.

## Start a session

```sh
agent-talk new <agent> "<prompt>" --cwd <directory> --wait
```

The session does not inherit your conversation history, so `<prompt>` must include the task and any
context it needs from this conversation.

Sessions started by agent-talk run unattended: actions that ask for approval are denied by the agent
or declined by agent-talk. Pass `--full-access` when the task needs file edits, shell commands or
network access that would otherwise require approval; omit it when the agent's non-interactive
defaults suffice, such as read-only reviews or questions. On OpenCode and Antigravity, what the
user's permission rules deny stays denied even with `--full-access`; on Grok, commands under the
user's `ask` rules still ask and are declined. pi never asks: its tools run unrestricted with
or without `--full-access`.

Model and effort IDs use each agent's own format (such as `provider/model` on OpenCode and pi), and
some agents reject an invalid value only when the turn runs. Claude and pi ignore an invalid effort
without telling you, and pi can run another model for an unknown model ID. Check
`agent-talk models <agent> [query]` when you need valid IDs or effort levels (Devin lists models
with empty efforts).

Codex requires its app-server daemon to be running. OpenCode requires its background service, which
an open OpenCode client also provides. agent-talk connects to these services without starting them.
`agent-talk status` reports which agents and operations are available.

## Continue a session

```sh
agent-talk ls --cwd <directory> --agent <agent>
agent-talk send <handle> "<text>" --wait
```

`send` continues the selected session with its history, including sessions created outside
agent-talk. Sessions started by agent-talk keep their model, effort and `--full-access` settings on
later sends. Pass `--model` or `--effort` on `send` to change them (or to restore them after the
user changed them in another client), and `--full-access` to enable full access on a session started
without it; full access cannot be turned off. These options are refused on sessions created outside
agent-talk and together with `--steer`; Codex also refuses them while a turn runs, and Grok refuses
`--full-access` on a session its leader holds. On OpenCode they also apply to a turn already
running.

While a turn is running in the session:

- Plain `send` queues the message after the current reply on Codex, OpenCode and Grok sessions
  held by a live leader; other agents refuse `send` while a turn runs.
- `send --steer` delivers into the running turn at its next step, and `--wait` returns when that
  turn ends (Codex, OpenCode, Grok session in a live leader). Use it for progress, a blocker or an
  answer the running work needs, since a queued message is not read until the current reply ends,
  which can be the end of a long task. When the session is idle, or the running turn or OpenCode
  reply finishes before delivery, `--steer` starts a new turn instead; if sent without `--wait`,
  wait on the steer's receipt too when you need its result.
- `stop` interrupts work that should not continue, keeping history and file edits so a corrected
  `send` can follow (see [Stop a turn](#stop-a-turn)).

A session open in another client accepts messages when that client shares it with agent-talk: a
Codex TUI on the shared app-server daemon, any OpenCode client, or a Grok TUI using the leader.
Other live clients, including Claude Code, Antigravity, Devin and Vibe TUIs, cause `E_FOREIGN_LIVE`
until they release the session, and user-started Devin sessions in `normal` or `autonomous` mode are
refused with `E_UNSUPPORTED`. In user-started sessions, agent-talk never approves requests: shared
services leave prompts for the user, while headless Claude and Antigravity runs and Vibe deny
unapproved actions themselves. On a user-started Devin session, pass `--wait` so an unanswered
prompt eventually times out instead of holding the session lock.

Some active clients cannot be detected, so `send` to a session they hold is not refused:

- A pi TUI does not show appended messages until the user reopens the session with `/resume`, and
  its next message starts a branch beside them. Later runs continue whichever branch wrote last,
  which can drop agent-talk's turn from context.
- Antigravity releases a session when the user switches away with `/new` while keeping it in
  memory; returning to it with `/resume` overwrites messages agent-talk added in the meantime.
  Non-TUI writers such as `agy acp`, `grok -p` and direct `grok agent` also hold no lock.

## Fork a session

```sh
agent-talk fork <handle> "<prompt>" --wait
```

`fork` starts a new session from a copy of `<handle>`'s history and sends `<prompt>` (`codex`,
`claude`, `opencode`, `grok`, `pi` and `vibe`; `E_UNSUPPORTED` on `antigravity` and `devin`). Use it
when a side question, an alternative approach or parallel follow-ups need context the session has
already built without adding turns to the source session.

The source session is only read, so it can belong to the user or (except on Vibe) be open or have
a turn running; Vibe refuses a source open in any process (`E_FOREIGN_LIVE` or `E_LOCKED`) and
copies messages without tool calls. Vibe also refuses a source whose turn a dead process left
unfinished, although it reads as idle; a `send` to the source ends that turn, and the fork then
works. An unfinished turn in the source is copied only up to what was already saved and does not
continue in the fork; wait for it to finish first if the fork needs its result.

The fork is an unattended session started by agent-talk in the source's working directory, on the
same files (only the history is copied), with its own handle for `send`, `wait` and `stop`. It does
not inherit `--full-access` from the source, nor model and effort on Codex (`agent-talk fork --help`
lists per-agent defaults).

## Wait for the result

`new`, `fork` and `send` with `--wait` wait for the turn to end and print its status and reply.
Turns can take minutes, long tasks an hour: set `--timeout <seconds>` (default 600) to cover the
turn, and run the command as a background job or under a shell execution timeout longer than that.

For parallel work, run `new`, `fork` or `send` without `--wait` to get a handle and receipt once
the message is accepted, then retrieve each result:

```sh
agent-talk wait <handle> --receipt <receipt-id>
```

When starting or queueing a turn on Grok, Devin or Vibe, `new`, `fork` and `send` run until the turn
ends even without `--wait`, and include the reply only with `--wait`. For parallel CLI work with
them, run each command as a separate background job with `--wait`.

Nothing notifies you when a turn ends. Before ending your own turn, have a `wait` running or
returned for every receipt whose result you still need. A turn that leaves background work running
(OpenCode background subagents or shells, Claude background commands) ends at its own reply without
waiting for that work. Once the background work finishes, its result joins the turn running at that
moment (OpenCode) or starts a separate turn shown by `read` (while that reply is still running,
`read --all --json` shows the runtime entry's `turn_id` for `wait --turn`); on Claude, the session
stays `E_LOCKED` for `send` until the background work exits.

Exit code 0 can still accompany a failed turn. The turn status reports `completed`, `failed`,
`interrupted` or `unknown`; a reply from an unfinished or failed turn may be partial. Vibe keeps a
status only for a session's latest turn, so an earlier turn reports `unknown` with its reply. Each
`approval declined`, `approval denied` or `approval cancelled` line identifies an action that did
not run. When such an action stopped the agent, the turn can report `completed` with no reply.

Exit code 3 means a timeout or an interrupt (Ctrl-C, or SIGTERM when a background job is stopped)
left the outcome unknown; exit code 4 reports a transport failure, which can occur before or after
delivery. Resending may duplicate the message, so check the outcome first: pass the error's receipt
to `wait --receipt` when present, or use `ls --json` (`owned: true` marks sessions `new` or `fork`
created) and `read` when no receipt was printed. When `new`, `fork` or `send` times out or is
interrupted, Grok outside a leader, Devin and Vibe cancel the turn, whereas other agents leave it
running. On Antigravity, if the timeout reports a reply in the transcript, use `read` to inspect
it before waiting again. Background work can still change the answer.

If an accepted Grok `--steer` receipt lacks the joined turn ID, use `read` to check the reply.
A sandbox that blocks local sockets, localhost HTTP or agent-talk's state directory
(`AGENT_TALK_HOME`, default `~/.agent-talk`) can cause `E_TRANSPORT` or `E_NO_DAEMON` even when
the service is running.

## Stop a turn

```sh
agent-talk stop <handle> --receipt <receipt-id>
```

`stop` interrupts a running turn that an agent-talk message started and prints it as `wait` does,
normally `interrupted`, or as it ended if it had already finished. Once `stop` succeeds, the
session keeps its history and file edits, and a corrected `send` can follow at once (unless an
already-ended Claude turn still has background work holding `E_LOCKED`). `stop` is refused with
`E_PRECONDITION` for active turns started in the user's client (even when steered into) and for
messages still queued behind another turn. On Codex, `stop` can wait a few seconds for a newly
started turn's prompt to appear in history, and background terminals started by the turn keep
running. On OpenCode, the interrupt targets the session rather than a turn ID, so if the named turn
finishes while `stop` runs, a turn starting right behind it can be interrupted instead. If `stop`
has not finished within 30 seconds, it exits with code 3; follow up with `wait` using the same
`--receipt` or `--turn`.

A `--wait` command that is still running has not printed a receipt yet, and ending the command
leaves its turn running on most agents. Name the turn by its ID instead: `agent-talk read <handle> --json`
lists the newest messages, and your prompt carries the `turn_id` once its turn has started
(`agent-talk stop <handle> --turn <turn-id>`). Queued messages are not listed yet, and on Grok wait
until `turn_id` is no longer `line-<n>`. While `new --wait` or `fork --wait` is still running, `ls`
marks its session with `origin=agent-talk` (`owned: true` in `ls --json`).

## Read session history

```sh
agent-talk read <handle>
```

`read` prints the newest prompts and final replies, oldest first. Pass `--all` to include
commentary, tool calls and runtime messages when inspecting what a session did or why a turn failed
or ended without a reply, and `--json` when you need message metadata such as `turn_id` and `from`.
Use a small `--limit` for long replies or tool logs. On OpenCode, `--all` shortens long background
shell and Code Mode output to its start and end; add `--raw` when you need the full records.

## JSON output

- `ls`: `{sessions, next_cursors, errors}`. A session has `handle`, `cwd`, `name`, `preview`,
  `state`, `owned` and `observations` (`history`, `loaded`, `origin`).
- `read`: `{handle, messages, next_cursor}` (or `raw` instead of `messages` with `--raw`). A
  message has `turn_id`, `item_id`, `role`, `phase`, `text`, `timestamp`, and `from` where the
  sender is known.
- `new`, `fork`, `send`, `wait` and `stop`: `{handle, receipt, turn, approvals}` (plus `from` on
  `new`, `fork` and `send`). `receipt.receipt_id` is the ID `--receipt` takes. `turn` (`turn_id`,
  `status`, `final_text`, `error`) is present on `wait`, `stop` and `--wait`, and null otherwise.
  Check `turn.error` for the cause of a failure even when `final_text` contains a reply.
- A failed command (`--json` on stdout): `{error}` with `code` and `message`, plus `error.receipt`
  (`handle`, `receipt_id`), `error.state` and `error.approvals` when present.
