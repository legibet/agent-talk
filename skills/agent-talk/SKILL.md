---
name: agent-talk
description: Message other agents (Codex, Claude Code, OpenCode, Grok, Antigravity, pi, Devin) through the agent-talk CLI. Use it to hand one a task, ask it a question or for a review, follow up in an existing session, read what a session did, or stop a turn you started.
---

# agent-talk

agent-talk sends messages to other agents' sessions on this machine and reads their replies.
The agent names are `codex`, `claude`, `opencode`, `grok`, `antigravity`, `pi` and `devin`. A
session is identified by a handle, `<agent>:<id>`, returned by `new` or `ls`. Every command accepts
`--json` for structured output.

## Start a session

```sh
agent-talk new <agent> "<prompt>" --cwd <directory> --full-access --wait
```

The session starts in `--cwd`, or the current directory if omitted. It does not inherit your
conversation history, so the prompt must include the task and any context it needs from this
conversation.

`--full-access` lets the session edit files, run commands and use the network without approval
prompts. On OpenCode, tools the user's permission rules deny stay denied; on Grok, commands under
the user's `ask` rules still ask and are declined. Without it, the agent's own permission
settings apply. Sessions created by agent-talk
run unattended: actions that require approval are denied by the agent or declined by agent-talk.

`--model <id>` and `--effort <value>` select the model and reasoning effort; omitted options use
the agent's defaults. `agent-talk models <agent> [query]` lists model IDs and their accepted effort
values. The optional query filters IDs by substring.

Codex requires its app-server daemon to be running. OpenCode requires its background service,
which an open OpenCode client also provides. agent-talk connects to these services without
starting them. `agent-talk status` reports which agents and operations are available.

## Continue a session

```sh
agent-talk ls --cwd <directory> --agent <agent>
agent-talk send <handle> "<text>" --wait
```

`ls` lists matching sessions with their handles, states and message previews. Omit `--agent` to list
all seven agents. `send` continues the selected session with its history, including sessions created
outside agent-talk. Sessions created by agent-talk keep their model, effort and `--full-access`
setting on later sends, and `send --model`, `--effort` and `--full-access` set them from that
message on, also when the user changed them in their own client. These options are refused on
sessions created outside agent-talk and together with `--steer`. On Codex such a send is refused
while a turn is running, and full access cannot be given to a Grok session held by its leader.

On Codex, OpenCode and Grok through a live leader, `send` queues a message after the current
reply. `--steer` adds it to the running turn, where the agent reads it at its next step, and
`--wait` then returns when that turn ends. On an idle session, `--steer` starts a turn like any
send. Other agents refuse a send while a turn runs, with or without `--steer`.

A session open in another client accepts messages when that client shares it with agent-talk: a
Codex TUI attached to the shared app-server daemon (one started with `--no-daemon` or most `-c`
overrides runs on its own), any OpenCode client, or a Grok TUI started with `--leader`. Other live
clients, including Claude Code, Antigravity and Devin TUIs, cause `E_FOREIGN_LIVE` until they
release the session. A Devin session in its default `normal` mode or in `autonomous` mode is refused
with `E_UNSUPPORTED`, open or not; read and wait still work. A pi TUI cannot be detected, so a
`send` to a session it has open is not refused. Until the user reopens the session there, the TUI
does not show the message, and its next message starts a branch beside it. Every pi run continues
the newest branch, so a later `send` continues from the TUI's messages, without the turn sent
before. In sessions created outside agent-talk, agent-talk leaves approval requests for the user to
answer.

Antigravity releases a session when the user switches away with `/new`, but keeps it in memory.
Returning to it with `/resume` overwrites messages that agent-talk added in the meantime. A client
that drives Antigravity through `agy acp` cannot be detected: a `send` to a session it has open is
not refused and can overwrite that client's messages.

## Wait for the result

`new --wait` and `send --wait` wait for the turn to end and print its status and reply, along with
the session handle and receipt. Turns can take minutes. Use a background job or a shell execution
timeout longer than `--timeout <seconds>`, which defaults to 600 seconds.

For parallel work, run `new` and `send` without `--wait`. These return once the message is
accepted, with a handle and receipt. Use that receipt to retrieve the result:

```sh
agent-talk wait <handle> --receipt <receipt-id>
```

If the turn has finished, `wait` returns its result immediately. Otherwise, it waits up to 600
seconds by default; `--timeout <seconds>` sets a different limit.

Grok and Devin run the turn to its end even without `--wait`. For parallel work with them, run
each command as a separate background job and keep `--wait` to include the reply in its output.

Exit code 0 can still accompany a failed turn. The turn status reports `completed`, `failed`,
`interrupted` or `unknown`; a reply from an unfinished or failed turn may be partial. Each
`approval declined`, `approval denied` or `approval cancelled` line identifies an action that did
not run. When such an action stopped the agent, the turn can report `completed` with no reply.
On OpenCode, one reply can cover several queued messages; `read` shows the conversation
containing them.

Exit code 3 means a timeout or an interrupt (Ctrl-C, or SIGTERM when a background job is
stopped) left the outcome unknown. Use the receipt printed with the error to check the result
with `wait`; resending may duplicate the message. If `new` did not print a handle, `ls`
identifies sessions it created with `origin=agent-talk`. Grok without a leader and Devin cancel
the turn when the command times out or is interrupted, and approval requests it left waiting for
the user are then cancelled too (`approval cancelled`, `state: waiting`); `wait` reports how that
turn ended and does not restart it. A Grok `--steer` receipt that joined a running turn and was
left before that turn was seen cannot be waited on; `read` the session to find the turn.

Exit code 2 reports a refused request with an `E_*` code and an explanation of the cause. Exit
code 4 reports a transport failure, which can occur before or after delivery. If the error
includes a receipt, use it with `wait` to check the outcome after restoring connectivity. A
sandbox can block access to an otherwise running local socket or service.

## Stop a turn

```sh
agent-talk stop <handle> --receipt <receipt-id>
```

`stop` interrupts a running turn that a message sent with `new` or `send` started. Use it when
the work should not go on. When it should go on with new information, use `send --steer`
instead, where the agent has it. To replace a request, stop its turn, then `send` the corrected
one to the same session; the send is accepted as soon as `stop` returns. Nothing is rolled back:
the session keeps its history and the turn's file edits, so the corrected request can build on
them or say what to revert.

A `--wait` command that is still running has printed no receipt, and ending the command leaves
its turn running (Grok without a leader and Devin cancel it). Name the turn by its id instead:
`agent-talk read <handle> --json` lists the newest messages, and the prompt you sent carries the
`turn_id` of your turn. `agent-talk stop <handle> --turn <turn-id>` stops it, and the waiting
command returns it as interrupted. A message that is still queued is not listed yet. While a
`new --wait` is still running, `ls` lists its session with `origin=agent-talk`.

`stop` prints the turn as `wait` does, normally with status `interrupted`. A turn that had
already ended is printed as it ended, for example `completed` with its reply. `stop` is refused
with `E_PRECONDITION` for a turn that the user's own client started, even when your message was
steered into it, and for a message still queued behind another turn, which stays queued and runs
later. On Codex, a shell command that the interrupted turn started runs on until it exits. If
the agent has not ended the turn within 30 seconds, `stop` exits with code 3; `wait` with the
same `--receipt` or `--turn` then reports the outcome.

## Read session history

```sh
agent-talk read <handle>
```

`read` returns the newest prompts and final replies, oldest first. `--limit <count>` sets the
number of messages. Pass the returned cursor to `--cursor <cursor>` for the preceding page.
`--all` includes tool calls and intermediate text.
