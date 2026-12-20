# Architecture

agent-talk lets a person or an agent send a message to another agent's session and read the
reply, across agents, through each agent's official non-interactive interface. This document
covers how it is built and why. What a caller can rely on is in [behaviour.md](behaviour.md);
how each agent is driven is in [agents/](agents/).

## Scope

In: Codex, Claude Code, OpenCode 2.x, Grok CLI, Antigravity CLI, pi, Devin CLI (local sessions)
and Mistral Vibe; a CLI and a stdio MCP server exposing the same operations; sender attribution
and a hop limit for agent-to-agent traffic.

The agents update themselves, so agent-talk targets their current versions and keeps no
workarounds for older ones. Each agent's document names the version it was verified on.

Out: a daemon of agent-talk's own, a GUI, PTY or terminal scraping, remote hosts, worktree
management, approving tool calls on anyone's behalf, and anything undocumented or that
impersonates an interactive user. agent-talk deletes no session, conversation or agent file, on
any agent.

## Principles

1. **Native only.** Agent protocols and CLI flags as the agent offers them. No terminal
   injection, no writing to another process's stdio, no binary patching, no edits to agent
   configuration.
2. **Observations gate operations, rechecked when the operation runs.** Each session carries
   observations ([behaviour.md](behaviour.md#sessions)); a refusal names the observation that
   blocks it.
3. **Declare the limits.** `agent-talk status` reports what the installed CLI and the running
   daemon or service can do. An unsupported case fails with a stable error code, never a silent
   downgrade.
4. **The user's install and login.** Same binaries, accounts and permission defaults, unless the
   caller asks for full access.
5. **Thin.** Normalize only conversation-level events: text, role, phase, turn boundaries,
   approval requests. Everything else passes through as the agent's raw JSON (`read --raw`).
6. **Receipts, not assumptions.** Every mutation returns a receipt stating what was accepted. A
   timeout is an unknown outcome, not a rejection; mutations are never retried automatically.

## Processes and connections

agent-talk runs no daemon. State lives where the agent already keeps it, and each command
connects, acts, observes and exits:

| agent                                                       | who holds the live session           | agent-talk's connection                                   |
| ----------------------------------------------------------- | ------------------------------------ | --------------------------------------------------------- |
| Codex                                                       | shared app-server daemon             | per command: connect, subscribe, act, observe, disconnect |
| OpenCode                                                    | `opencode serve --service`           | per command: HTTP, plus SSE while observing               |
| Grok, leader live                                           | shared leader process                | per command: a `grok agent --leader stdio` child (ACP)    |
| Claude, Grok without leader, Antigravity, pi, Devin (owned) | nobody between turns; files on disk  | one agent child per mutation                              |
| Vibe (owned)                                                | nobody between turns; Vibe's store   | one `vibe-app-server` child per command, reads included   |
| Claude, Grok, Antigravity TUI (foreign)                     | the user's terminal process          | read-only                                                 |
| Devin TUI, `-p` or ACP client (foreign)                     | that process, under Devin's own lock | read-only while it runs                                   |
| Vibe TUI, `-p` or ACP client (foreign)                      | that process, under Vibe's lease     | read-only while it runs                                   |
| pi TUI (foreign)                                            | the user's terminal process          | undetectable; a send branches the session                 |

"Owned" means agent-talk started the session. It records creation, not exclusive access: the
user can open an owned session in their own client.

**No daemon of agent-talk's own.** The agents already run the shared processes that hold live
sessions. A second daemon would add installation, pid and version-skew problems for state that
fits in SQLite. The one long-lived process is `agent-talk mcp`, which the calling agent starts
and stops like any MCP server; the Grok, Devin and Vibe turns it keeps after their call returned
live there ([behaviour.md](behaviour.md#mcp-server)).

**Agent multi-client processes are joined, never started.** The Codex daemon, the OpenCode
service and the Grok leader are used when they are live; otherwise agent-talk takes the agent's
single-process path or refuses. Starting and stopping them is the user's decision, since they
outlive the command and carry the user's configuration.

**One child per mutation where the agent has no shared process.** Claude, Antigravity and pi run
one agent CLI process per `new` or `send`, which runs the turn and exits; its stdout goes to a
run log that the command tails and later commands read. Grok in direct mode and Devin run an ACP
child, and Vibe an app-server child, that holds the session only while it lives, so their turns
need agent-talk's connection until they end.

## Local state

`~/.agent-talk/store.db` (SQLite) holds what agent-talk itself knows, and no connection state:

- the intent of every message, written before anything is sent, with its sender and hop depth;
- its receipt;
- the sessions agent-talk started and their settings;
- the agent children it spawned, by pid, which is how a later command tells an agent-talk run
  from a foreign writer;
- every approval request seen, and what happened to it;
- the receipts whose turn `stop` interrupted through an agent-talk process: the request to the
  command that holds the turn, or the record of a signal to an agent child
  ([Adapters](#adapters)).

**Session locks.** Claude, Grok in direct mode, Antigravity and pi have no lock between
processes: a second writer forks or overwrites the conversation. agent-talk therefore takes an OS
file lock in `~/.agent-talk/locks/` for the length of a command, and refuses to write while the
agent's own liveness marker shows another process holding the session. The lock is released at
process exit and never inherited by an agent child; a child that outlives its command is tracked
by pid instead. pi has no liveness marker, so only agent-talk's own children are refused there.
Devin and Vibe each enforce a lock of their own, so agent-talk takes none and maps the agent's
refusal to its error codes.

**Run logs.** The children of Claude, Antigravity and pi write their stdout to a run log per
receipt in `~/.agent-talk/<agent>-runs/`, which is how `wait` finds the outcome of a turn after
the sending command exited.

**Child environment.** Agent children get the user's environment minus `AGENT_TALK_CALLER` and
the agents' session variables. Otherwise the agent would pass them on to its own shells and MCP
servers, and messages from the child session would be attributed to agent-talk's caller.

## Code structure

agent-talk is a single Rust binary: agents call it many times per session, so startup time
matters, and one artifact per platform keeps installation simple.

| module                | responsibility                                                                          |
| --------------------- | --------------------------------------------------------------------------------------- |
| `main.rs`             | CLI front-end: arguments, sender from the shell environment, human output, exit codes   |
| `mcp.rs`              | MCP front-end over stdio: tools, sender from `_meta` or the environment, kept turns     |
| `ops.rs`              | the operations, independent of front-end: handles, hop limit, settings, dispatch        |
| `model.rs`            | agent-neutral types and error codes                                                     |
| `store.rs`            | `store.db`                                                                              |
| `agents/mod.rs`       | the adapter interface, request types, provenance header                                 |
| `agents/lifecycle.rs` | receipt and approval lifecycle, observation bounds (deadline, signals), stop requests   |
| `agents/history.rs`   | read paging; remote history shared by Codex and OpenCode                                |
| `agents/acp.rs`       | an agent child speaking JSON-RPC over its stdio: ACP for Grok and Devin, Vibe's own     |
| `agents/child.rs`     | agent CLI children: environment, version, session lock, run logs, the stop signal       |
| `agents/decode.rs`    | tolerant field decoders                                                                 |
| `agents/<agent>/`     | one adapter per agent                                                                   |

`tests/live.py` is the regression harness against the real agents
([tests/README.md](../tests/README.md)); `skills/agent-talk/` is the skill that teaches agents
the CLI.

## Adapters

**Shared lifecycle, separate observe loops.** The receipt and approval lifecycle is
agent-talk's semantics, not an agent's, so it is implemented once, in `agents/lifecycle.rs`. That
includes an agent child that failed to spawn or exited before taking the message: its receipt is
`rejected` whatever the error, since nothing ran. An adapter supplies discovery, submission, the
event source, history lookup and message normalization, and keeps its own observe loop, because
what proves a turn ended differs between agents: the `turn/completed` event on Codex, a re-read of
history on OpenCode, the child and its run log on Claude, Antigravity and pi, the
`session/prompt` response on Grok and Devin, the `turn/completed` notification on Vibe. A generic
event-loop driver would hide those differences behind mode flags.

**Turn ids come from the agent or from agent-talk's own client id**, never made up from text, so
a turn found later is the turn that was sent. Where the agent stores a client-chosen id with the
message, agent-talk sets one; otherwise it takes the id the agent reports at acceptance.

**Subscribe before submit.** On agents with an event stream (Codex, OpenCode, Grok, Devin,
Vibe), a command that observes the turn subscribes before it submits, so no event of the turn is
missed.

**No tight polling.** Observation uses the agents' event streams. agent-talk polls only where no
event source exists: session files of turns it is not running, its own run logs, and the few
agent states that have no event (each adapter's doc names them).

**Stopping follows who holds the turn.** `stop` ([behaviour.md](behaviour.md#stopping)) uses the
interrupt that reaches the process running the turn:

- a shared agent process (Codex daemon, OpenCode service, Grok leader) takes the agent's
  interrupt request from any client, so `stop` connects and sends it;
- a turn on an agent-talk command's own connection (Grok in direct mode, Devin, Vibe) can only
  be cancelled on that connection. `stop` writes a request to `store.db`, which the holding
  command polls once a second, since the store is the only channel two agent-talk processes
  share. That command sends ACP's `session/cancel`, or Vibe's `turn/interrupt`, and settles the
  receipt as at any end of the turn;
- a detached agent child (Claude, Antigravity, pi) gets the signal its CLI treats as an
  interrupt, unless its run log already shows the end of the turn. The stop is recorded in
  `store.db` before the signal, because a CLI signalled early in a turn can exit without its end
  event, and that run is then `interrupted` instead of `unknown`.

In the last two cases the child is known by its recorded pid, which may have been reused, so
`stop` acts only when the process has run as long as the record is old (`ps` elapsed time). It
returns once the child has exited and the session lock is free, and takes no session lock
itself, since it writes nothing to the session. A child whose run log already shows the end of the
turn is not waited for: it may run on for background work
([behaviour.md](behaviour.md#stopping)).

**History is paged to the answer.** `read` and turn lookup follow the agent's cursor, newest
first, until the page is full, the turn is found or history ends, because the wanted turn is
usually recent.

## Decoding agent records

Agents change their record formats between versions, and a field written differently must not
cost a record, a listing or the end of a turn. Records and events are decoded into small structs
where their shape is stable or a decoding failure must be an error, such as the ids that
correlate a response or a record with agent-talk's own request. A record read for a few fields
whose shape must be tolerated stays `serde_json::Value` with accessors, as do payloads agent-talk
only passes through.

The tolerance rules apply either way:

- a field that does not fit reads as absent or as its default and never drops its record (in a
  struct, through `agents/decode.rs`);
- an odd list entry is skipped on its own;
- a listed session, model or request without the id that addresses it is skipped;
- the raw record is kept, for `read --raw` and error data;
- content that is not recognized never counts as the end of a turn.
