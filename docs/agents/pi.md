# pi

agent-talk runs one `pi --mode json` process per `new` or `send` and reads pi's session files for
history, listings and the turns it is not running. pi has no shared process to join and no marker
of a live one. Headless runs were rechecked on pi 1.11.0 and concurrent TUI writes on 1.10.0.

## Interface

`new` runs `pi --mode json --session-id <uuid>`, `send` runs `pi --mode json --session <file>`.
The prompt goes on stdin, which agent-talk then closes: pi reads piped stdin to EOF as the prompt,
so the text never meets argument parsing (`@file`, options). stdout is JSONL events, written to the
run log ([architecture.md](../architecture.md#local-state)); the process runs the turn to
`agent_settled` and exits, with status 0 even when the turn failed.

`--mode rpc` is not used. What it adds, steer and abort, is reachable only on the stdin of the
process that runs the turn, never from a later command, and closing that stdin aborts the turn, so
the process could not outlive the command that started it.

## Sessions and history

- Files are `<agent dir>/sessions/--<cwd>--/<timestamp>_<id>.jsonl`, the agent dir being
  `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. A pi process started with `--agent-dir <dir>`, the
  flag form of the variable, keeps its sessions under that dir, which agent-talk does not see. The
  timestamp has no `_` and an id may contain one, so the id is everything after the first `_`. Ids
  are unique per directory only; a handle whose id exists in two directories is refused
  (`E_PRECONDITION`).
- `--session <path>` opens the file in place and runs in the directory its header records.
  `--session <id>` is not used: an id found only in another project's directory makes pi ask on
  stdin whether to fork, and json mode would read the prompt as the answer.
- `--no-session` starts a new in-memory session even when `--session <path>` is also given.
- `fork` is `new`'s command with `--fork <source file>` beside `--session-id <new id>`, run in
  the directory the source's header records. The source is named by its file because pi matches
  an id partially and across projects. pi reads that file only, whoever holds the session, and
  writes a file with a new header and every entry of the source, all branches, under the same
  entry ids, so copied turns keep their ids. Model, thinking level and name come with the
  entries; `--model`, `--effort` and `--name` append new ones. A turn the source is still running
  is copied as last written, without its result. pi writes the fork's file before it resolves
  `--model`, so a fork refused for an unknown model leaves a session with the copied history and
  no new message.
- A custom session directory (`--session-dir`, `PI_CODING_AGENT_SESSION_DIR`, the `sessionDir`
  setting) is a flat layout agent-talk does not read. While the variable or the setting names one,
  every operation but `models` is refused (`E_UNSUPPORTED`), and `status` names the directory. A
  `--session-dir` given to another pi process is not visible to agent-talk.
- Entries form a tree (`id`, `parentId`); on load pi takes the file's last entry as the leaf. The
  live branch is the newest entry's ancestry; `read` and turns read from the file follow it, and
  `wait` refuses a turn off it (`E_PRECONDITION`) unless agent-talk ran the turn and its run log
  holds the end. Steer and follow-up messages are plain user entries, so they read as prompts of
  their own.

## Writers and liveness

pi has no lock between processes and no marker of a live process, and it reads a session file
only when it opens the session (at start, or `/resume` in a TUI): until then a process holding a
session, a TUI included, does not see entries another process appends, its next entry (a message,
or a model or thinking-level change) hangs off its own leaf, and the next load follows the file's
last entry. agent-talk takes its session lock ([architecture.md](../architecture.md#local-state))
and refuses a send while a pi process it started still runs the session (`E_LOCKED`). A session
open in a TUI cannot be told from an idle one, so a send to it is not refused
([Limitations](#limitations)). `ls` reports `loaded: yes` while an own run lives, else `unknown`.

## Sending and turn end

- **Turn id.** The id of the user message's entry. pi appends the entry before it writes the user
  `message_end` event, so the receipt is accepted at that event and the entry found by its
  `message.timestamp` and text.
- **No queue, no steer.** A send while an own run lives is `E_LOCKED`, with or without
  `--steer`, because pi takes messages into a running turn only on that process's stdin, which
  agent-talk closed.
- **Own turns** end at `agent_settled`, not at an assistant message without tool calls, since an
  extension can continue a run after one. The status comes from the newest assistant message's
  `stopReason`. While the process lives, `wait` reads only its run log, because the file may hold
  a failed message pi is about to retry.
- **Stop** sends SIGTERM to the pi process. pi then kills the turn's tool processes, writes
  the assistant message with `stopReason: aborted` to the session file and exits within tens of
  milliseconds, without `agent_settled`; `wait` reads the turn from the file as `interrupted`.
  SIGINT is not used: it leaves the tool's process running and loses the partial reply.
- **A process gone without `agent_settled`** that never took the message leaves the receipt
  `rejected` with pi's stderr (an unknown `--model` exits so, before any file exists but a
  fork's). One that took it is read from the file; when the file does not end the turn, it is `failed` if the
  sending command saw an unsuccessful exit status, else `unknown`.
- **From the file**, best effort, a turn ends at the first assistant entry on the live branch
  without tool calls, skipping one that a later `context_edit` hides (how pi's auto-retry leaves a
  failed message), or `unknown` at a later user message.
- No `duration_ms`: pi stamps an assistant message when its request starts, and its
  `durationMs` is the length of that one request, not of the turn.

## Approvals

None. Tools run with the process's rights, and extension dialogs resolve to their defaults in json
mode without blocking. `--full-access` changes nothing and is recorded as given.

## Settings

A resumed session restores its model and thinking level from the file, so `send` passes
`--model` and `--thinking` only when it is given them. Later loads, the user's included, keep the
change, and a model or level the user set in their own client stays until a send changes it.

- **Model** (`--model provider/model`): a resumed session takes the model of its newest model
  change or assistant message.
- **Effort** (`--thinking`): a resumed session takes the level of its newest thinking-level entry,
  clamped to the model's levels, and a run whose level differs from that one writes a new entry.
  The level pi records is the model's own mapping of the one asked. An invalid level is only a
  warning.
- `models` reads the table of `pi --list-models` (every model of every provider with credentials)
  as `provider/model`, with pi's thinking levels as efforts for reasoning models.

## Caller identity

pi sets `PI_SESSION_ID` for each shell command of its `bash` tool
([sender order](../behaviour.md#provenance-and-hops)). MCP servers get pi's own environment with
no session variable, and `tools/call` `_meta` carries no session, so a message a pi session sends
through `agent-talk mcp` has no sender unless the server is pinned with `--caller`.

## Limitations

- A send to a session open in a TUI branches the conversation: until the user reopens the
  session there (`/resume`), the TUI shows neither the message nor its reply, and its next entry,
  a message or a model or thinking-level change, starts a branch beside them. A send while the
  TUI runs a turn hangs off that turn's newest entry, often a tool call whose result the TUI
  writes later beside the send. Whichever process writes last decides the branch the next load
  continues, so a turn agent-talk sent can drop out of the session's context.
  agent-talk cannot continue its own branch instead: that needs moving the leaf, which only the
  TUI user (`/resume`, then `/tree`) and extensions (`navigateTree`) can do.
- Turn ends read from the file are best effort: no marker separates a running turn from one whose
  process died, and a steer message reads as a new prompt.
- A custom flat session directory is not read; nobody has asked for it.
