# Claude Code

One `claude -p` process per `new` or `send` runs the turn; history, other processes' turns and
listings come from Claude's transcripts and `claude agents`. Verified on Claude Code 2.1.333;
rechecked TUI turn endings on 2.1.353 and headless runs, background work, permission
denials and writer detection on 2.1.358.
Claude Code updates itself, so behaviour can change under an installation.

## Interface

`claude -p --verbose --input-format stream-json --output-format stream-json`, with `--session-id
<uuid>` for `new` and `--resume <id>` for `send`, in the session's directory. agent-talk writes
one user line carrying its own `uuid` and closes stdin; the process runs the turn to its `result`
event and exits once no work the turn started in the background is left, writing to a run log
([architecture.md](../architecture.md#local-state)).

Claude has no model listing, so `models` returns the aliases and effort levels `claude --help`
names, plus `haiku`, which `--model` accepts: the one model list agent-talk carries itself.

## Sessions and history

- Transcripts are `~/.claude/projects/<folder>/<id>.jsonl`, append-only. `--resume` from another
  directory appends to the original file but runs the turn there, so transcripts are found by id
  in every folder, and `send` runs in the directory recorded at `new`, else the transcript's
  first `cwd`; when that is gone it refuses (`E_PRECONDITION`) rather than run elsewhere.
  `ls --cwd` computes Claude's folder name (the cut of long paths read in Claude's binary).
- The input `uuid` becomes the prompt line's `uuid`, so the turn id is known before the run.
- `fork` is `new`'s command with `--resume <source> --fork-session` beside `--session-id <new
  id>`, run in the source's directory. Claude copies the message chain into a transcript of its
  own, under the same `uuid`s, so copied turns keep their ids. It never writes to the source,
  also while a TUI or another `claude -p` holds it, so no liveness check is made. A turn the
  source is still running is copied as last saved and closed with a synthetic interrupted tool
  result. The fork has the source's model, as any resume has, and its name unless given one;
  effort and permission mode are per process and are `new`'s. agent-talk looks the source's
  transcript up first: Claude answers an unknown source with a `result` and no `init`.
- Turns group by `promptId`. User lines of tool results only, compaction summaries, sub-agent
  lines, local-command bookkeeping (the output line of a `!` command included; its input line is
  the prompt) and interrupt markers start no turn. A meta line starts one only when it carries a
  `turnOrigin`, which Claude puts on a meta line only when it opens a model turn: a sub-agent's
  hand-back, a message posted to the inbox socket, a scheduled prompt. A line with
  `queueTranscriptOnly` starts none, since Claude recorded it without a model turn: a task
  notification whose report the hand-back already delivered, and its companion meta line.
  Runtime input that starts a turn (a task notification, a hand-back) is shown `from: runtime`.
- The live branch is the `parentUuid` chain from the newest line, or from the newest
  `last-prompt.leafUuid` when the newest line does not descend from it; `logicalParentUuid`
  crosses a compaction. Other branches appear only in `read --raw`, and `wait` on a turn there is
  refused. Sub-agent transcripts are not read.
- `ls` adds `claude agents`: `running` while an agent-talk child runs the session or the listing
  says `busy`, `waiting` when it says `waiting`, `idle` when it says `idle` or lists no live
  process for the session, else `unknown`.

## Writers and liveness

Claude has no lock between processes: a `--resume` during another process's turn writes a second
branch, and the next `--resume` follows only the newest `last-prompt` leaf, dropping the other. A
TUI writes that record rarely, so after a `-p` writer joined a TUI's turn the TUI's later turns are
off the resumed branch. agent-talk therefore takes its own lock
([architecture.md](../architecture.md#local-state)) and refuses to send while any live process holds
the session, an idle TUI included: `E_LOCKED` for an agent-talk child, `E_FOREIGN_LIVE` otherwise,
`E_CAP_MISSING` when `claude agents` fails.

`claude agents --json --all`, whose output Claude's docs describe for scripts, lists every live
process (TUI, `-p`, `claude --bg`) with pid and a `status` of `busy`, `waiting` or `idle`; a
`waiting` entry names what it waits for in `waitingFor` (`permission prompt`, `input needed`, …),
which the `E_FOREIGN_LIVE` message repeats. The listing also has ended background sessions, with
a `state` and no pid, so only an entry with a pid is live. `kind` is `interactive` for `-p` too,
so agent-talk tells its own children by its pid records. An entry whose session id or pid has an
unexpected type fails the listing, since a dropped entry could be the writer; an absent one is
accepted.

## Sending and turn end

- The receipt is accepted at the `system/init` that lists agent-talk's input line in
  `user_message_uuids`, or at a `result` without any `system/init`. A process that exits before
  either is rejected with its stderr, unless the transcript has the input line all the same.
  That `init` is not always the first: resuming a session
  whose transcript lists a background command as still running opens with a turn of the
  runtime's own, the notice that the command did not finish, whose `init` lists no input and
  whose `result` has a null `user_message_uuid`.
- A turn agent-talk ran is decided by its run log. It ends at the `result` whose
  `user_message_uuid` is the input line that `init` listed; a `result` before any `system/init`
  (a `--resume` of an unknown session) ends it too. When a failure has no result text,
  `turn.error.message` carries the first entry of Claude's `errors` array, if present.
  If the process exits without that `result`, agent-talk checks the transcript, which Claude
  writes as it runs. If the transcript gives no status, the turn is `failed` when the sending
  command saw an unsuccessful exit, otherwise `unknown`.
- A `send` checks liveness before it looks for the transcript, so a session an agent-talk child
  still runs is `E_LOCKED` even before the transcript exists. Claude has written the transcript
  by the time `system/init` arrives.
- A Bash command a turn started in the background (`run_in_background`) keeps the process alive
  after the turn's `result`, up to `CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS` (10 minutes by
  default). When the work ends, the process
  runs a turn of its own on the work's notification, with a fresh `system/init` and a `result`
  whose `user_message_uuid` is null; `read --all` shows the notification as
  `other` from the runtime and the reply as `final`. agent-talk stops
  observing at the turn's own `result`, so `send --wait`, `wait --receipt` and `read` report the
  same turn. The process still holds the session until it exits, so a `send` is refused with
  `E_LOCKED`. `stop` on the ended turn returns it at once and leaves the process running.
- Other turns are read from the transcript, best effort. The TUI ends a turn with
  `system/turn_duration`, or an interrupt line after Esc. Cancelling a permission prompt
  writes `[Request interrupted by user for tool use]`, which can lack `interruptedMessageId`.
  `-p` writes no duration marker. A turn ends at a marker, a later prompt on the live branch,
  or once no live process holds the session. Without a marker, only a last assistant line with
  `end_turn` gives `completed`. A turn whose last assistant line records a refused API request
  (`isApiErrorMessage`) is `failed`, though the TUI closes it with `turn_duration` too.
  Liveness is checked before the read, so a read after every writer is gone is complete.
- `stop` sends SIGINT to the `claude -p` process, which 2.1.333 handles as the TUI handles Esc:
  within about a second it kills the turn's tool processes, writes `[Request interrupted by
  user]` to the transcript, emits a `result` and exits 0. That `result` has `subtype:
  error_during_execution` and a `terminal_reason` of `aborted_tools` or `aborted_streaming`, so
  a `result` whose `terminal_reason` starts with `aborted` is `interrupted` and any other error
  result `failed`. SIGTERM and SIGHUP end the process without a `result` and without the partial
  reply, hence SIGINT. A SIGINT within about a second of `system/init` leaves no `result`
  either; agent-talk records the stop before the signal and reports that turn `interrupted` too.
  Claude kills the tool's shell, a process group of its own, so the signal goes to the pid
  alone. In the next turn the model sees the interrupted tool call as one the user rejected.
- agent-talk has no steer and no queue for Claude. A running turn's process holds the session, so
  a send is refused as above, with or without `--steer`. A line written to that process's stdin
  would be absorbed into the turn or become the next turn, at Claude's discretion.
- Claude's inbox socket (`messagingSocketPath`, documented for scripts that post into a session)
  can add a message to a running turn from another process, but agent-talk does not use it:
  - The socket sends no acknowledgement and ignores a `uuid` in the posted line, so a post gives
    no turn id and no receipt.
  - The format of a posted line appears only in a `--debug` hint of the binary, not in Claude's
    docs.
  - The model receives the text wrapped as a message from "another Claude session", with a
    notice that the user did not type it, where a sent message is the session's own prompt.
  - A session in bypass mode (agent-talk's full access, a TUI under
    `--dangerously-skip-permissions`) holds such a message by default, and a `-p` process drops
    it at exit.

## Approvals

In `-p`, Claude denies a tool that would prompt and tells the model; nothing pends. Claude reports
a denial live as `system/permission_denied`, with a message giving the reason, and again in the
turn's `result.permission_denials`, with the tool input. agent-talk records each `tool_use_id`
once, from the first report, as kind `permission_denial` with outcome `denied` and the summary
`denied: [tool_use <tool>] <detail>`, the detail being the event's message or the entry's tool
input. `send --wait` and `wait` both read the run log up to the turn's `result`, so they report
the same denials. Live denials count only between the input's `system/init` and the next
`system/init` or the matching `result`. A background sub-agent's notification can start
another turn and trigger its own denial before Claude emits the first turn's `result`.
On sessions it started agent-talk adds `--permission-prompts none`, which also
tells the model not to retry. `--permission-prompt-tool stdio` would block the turn on a
`control_request` until answered, so it is not used. Full access is `--permission-mode
bypassPermissions`.

## Settings

`--resume` restores the newest assistant message's model unless `--model` is given (2.1.292), so
`send` passes `--model` only when it is given one, and the user's TUI follows on its next resume.
Effort and permission mode are not kept (the user's defaults apply again, 2.1.291), so every send to
a session agent-talk started passes them again. `CLAUDE_CODE_EFFORT_LEVEL` silently overrides
`--effort` (2.1.291), so the child runs without it when an effort is passed.

## Caller identity

Every shell command below a session inherits `CLAUDE_CODE_SESSION_ID`, which is why it goes last
in the sender order ([behaviour.md](../behaviour.md#provenance-and-hops)). Claude sets it in each
MCP server's environment to the spawning session, overriding an inherited value. Claude speaks MCP
2026-07-28 without `initialize`; `tools/call` `_meta` has no session id, only
`claudecode/toolUseId`, kept as the caller's `turn`. A TUI keeps its servers through `/clear`,
`/resume` and `/branch`, and they keep the session id of the moment they were spawned, the
startup session unless the user reconnects the server with `/mcp`; shell commands see the
current id.

## Limitations

- Without full access a tool that would prompt never runs: a `control_request` would need an
  answerer, and agent-talk relies on Claude's own denial.
- Other processes' turn ends are best effort, and after `system/turn_duration` `claude agents`
  can still say `busy` while a background agent is pending (the `basis` reports both).
- A message sent through `agent-talk mcp` from a TUI that changed session with `/clear`,
  `/resume` or `/branch` names the session the TUI held when the server was spawned, which may
  have no transcript; reconnecting the server with `/mcp` corrects it.
- A turn that starts a background sub-agent gets its `result` only once the sub-agent has
  finished, so `send --wait` returns then, together with the runtime turn the
  sub-agent's report started. A background Bash command does not delay the `result`. Until then
  the turn is running as far as agent-talk can tell, so a `stop` sends the process SIGINT while
  the sub-agent still works (unverified: whether the sub-agent ends with it).
- Two task notifications delivered together are answered in one model turn, but each starts a
  turn in `read`, the first without a reply (seen on 2.1.330).
- Unverified: the end marker of a TUI turn that fails after a tool call.
