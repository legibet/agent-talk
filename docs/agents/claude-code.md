# Claude Code

One `claude -p` process per `new`, `send` or `fork` runs the turn. History, listings and the turns
of other processes come from Claude's transcripts and `claude agents`. Last checked as a whole on
Claude Code 2.1.358; the TUI and two concurrent writers on 2.1.353, the TUI's session commands, the
inbox socket and what older transcripts show on versions before that. Claude Code updates itself, so
behaviour can change under an installation.

## Interface

- agent-talk runs `claude -p` with stream-json input and output, writes one user line with a `uuid`
  of its own and closes stdin. Claude then runs that turn to its `result` event, and exits once no
  background work of the turn is left.
- Claude has no model listing. `models` returns the aliases and effort levels that `claude --help`
  names, plus `haiku`, which `--model` accepts as well. It is the one model list agent-talk carries
  itself, so it needs a look when Claude Code adds a model family.

## Sessions and history

- **The turn id is the input `uuid`.** Claude keeps it as the `uuid` of the prompt's transcript
  line, so the id is known before the run.
- **Directory.** Transcripts are `<config dir>/projects/<folder>/<id>.jsonl`, the config dir being
  `$CLAUDE_CONFIG_DIR`, else `~/.claude`. `--resume` from another directory appends to the original
  file but runs the turn in the other directory. Transcripts are therefore found by id in every
  folder, and a `send` runs in the directory recorded at `new`, else the first `cwd` of the
  transcript. When that directory is gone the send is refused (`E_PRECONDITION`) rather than run
  elsewhere. `ls --cwd` computes the folder name by Claude's own rule, which is read in its binary
  and not documented.
- **Forking.** `fork` is a `--resume` of the source with `--fork-session` and a new session id.
  Claude copies the messages into a new transcript under the same `uuid`s and does not write to the
  source, even while another process holds it. A turn still running in the source is closed in the
  fork with a synthetic error result for its open tool call. The fork takes the source's model and
  name unless it is given its own. agent-talk looks up the source's transcript first, because Claude
  answers an unknown source with a `result` event, which would count as an accepted message.
- **What starts a turn.** Claude writes much of its own input as `user` lines:
  - Tool results, compaction summaries, local slash commands (`/model`, `/compact`) and interrupt
    markers start no turn; a skill or custom command does. Of a `!` command, the input line is the
    prompt and the output line is not.
  - A meta line (`isMeta`) starts one only with a `turnOrigin`, which Claude sets when the line
    opens a model turn: the report a background sub-agent hands back, a scheduled prompt, a post to
    the inbox socket.
  - A line with `queueTranscriptOnly` starts none, because Claude records it without a model turn: a
    task notification whose report was already handed back, or the notice at a resume that
    background work did not finish.

  The last two rules are observed, not documented: they held in every transcript checked (2.1.330 to
  2.1.333).
- **Live branch.** A transcript can hold several branches (next section). `read` shows the one
  Claude would resume: the `parentUuid` chain of the newest line if it descends from the newest
  `last-prompt` leaf, else the chain of that leaf. `logicalParentUuid` continues it across a
  compaction. Other branches appear only in `read --raw`, and `wait` refuses a turn on one.
- Sub-agents have transcripts of their own, which agent-talk does not read.

## Writers and liveness

Claude has no lock between processes. A `--resume` during another process's turn writes a second
branch, and the next `--resume` follows the newest `last-prompt` leaf and drops the other branch. A
TUI writes that record irregularly, so once a `-p` process has joined a TUI's session, the TUI's
later turns can be missing from what the next resume sees. agent-talk therefore takes a lock of its
own ([architecture.md](../architecture.md#local-state)) and refuses a send while any live process
holds the session, an idle TUI included.

`claude agents --json --all` is the documented way to see those processes. Three properties shape
its use:

- `kind` is `interactive` for a TUI and for `-p` alike, so agent-talk knows its own children by
  their recorded pids.
- Ended background sessions are listed too, without a pid. Only an entry with a pid is live.
- An entry that cannot be decoded could be the process writing the session, so a session id or pid
  of an unexpected type fails the whole listing. Without a listing a send is refused with
  `E_CAP_MISSING`.

A `waiting` process names what it waits for (`permission prompt`, `input needed`), and the
`E_FOREIGN_LIVE` message repeats it.

## Sending and turn end

### Turns agent-talk runs

The run log decides them. One process can run several turns, so events are matched by the input
`uuid`, which `system/init` lists in `user_message_uuids` and `result` repeats in
`user_message_uuid`:

- The receipt is accepted at the `init` that lists the input, which is not always the first.
  Resuming a session with unfinished background work opens with a turn of the runtime's own, whose
  `init` and `result` name no input.
- A `result` before any `init` also accepts the receipt and ends the turn: Claude answers a
  `--resume` of an unknown session that way. If the process exits before either, the receipt is
  rejected with its stderr, unless the transcript has the input line.
- If the process exits after acceptance without the turn's `result`, the transcript decides, since
  Claude writes it as the turn runs. If that gives no status, the turn is `failed` when the sending
  command saw an unsuccessful exit, `unknown` otherwise.

**Background work.** A Bash command the turn left in the background keeps the process alive after
the turn's `result`, until the command ends. Claude then runs a turn of its own on the notification,
which `read --all` shows as input from the runtime. agent-talk stops observing at the `result` of
its own turn, so `send --wait`, `wait` and `read` report the same one. The process holds the session
until it exits, and `stop` on the ended turn leaves it running. Without background work the process
exits about a second after the `result`, so a `send` that finds a process whose turn has ended waits
up to three seconds for the exit before it refuses. A background sub-agent is different:
Claude holds back the turn's `result` until the sub-agent has finished and the turn on its report is
over ([Limitations](#limitations)).

**Stopping** sends SIGINT, which Claude handles as the TUI handles Esc: it kills the tool processes,
records the interrupt in the transcript and emits a `result` whose `terminal_reason` starts with
`aborted`, which reads as `interrupted`. SIGTERM and SIGHUP end the process without a `result`, and
SIGTERM loses a reply that is still being written. Claude stops the tool's shell itself, so the
signal goes to the `claude` process alone, not to its process group. A SIGINT about a second into
the turn once left no `result` (2.1.332), which is why a turn whose stop was recorded is
`interrupted` in that case too. In the next turn the model sees the stopped tool call as one the
user rejected.

**No steer and no queue.** The process of a running turn holds the session, so a send is refused
with or without `--steer`. Two ways into a running turn were rejected:

- A second line on the process's stdin is absorbed into the running turn or becomes the next one,
  depending on whether the turn reaches another tool call. The sender cannot choose.
- Claude's inbox socket, documented for scripts that post into a session, takes a message from any
  process. But it acknowledges nothing and ignores a `uuid`, so there would be no turn id and no
  receipt. The docs do not give the format of a message. The model gets the text as a message from
  "another Claude session" that the user did not type, and a session in bypass mode holds it back.

### Other turns

They are read from the transcript, best effort:

- The TUI closes a turn with `system/turn_duration`, or with an interrupt line after Esc. The latter
  is also recognized by its text, because its `interruptedMessageId` field is missing after a
  cancelled permission prompt and in `-p` transcripts.
- `-p` writes no end marker. Without one, a turn ends at the next prompt on the live branch or once
  no live process holds the session, and it is `completed` if its last assistant line has
  `end_turn`, else `unknown`. A foreign `-p` process that keeps its stdin open thus keeps its last
  turn `running`.
- A turn whose last assistant line records a refused API request is `failed`, though the TUI closes
  it with `turn_duration` like any other.

## Approvals

In `-p`, Claude itself denies a tool that would prompt, and tells the model; nothing is left
pending. On sessions it started, agent-talk adds `--permission-prompts none`, which also tells the
model not to retry. `--permission-prompt-tool stdio` would instead block the turn until agent-talk
answered, so it is not used. Full access is `--permission-mode bypassPermissions`.

Each denial is reported live, with the reason, and again in the turn's `result`, with the tool
input. agent-talk records it once, by its `tool_use_id`. Live denials count only between the `init`
that lists the input and the next `init` or the turn's `result`: a background sub-agent's report can
start a turn with denials of its own before Claude emits the first turn's `result`.

## Settings

- `--resume` restores the model of the newest assistant message. So `send` passes `--model` only
  when it is given one, and a change also shows when the user next resumes the session in the TUI.
- A resume restores neither the effort nor full access; the user's defaults apply again. Every
  send to a session agent-talk started therefore passes them again.
- `CLAUDE_CODE_EFFORT_LEVEL` silently overrides `--effort`, so the child runs without it when an
  effort is given.

## Caller identity

- Claude sets `CLAUDE_CODE_SESSION_ID` for its shell commands and, over any inherited value, in the
  environment of each MCP server. Everything started below them inherits it, which is why it goes
  last in the sender order ([behaviour.md](../behaviour.md#provenance-and-hops)).
- `_meta` of a `tools/call` has no session id, only `claudecode/toolUseId`, which is kept as the
  caller's `turn`. A sub-agent uses the server of its session (seen with one in the foreground), so
  its messages are attributed to the session.
- An MCP server keeps the id it was started with, while shell commands see the current one
  ([Limitations](#limitations)).
- Claude speaks MCP 2026-07-28 without `initialize`, but was seen to fall back to the `initialize`
  handshake with a server that took about 3 seconds to connect.

## Limitations

- Without full access, a tool that would prompt never runs.
- Turn ends of other processes are best effort. After `system/turn_duration`, `claude agents` can
  still say `busy` while a background sub-agent runs; the `basis` reports both.
- A turn that starts a background sub-agent stays `running` until the sub-agent has finished and
  Claude's turn on its report is over, even though its own reply is written, and `send --wait`
  returns only then. By Claude's docs that wait ends after 10 minutes, or after
  `CLAUDE_CODE_PRINT_BG_WAIT_CEILING_MS`, and the sub-agent's work is discarded. A `stop` in the
  meantime ends the sub-agent too and returns the turn as `completed`, with its reply.
- Two task notifications that Claude answers in one model turn are two turns in `read`, the first
  without a reply (seen on 2.1.330).
- After `/clear`, `/resume` or `/branch` in a TUI, a message sent through its `agent-talk mcp` names
  the session the TUI held when the server started, which may have no transcript. Reconnecting the
  server with `/mcp` corrects it.
- Claude ignores an unknown `--effort` and runs with the default. Its warning goes to stderr, which
  agent-talk does not show.
- agent-talk reads one config dir, the one its own environment names. Sessions of a `claude` started
  with another `CLAUDE_CONFIG_DIR` are not visible to it. With `CLAUDE_CODE_PROJECT_DIR_NAME`, which
  renames the project folder (Claude's docs), `ls --cwd` does not find the sessions; `ls` does.
- Unverified: the end marker of a TUI turn that fails after a tool call.
