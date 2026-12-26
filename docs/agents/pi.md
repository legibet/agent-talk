# pi

agent-talk runs one `pi --mode json` process per `new`, `fork` or `send`, and reads pi's session
files for history, listings and the turns it is not running. pi has no shared process to join and no
marker of a live one. Verified headless on pi 1.11.0. With a TUI on the same session, the branching
was verified on 1.10.0, a send during a TUI turn on 1.7.0, and `/resume` and `/tree` on 1.5.2.

## Interface

- The prompt goes on stdin, which is then closed: pi reads piped stdin to its end as the prompt, so
  the text never meets argument parsing (`@file`, options). pi trims it.
- A prompt that starts with `/` is still read as a pi command. `/skill:<name>` and prompt templates
  are replaced by their text, which is then what the history shows. A command registered by an
  extension runs without a turn unless it sends a message itself, so its receipt is `rejected`
  although the command ran. An unknown name is sent as text. Messages from an agent sender start
  with the provenance header and are not affected.
- The process exits with status 0 even when the turn failed, so the outcome is read from the events
  in the run log ([architecture.md](../architecture.md#local-state)).
- `--mode rpc` is not used. It adds steer and abort, but only on the stdin of the process that runs
  the turn, which no later command can reach, and closing that stdin aborts the turn, so the process
  could not outlive the command that started it.

## Sessions and history

- **Files** are `<agent dir>/sessions/--<cwd>--/<timestamp>_<id>.jsonl`, the agent dir being
  `$PI_CODING_AGENT_DIR`, else `~/.pi/agent`. The timestamp has no `_` and an id may contain one, so
  the id is everything after the first `_`. Ids are unique per directory only; a handle whose id
  exists in two directories is refused (`E_PRECONDITION`).
- **Entries form a tree** (`id`, `parentId`), and on load pi continues from the file's last entry.
  The live branch is that entry and its ancestors. `read` and turns read from the file follow it.
  `wait` refuses a turn off it (`E_PRECONDITION`), unless agent-talk ran the turn and its run log
  holds the end. Steer and follow-up messages are plain user entries, so each reads as a prompt of
  its own.
- **Resuming** names the file: `--session <path>` works from any directory and runs in the one the
  file's header records. `--session <id>` is not used: for an id found only in another project's
  directory, pi asks on stdin whether to fork, and takes the prompt as the answer.
- **Forking** adds `--fork <source file>` to `new`'s command. pi runs a fork in the directory of its
  process, so agent-talk starts it in the one the source's header records. The source is named by
  its file because pi also matches part of an id, and searches every project. pi reads that file
  only, whoever holds the session, and copies every entry, all branches included, under the same
  ids. The source's name, model and thinking level come with the entries. A turn the source is still
  running is copied as last written, without its result. pi writes the fork's file before it
  resolves `--model`, so a fork refused for its `--model` leaves a session with the copied history
  and no new message.
- **Custom session directories** (`--session-dir`, `PI_CODING_AGENT_SESSION_DIR`, the `sessionDir`
  setting) are flat, a layout agent-talk does not read. While the variable, or the setting in the
  agent dir's `settings.json`, names one, every operation but `models` fails with `E_UNSUPPORTED`,
  and `status` names the directory. A `stop` still ends the turn before it fails. The setting in a
  project's `.pi/settings.json`, which pi applies even to an untrusted project, moves only the
  sessions created in that directory, so only `new` and `fork` are refused there.

## Writers and liveness

pi has no lock between processes, and it reads a session file only when it opens the session (at
start, or with `/resume` in a TUI). A process that holds a session does not see what another one
appends, and its next entry (a message, or a model or thinking-level change) continues from the last
entry it knows, which makes a second branch. The next load follows whichever entry is last in the
file.

agent-talk therefore takes its session lock ([architecture.md](../architecture.md#local-state)) and
refuses a send while a pi process it started still runs the session (`E_LOCKED`). It cannot tell a
session open in a TUI from an idle one, so a send to it is accepted and can branch the conversation
([Limitations](#limitations)). `ls` reports `loaded: yes` while an agent-talk run lives, else
`unknown`.

## Sending and turn end

- **Turn id.** The id of the user message's entry. pi appends the entry before it reports the
  message on stdout, so the receipt is accepted at that event. The event carries no entry id; the
  entry is found by the message's timestamp and text. When it is not found, the receipt is accepted
  without a turn id.
- **No queue, no steer.** Only the stdin of the process running a turn takes further messages, and
  agent-talk has closed it.
- **A turn agent-talk runs** ends at the `agent_settled` event. An assistant message without tool
  calls is not proof, because an extension can continue the run after it. While the process lives,
  the session file is not consulted, since it may hold a failed message that pi is about to retry.
- **Stop** sends SIGTERM. pi then kills the commands its tools started, records the reply as
  `aborted` in the session file and exits without `agent_settled`, within tens of milliseconds when
  observed, so the outcome is read from the file. SIGINT is not used: json mode has no handler for
  it, so a running command survives and a partial reply is lost.
- **A process gone without `agent_settled`** leaves the receipt `rejected` with pi's stderr if it
  never took the message, which is how a `--model` of an unknown provider ends. Otherwise the turn
  is read from the session file. When the file does not end it either, it is `interrupted` after a
  `stop`, `failed` if the sending command saw the process fail, and else `unknown`.
- **A turn read from the file** ends at the first assistant message on the live branch that has no
  tool calls or was aborted or failed, because pi's loop stops at those whatever they hold (read in
  source). It ends as `unknown` at a later user message. A failed message that pi retried or
  recovered from stays in the file, hidden from the model by a later `context_edit` entry, and does
  not end the turn.
- **No `duration_ms`.** pi stamps an assistant message when its request starts, and the message's
  `durationMs` covers that one request, not the turn.

## Approvals

None. Tools run with the process's rights, and in json mode an extension's dialog returns
`undefined` or `false` at once instead of blocking. `--full-access` changes nothing and is recorded
as given.

## Settings

pi restores a session's model and thinking level from its file, so `send` passes `--model` and
`--thinking` only when it is given a value. A value given stays for later loads, the user's
included, and one the user set in their own client stays until a send changes it.

- **Model** (`provider/model`): pi matches part of a model id, and sends an id it does not know to a
  known provider with only a warning on stderr, so a wrong id can run another model or fail as a
  turn. On a later load it restores the model of the newest model change or assistant message, or
  takes the default model if that one is no longer available. A `--model` on an existing session or
  a fork is recorded only by the reply it produces.
- **Effort** (`--thinking`): pi restores the newest recorded level. A level the model does not have
  is mapped to one it has, and a run records the level it runs at only when that differs from the
  recorded one, mapped the same way. An invalid level is ignored with a warning on stderr.
- `models` lists every model of every provider with credentials, not only those the user enabled in
  pi. Reasoning models are listed with all of pi's thinking levels, because `pi --list-models` does
  not say which of them a model has.

## Caller identity

pi sets `PI_SESSION_ID` for each command of its `bash` tool. It does not tell MCP servers its
session, neither in their environment nor in `_meta`, so a message a pi session sends through
`agent-talk mcp` needs a pinned sender (`--caller`). Without one it is `unknown`, or attributed to a
Grok or Claude session whose variable pi inherited
([behaviour.md](../behaviour.md#provenance-and-hops)).

## Limitations

- **A send to a session open in a TUI can branch the conversation.** Until the user reopens the
  session there (`/resume`), the TUI shows neither the message nor its reply, and its next entry
  starts a branch beside them. A send while the TUI runs a turn continues from that turn's newest
  entry, often a tool call whose result the TUI writes later beside the send. Whichever process
  writes last decides the branch the next load continues, so a turn agent-talk sent can drop out of
  the session's context. agent-talk cannot move a session back to its own branch: only the TUI user
  (`/resume`, then `/tree`) and extensions (`navigateTree`) can.
- Turn ends read from the file are best effort: nothing in it separates a running turn from one
  whose process died. A turn that an extension's tool ended with its batch of calls (`terminate`)
  has no end that agent-talk recognizes. For such a turn agent-talk did not run, `wait` times out;
  once a later prompt follows, it reports `unknown`.
- Sessions of a pi process that was given `--session-dir` or `--agent-dir`, and those the user
  created in a project with a `sessionDir` of its own, are not visible to agent-talk.
