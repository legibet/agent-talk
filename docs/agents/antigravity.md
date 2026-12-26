# Antigravity CLI

agent-talk runs one `agy -p` process per `new` or `send` and reads history and liveness from
agy's files. Headless runs, settings, presence locks, SIGINT and native ACP forks were
rechecked on agy 1.6.4, the shared local server on 1.6.1 and the standalone TUI on 1.5.21.
agy updates itself in the background, so behaviour can change under an installation.

## Terms of service

The [Antigravity terms](https://antigravity.google/terms) (§6) and
[FAQ](https://antigravity.google/docs/faq), revised 2026-11-30, permit running the unmodified
harness through its supported interfaces, including calling it as a tool or subagent from
another harness and headless `agy -p` — what agent-talk does.

## Interface

`agy -p "" --input-format stream-json --output-format stream-json`, with `--conversation <id>`
to resume, runs in the conversation's directory: there is no cwd flag, and the process cwd
becomes the workspace. agent-talk writes one user line, closes stdin, and the process runs the
turn to its `result` event and exits; stdout is the run log
([architecture.md](../architecture.md#local-state)). Events: `init {conversation_id}`,
`step_update`, `result`.

`agy -p` embeds its own language server, reachable only with a per-process token its tool
shells receive. Since 1.6.0, interactive sessions can also attach to a
[shared local server](https://antigravity.google/blog/agent-view-in-antigravity-cli/) and leave
turns running after detaching. No non-interactive interface attaches to it: `-p --server` is
refused (`--server is only supported for interactive local sessions`), `agy acp` has no such
flag, and both start their own embedded server even under the `sharedServer` setting. So
agent-talk cannot join a session the server holds.

`agy models` prints one `<alias>-<effort>\t<name> (<Effort>)` line per combination; `models`
folds them into the alias, since `--model` takes the alias and `--effort` the level. A line whose
parentheses name no effort level, such as `gemini-pro-orchestrator-neon\tOrchestrator (Neon)`,
is a model of its own, and agy refuses `--effort` with it.

## Sessions and history

The store is `~/.gemini/antigravity-cli/`:

- `conversations/<id>.db`: SQLite, one protobuf blob per step, authoritative.
- `brain/<id>/.system_generated/logs/transcript_full.jsonl`: one object per step, which
  `read`, previews and turns agent-talk did not run use. agy writes it together with
  `transcript.jsonl`, which has the same lines but cuts replies, prompts and tool output at about
  4 KB. The full file is lossy too:
  - steps that never ran are absent. In 1.5.21 a reply SIGINT cut off was also absent; in
    1.6.1 both transcripts record it as a `CANCELED` `PLANNER_RESPONSE` with partial text;
  - a tool step written `RUNNING` is never updated;
  - a long tool output is cut at about 10 KB without a mark (the whole output is in
    `brain/<id>/.system_generated/steps/<idx>/output.txt`);
  - a resumed turn's `SYSTEM_MESSAGE` is occasionally missing when that turn ended without a
    reply;
  - lines are never removed, so the steps a TUI rewind deleted from the database stay;
  - two writers, or a rewind followed by new steps, leave duplicate step indices, so the read
    cursor is the line position.

  `read` leaves out `ERROR_MESSAGE` steps and shows a tool step that ended in `ERROR` with the
  first line of its error. User text is wrapped in `<USER_REQUEST>` plus metadata blocks, which
  agent-talk strips.
- `conversation_summaries.db`: title, workspaces (the first is the cwd), run status and
  modification time; `ls` reads it, read-only. The database is in WAL mode and agy removes its
  `-wal` and `-shm` files when its last process exits, so a read while no agy process runs
  makes SQLite create them again, empty.

agent-talk reports both TUI and `-p` conversations as `origin: antigravity`. The CLI has no
rename command, so `new --name` is refused (`E_UNSUPPORTED`).

`--conversation <unknown id>` fails before `init` with `conversation "<id>" not found`. `send`
checks first that the conversation's db or summary row exists (`E_PRECONDITION`), because it
needs the conversation's workspace: a `send` to a conversation agent-talk did not start runs in
the summary's first workspace and is refused when that directory is gone.

### Native forks

On agy 1.6.4, `agy acp` accepts `session/fork {sessionId, cwd, mcpServers: []}` for a saved
print-mode conversation without first loading it. The new ID survives ACP exit without a
prompt, and `agy -p --conversation <new id>` continues with the copied history. Repeated
requests create separate conversations. Forking also succeeded while an idle print-mode
process held the source's presence lock. Use the source workspace for the ACP request and
the print-mode process.

agy copies the inherited steps into the new conversation database but leaves them out of
both JSONL transcripts. The first print-mode turn starts appending at the next step index
and does not backfill the earlier steps. A fresh ACP `session/load` can replay the inherited
messages, but gives no step IDs for user messages and does not fill the JSONL gap.

## Writers and liveness

`presence/<id>.lock` is flocked by the `-p` or TUI process that has the conversation open. A `-p`
process takes it as it emits `init` and keeps it while its stdin is open. With stdin closed, as
agent-talk runs it, it releases the lock when it writes `result`, about half a second before it
exits, so a send right after a turn's `result` finds the lock free. A TUI takes it at its
first prompt, or at startup when started with `--conversation`, and keeps it while idle. `/new`
creates the next conversation at once and moves the lock to it; exit releases it. `kill -9`
releases it too. The lock does not name its holder. agy's own `agy conversations list` shows a
conversation whose lock is held as `active`, and `agy conversations clean` skips it. An `agy acp`
process takes no lock and ignores one that is held ([Limitations](#limitations)).

agy ignores its own lock. A second `-p --conversation X` runs while another process holds X;
both write by step index, the database keeps one process's rows and the transcript both. A TUI's
next prompt overwrites steps a headless run appended, and a TUI that switched away with `/new`
keeps X in memory and overwrites on `/resume`. So agent-talk takes its own session lock and
refuses `E_LOCKED` while its own child still runs a turn (known from its pid records), and
`E_FOREIGN_LIVE` while the presence lock is held otherwise.

The summary status is `RUNNING` during a turn and `IDLE` after, but it proves neither. A killed
run leaves `RUNNING` until an agy process next opens the conversation, which resets the row to
`IDLE` about half a second after it took the presence lock; for that moment `ls` shows the idle
holder as `running`. A run waiting on a backgrounded command is `IDLE`, and an `agy acp` process
leaves its conversation `RUNNING` while it is idle after a turn. Liveness is therefore the
presence lock. In `ls` a conversation is `running` while an agent-talk child runs its turn or
the lock is held with status `RUNNING`, and `idle` when the lock is free and the status is not
`RUNNING`. Otherwise it is `unknown`: a held lock without `RUNNING` is an idle TUI or a turn
whose status another agy process reset ([Limitations](#limitations)), and a free lock with
`RUNNING` is a killed run, a turn in an `agy acp` process or a turn detached into the shared
local server ([Limitations](#limitations)).

## Sending and turn end

- A `-p` process emits `init` and takes the presence lock at startup (4 to 5.5 s), before
  reading stdin. `new` records the intent once `init` names the conversation, so a deadline before
  `init` leaves no receipt and possibly an empty conversation.
- The stream has no client message id and no turn id. The `user_input` step update is the first
  proof the message was taken, and its step index is the turn id.
- `result` ends the turn, whatever its payload. `result.response` joins every response of the
  turn, commentary included, so the reply is the last response step's text. On a resumed
  conversation `result` reports conversation totals, so there is no `duration_ms`.
- `stop` sends SIGINT to the `-p` process. agy then kills the turn's tool process, sets the
  conversation back to `IDLE` and emits a `result` with `finished_reason: interrupted` (its
  `status` is `ERROR`), which is `interrupted`; any other `ERROR` result is `failed`. SIGTERM
  does the same (seen on 1.5.20). The interrupted turn does not affect the `result` of later
  turns, and agy tells the model about the interruption in a system message at the next turn.
- A run that took the message and exited without `result` is `failed` when the sending command
  saw an unsuccessful exit status, else `unknown`.
- `wait --receipt` recovers acceptance, the `result` and the denials from the run log; without
  the log, a receipt that names no turn stays `unknown` (no text matching).
- A live `-p` process can stop emitting events while the transcript continues to grow.
  At a timeout, agent-talk checks the receipt's turn in the transcript and points to
  `read` if it ends in a reply. A background task can still produce a later reply, so
  the timeout stands and the session can remain locked.
- For a turn agent-talk did not run, `wait` looks at the steps up to the next user input.
  A final response without tool calls means `completed` once the next input appears or the
  lock is free and the status is not `RUNNING`. A turn ending in a `CANCELED` response is
  `interrupted` once the next input appears or the lock is free. `wait` returns any partial
  reply in `final_text`; `read --all` shows it as commentary. If the next input appears or
  the lock is free without enough evidence of the outcome, `wait` returns `unknown`. agy can
  write `IDLE` after it frees the lock, so `wait` checks an `unknown` outcome again before
  returning it. A TUI keeps the lock after its turn, so without a later input `wait` reports
  it as `running` until the TUI moves to another conversation or exits.
- A line written during a turn becomes the next turn, so `agy -p` has no steer (`agy acp` has
  one; [Limitations](#limitations) says why agent-talk does not use it). A send while a turn runs
  meets the lock and is refused, with or without `--steer`.

## Approvals

Headless agy decides by the user's Agent Mode and permission rules. `-p` runs use the user's
mode, which is Auto unless they chose Default: Auto runs what its sandbox or its own review
allows without asking, and Default runs only tools allow-listed in the user's `settings.json`.
A tool that would need a prompt is denied and ends the turn: its step update reports `ERROR`
with `tool_info.error`, and `result` lists the denial in `denied_actions`
(`{action, display_name}` only; status `SUCCESS`, exit 0). Nothing pends, so the
[approval policy](../behaviour.md#approvals) holds without an answer from agent-talk.

agent-talk records each denial as `denied`. Only the `ERROR` update names the denied step, and
only its message (`permission check failed for unsandboxed "<command>": user denied permission
…`) tells a denial from an ordinary tool error, whose `error.type` is also `TOOL_ERROR`. When
the run log has one such step per `denied_actions` entry, they pair in order and the approval
carries the step's index as `item_id` and its command line in the summary; otherwise it carries
neither, so a missing update never ties a denial to the wrong step. The transcript has the step as
`ERROR` with the error text.

Full access passes `--dangerously-skip-permissions` on every run. `--mode plan` and `--sandbox`
change nothing in headless runs, so there is no restricted level.

## Settings

Nothing persists across runs: a resumed conversation forgets its model and effort and falls back
to the user's tool permissions. So every run of a session agent-talk started passes model, effort
and full access again; agy itself keeps no model given for one turn
([behaviour.md](../behaviour.md#settings)). Other sessions get none of them. agent-talk adds no
default effort: `--model <alias>` without `--effort` runs at agy's default effort for the model.
An invalid model or effort fails before `init`, and agy's error is returned.

## Caller identity

MCP `tools/call` carries `_meta["antigravity.google/conversation_id"]`; the MCP server's
environment has no `ANTIGRAVITY_*` variable. Shell commands get `ANTIGRAVITY_CONVERSATION_ID`,
and inherit the variables of whoever launched agy, so it ranks before `CLAUDE_CODE_SESSION_ID`
([behaviour.md](../behaviour.md#provenance-and-hops)). MCP servers are configured globally only.

## Limitations

- agent-talk still refuses `fork` with `E_UNSUPPORTED`. The native copy and print-mode handoff
  work on 1.6.4, but agent-talk's transcript-based `read` would omit the inherited messages
  and `wait` would have no transcript steps for their turns. See [Native forks](#native-forks).
- agent-talk uses `agy -p` to run turns. Moving turns to ACP would lose properties callers
  rely on:
  - An `agy acp` process takes no presence lock and ignores one that is held, so a conversation
    agent-talk held over ACP would be invisible to a TUI or another `agy -p`, which would write
    over it; `agy -p` holds the lock that agy's TUI, its `conversations` commands and agent-talk
    all read.
  - The turn dies with the ACP process, so the CLI would have to observe every turn to its end
    and the MCP server keep it, as on Grok in direct mode and Devin. A `-p` run goes on after
    the command that started it.
  - A prompt gets no acceptance event and no id for its user step, where `-p` reports the
    `user_input` step; and there is no run log for a later `wait` to read.
  - ACP's steer, a second `session/prompt` during a turn, works only on the connection that
    sent the first, which no later agent-talk command has.
  - A declined permission request ends the turn as a `-p` denial does, and a new `agy acp`
    process forgets the thought level set in an earlier one, as `-p` forgets its flags.

  This changes only if agy lets a non-interactive client attach to the shared local server, with
  turns that outlive the client and a liveness marker for them.
- A conversation open in someone else's `agy acp` process holds no presence lock. So `send` is
  not refused and can write over that process's steps; `ls` shows the conversation as `unknown`
  from its first turn until the process cancels a turn or exits; and `wait` on a turn that
  process runs reports `unknown`, or `completed` at a reply that is not its last once another
  agy start has reset the status.
- The shared local server holds a conversation's presence lock while an interactive client is
  attached to it, and releases the lock at `/detach` although the turn runs on in the server.
  Nothing on disk marks such a turn as live but the summary status, so `send` is not refused and
  writes beside it, and `ls` shows the conversation as `unknown`.
- A TUI that switched conversations can overwrite steps an agent-talk `send` appended once it
  resumes its cached copy; nothing on disk reveals that copy.
- After a TUI overwrote steps agent-talk appended, `read` shows the TUI's prompt at such a step
  index with the sender of agent-talk's message.
- After a TUI rewind, `read` still shows the steps it deleted, followed by the new steps under
  the same indices.
- A foreign turn without a recorded response or interruption marker has an `unknown` outcome.
  This was observed when Esc interrupted a TUI turn on 1.5.21; Esc in the 1.6.1 TUI has not
  been rechecked.
- Unverified: whether an agy process still resets the status of conversations it does not open,
  and of a turn another process is running, as every agy start did on 1.5.21 (a reset turn
  turned `RUNNING` again at its next step); what Auto mode does headless when its review would
  ask (agent-talk expects the same denial); whether an earlier content-safety `ERROR_MESSAGE`
  step makes a later `-p` `result` `ERROR`, which would report a turn that replied as `failed`
  (an earlier model-retry `ERROR_MESSAGE` does not); `result` statuses other than `SUCCESS` and
  `ERROR` (anything else is `failed`).
