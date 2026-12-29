# Antigravity CLI

agent-talk runs one `agy -p` process per `new` or `send` and reads history and liveness from agy's
files. Verified on agy 1.6.4; `agy acp` in use by other clients and the shared local server on
1.6.1. agy updates itself in the background, so behaviour can change under an installation.

## Terms of service

The [Antigravity terms](https://antigravity.google/terms) (§6) and
[FAQ](https://antigravity.google/docs/faq), revised 2026-11-30, permit running the unmodified
harness through its supported interfaces, including calling it as a tool or subagent from another
harness and headless `agy -p`, which is what agent-talk does.

## Interface

- `agy -p "" --input-format stream-json --output-format stream-json` reads one JSON line per message
  from stdin. agent-talk writes one line and closes stdin, so the process runs one turn and exits.
  Its stdout is the run log ([architecture.md](../architecture.md#local-state)).
- A message that starts with `/` is still read as a slash command. One that print mode does not
  offer (`/rename`) is refused before the turn, so the receipt is `rejected` with agy's error; an
  unknown name is sent as text. agent-talk does not pass `--disable-slash-commands`, which agy's
  error suggests, because it would also stop a message from invoking one of the user's skills.
  Messages from an agent sender start with the provenance header and are not affected.
- There is no cwd flag: agy makes the directory it runs in the conversation's workspace. A `send`
  therefore runs in the directory agent-talk started the conversation in, or else in the first
  workspace agy recorded for it, and is refused (`E_PRECONDITION`) when that directory is gone.
- `agy models` prints one line per model and effort (`gemini-4-neon-low\tGemini Neon (Low)`), while
  `--model` takes the alias (`gemini-4-neon`) and `--effort` the level, so `models` folds the lines
  into aliases. A line whose parentheses name no effort level, such as
  `gemini-pro-orchestrator-neon\tOrchestrator (Neon)`, is a model of its own, and agy refuses
  `--effort` with it.
- Interactive sessions can attach to a [shared local
  server](https://antigravity.google/blog/agent-view-in-antigravity-cli/) and leave turns running in
  it. agent-talk cannot join them: `-p` refuses `--server`, and both `-p` and `agy acp` start a
  language server of their own even with the `sharedServer` setting on `attach`. The server's port
  does answer other processes of the user, but only with the TUI's private, undocumented API, which
  agent-talk does not use ([architecture.md](../architecture.md#principles)).

## Sessions and history

The store is `~/.gemini/antigravity-cli/`. A conversation's authoritative record is an SQLite
database of undocumented protobuf blobs, `conversations/<id>.db`. agent-talk reads the JSON
transcript agy writes next to it instead, `brain/<id>/.system_generated/logs/transcript_full.jsonl`.
The `transcript.jsonl` beside it has the same steps but cuts prompts, replies and tool output at
about 4 KB. The full file is lossy too:

- steps that never finished are absent, such as the reply of a killed process;
- the step of a command moved to the background stays `RUNNING` and is never updated;
- long tool output is cut at about 10 KB without a mark;
- the system message of a resumed turn is occasionally missing;
- the steps a TUI rewind deleted from the database stay, and the new steps repeat their indices, as
  do the steps of two writers. The read cursor is therefore the line position, not the step index.

`conversation_summaries.db` has each conversation's title, workspaces, status and modification time,
and is what `ls` lists. agent-talk opens it read-only, but it is in WAL mode, so while no agy
process runs SQLite creates empty `-wal` and `-shm` files beside it.

`read` omits `ERROR_MESSAGE` steps, which record model errors that agy may have retried. A
conversation's records do not tell whether the TUI or `-p` created it, so both have `origin:
antigravity`. `agy -p` cannot name a conversation, so `new --name` is refused (`E_UNSUPPORTED`).

### Native forks

`agy acp` can fork a saved conversation (`session/fork`) without loading it and without changing the
source, and `agy -p --conversation <copy>` continues the copy with the source's history. The
inherited steps are only in the copy's database, though: its transcripts begin with its own first
turn, and neither loading it over ACP nor running a turn adds the earlier steps. ACP's
`session/load` replays their text, but without step ids for the user messages, which are
agent-talk's turn ids. So `read` would show a fork without its history and `wait` could not find the
inherited turns, and agent-talk refuses `fork` (`E_UNSUPPORTED`).

## Writers and liveness

**agy has no lock between writers.** Each process keeps the conversation in memory and writes steps
by index, so a second one overwrites the first one's steps without an error. It does mark an open
conversation: a `-p` or TUI process holds a flock on `presence/<id>.lock`, which agy itself ignores.
agent-talk takes its own session lock and refuses to write while the presence lock is held:
`E_LOCKED` when its own child runs the turn, which it knows from its pid records because the lock
does not name its holder, else `E_FOREIGN_LIVE`.

- A `-p` process takes the lock at startup. With stdin closed it releases it as it writes `result`,
  about half a second before it exits, so a send right after a turn finds the lock free. With stdin
  open it keeps the lock between turns.
- A TUI takes it at its first prompt, or at startup with `--conversation`, and keeps it while idle.
  `/new` moves it to the next conversation.
- `kill -9` releases it.
- An `agy acp` process takes none, and the shared server releases it when its client detaches
  ([Limitations](#limitations)).

**The summary status is a hint.** It is `RUNNING` during a turn and `IDLE` after it, but:

- a killed run leaves `RUNNING` until another process opens the conversation;
- a process that opens a conversation resets it to `IDLE` about half a second after taking the lock,
  even while another process runs a turn in it;
- it is `IDLE` while a turn waits for a background command;
- an `agy acp` process leaves it `RUNNING` while idle.

So `ls` combines the two. A conversation is `running` while an agent-talk child runs its turn, or
when the lock is held and the status is `RUNNING`; `idle` when the lock is free and the status is
not `RUNNING`; otherwise `unknown`. A held lock without `RUNNING` is an idle TUI or a turn whose
status does not show it. A free lock with `RUNNING` is a killed run, a turn that ended this moment,
or a conversation in an `agy acp` process or the shared server. A killed run that was just reopened
reads `running` until its status is reset.

## Sending and turn end

- agy takes 4 to 5.5 seconds to start. It then reports the conversation id (`init`) and takes the
  presence lock, before it reads stdin. `new` cannot record its intent until then, so a deadline
  before `init` returns an error without a receipt, no message is sent, and an empty conversation
  can be left.
- agy stores no client message id and reports no turn id. The `user_input` step update is the first
  proof that it took the message, and its step index is the turn id.
- `result` ends the turn. Its `response` joins every response of the turn, commentary included, so
  the reply is taken from the last response step with text. Its duration is the whole conversation's
  on a resumed one, so none is reported.
- `stop` sends SIGINT. agy then kills the turn's foreground command and writes a `result` of status
  `ERROR` with `finished_reason: interrupted`, which reads as `interrupted`; any other status but
  `SUCCESS` reads as `failed`. The next turn runs normally.
- A run that took the message and exited without a `result` is `failed` when the sending command saw
  an unsuccessful exit, else `unknown`.
- A `-p` process can stop writing events while the transcript goes on to a reply, and then stay
  alive with the lock held. The reply is no proof that the turn ended, since a turn that waits for a
  background command replies first and again afterwards. So a timeout stays a timeout; its message
  points to `read` when the transcript shows a reply, and the session stays locked until the process
  exits.
- **Turns agent-talk did not run**, or whose run log is gone, are judged by the transcript, which
  has no end marker. Such a turn is over when a later prompt exists or the presence lock is free. It
  is then `completed` if it ends in a reply without tool calls, `interrupted` if it ends in a
  `CANCELED` reply (SIGINT, or Esc in the TUI), else `unknown`. A reply counts only if a later
  prompt exists or the status is not `RUNNING`. agy writes `IDLE` 7 to 20 ms after it frees the
  lock, so an `unknown` outcome is checked once more. Because an idle TUI keeps the lock, `wait`
  reports its last turn as `running` until the TUI leaves the conversation.
- A line written to stdin during a turn becomes the next turn, so `agy -p` has no steer.

## Approvals

- Headless agy decides by the user's Agent Mode and permission rules. In Auto, the default, it runs
  what its sandbox or its own review allows; in Default mode, only what an `allow` rule covers. A
  tool that would need a prompt is denied, which ends the turn without a reply, as `completed`.
  Nothing pends, so agent-talk has nothing to answer ([behaviour.md](../behaviour.md#approvals)).
- Each such denial is recorded as `denied`. The `result` lists denials without naming their steps.
  Only the step's own `ERROR` update does, and only its message (`permission check failed ...: user
  denied permission ...`) tells it from an ordinary tool error. The two are paired in order when
  their numbers agree; otherwise the approval names no step rather than a wrong one. Only one denial
  per turn has been seen, so the order is an assumption.
- Full access passes `--dangerously-skip-permissions`. It runs what the user's `ask` rules cover,
  but their `deny` rules still hold: the tool fails with `permission check failed ...: Permission
  denied for ...`, the turn goes on, and `result` does not list it. So it is not recorded as an
  approval; `read --all` shows the failed step.
- `--mode plan` and `--sandbox` changed nothing in headless runs when tested on 1.2.16, so there is
  no restricted level.

## Settings

A resumed conversation keeps neither model, effort nor full access: agy falls back to the user's
defaults. So agent-talk passes all three on every run of a session it started, and none on other
sessions. agent-talk adds no default effort: a model alias without one runs at agy's default for it.
An invalid model or effort fails before `init`, and agy's error is returned.

## Caller identity

agy sends the conversation id in the `_meta` of MCP `tools/call`
(`antigravity.google/conversation_id`), and sets no `ANTIGRAVITY_*` variable for MCP servers. Shell
commands get `ANTIGRAVITY_CONVERSATION_ID` besides the variables of whoever launched agy, which is
why it ranks before `CLAUDE_CODE_SESSION_ID` ([behaviour.md](../behaviour.md#provenance-and-hops)).

## Limitations

- `fork` is refused with `E_UNSUPPORTED`: a native fork's inherited messages are missing from the
  transcripts agent-talk reads ([Native forks](#native-forks)).
- **Turns do not run over `agy acp`**, although it has a steer, because callers would lose more than
  they gain:
  - It takes no presence lock, so the user's TUI, agy's own `conversations` commands and other
    clients could not see that agent-talk has the conversation open.
  - The turn dies with the ACP process, so a command would have to stay until its turn ends, as in
    Grok's direct mode. An `agy -p` run goes on after the command that started it.
  - It reports no acceptance and no id for the user's step, and leaves no run log for a later
    `wait`.
  - Its steer, a second `session/prompt`, works only on the connection that runs the turn, which no
    later agent-talk command has.

  This would change if agy let a non-interactive client attach to the shared local server, with
  turns that outlive the client and a liveness marker for them.
- A conversation in someone else's `agy acp` process shows no lock. A `send` is not refused and can
  write over that process's steps. `ls` shows the conversation as `unknown` from its first turn
  there until the process cancels a turn or exits, and `wait` on such a turn reports `unknown`, or
  `completed` at a reply that is not the last once another process has reset the status. A message
  steered into a turn there is a user step like any other, so `read` and `wait` take it for the
  start of a new turn.
- A turn detached into the shared local server is marked by nothing but the summary status, so
  `send` is not refused and writes beside it, and `ls` shows the conversation as `unknown`.
- A TUI that left a conversation with `/new` keeps its copy in memory. When it returns with
  `/resume`, its next prompt overwrites what `send` added meanwhile, and nothing on disk warns of
  it. `read` then shows the TUI's prompt at the overwritten step with the sender of agent-talk's
  message.
- After a TUI rewind, `read` still shows the deleted steps, followed by the new ones.
- After a rewind or an overwrite one turn id can stand for two turns. `wait --turn` takes the one an
  agent-talk receipt names while its run log exists
  ([architecture.md](../architecture.md#local-state)), else the first.
- A turn agent-talk did not run is `unknown` when it ended in a denial, or was killed before a
  reply. One killed after an interim reply can read as `completed`.
- Unverified: whether Auto mode's own review, when it would ask, denies in the way described above;
  whether an earlier `ERROR_MESSAGE` step for a content-safety block still makes a later turn's
  `result` an `ERROR`, as on 1.5.5, which would report a turn that replied as `failed`.
