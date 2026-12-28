# Behaviour

What a caller of the CLI or the MCP server can rely on, on every agent. Where an agent departs
from it or adds to it, its document in [agents/](agents/) says how. `agent-talk --help` lists the
commands and options.

## Sessions

A session is addressed by a handle, `<agent>:<id>`. Each carries observations, which gate the
operations on it:

- `history`: `visible` or `none`, from the agent's history listing or files;
- `loaded`: `yes`, `no` or `unknown`: whether a live process holds the session, as far as the
  agent shows it;
- `origin`: the agent's label for where the session came from (`codex-tui`, `headless`, ...), or
  `agent-talk` for sessions it started.

A session also has a `state` (`idle`, `running`, `waiting`, `unknown`) and is `owned` when
agent-talk started it. A session that no process holds is `idle`, since nothing can be running a
turn in it. Its state is `unknown` where the agent cannot show whether a process holds it, or
where the agent's own record says a turn is running in a session no process holds.

`ls` without `--agent` returns every agent's first page; an agent that fails is reported in
`errors` and does not hide the others. Each row shows the session's `name` and a `preview`, so a
session an agent created is recognizable without reading its history: the first line of its
first prompt without the provenance header, or the session title on OpenCode. `status` reports
which agents and operations are available. `models <agent>` lists what `--model` and `--effort`
take, read from the agent each time.

## Sending

`new` starts a session in a working directory and sends the first prompt; `send` continues an
existing one, including sessions agent-talk did not start. Both record the intent before
anything reaches the agent.

- Without `--wait`, the command returns once the agent accepted the message, and the turn goes on
  in the agent's shared process or in the agent child. Grok, Devin and Vibe turns need agent-talk
  until they end, so on them the CLI observes to the end anyway, and the MCP server returns at
  acceptance and keeps the turn ([MCP server](#mcp-server)). At a deadline, Ctrl-C or SIGTERM the
  command cancels a turn in Grok's direct mode, on Devin or on Vibe. When agent-talk is killed
  instead, a turn in Grok's direct mode or on Devin dies with its child, and a Vibe turn is left for
  the next process that opens the session. A turn in a Grok leader goes on in every case, but nobody
  declines its approval requests.
- Where a shared agent process holds the session (Codex daemon, OpenCode service, Grok leader),
  a message sent during a turn is queued and runs after the current reply. With `--steer`, the
  message joins the running turn instead, and the agent reads the message at its next step. When
  the session is idle, a queued and a steered message both start a turn at once. Queue is the
  default because a new task or question should not change the work in progress. Steer is for
  information that work needs while it runs, such as progress, a blocker or an answer the agent is
  waiting for. A queued message waits for the end of the current reply, which can be many minutes
  away during a long task. On OpenCode a steer can arrive after the reply, in which case it
  starts a new turn. Wait on each receipt whose reply you need.
- A session another live process holds is written only when that process shares the session with
  agent-talk (a Codex TUI in the daemon, any OpenCode client, a Grok TUI in the leader).
  Otherwise the send is refused with `E_FOREIGN_LIVE`, or with `E_LOCKED` when the holder is an
  agent-talk command or child. So on the agents driven through one child per command (Claude,
  Grok in direct mode, Antigravity, pi, Devin, Vibe), a send while a turn runs is refused rather
  than queued. A steered send is refused the same way and with the same code, because the caller's
  remedy is the same: send once the holder has released the session. `status` reports `steer` as
  unavailable on the agents where no running turn can be joined.

## Forking

`fork <handle> <prompt>` starts a session of the same agent that begins with a copy of the
source's history, and sends it the prompt. It serves a side task or a second attempt that needs
what the source already knows, without adding to the source's conversation. From that first
message on, the fork is a session agent-talk started: owned, unattended, with a receipt and a
turn as on `new`. It is a command of its own because the agent and the directory `new` asks for
both follow from the source.

- The source is only read. It may be a session agent-talk did not start, and one that another
  process holds or runs a turn in: no agent's fork writes to its source, so neither the lock nor
  the liveness checks of `send` apply. A turn still running in the source is copied only as far
  as the agent had saved it and does not go on in the fork, so a complete history needs an idle
  source. Vibe is the exception: it copies only a session that no process has open, and a held
  source is refused like a `send` ([vibe.md](agents/vibe.md#writers-and-liveness)). It also refuses
  a source with a turn that a dead process left unfinished ([vibe.md](agents/vibe.md#limitations)).
- The fork runs in the source's working directory. Another directory is not offered: the history
  it starts with refers to that directory's files.
- `--model`, `--effort`, `--full-access` and `--name` are the fork's own, as on `new`. Its access
  is `new`'s too: the agent's configuration, or full access when given; the source's full access
  is not handed on. A model, effort or name not given is what the agent hands a fork: the
  source's model on every agent but Codex; the source's effort on Grok and pi, and on OpenCode
  and Vibe when no model is given; the source's name (with `(fork #<n>)` appended on OpenCode,
  none on Vibe).
- Codex, Claude, Grok and pi copy turns under their ids, so one turn id can name a turn in the
  source and in the fork; `wait` and `stop` take the handle with it, and a receipt stays with the
  session its message went to. OpenCode gives the copied messages new ids, and Vibe copies
  messages without turns, which `read` lists under their own ids.
- On Antigravity and Devin `fork` is refused with `E_UNSUPPORTED`, and `status` reports it
  unavailable. agent-talk could not read a fork's inherited history on Antigravity
  ([antigravity.md](agents/antigravity.md#native-forks)), and does not use Devin's undocumented fork
  method yet ([devin.md](agents/devin.md#limitations)).

## Receipts

`new` and `send` write the intent, submit, and mark the receipt `accepted` with the agent's ids;
an agent refusal marks it `rejected`. When observation ends without a result (deadline, Ctrl-C or
SIGTERM, transport loss), a `pending` receipt becomes `unknown`, and the error carries the
receipt, the approvals seen so far and how far the message got:

- `pending`: queued, not running;
- `running`;
- `waiting`: an approval was unanswered when observation ended;
- `unknown`.

An `accepted` or `rejected` receipt never falls back to `unknown`, so a concurrent command's
proof is not overwritten. An `unknown` one is resolved by later proof: delivery seen in history,
the queue or a run log moves it to `accepted`; a run log showing the message was never taken
moves it to `rejected`. `wait --receipt` looks for that proof. A timeout is never treated as a
rejection, and nothing is resent automatically, since the message may already have been
delivered.

## Reading and waiting

`read` returns the newest N messages, oldest first, and `next_cursor` names the page of older
ones. N counts the messages returned, on every agent. By default a page holds `prompt` and
`final` messages, the conversation itself; `--all` adds `commentary` and `other`. Tool calls
appear as `other` messages; how calls are grouped differs between agents. OpenCode background
shell and Code Mode output longer than 2,048 characters is shortened in the middle.
`--raw` returns the agent's own records of the span. For messages sent through agent-talk,
`from` identifies the sending agent. Input the runtime marks as its own (task notifications,
system messages) has `from.kind: runtime`.

`wait` names one turn (`--turn`) or one receipt (`--receipt`); there is no "latest". It first
checks what is persisted, history or the run log of an agent-talk child, since the turn may be
over, then observes until the turn ends or the deadline passes. A failed turn can have partial
text in `turn.final_text`. For failed and unknown outcomes, the CLI prints the agent's message
when available. JSON and MCP results carry the details in `turn.error`.
`turn.basis` identifies the evidence for the outcome, such as an end event, a history record
or the exit of the agent process. Codex turns omit it because only the daemon reports their end.

A turn ends with its own reply. Work it leaves running in the background (an OpenCode background
subagent or shell, a Claude background command) reports later, in a turn of its own that `read`
shows or, on OpenCode, in the turn running when it arrives; `wait` on the first turn does not cover
it. A Claude background sub-agent is the exception:
Claude holds back the turn's end until the sub-agent has reported
([claude-code.md](agents/claude-code.md#limitations)). A canceled Antigravity reply can leave
partial text in an interrupted turn's `final_text`. It appears as commentary in `read --all`. An
Antigravity timeout can point to a reply already visible in `read` while the process still runs.

## Stopping

`stop` names one turn as `wait` does and interrupts it if it still runs. It is for work that
should not go on, such as a request that turned out wrong: stop the turn, then `send` the
corrected request to the same session, which keeps its history and what the turn already did.

- `stop` ends only a turn that an agent-talk message started, as the agent's own record of the
  turn shows. A turn started in the user's client is the user's to end, even when an agent-talk
  message was steered into it, and is refused with `E_PRECONDITION`. Who started the session
  does not matter.
- The result is the turn as `wait` reports it, normally `interrupted`. A turn that had already
  ended is returned as it ended. Both exit 0. On OpenCode, a new turn starting between
  the ownership check and the session interrupt can take the interrupt instead. On Vibe only a
  session's latest turn has a status; an earlier one is returned `unknown`, with its reply.
- A message still queued behind another turn is refused with `E_PRECONDITION` and stays queued:
  it has no turn to end, and agent-talk removes nothing from an agent's queue.
- The interrupt is the agent's own: its interrupt request, ACP's `session/cancel`, or the signal
  its CLI treats as an interrupt. The agent ends the turn and records it, and `stop` sends
  nothing stronger. When the agent has not ended the turn within 30 seconds, `stop` fails with
  `E_TIMEOUT`, and `wait` reports the outcome later.
- A `send` can follow at once: where an agent-talk child ran the turn, `stop` returns once the
  child has exited and the session lock is free. A child that runs on after its turn ended
  (Claude's background work) is left running, and a send is refused with `E_LOCKED` until it
  exits.
- The whole turn ends, messages steered into it included. What happens to messages queued behind
  it and to commands it had started differs between agents and is in each agent's document.

## Approvals

Agents send an approval request to every attached client, and any one answer resolves it for all.
agent-talk never approves: decline or reject is the strongest answer it gives, and `once`,
`always` or `accept` are never sent.

- **Sessions agent-talk started** have nobody else to answer, so they must not wait on approvals.
  Where the agent allows it they never ask, and what still reaches agent-talk is declined.
- **Sessions agent-talk did not start** belong to the user. agent-talk never answers their
  requests, since an answer would change a turn the user's client is attached to; it records them
  and lets the deadline pass with `state: waiting`. On Vibe no other client can be attached while
  agent-talk runs a turn, and Vibe denies the request itself
  ([vibe.md](agents/vibe.md#approvals)).

The one other answer is ACP's `cancelled`. When agent-talk ends a turn itself with
`session/cancel` (Grok in direct mode, Devin), ACP requires the client to answer every pending
permission request of that turn with `cancelled`, so agent-talk answers each one still pending,
and any that arrives later, right after the cancel. `cancelled` approves nothing: the tool does
not run and the turn ends `cancelled`. A request that Grok in direct mode withdrew because its
agent child shut down (a signal, a closed stdin) is recorded `cancelled` as well: no client
answered it and its tool did not run.

Each request is recorded with its outcome: `pending`, `declined` (by agent-talk), `resolved` (by
someone else), `denied` (by the agent CLI itself) or `cancelled`.

## Settings

`--model`, `--effort` and `--full-access` are a session's settings. Model and effort pass through
unvalidated in the agent's own syntax, because the agent owns the set of valid values. Some refuse a
bad value only when the turn runs, and Claude and pi ignore a bad effort. They are explicit options
with help text rather than a generic option map, so the CLI documents itself.

`new` and `fork` set them. `send` changes them from its message on, but only on a session agent-talk
started and never with `--steer`, which may join a running turn; otherwise it is refused with
`E_PRECONDITION`. Where a send can queue behind a running turn, the agents differ: on OpenCode the
change also reaches that turn, Codex refuses it until the thread is idle, and a session the Grok
leader holds takes no full access (`E_UNSUPPORTED`). Changing settings is limited to owned sessions
because on every agent but Antigravity a model given for one turn stays with the session, so there
is no per-turn override to offer on the user's sessions.

agent-talk stores the settings of the sessions it started and passes again, on each send, what the
agent does not keep between turns. Where the agent keeps a change, the user's own client sees it
too, and the user can change the session there in turn. So a value given to `send` is applied even
when it equals the stored one, and is refused where any change would be.

What agent-talk stores follows what the session took. Where a change travels with the message
(Codex, Claude, Antigravity, pi, and full access on Grok), it is stored after the send unless the
message is refused; a send that waits stores it when its turn ends, and leaves a setting that a
later send changed meanwhile.
Where each setting is a request of its own made before the message (OpenCode, Devin, Grok's model
and effort, and full access on Vibe), the session keeps every value the agent took, even when a
later request or the message is refused, so each is stored at once. Vibe's model and effort are set
before the message but stored after it, so a refused message can leave them on the session unstored
([vibe.md](agents/vibe.md#limitations)).

**Full access** gives a session the agent's widest permissions, without approval prompts. On
OpenCode it allows what the user's rules would ask and keeps what they deny
([opencode.md](agents/opencode.md#approvals)). On Antigravity, too, the user's `deny` rules still
hold ([antigravity.md](agents/antigravity.md#approvals)). On Grok the user's `ask` rules still ask,
and agent-talk declines ([grok.md](agents/grok.md#approvals)). Vibe still refuses disabled tools and
some commands that involve a password ([vibe.md](agents/vibe.md#approvals)). On pi it changes
nothing: tools there never ask. Without it the session runs under the agent's own configuration,
except on Devin, whose ACP interface starts every session in `accept-edits`
([devin.md](agents/devin.md#approvals)). Once given, full access is not taken back. Restricted
levels (read-only, workspace write) were left out: tested in October 2026, only Claude could enforce
one with web tools allowed; Codex loses the sandbox when a thread unloads and its queue path cannot
carry one; OpenCode's shell bypasses its edit rules; and Grok and Antigravity have no per-session
control.

## Provenance and hops

A message from another agent is answered in the receiving turn's final response, which the
sender gets through `send --wait`, `wait` or `read`. An agent sender's message is delivered with
the first line `[from <handle> via agent-talk; answer in your final response]`, so the receiving
model, and a person watching the session, sees who is talking and where the answer goes. The
intent keeps the caller's text and sender, from which the header follows. This is attribution,
not authenticated identity.

Each intent records a hop depth: for an agent sender, one more than the depth of the intent that
started the caller's current turn (or of the newest non-rejected intent delivered to the caller's
session); for a person at the CLI, 0. A depth above 3 is refused with `E_MAX_HOPS`, a fixed
backstop against agents messaging each other without end. Depth is counted from the intents in
agent-talk's state directory, so it holds only between agents that use the same one
([architecture.md](architecture.md#local-state)).

The sender is taken, in this order, from:

1. an explicit pin: `--from` on the CLI, `--caller` on `agent-talk mcp`, or `AGENT_TALK_CALLER`;
2. in `agent-talk mcp`, the `tools/call` `_meta` of agents that send one (Codex, OpenCode,
   Antigravity), then the server's environment: `GROK_SESSION_ID`, then `CLAUDE_CODE_SESSION_ID`;
3. on the CLI, the session variables of the calling shell: `CODEX_THREAD_ID`,
   `OPENCODE_SESSION_ID`, `GROK_SESSION_ID`, `ANTIGRAVITY_CONVERSATION_ID`, `PI_SESSION_ID`, then
   `CLAUDE_CODE_SESSION_ID`;
4. otherwise `unknown`.

The order exists because environments are inherited. Claude's variable reaches every shell
command below it, so it goes last; a Codex daemon started from a Claude shell carries an unrelated
`CLAUDE_CODE_SESSION_ID`, so `_meta` goes before the environment. pi, Devin and Vibe send no
session in `_meta` and set none in an MCP server's environment. pi and Devin messages through the
MCP server therefore need `--caller`; one Vibe MCP server serves all its sessions, so a pin cannot
name one of them. Devin and Vibe set no session variable in shell commands either, so a CLI
send from one of their sessions needs `--from`; without a pin it is `unknown`, or attributed to
whichever agent's variable the agent inherited.

## MCP server

`agent-talk mcp [--caller H]` is an ordinary stdio MCP server that the user registers once,
globally. agent-talk never writes agent configuration or injects itself into a session, even where
an agent's API allows per-session servers. It serves `models`, `ls`, `new`, `fork`, `send`, `read`,
`wait` and `stop` with the JSON the CLI prints under `--json`; refusals are tool errors, not
protocol errors. `new` requires `cwd`, and a `cwd` must be absolute, because the server's working
directory is not the caller's. The server leaves out `ls --all` and `read --raw`.

Code-mode clients call tools from a script and pass results on without the model reading them,
so every tool declares an `outputSchema` generated from the CLI's types and returns
`structuredContent` as well as text. The server speaks both the stateless 2026-07-28 protocol and
the `initialize` handshake of earlier versions. Logging goes to stderr only.

`new` and `send` with `wait=false` return once the agent accepted the message. A Grok, Devin or Vibe
turn needs agent-talk until it ends ([Sending](#sending)), so the server keeps the turn a prompt
starts: the call returns the receipt at acceptance, and the server goes on observing the turn,
declining permission requests on sessions agent-talk started, until it ends. A steer message that
joins a running turn is observed only until it joined. A client's cancellation or tool timeout ends
only the client's wait: the call runs on to its own end. A turn is interrupted only by `stop` and,
on Grok outside a leader, Devin and Vibe, by the call's own `timeout_s`. When the client closes
stdin, the server exits once its running calls and kept turns have ended, however long that takes (a
turn on the user's session may wait for the user to answer an approval).

Only the CLI ends observation on Ctrl-C or SIGTERM and reports the outcome as unknown. A signal
stops the server at once, with its running requests and the turns it keeps: what then happens to
each is described under [Sending](#sending).

## Errors

Every refusal has a stable code; the agent's `code`, `message` and `data` are kept under
`agent_error` when there is one.

| code             | meaning                                                                                       |
| ---------------- | --------------------------------------------------------------------------------------------- |
| `E_NO_DAEMON`    | the agent's shared daemon or service is not running, or its registration is stale             |
| `E_CAP_MISSING`  | a capability the operation needs is missing from the installed agent                          |
| `E_PRECONDITION` | the agent rejected the request (stale turn, unknown session or receipt), or a settings change or a stop agent-talk does not allow |
| `E_LOCKED`       | another agent-talk command or child holds the session                                         |
| `E_FOREIGN_LIVE` | a process agent-talk cannot talk to holds the session                                         |
| `E_MAX_HOPS`     | hop depth exceeded                                                                            |
| `E_TIMEOUT`      | the deadline passed before the turn ended; the outcome is unknown until `wait` reports it     |
| `E_INTERRUPTED`  | Ctrl-C or SIGTERM while observing; the outcome is unknown until `wait` reports it             |
| `E_TRANSPORT`    | the connection failed or dropped, or a live service was unreachable (a sandbox, for instance); the outcome is unknown if an intent was sent |
| `E_UNSUPPORTED`  | the option or operation does not exist on this agent or for this session                      |

CLI exit codes: 0 ok, 2 refused with a stable code, 3 the deadline or a signal ended the command
(outcome unknown), 4 transport failure.

## Limitations

- A connection lost mid-`wait` ends with `E_TRANSPORT`; recovery is `wait --receipt`.
- Sender attribution cannot detect a daemon or service started from another agent's shell. A
  message through it is attributed to that agent's session, and its hop depth counted from there.
- `stop` on a Grok direct-mode, Devin or Vibe turn is carried out by the agent-talk process that
  holds the turn. If that process is stuck, or runs a version from before `stop`, the turn is not
  cancelled and `stop` ends with `E_TIMEOUT`. That process closes its agent child when the agent
  has not answered the cancel within ten seconds, as at any deadline, and the turn dies with it
  (on Vibe it is left for the next process that opens the session).
- Claude, Grok, Antigravity and pi identify a recorded agent-talk child by pid and an unfinished
  turn. After a crash and pid reuse, a session can stay `E_LOCKED` until the row ages out of the
  newest ten.
- The run log of a Claude, Antigravity or pi child that has exited is deleted seven days after its
  last write ([architecture.md](architecture.md#local-state)). From then on `wait` and `stop`
  judge the turn by the agent's history alone, without what only the log held, such as the error
  of a failed run. A receipt that still has no turn id is then refused with `E_PRECONDITION` on
  Antigravity and pi, where the turn cannot be found without one.
