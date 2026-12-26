# Mistral Vibe

agent-talk drives Vibe sessions through Vibe's app server, one `vibe-app-server` child per
command, for writes and reads alike. Verified on Vibe 3.2.7 and rechecked on 3.2.9.

## Interface

The app-server protocol (line-delimited JSON-RPC 2.0 over stdio) to one `vibe-app-server` child
per command, started with the child environment ([architecture.md](../architecture.md#local-state))
and Vibe's stored login. The protocol is the one Vibe's own TUI and `-p` run on, and Mistral
documents it in the Vibe repository (`docs/reference/app-server-protocol.md`). The handshake is
`initialize` with `clientInfo` (`entrypoint: "programmatic"`), then the `initialized`
notification. Every message carries `params`, error codes are strings (`conflict`, `not_found`,
`invalid_params`), and the server refuses a field it does not know.

Every session is opened `headless` (`agentConfig.headless`), the mode `vibe -p` runs in: Vibe
then starts none of the session's scheduled loops or goals, which would run turns of their own
on agent-talk's connection and be cut off with it, and offers the model no todo plan.

A connection that opens no session reads any session, whoever holds it: `ls`, `read`, `wait`
and `models` use one. A connection that starts, resumes or forks a session holds it until the
child exits ([Writers and liveness](#writers-and-liveness)).

The other interfaces were not taken:

- `vibe -p` cannot change the model or level of an existing session, name or fork a session,
  nor keep a turn that a killed process left from running again on the next message.
- `vibe-acp` reports no turn id, takes no client message id, and holds the session lease like
  any other opener, so it would add a second protocol and remove none of the app server's
  constraints.
- Vibe's session files are read by no command: their layout is internal, and the app server
  answers the same reads.

## Sessions and history

- Session ids are UUIDs, chosen by the client at `session/start`. One store serves TUI, `-p`,
  ACP and app-server sessions.
- A turn has an id of Vibe's (`turn-…`), returned by `turn/start`. agent-talk sends its client
  message id as `clientUserMessageId`, which becomes the id of the user entry and the turn's
  `inputEntryId`: `read` attributes a prompt by it, and `wait` finds by it the turn of a receipt
  that never got its turn id.
- History is a list of entries: `message` (user or assistant text), `reasoning`, `effect` (a
  tool call and its state) and `callback` (an approval request). `read` pages
  `session/history/list`, newest page first. A user message is a `prompt`. The assistant
  message with no later message or tool call in its turn is `final`, unless that turn is the
  session's running one; other assistant text is `commentary`, and so is the partial text Vibe
  keeps, marked `discarded`, from a reply that an interrupt or a failure cut. Each tool call is
  one `other` message with its state. Reasoning and approval entries are left to `--raw`.
- Vibe reports the status of one turn per session, the latest, in `session/read`; a turn itself
  carries no reply, so the reply is the turn's `final` message. For an earlier turn Vibe keeps
  the entries but no status ([Limitations](#limitations)). A turn's entries are found by reading
  the history back from its newest entry: the `turnId` filter of `session/history/list` covers
  the newest 500 entries only. A lost receipt's turn is found the same way, by its user entry.
- `new` is `session/start` with the directory, the settings, the name as `title` and
  `sessionOnly: true`, then `turn/start`. Vibe saves a session at its first turn, so a refused
  start leaves nothing. Without `sessionOnly`, Vibe writes the model and level to the user's
  `config.toml` as the new default.
- `fork` is `session/fork` on a connection that holds nothing. Vibe saves the fork at once and
  attaches it to the connection. The fork takes its source's directory, model, level and
  approval policy, and no title. Its history is the source's messages only, as entries without
  a turn; `read` reports each under its own entry id as the turn id. Before the fork's first
  message agent-talk sets its approval policy (the user's default, or full access), then the
  model, level and name it was given. If one of those is refused the fork stays behind unused,
  possibly with its source's approval policy, and the error names it.
- `ls` is `session/list`, which returns root sessions, newest first, with Vibe's own cursor;
  `name` is the title, `preview` Vibe's preview of the first prompt. `origin` is `vibe` for
  every session agent-talk did not start. `ls` starts no server when Vibe's home (`$VIBE_HOME`,
  else `~/.vibe`) does not exist.

## Writers and liveness

A process that opens a session holds Vibe's lease on it until the process exits, idle or not,
and a second opener is refused: `session/resume`, `session/fork` of it and `session/delete`
fail `conflict` with `harnessCode: "session_busy"` and the holder's `process_id`, before
anything is written. agent-talk maps it to `E_LOCKED` when the pid is a child it recorded for
the session, else `E_FOREIGN_LIVE`, keeping the agent's error. Since Vibe enforces the lease,
agent-talk takes no lock of its own.

`session/lease/subscribe` lists the sessions held by any process. In `ls` a held session is
`running` or `waiting` (an approval is open) as `session/list` says, else `unknown` with
`loaded: yes`, since an idle TUI holds its session too; a session nobody holds is `idle`, or
`unknown` when the listing still called it running. Vibe's server does its own upkeep while it
answers: the subscription's first poll removes lease files whose process is gone, as every Vibe
open does, and a listing can stamp sessions with the Vibe project their folder belongs to.

## Sending and turn end

- `send` reads the session (`session/read`: it exists, its directory is still there), then
  opens it with `session/resume {interruptLeftTurn: true}`, applies a settings change, records
  the intent and the child's pid, and calls `turn/start`. Its response is the acceptance and
  carries the turn id; an error there rejects the receipt.
- Vibe admits one process per session, so a send while a turn runs is refused by the lease, a
  steered one too: Vibe queues and steers only on the connection that holds the session, which
  no later command can reach.
- The `turn/completed` notification ends the turn, with its status (`completed`, `failed`,
  `interrupted`) and error. agent-talk then reads the turn's entries for the reply and for the
  tool calls Vibe denied.
- A turn does not end with its process. When the child goes away mid-turn (closed stdin, any
  signal), Vibe keeps the turn as left running, and the next process that opens the session
  runs it again from its last step, repeating what a cut tool call did. So a command observes
  its turn to the end even without `--wait`, and over MCP the server keeps it
  ([behaviour.md](../behaviour.md#mcp-server)). At a deadline or signal agent-talk ends the turn
  with `turn/interrupt`, which stops a running tool within a second, and waits up to ten
  seconds for `turn/completed`. For the turn of a command that was killed outright,
  `interruptLeftTurn` on the next `send` makes Vibe end the left turn instead of running it.
- `stop` cannot interrupt the turn itself: `turn/interrupt` works only on the connection that
  holds the session. It records a request in agent-talk's store, which the command holding the
  turn reads within a second. That command interrupts as at a deadline and settles the receipt
  with the `interrupted` turn, and `stop` returns once the child has exited and the lease is
  free.
- `wait` on a turn no command is observing polls `session/read` once a second until the
  session's latest turn, when it is the one asked for, is no longer `in_progress`. A reader
  sees the turn of a holder that has gone as `interrupted`, so a turn that reads `in_progress`
  has a live process. A turn that is no longer the latest has ended; `wait` returns it with its
  reply and the status `unknown`. A receipt without a turn whose child has exited is looked up
  in the history by its message id, and is `unknown` when no entry carries it.

## Approvals

A session runs under an approval policy stored with it: `ask`, `accept-edits`, `smart-approve`
or `auto-approve`. A session agent-talk starts without `--full-access` gets the user's default
policy (`default_approval_policy` in Vibe's configuration).

Vibe sends an approval request only to a client that declared the `approval` callback kind at
`initialize`. agent-talk declares none, so Vibe denies the tool call itself: the call fails
`tool_denied`, the model goes on, and the turn ends normally. This holds on every session
agent-talk runs a turn in, the user's included, since the lease leaves no other client attached
to answer. agent-talk reports each such call with the turn as `denied`.

Full access is the policy `auto-approve`: `agentConfig.approvalPolicy` at `session/start`,
`session/approvalPolicy/update` on an existing session. Vibe stores it with the session at
once, and every later opener gets it, the user's TUI included.

## Settings

- Model is a model alias from the user's Vibe configuration, level one of that model's thinking
  levels. On `new` they go with `session/start`; `send` sets them with `config/model/write`
  (`sessionOnly: true`) after opening the session. An unknown model is refused at once
  (`invalid_params`, `E_PRECONDITION`). A level is not checked: one the model lacks fails the
  turn at the provider.
- Each model has a level of its own in the running server, so a model change replaces the
  level. With a model, `send` therefore also sets the level the session's settings hold.
- Vibe keeps model, level and policy with the session, so `send` applies only the values it is
  given. The policy is saved at once and stays even when the message is then refused. Model and
  level take effect at once but are saved when the next turn starts, so they follow the
  message. `config/model/write` can refuse inside a successful response (`rejected`,
  `failures`), which fails the send like an error.
- `models` is `config/read`, asked after `config/subscribe` announced the catalogue with
  `config/changed`: until then the server lists only the configured default model. agent-talk
  waits up to five seconds for the announcement.

## Caller identity

Vibe gives a shell command only `VIBE_SESSION=1`, a flag without the session's id, and starts
stdio MCP servers with a minimal environment, shared by all sessions, and no session in
`tools/call` `_meta`.

## Limitations

- A Vibe caller is `unknown`, or attributed to the agent whose session variable Vibe inherited,
  unless pinned with `--from`. An MCP server of Vibe's serves all its sessions, so `--caller`
  cannot name one of them.
- A session open in another process (a TUI, `vibe -p`, an ACP client) is read-only for
  agent-talk until that process exits, and cannot be forked meanwhile.
- No queue and no steer, and a command stays for its whole turn; a `--wait` deadline or a
  signal interrupts the turn.
- Only the latest turn of a session has a status. `wait` and a repeated `stop` on an earlier
  turn report `unknown` with the turn's reply.
- A fork copies messages only, without tool calls and turn ids.
- A command killed outright (SIGKILL) leaves its turn for the next opener. agent-talk's next
  `send` ends it; `vibe -p` on that session runs it again, and what a Vibe TUI does with it is
  unverified.
- `send` ends any turn a process left unfinished in the session, the user's too (a TUI that
  crashed mid-turn): Vibe would otherwise run that turn again on agent-talk's connection, before
  the message and without anyone to approve its tool calls. A reader cannot tell such a turn
  from an interrupted one beforehand, so the send is not refused.
- Vibe saves model and level before it prepares the message. A message it then refuses (an
  `@path` it cannot attach) leaves the new model with the session while agent-talk's settings
  keep the old one.
- A session in Vibe's older store format gets a new id when Vibe opens it. `send` to its old
  handle is refused after that import, naming the new session (from Vibe's source; no such
  session was at hand).
- With Vibe's session logging turned off, Vibe keeps a new session only as long as its process
  lives, so the handle `new` returns names nothing afterwards (from Vibe's source).
- Vibe prepares the message text: an `@path` that names a file under the directory has the
  file's content attached, and `/name` of one of the user's skills loads that skill.
- A session started in a folder the user has not trusted runs untrusted, without the folder's
  `AGENTS.md` and `.vibe/` configuration; agent-talk never trusts a folder.
- A command takes about two seconds to a first read and about six to an accepted turn: the
  server's startup and the session open.
