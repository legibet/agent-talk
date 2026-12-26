# Mistral Vibe

agent-talk drives Vibe sessions through Vibe's app server, with one `vibe-app-server` child per
command, for writes and reads alike. Verified on Vibe 3.2.9; `vibe -p`, `vibe-acp`, untrusted
folders, signals and unsupported levels were last checked on 3.2.7.

## Interface

The app-server protocol is line-delimited JSON-RPC over stdio. Vibe's own TUI and `vibe -p` run on
it, and Mistral documents it in the Vibe repository (`docs/reference/app-server-protocol.md`).

- The wire is strict: the server refuses a field it does not know, and exits on a message without
  `params`. Error codes are strings (`conflict`, `not_found`, `invalid_params`).
- A connection that opens no session reads any session, whoever holds it. One that starts, resumes
  or forks a session holds it until the child exits ([Writers and liveness](#writers-and-liveness)).
- Every session is opened `headless`, as `vibe -p` does. Otherwise Vibe would start the session's
  scheduled loops and goals, which would run turns of their own on agent-talk's connection and be
  cut off with it.
- The child runs without `--cli-plugins`, which Vibe's own CLI passes: the CLI's built-in plugins
  are not loaded in agent-talk's turns.

The other interfaces were not taken:

- `vibe -p` cannot change the model or level of an existing session, name or fork a session, nor
  keep a turn that a killed process left from running again on the next message.
- `vibe-acp` reports no turn id, takes no client message id, and holds the session like any other
  opener, so it would add a second protocol and remove none of the constraints.
- Vibe's session files have an internal layout, and the app server answers the same reads.

## Sessions and history

- **Starting.** agent-talk chooses the session id. Vibe saves a session at its first turn, so a
  refused start leaves nothing. `session/start` carries `sessionOnly: true`: without it Vibe writes
  the model and level to the user's `config.toml` as the new default.
- **Turns.** A turn's id is Vibe's own, returned by `turn/start`. agent-talk's client message id
  becomes the id of the user entry and the turn's `inputEntryId`, which is how `read` attributes a
  prompt and `wait` finds the turn of a receipt that never got its turn id.
- **One status per session.** `session/read` reports the latest turn only. For an earlier one the
  entries stay, but nothing says how it ended ([Limitations](#limitations)).
- **Entries.** History is a list of `message`, `reasoning`, `effect` (a tool call and its state) and
  `callback` (an approval request) entries. `read` shows messages and tool calls and leaves the rest
  to `--raw`.
- **The reply** is not part of a turn. It is the assistant message with no later message or tool
  call in its turn. Partial text that an interrupt or a failure cut is kept by Vibe, marked
  `discarded`, and reads as `commentary`.
- **Finding a turn's entries.** Vibe applies the `turnId` filter of `session/history/list` to a
  window of the newest entries, 500 at first, and answers empty for an older turn, without an error.
  agent-talk therefore reads the history back from its newest entry, unfiltered.
- **Forking.** Vibe saves a fork at once and gives it its source's directory, model, level and
  approval policy, but no title. It ignores a policy named in the fork request. So agent-talk sets
  the policy (the user's default, or full access) before the fork's first message, then the model,
  level and name it was given. If one of those is refused, the fork stays behind unused, possibly
  with its source's policy, and the error names it.
- A fork's history is its source's messages only, as entries without a turn. `read` reports each
  under its own entry id as the turn id.
- `ls` starts no server when Vibe's home (`$VIBE_HOME`, else `~/.vibe`) does not exist.

## Writers and liveness

- A process that opens a session holds Vibe's lease on it until it closes the session or exits, idle
  or not. A second opener, to resume or to fork, is refused `conflict` with
  `harnessCode: "session_busy"` and the holder's pid, before anything is written. That is `E_LOCKED`
  when the pid is a child agent-talk recorded for the session, else `E_FOREIGN_LIVE`.
- An idle TUI holds its session too, and Vibe lists that session as `idle`. In `ls`, a held session
  that Vibe calls idle is therefore `unknown` with `loaded: yes`. The holders come from
  `session/lease/subscribe`, which covers every process.
- Reading is not free of writes on Vibe's side: the subscription removes lease files whose process
  is gone, as a Vibe process also does at its first open (from Vibe's source), and a listing can
  stamp sessions with the Vibe project their folder belongs to.

## Sending and turn end

- **A turn does not end with its process.** When the child goes away during a turn (closed stdin,
  any signal), Vibe keeps the turn as left running. The next process that opens the session carries
  it on, unless it asks Vibe to end it, and that can run a cut tool call again. So a command
  observes its turn to the end even without `--wait`, and at a deadline or signal it ends the turn
  with `turn/interrupt`. Vibe confirms with `turn/completed` well within a second and stops the
  running tool.
- For the turn of a command that was killed outright, `send` opens the session with
  `interruptLeftTurn: true`, which makes Vibe end the left turn instead of carrying it on.
- **A send while a turn runs is refused by the lease**, a steered one too. Vibe can queue and steer,
  but only on the connection that holds the session, which no later command can reach.
- For the same reason `stop` asks the command that holds the turn to interrupt it
  ([architecture.md](../architecture.md#adapters)).
- `wait` on a turn that no command is observing polls `session/read` once a second, because Vibe
  sends a turn's events only to the connection that holds the session. A reader sees a left turn as
  `interrupted`, so a turn that reads `in_progress` has a live process. Vibe reports the status of
  the session's latest turn only, so a turn that is no longer the latest has ended, with a status
  Vibe no longer tells.

## Approvals

A session runs under an approval policy stored with it: `ask`, `accept-edits`, `smart-approve` or
`auto-approve`. A session agent-talk starts without `--full-access` gets the user's default policy.

- Vibe sends an approval request only to a client that declared the `approval` callback kind.
  agent-talk declares none, so Vibe denies the tool call itself: the call fails `tool_denied`, the
  model goes on, and the turn ends normally. agent-talk reports each such call as `denied`.
- This also holds in the user's sessions, since the lease leaves no other client attached to answer.
- `headless` does not do this. A headless session still sends its requests to a client that declared
  the kind.
- Full access is the policy `auto-approve`. Vibe stores it with the session at once, and every later
  opener gets it, the user's TUI included. It still denies tools the user's configuration disables,
  shell commands that hand `sudo` a password, and background commands that would prompt for one, and
  Vibe refuses the policy itself when `enable_auto_approve` is off (from Vibe's source).

## Settings

Rules: [behaviour.md](../behaviour.md#settings).

- The model is a model alias from the user's Vibe configuration, the level one of that model's
  thinking levels. An unknown model is refused at once. A level is not checked: one the model lacks
  can fail the turn at the provider.
- Each model has a level of its own in the running server, so a model change replaces the level. A
  `send` with a model therefore also sets the level the session's settings hold.
- `config/model/write` needs `sessionOnly: true`, as `session/start` does. It can refuse inside a
  successful response (`rejected`, `failures`), which fails the send like an error.
- Vibe saves the approval policy at once, so it stays even when the message is then refused. Model
  and level are saved when the next `turn/start` is handled, before Vibe prepares the message
  ([Limitations](#limitations)).
- Just after the handshake the server can list only the configured default model. `models` waits for
  `config/changed`, which announces the catalogue to a connection that subscribed. Vibe sends none
  when the catalogue was loaded before the subscription. The wait then runs out after five seconds,
  and the list is complete.

## Caller identity

Vibe gives a shell command only `VIBE_SESSION=1`, a flag without the session's id. It starts stdio
MCP servers with a minimal environment, shares them between sessions, and names no session in the
`_meta` of their calls.

## Limitations

- A Vibe caller is `unknown`, or attributed to the agent whose session variable Vibe inherited,
  unless pinned with `--from`. An MCP server of Vibe's serves all its sessions, so `--caller` cannot
  name one of them.
- A session open in another process (a TUI, `vibe -p`, an ACP client) is read-only for agent-talk
  until that process closes it or exits, and cannot be forked meanwhile.
- `wait` and a repeated `stop` on a turn that is no longer the session's latest report `unknown`,
  with the turn's reply.
- A command killed outright (SIGKILL) leaves its turn for the next opener. agent-talk's next `send`
  ends it. A Vibe TUI or `vibe -p` that resumes the session carries it on without asking.
- A session with a left turn cannot be forked, although it reads as idle and its turn as
  `interrupted`: Vibe answers "Cannot fork yet: a turn is still running", to which agent-talk adds
  the way out. Any `send` to it ends the left turn, and the fork then works.
- `send` ends any turn a process left unfinished in the session, the user's too (a TUI that crashed
  during a turn). Otherwise Vibe would run that turn on agent-talk's connection, before the message
  and without anyone to approve its tool calls. A reader can tell such a turn from an
  interrupted one only by the reason on a tool call that was cut, and there may be none, so the send
  is not refused.
- Vibe saves model and level before it prepares the message. A message it then refuses (an `@path`
  to a file it cannot read, or more than eight files) leaves the new model with the session while
  agent-talk's settings keep the old one.
- Vibe prepares the message text: an `@path` that names a file under the directory has the file's
  content attached, and `/name` of one of the user's skills loads that skill (the skill part from
  Vibe's source).
- A session in Vibe's older store format gets a new id when Vibe opens it. `send` to its old handle
  is refused after that import, naming the new session (from Vibe's source; not tried).
- With Vibe's session logging turned off, Vibe keeps a new session only as long as its process
  lives, so the handle `new` returns names nothing afterwards (from Vibe's source).
- A session started in a folder the user has not trusted runs without the folder's `AGENTS.md` and
  `.vibe/` configuration. agent-talk never trusts a folder.
- A command takes about two seconds to a first read and about six to an accepted turn: the server's
  startup and the opening of the session.
