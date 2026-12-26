# OpenCode

agent-talk is an HTTP client of the user's background service (`opencode serve --service`),
shared by every OpenCode client, and follows turns over its SSE event stream. Verified on
OpenCode 2.4.3. Sending, event filtering, permission rejection and execution outcomes were
also checked on services 0.0.0-dev-1499 and 0.0.0-dev-1500. Delivery, steering, forks,
settings and interrupts were rechecked on 0.0.0-dev-1615.

## Interface

- The registration `$XDG_STATE_HOME/opencode/service.json` (default
  `~/.local/state/opencode/service.json`) holds `{url, pid, version, password}`; requests use
  basic auth with the password, read on every connect and never stored. `GET /api/info` has no
  service id, so its pid is compared with the registration's.
- A missing registration, a dead or different pid, or a `401` (stale password) is `E_NO_DAEMON`;
  a connect failure while the pid is alive is `E_TRANSPORT` (a sandbox, for instance).
- Any request naming a directory makes the service load that location for its lifetime, so
  agent-talk sends only directories it was given.
- The service answers a location's first requests before its plugins have loaded the
  configuration, and no read request waits for them: `GET /api/agent` lists no agent, then the
  built-in agents with their built-in rules, and only then the user's; `GET /api/model` lists no
  model or only some providers' models. `GET /api/plugin` lists nothing until the location's
  first set of plugins, the agents and providers among them, is active. So before reading the
  default agent's rules (`new`, `send --full-access`), the default model (`send --effort` on a
  session without a model) or the model list (`models`, in the service's own location),
  agent-talk polls `GET /api/plugin` every 50 ms until it lists plugins. The service emits a
  `plugin.updated` event at that moment, but not for a location loaded earlier, so a poll is
  simpler than subscribing and reading the list as well. A location takes 0.13 to 2.4 s to load;
  after 10 s agent-talk gives up with `E_TRANSPORT` before creating or sending anything.
- Events come over one global stream (`GET /api/event`) without replay. Slow subscribers can
  lose the connection, so agent-talk repeats the `types` query parameter to receive only
  `permission.asked`, `permission.replied`, `session.inbox.delivered` and the three execution
  outcomes (`session.execution.succeeded`, `.failed`, `.interrupted`). It subscribes before
  submitting, filters by session id locally and checks history and pending permissions.
  Executions continue without subscribers.

## Sessions and history

- `new` creates the session with its location, model, effort as the model's `variant`, title
  and permission rules ([Approvals](#approvals)), then sends the first prompt as a queue send. An
  effort without a model applies to the user's default model. An unknown model or variant is
  accepted, and the turn then fails.
- `fork` is `POST /api/session/{id}/fork` with an empty body: a new session in the source's
  location holding the whole history, with the source's model, variant and permission rules and
  the title `<source's title> (fork #1)`. The rules are the source's, so agent-talk replaces them
  at once with its own ([Approvals](#approvals)), in the `PATCH` that also sets a given name, and
  sets the model only for a given `--model` or `--effort`. Everything else that can fail (the
  source's location and model, the rules) is read before the fork is made. The fork runs nothing
  until its rules are replaced; when that is refused the error names the fork, which stays
  unused. The service puts a notice into the fork's inbox that tells the model it works in a
  copy. The notice is a steer item, so the first prompt is sent as a steer and shares a model
  step with it; queued behind it, the model would answer the notice first. `read --all` shows
  the notice as a runtime message, and `stop` does not take it for what started the turn.
  Copied messages get new ids: the source's turn ids do not exist in the fork, and its copied
  prompts show no sender. A source whose execution runs is copied without the unfinished reply.
  A session without messages cannot be forked (400 `empty_session`).
- There is no turn id; execution events carry only the session id. The client may choose the
  user message id and attach `metadata`, both stored verbatim, so agent-talk's message id (in the
  service's ascending format, so that clients sorting by id keep the order) is the turn id and
  the queue id, and the metadata carries receipt, sender and depth.
- History pages by opaque cursor, in delivery order. A page that starts mid-turn takes its turn
  from the rows behind it, read back to the newest `user` row or `idle` row (see Sending and
  turn end). A turn lookup searches a bounded number of pages back; an older message reports as
  absent.
- `read` shows `user` rows as prompts and `synthetic` rows as `other` from `runtime`. The last
  text of an assistant row that finished with `stop` is `final`, its other text `commentary`.
  A tool call shows its first 120 characters of input. A background shell or Code Mode job
  can return a whole build log in one message, so `read --all` keeps the first and last 1,024
  characters of long outputs. Subagent replies stay whole. `read --all --raw` keeps every row
  in the page intact.
- `ls` lists top-level sessions, archived ones included (`--all` adds sub-sessions); `--cwd`
  matches the directory exactly. `name` and `preview` are both the session's title. The service
  returns a next cursor with the last page as well, so a page shorter than the limit ends the
  listing.

## Writers and liveness

The service holds every session and every client goes through it, so there is no foreign writer
to refuse and no lock; `loaded` is always `yes`. `GET /api/session/active` is the only running
indicator, and a session waiting on a permission request still counts as running.

## Sending and turn end

- A prompt to a busy session never fails, and the default delivery is `steer`, so agent-talk
  always sets it. `queue` runs after the current reply, inside the same execution. `steer` joins
  the running execution at the next step boundary together with every other pending steer item,
  possibly answered in one reply. On an idle session either starts an execution.
- A message is `pending` while in the session's inbox and `running` once delivered. A lookup reads
  the inbox before history, so a message moving from one to the other is not missed.
- Queue items pending at a user interrupt or at a failed execution stay dormant until another
  execution runs; after a `shutdown` interrupt they run at once in a successor.
- An execution end writes an `idle` row with `outcome: succeeded|failed|interrupted`; a failed
  one carries its `error` and can have no assistant row (an unknown model). The exception is an
  interrupt with reason `shutdown` (a message-less permission reject, the service going down):
  no `idle`, and the aborted assistant row stays last.
- A service restart can leave an assistant step unfinished or mark it `aborted`. The service
  writes a `synthetic` row with `metadata.notice: restart` and continues the execution to its
  `idle`. If the turn completes, the earlier step's error remains visible in `read --all` and
  `turn.error` is null. An unfinished step without `finish` can hold the whole answer, so its
  last text counts as a reply when the restart notice follows it directly.
- One execution can contain several replies. A user message after an assistant step with
  `finish: stop` starts a new turn. Model, agent and location switches, system rows and
  compaction can appear between the reply and the prompt. The previous turn is already
  `completed`, even if the next one fails or is interrupted. This also applies to a steer
  delivered after the reply. A steer delivered during tool work shares the pending reply.
  `wait` checks history on subsequent deliveries as well as on execution end so that the
  first caller need not wait for the second reply.
- Otherwise the turn ends at the first `idle` (status = its outcome), or as `interrupted` at
  an aborted assistant step followed directly by a user message or still last once the
  session is inactive on a second read. A restart notice or further steps after an abort
  can continue the same turn.
- **Stop** is `POST /api/session/{id}/interrupt`, which takes no message id: it interrupts
  whatever execution the session runs (`{"interrupted": true}`, or `false` on an idle session),
  kills its tool process and writes the aborted assistant row and an `idle` with
  `outcome: interrupted` (2.4.2). So `stop` checks that the named user message is still
  part of the running turn and the first input of that turn came from agent-talk.
  Stopping an earlier, answered message returns its reply and leaves the next turn running.
  Messages still in the inbox stay there until the next execution.
- The reply consists of the `final` messages after the turn's last input (a user message
  or a `synthetic` row other than a restart notice), joined in order, or the last assistant
  text after that input if there is no final message.
- The service writes a background job's result as a `synthetic` row (see Limitations). One that
  opens an execution, after an `idle`, is a turn of its own whose id is the row's id: `read`
  shows it and its reply under that id, and `wait --turn` on it returns that reply. `stop`
  refuses it, since no agent-talk message started it. A result delivered while an execution
  runs joins that execution's turn, as a steered message does.

## Approvals

The service does not replay `permission.asked`, so agent-talk also lists pending requests.
An unanswered request blocks with no timeout. `reject` with a `message` hands the text
to the model and the execution continues; a message-less `reject` interrupts it (`shutdown`), so
agent-talk always sends a message. The TUI's Reject on a top-level session sends none, so a user
who rejects there ends the turn `interrupted`. A `reject` also rejects the other pending requests
of the same step (read in source), so a reject that finds its request gone records `resolved`.
`always` would save a project-wide rule.

A request is answered by the last rule matching action and resource in the agent's ruleset
followed by the session's, and asks when none matches; the agent's ruleset already holds the
user's configuration. A session without an agent runs the default agent, which `GET /api/agent`
lists first: the configured `default_agent` if it is a primary agent and not hidden, else
`build` on the same condition, else the first such agent. A session agent-talk starts therefore
gets session rules at creation, and again at the `send --full-access` that turns full access
on, so that the service itself answers what would wait for an answer:

- the default agent's rules from its first `ask` on, in order, with every `ask` turned into
  `deny`, or into `allow` under full access. Allowed and denied requests keep their answer, the
  user's denials included. Appending one `deny` or `allow` per `ask` rule instead would override
  a later, narrower rule of the user's. The rules before the first `ask` are left out because
  sub-sessions of the subagent tool inherit session rules, and a full copy (which starts with
  `* * allow`) overrode a sub-agent's own denials;
- the question tool is denied: nobody answers it in these sessions.

Full access keeps the user's denials rather than allowing everything: the user decided what the
agent may not do, and agent-talk only stands in for the person who would answer the asks. On
2.2.0, for instance, the browser plugin denies its tools to every agent after the user's
configuration, and appends allow rules to a session's rules while the desktop app attaches a
browser to it (read in source). Each `send --full-access` sets the session's rules again from the
default agent's current ones, which replaces the allow-all rule agent-talk 0.4.0 and earlier gave
and any rule added to the session since.

The model sees a tool denied for every resource as absent, and a denied call as a tool error;
the turn continues (2.0.23). Requests that still reach agent-talk (a plugin hook can turn an
answer into `ask`) get `reject` with a message, and only once agent-talk's own message was
delivered: earlier requests belong to the execution ahead of it. A TUI in auto-accept mode
(`session.permissions: "autoaccept"` in its `cli.json`, or `--auto`: a setting of the TUI
process, not of a session) answers `once` to every pending request of the session it displays
and its sub-sessions, so while such a TUI shows a session agent-talk started, its requests are
approved. The desktop app with auto-approve on (an app setting, with per-project overrides)
answers `once` to every request on the service in a project the setting covers, whichever
client started the session and whether or not the app shows it, within about 160 ms, before a
reject can arrive.

## Settings

The session stores its model, variant and rules, and the prompt has no model field, so `send
--model`, `--effort` and `--full-access` change the session itself (`POST
/api/session/{id}/model`, a `PATCH` of its permissions), before the message is recorded: a
refused change is a plain error without a receipt. A model change carries the session's stored
effort. The service reads the session's values at each step, so a change also covers the rest
of an execution already running and the prompts queued behind it, and the user's TUI follows it;
a permission request already pending is not re-evaluated.

A changed toolset writes a `system` row into history and the model's context, and a model that
was refused a tool earlier can go on treating it as missing (2.0.23). `send --full-access` adds
only the tools of actions that were asks, so the row stays small; `new --full-access` writes no
row.

## Caller identity

Shell commands get `OPENCODE_SESSION_ID`, which overwrites an inherited value. MCP `tools/call`
carries `_meta["ai.opencode/sessionID"]` (the docs say it can be absent). One MCP server process
serves every session of a location, so its environment does not name the caller.

## Limitations

- Subagents run in the background: the subagent tool returns at once, and a turn that starts
  one ends with its own reply, often a note that the results will follow. Each result arrives
  later as a `synthetic` row (`<background-result kind="subagent" …>`), usually in an execution
  and a turn of its own (see Sending and turn end); background shells report the same way.
  `wait` on the first turn does not cover them; `read` shows them.
- `stop` checks the running turn and then interrupts the session in separate requests. If
  the next turn starts in between, it can take the interrupt instead. The service offers
  no interrupt that names a turn.
- An aborted step immediately before a user message ends the previous turn. If other rows
  intervene, or a `synthetic` row follows the abort, history may leave it unclear who started
  the current turn. `stop` refuses in that case, including after a service restart.
- A clean end of the event stream during `wait` re-reads history once before `E_TRANSPORT`.
- History alone cannot tell a message-less reject from a graceful shutdown, a crash mid-step from
  a running step, a `shutdown` interrupt before the first step from steer batching, or a queued
  item delivered into a reloaded continuation from a successor execution.
- The rules of a session agent-talk started are a copy taken at `new` or `send --full-access`:
  later changes to the user's configuration, approvals saved with `always` and plugin permission
  hooks do not reach them, and sub-sessions inherit them. A sub-agent, or an agent the user
  switches the session to (in the TUI the switch takes effect with the user's next prompt
  there), thus gets the default agent's answer for what the copied rules match: its own denial
  is lifted for what the default agent allows after its first `ask`, and under full access for
  what the default agent asks. Observed for an ask: after a switch to the plan agent, full
  access let it read a file its own rules ask about. A lifted denial was read in source only.
- A `send --full-access` while the desktop app has a browser attached to the session replaces the
  allow rules the attachment appended (read in source).
