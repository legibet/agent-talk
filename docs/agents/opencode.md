# OpenCode

agent-talk is an HTTP client of the user's background service (`opencode serve --service`), which
every OpenCode client shares, and follows turns over the service's event stream. Checked on
0.0.0-dev-1615 by use or in source, except where a statement names another version; a permission
request nobody else answers was last observed on dev-1499, the TUI on 2.4.3.

## Interface

- The service writes its address, pid and password to `$XDG_STATE_HOME/opencode/service.json`
  (default `~/.local/state/opencode/service.json`). agent-talk reads the password on every connect
  and never stores it. `GET /api/info` carries no service id, so its pid is compared with the
  registered one.
- A missing registration, a dead or different pid, or a `401` (stale password) is `E_NO_DAEMON`. A
  connect failure while the pid is alive is `E_TRANSPORT` (a sandbox, for instance).
- Any request that names a directory makes the service load that location, with the user's MCP
  servers, so agent-talk sends only directories it was given. The service unloads a location after
  an hour without activity (read in source), so the loading described next can happen again.
- The service answers a location's first requests before its plugins are active, and no read request
  waits for them. Until then `GET /api/agent` lists no agent, or the built-in agents without the
  user's rules, and `GET /api/model` lists no model or only some providers' models. A `new` in that
  time would fail, or copy rules that lack the user's. `GET /api/plugin` lists nothing until the
  agents and providers are active, so agent-talk polls it before it reads the default agent's rules,
  the default model or the model list, and gives up before anything is created or sent. The
  `plugin.updated` event comes at the same moment, but not for a location that was loaded earlier,
  so polling is simpler than subscribing and reading the list as well.
- The event stream (`GET /api/event`) covers all sessions and has no replay, and the service
  disconnects a subscriber that falls too far behind. agent-talk therefore requests only the event
  types it acts on, filters them by session, subscribes before it submits, and then reads history
  and the pending permission requests. Executions run on without subscribers.

## Sessions and history

- `new` creates the session with its permission rules ([Approvals](#approvals)) and sends the first
  prompt as a queued message. The effort is the model's `variant`, so an effort without a model
  applies to the user's default model. The service accepts an unknown model or variant, and the turn
  then fails.
- `fork` uses the service's own fork: a new session in the source's location with the whole history,
  the source's model, variant, agent and permission rules, and the title
  `<source's title> (fork #1)`, or `#2` for a fork of a fork. The source's rules are replaced at
  once with agent-talk's own. Everything else that can fail is read before the fork is made, and the
  fork runs nothing before its first prompt. When the change of rules or model is refused, the error
  names the fork, which stays unused.
- The service puts a notice into the fork's inbox that tells the model it works in a copy. The
  notice is a steer item, so the first prompt is sent as a steer too and is answered in the same
  step; queued behind the notice, the model would answer the notice first. `read --all` shows the
  notice as a runtime message, and `stop` does not take it for what started the turn.
- Copied messages get new ids, so the source's turn ids do not exist in the fork, and its copied
  prompts show no sender. The unfinished reply of a running source is not copied, so the fork begins
  with the source's unanswered prompt: `wait` on that prompt returns the fork's first reply, and
  `stop` refuses the fork's first turn. A session without messages cannot be forked (400
  `empty_session`).
- The service has no turn id, and its execution events carry only the session id. The client may
  choose the id of a user message and attach `metadata`, and the service stores both unchanged. So
  agent-talk's message id is both the turn id and the queue id. It has the service's own ascending
  format, so that clients that sort by id keep the order. The metadata carries receipt, sender and
  hop depth.
- History is in delivery order. A turn lookup searches a bounded number of pages back; an older
  message is reported as not found.
- `read` shows `synthetic` rows, which the service and its plugins write, as `other` messages from
  `runtime`. Background shell and Code Mode output is shortened there, because one result can be a
  whole build log. Subagent replies stay whole.
- `ls` lists top-level sessions, archived ones included (`--all` adds sub-sessions). `--cwd` matches
  the directory exactly. `name` and `preview` are both the session's title. The service returns a
  cursor with the last page as well, so a page shorter than the limit ends the listing.

## Writers and liveness

The service holds every session and every client goes through it, so there is no foreign writer to
refuse and no lock; `loaded` is always `yes`. `GET /api/session/active` is the only running
indicator, and a session that waits on a permission request still counts as running.

## Sending and turn end

- **Delivery.** The service accepts a prompt to a busy session and steers it by default, so
  agent-talk always names the delivery. A `queue` message runs after the current reply, inside the
  same execution. A `steer` message joins the running execution at the next step boundary, together
  with every other pending steer item, and one reply can answer them all. On an idle session either
  starts an execution.
- A message is `pending` while it is in the session's inbox and `running` once delivered. It only
  moves from the inbox to history, so a lookup reads the inbox first and cannot miss it.
- **Messages behind a turn that ends early.** After a user interrupt they stay in the inbox until
  something starts the next execution (a prompt, a background result), which delivers the steer
  items first and then the queued ones in order. After a failed execution they run at once, in a new
  execution. Only when the execution failed before it delivered anything do the messages already
  there wait as well (read in source).
- **Execution end.** The end of an execution writes an `idle` row with the outcome. A failed one
  carries its error there and can have no assistant row (an unknown model).
- **Several turns in one execution.** A user message after a finished reply (`finish: stop`) starts
  a new turn, whether it was queued or is a steer that arrived too late for the reply. The previous
  turn is then `completed`, whatever happens to the next one. Rows for switched settings,
  instructions and compaction, and a plugin's reminder, can stand between the two. A steer delivered
  during tool work shares the coming reply instead. `wait` therefore checks history on later
  deliveries as well as at the end of the execution, so that the first caller does not wait for the
  second reply.
- **Aborted steps without an `idle`.** The service writes no `idle` when it goes down (reason
  `shutdown`), since the turn is to continue after the restart; it closes the running step as
  aborted, unless it crashes. Before 2.4.5 a permission request rejected without a message ended a
  turn in the same way for good. An aborted step thus ends the turn as `interrupted` only when a
  user message follows it directly, or when it is still the last row on a second read after the
  session has become inactive.
- **Restart.** At its start the service writes a `synthetic` row with `metadata.notice: restart` and
  continues the interrupted execution to its `idle`, so an aborted step before that row does not end
  the turn. If the turn completes, `turn.error` is null, and the step's error stays visible in
  `read --all`. The aborted step can hold the whole answer, which the model still sees and is told
  not to repeat, so text the step ends with counts as a reply. Text before a tool call does not.
- **Reload.** When a configuration reload closes a location while a step waits on a permission
  request, the service closes the step as aborted, writes a `synthetic` row with
  `metadata.notice: reload` and goes on with the turn (dev-1625, read in source). It is read like a
  restart. Rows for settings changed while the step ran can stand before either notice.
- **Output limit.** When a step reaches the model's output limit (`finish: length`), the service asks
  the model in a `synthetic` row to go on without repeating itself, and does the same after a step
  without visible output (dev-1625, read in source). These rows have no metadata, so agent-talk
  knows them by their text. Text a step at the limit ends with counts as a reply.
- **Reminders.** A plugin (an active goal, persistent reasoning) can write a `synthetic` row before
  a step, ahead of the prompt that step delivers. The row starts nothing, so it neither makes the
  turn someone else's nor separates a finished reply from the next prompt (read in source).
- **The reply** consists of the `final` messages after the turn's last input, joined in order, or of
  the last assistant text after that input if there is none. In a turn that did not complete, that
  text also follows the `final` messages. An input is a user message or a `synthetic` row other than
  a restart or reload notice, a request to go on, or a reminder.
- **Background results.** The result of a background job is a `synthetic` row. One that opens an
  execution is a turn of its own, whose id is the row's id: `read` shows it under that id, and
  `wait --turn` on it returns its reply. `stop` refuses it, since no agent-talk message started it.
  A result delivered while an execution runs joins that execution's turn, as a steered message does.
- **Stop.** The service's interrupt names a session, not a message, and ends whatever execution
  runs; on an idle session it does nothing. So `stop` first checks in history that the named message
  is part of the running turn and that an agent-talk message started that turn. An earlier, answered
  message returns its reply and leaves the next turn running. The interrupt also ends a running
  shell command.

## Approvals

An unanswered request blocks its turn with no timeout, and the service does not announce it again to
a client that connects later, so agent-talk also lists the pending ones. A `reject` with a message
hands the text to the model and the turn goes on, while one without a message ends the turn as
`interrupted`, so agent-talk always sends a message. The TUI's Reject on a top-level session sends
none. A `reject` also rejects the other pending requests of the same step (read in source), so a
request that is gone when agent-talk answers it is recorded `resolved`. `always` would save a rule
for the whole project.

A request is decided by the last rule that matches its action and resource, in the agent's rules
followed by the session's, and asks when none matches. The agent's rules already contain the user's
configuration. A session without an agent runs the default agent, which `GET /api/agent` lists
first. A session agent-talk starts therefore gets session rules when it is created, and again with
each `send --full-access`, so that the service itself answers what would otherwise wait for an
answer:

- the default agent's rules from its first `ask` on, in order, with every `ask` turned into `deny`,
  or into `allow` under full access. What the user allows or denies keeps its answer. Appending one
  `deny` or `allow` per `ask` rule instead would override a later, narrower rule of the user's. The
  rules before the first `ask` are left out because sub-sessions inherit session rules, and a full
  copy, which starts with `* * allow`, overrode a sub-agent's own denials. The two denials the
  browser plugin appends to every agent (`browser *`, `skill browser`) are left out as well: the
  plugin lifts its own while the desktop app has a browser attached to the session, but refuses the
  tools when the session's rules deny them (dev-1625, read in source). A denial of the user's stays;
- the question tool is denied: nobody answers it in these sessions.

Full access keeps the user's denials rather than allowing everything: the user decided what the
agent may not do, and agent-talk only stands in for the person who would answer the asks.

The model sees a tool denied for every resource as absent, and a denied call as a tool error; the
turn goes on (2.2.7). Some requests are raised in spite of these rules (read in source): a plugin
hook or a policy in the user's configuration can turn an allow into an ask, and publishing an
artifact asks unless a rule names that action. agent-talk rejects those with a message, but only
while a command observes the turn, and only once its own message was delivered: earlier requests
belong to the execution ahead of it.

Other clients can approve a request before agent-talk rejects it. A TUI in auto-accept mode
(`session.permissions: "autoaccept"` in its `cli.json`, or `--auto`) answers `once` to the requests
of the session it displays and its sub-sessions. The desktop app with auto-approve on answers `once`
in every project the setting covers, whichever client started the session and whether or not the app
shows it. Both leave a request that a policy requires a person to answer (read in source).

## Settings

The session stores its model, variant and rules, and a prompt cannot carry a model. So
`send --model`, `--effort` and `--full-access` change the session itself, before the message is
recorded: a refused change is a plain error without a receipt. The service reads these values at
each step, so a change also covers the rest of an execution already running and the prompts queued
behind it, and the user's TUI follows it. The variant is part of the model, so a new model is sent
with the effort agent-talk stored for the session. An effort the user has set in the TUI since is
replaced. `send --full-access` replaces all the session's rules, including any that were added
since; a browser attached in the desktop app then has to be attached again (read in source). A
permission request already pending is not evaluated again (2.0.23).

A changed toolset writes a `system` row into history and the model's context, and a model that was
refused a tool earlier can go on treating it as missing (2.0.23). `send --full-access` adds only the
tools of actions that were asks, so the row stays small.

## Caller identity

Shell commands get `OPENCODE_SESSION_ID`, which overwrites an inherited value. MCP `tools/call`
carries `_meta["ai.opencode/sessionID"]`, which the official docs say can be absent. One MCP server
process serves every session of a location, so its environment does not name the caller.

## Limitations

- Subagents always run in the background: a turn that starts one ends with its own reply, often a
  note that the results will follow. The results of subagents, background shells and Code Mode jobs
  arrive later, usually in a turn of their own ([Sending and turn end](#sending-and-turn-end)).
- `stop` checks the running turn and interrupts the session in separate requests. If the next turn
  starts in between, the interrupt ends that one instead.
- When an aborted step without an `idle` is followed by a `synthetic` row, or by a message with
  other rows in between, history may not show who started the running turn. `stop` refuses in that
  case, unless a restart or reload notice shows that the turn went on.
- A restart can cut a step off while it writes a remark ahead of a tool call. That text then counts
  as part of the reply (read in source).
- History alone cannot tell a crash in the middle of a step from a running step, a shutdown before
  the first step from steer items answered together, or, before 2.4.5, a reject without a message
  from a shutdown.
- The rules of a session agent-talk started are a copy, taken at `new`, `fork` or
  `send --full-access`. Later changes to the user's configuration do not reach them. Sub-sessions
  inherit them, they stay when the user switches the session to another agent, and a fork keeps its
  source's agent. An agent other than the default one thus gets the default agent's answer for what
  the copied rules match: its own denial is lifted for what the default agent allows after its first
  `ask`, and under full access for what the default agent asks. A lifted ask was observed (2.2.7), a
  lifted denial only read in source.
- When the default agent asks for every action (`* * ask`), full access also shows the model the
  browser tools while no browser is attached to the session (read in source).
