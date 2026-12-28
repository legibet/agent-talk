# Live regression harness

`tests/live.py` runs the release `agent-talk` against the real agents and checks agent-talk's own
end-to-end behaviour: receipts and their recovery, turn correlation, queue and steer, stop,
refusals, foreign holders, approvals, settings, paging and MCP. Facts about the agents themselves
belong in `docs/agents/`, and the parsing rules in the unit tests (`cargo test`).

    uv run tests/live.py offline claude          # tiers, at the same time
    uv run tests/live.py vibe/stop vibe/killed   # `start` and the checks named
    uv run tests/live.py all                     # before a release

`--keep` skips the cleanup.

## What to run

Every tier but `offline` makes real model calls. Run `offline` always (CI does too, on a runner
with no agent installed) and the tier of the adapter you changed. While working on one behaviour,
name its checks. The tiers of a run go in parallel, one process each.

Every agent runs the same checks, driven by its entry in `AGENTS`: `start`, `converse`, `recover`,
`detach`, `stop`, and `fork` where the agent has one. A check needs only `start` before it, except
`vibe/deadline` (`vibe/recover`) and `codex/ls-pages` (`codex/stop`, `codex/fork`), which are
skipped otherwise. When `start` completes no turn (a spent quota, a missing login) the rest of the
tier is skipped. A tier adds only what differs on its agent:

| Tier | Own checks | Turns |
| --- | --- | --- |
| `codex` | `busy` (steer, queue), `stop-send`, `settings`, `foreign-approval`, `foreign-writer`, `ls-pages` | 17 |
| `claude` | `settings`, `foreign-process` | 11 |
| `opencode` | `steer`, `settings`, `foreign-approval` | 13 |
| `grok` | `foreign-tui`, `settings`, `foreign-approval` | 12 |
| `antigravity` | `settings`, `unknown`, `killed`, `foreign` | 10 |
| `pi` | `settings`, `foreign-session` | 13 |
| `devin` | `settings`, `reject`, `foreign-approval`, `sigterm`, `foreign-live`, `normal-mode` | 13 |
| `vibe` | `denied`, `deadline`, `sigterm`, `killed`, `foreign-live`, `settings` | 14 |

## What belongs here

A check belongs here when it covers behaviour of agent-talk that can break and needs a real agent
to show it: processes, locks, signals, daemons, what an agent stores. Parsing rules and decision
tables go in the unit tests, and refusals that happen before an agent is contacted in `offline`.
Before adding a check, see whether a turn another check already runs can show the behaviour.

A check passes or fails the same way on any machine with the agent installed and logged in: no
dependence on the user's permission rules, sandbox or other configuration. Grok runs in a
`GROK_HOME` of its own for that reason, with an `ask` rule for `touch` in its `config.toml`.
Prompts that must outlast a deadline count numbers instead of calling tools, except on Codex,
where `sleep` runs under any sandbox, and on Vibe, whose test model counts to 1000 in seven
seconds: its slow turn runs `sleep 30`, which the user's default approval policy must let run (the
checks are INCONCLUSIVE where it is denied).

## Models and setup

Default models are gpt-6-luna, haiku, deepseek/deepseek-flash, grok-4.7, gemini-helium,
deepseek/deepseek-flash, `swe-2-1-medium` and `mistral-5-0-nano`; override them with
`LIVE_CODEX_MODEL`, `LIVE_CLAUDE_MODEL`, `LIVE_OPENCODE_MODEL`, `LIVE_GROK_MODEL`,
`LIVE_ANTIGRAVITY_MODEL`, `LIVE_PI_MODEL`, `LIVE_DEVIN_MODEL`, `LIVE_VIBE_MODEL`. pi's `settings`
also runs deepseek/deepseek-v4-pro as the model a user switched to (`LIVE_PI_OTHER_MODEL`), and
Vibe's `mistral-5-0-flash` (`LIVE_VIBE_OTHER_MODEL`). Codex's `foreign-writer` starts its own
thread with an unload delay of 5 s (`thread_unload_delay_secs`), so it does not wait for the
daemon's default.

The script builds `target/release/agent-talk` first and runs a tier only when `agent-talk status`
reports `new` and `send` available for its agent; otherwise it prints `SKIP <agent>: <reason>`.
Approval checks on sessions agent-talk did not start create those sessions themselves, with
approvals on, and end the request with `turn/interrupt` (Codex), `reject` (OpenCode) or the
deadline's `session/cancel` (Devin, whose session the harness's own `devin acp` child creates;
Grok, whose session `grok -p` creates in the tier's `GROK_HOME`), never an approval. Vibe's
`denied` starts its session under `ask` on the harness's own `vibe-app-server` child, and Vibe
denies the request itself. Its `deadline` makes no model call: it reads why Vibe cancelled the tool
call of the turn `recover` left, which tells a `turn/interrupt` from a turn merely left by its
process. OpenCode's
`foreign-approval` is INCONCLUSIVE while another client approves the request first: the desktop
app with auto-approve on, or a TUI in auto-accept mode showing the session. Grok leader cases are
not covered: they need a leader, which the harness never starts.

The Devin tier uses the default store or `$DEVIN_SESSIONS_DIR/cli/` when the override is set.
To use a fresh isolated store, set `DEVIN_SESSIONS_DIR` to an absolute temporary directory
and run `devin list --format json --process-model in-process` once to initialize its database
before the harness checks `agent-talk status`. The tests use their own sessions in
`target/live-work`, except for the `normal`-mode session created by `devin -p` in the run's
temporary directory. Every Devin command passes `--process-model in-process`.
`LIVE_DEVIN_MODEL` must be an id listed by `agent-talk models devin`. The `settings` check
verifies model and full access, then reports INCONCLUSIVE if the model offers no alternate
effort. Other checks do not depend on changing effort. The permission checks need a command
the user's `permissions.allow` does not allow (`touch`).

## Isolation and cleanup

The script runs every agent without the calling session's variables and without `HERDR_*`, so
that the agents' hooks do not report the harness's sessions to herdr. Its own files, Grok's
`GROK_HOME` among them, go in a temporary directory of the run.

Cleanup removes only what the run created: Codex threads are archived, OpenCode sessions deleted
through the agent, Vibe sessions with `session/delete`, Devin sessions with `devin rm --force` and, once it deleted them, their lock
files (and the lock files `models` left, once their holder is gone and no session row names
them), Claude and pi session files and agent-talk's run logs unlinked, the temporary directory
removed with the Grok sessions in it, Antigravity conversations with
`agy conversations clean --yes`, which leaves their `brain/<id>/` directory. `--keep` prints what
it left. Intents stay in the `store.db` of agent-talk's state directory, files the checks write stay under `target/live-work`, and Devin's own log
of each `devin acp` run stays in its `logs/`.

## Results

Each check prints `PASS|FAIL|SKIP|INCONCLUSIVE <agent>/<name> <secs>s`. INCONCLUSIVE means the
model did not do what the check needs (ended a turn before its deadline, made no approval
request), so the behaviour under test was not exercised. The exit status is 0 only when every
requested check ran and passed.
