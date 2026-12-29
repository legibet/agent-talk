# Live regression harness

`tests/live.py` runs the release `agent-talk` against the real agents and checks agent-talk's own
end-to-end behaviour: receipts and their recovery, turn correlation, queue and steer, stop,
refusals, foreign holders, approvals, settings, paging and MCP. Facts about the agents themselves
belong in `docs/agents/`, and the parsing rules in the unit tests (`cargo test`).

    uv run tests/live.py offline claude          # tiers, at the same time
    uv run tests/live.py pi/stop pi/settings     # `start` and the checks named
    uv run tests/live.py all                     # before a release

`--keep` skips the cleanup.

## What to run

Every tier but `offline` makes real model calls. Run `offline` always (CI does too, on a runner
with no agent installed) and the tier of the adapter you changed. While working on one behaviour,
name its checks. The tiers of a run go in parallel, one process each.

Every agent runs the same checks, driven by its entry in `AGENTS`: `start`, `converse`, `recover`,
`detach`, `stop`, and `fork` where the agent has one. A check needs only `start` before it, except
`codex/ls-pages` (`codex/stop`, `codex/fork`), which is skipped otherwise. When `start` completes no turn (a spent quota, a missing login) the rest of the
tier is skipped. A tier adds only what differs on its agent:

| Tier | Own checks | Turns |
| --- | --- | --- |
| `codex` | `busy` (steer, queue), `stop-send`, `settings`, `foreign-approval`, `foreign-writer`, `ls-pages` | 17 |
| `claude` | `settings`, `foreign-process` | 11 |
| `opencode` | `steer`, `settings`, `foreign-approval` | 13 |
| `grok` | `foreign-tui`, `settings`, `foreign-approval`, `sigterm` | 13 |
| `antigravity` | `settings`, `unknown`, `killed`, `foreign` | 10 |
| `pi` | `settings`, `foreign-session` | 13 |

## What belongs here

A check belongs here when it covers behaviour of agent-talk that can break and needs a real agent
to show it: processes, locks, signals, daemons, what an agent stores. Parsing rules and decision
tables go in the unit tests, and refusals that happen before an agent is contacted in `offline`.
Before adding a check, see whether a turn another check already runs can show the behaviour.

A check passes or fails the same way on any machine with the agent installed and logged in: no
dependence on the user's permission rules, sandbox or other configuration. Grok runs in a
`GROK_HOME` of its own for that reason, with an `ask` rule for `touch` in its `config.toml`.
Prompts that must outlast a deadline count numbers instead of calling tools, except on Codex,
where `sleep` runs under any sandbox.

## Models and setup

Default models are gpt-6-luna, haiku, deepseek/deepseek-flash, grok-4.7, gemini-helium and
deepseek/deepseek-flash; override them with `LIVE_CODEX_MODEL`, `LIVE_CLAUDE_MODEL`,
`LIVE_OPENCODE_MODEL`, `LIVE_GROK_MODEL`, `LIVE_ANTIGRAVITY_MODEL`, `LIVE_PI_MODEL`. pi's `settings`
also runs deepseek/deepseek-v4-pro as the model a user switched to (`LIVE_PI_OTHER_MODEL`). Codex's
`foreign-writer` starts its own thread with an unload delay of 5 s (`thread_unload_delay_secs`), so
it does not wait for the daemon's default.

The script builds `target/release/agent-talk` first and runs a tier only when `agent-talk status`
reports `new` and `send` available for its agent; otherwise it prints `SKIP <agent>: <reason>`.
Approval checks on sessions agent-talk did not start create those sessions themselves, with
approvals on, and end the request with `turn/interrupt` (Codex), `reject` (OpenCode) or the
deadline's `session/cancel` (Grok, whose session `grok -p` creates in the tier's `GROK_HOME`), never
an approval. OpenCode's `foreign-approval` is INCONCLUSIVE while another client approves the request first: the desktop
app with auto-approve on, or a TUI in auto-accept mode showing the session. Grok leader cases are
not covered: they need a leader, which the harness never starts.

## Isolation and cleanup

The script runs every agent without the calling session's variables and without `HERDR_*`, so
that the agents' hooks do not report the harness's sessions to herdr. Its own files, Grok's
`GROK_HOME` among them, go in a temporary directory of the run.

Cleanup removes only what the run created: Codex threads are archived, OpenCode sessions deleted
through the agent, Claude and pi session files and agent-talk's run logs unlinked, the temporary directory
removed with the Grok sessions in it, Antigravity conversations with
`agy conversations clean --yes`, which leaves their `brain/<id>/` directory. `--keep` prints what
it left. Intents stay in the `store.db` of agent-talk's state directory, and files the checks write stay
under `target/live-work`.

## Results

Each check prints `PASS|FAIL|SKIP|INCONCLUSIVE <agent>/<name> <secs>s`. INCONCLUSIVE means the
model did not do what the check needs (ended a turn before its deadline, made no approval
request), so the behaviour under test was not exercised. The exit status is 0 only when every
requested check ran and passed.
