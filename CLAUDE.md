# agent-talk

Rust CLI and stdio MCP server that sends messages to other agents' sessions (Codex, Claude Code,
OpenCode, Grok CLI, Antigravity CLI, pi, Devin CLI, Mistral Vibe) through each agent's official
interface, and reads the replies.

## Docs

- `docs/architecture.md`: principles, processes, local state, the adapter boundary, how agent
  records are decoded. Read before a change that spans adapters or touches the shared code
  (`ops.rs`, `mcp.rs`, `store.rs`, `agents/*.rs`).
- `docs/behaviour.md`: what callers can rely on: receipts, approvals, settings, provenance,
  MCP, errors. Read before changing anything a caller can observe.
- `docs/agents/<agent>.md`: how agent-talk drives that agent, the agent behaviour it relies on,
  and why. Read before touching `src/agents/<agent>/`. Claude's doc and findings are
  `claude-code.md`: macOS would load a `claude.md` as CLAUDE.md.
- `.agents/findings/<agent>.md` (git-ignored, on the maintainer's machine only): the evidence
  behind `docs/agents/<agent>.md`, under the same headings. Reach for it when a fact in the
  agent's doc is in doubt or the agent CLI was upgraded. It describes the agent's current
  behaviour, each fact with the version it was last checked on: rewrite the fact a new probe
  result concerns, following the rules in `.agents/findings/README.md`. The public docs never
  cite it.
- `tests/README.md` before running or changing the live harness.

## The machine has real sessions on it

The agents on this machine hold the user's own sessions, configuration and daemons. Work
alongside them:

- Read agent configuration (`~/.codex`, `~/.claude*`, `~/.config/opencode`, `~/.grok`,
  `~/.gemini`, `~/.pi`, `~/.config/devin`, `~/.local/share/devin`, `~/.vibe`), never edit it.
  Every Vibe `session/start` and `config/model/write` carries `sessionOnly: true`; without it
  Vibe writes the model to the user's `config.toml`.
- Connect to running daemons, services and leaders; leave starting and stopping them to the
  user. Grok leader experiments use an isolated `GROK_HOME` and a short socket path.
- Clean up only sessions and files you created. The user's sessions are never deleted,
  archived or written to by tests.
- Answer approval requests with decline or reject only, in code and in experiments. On OpenCode
  that is `reject` with a message; `once` and `always` are never sent. The one other answer is
  ACP's `cancelled`, to the requests still pending when agent-talk cancels a Grok or Devin turn.
- Reach sessions through agent interfaces only: no PTY, no terminal input injection. TUI cases
  run in terminal panes you open for them without taking focus (in Rex, a session of your own:
  `rex new`, `rex window new --focus=false`); type only into those panes and close only what
  you opened.
- The OpenCode service password stays in `service.json`; it goes into no file of this repo.

## Checks

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
uv run tests/live.py offline <tier>  # codex claude opencode grok antigravity pi devin vibe, or all
uv run tests/live.py <tier>/<check>  # only `start` and that check
```

Every live tier but `offline` spends real model calls. Name single checks while working on one
behaviour, run the tier of the adapter you changed before finishing, and `all` before a release.
Add a test only when it would catch a real regression, at the cheapest layer that shows it (unit,
`offline`, live). `tests/live.py` is formatted with `ruff format --line-length 120`.

## Keeping docs true

- A behaviour change updates the doc that states it and the caller-facing surfaces (`src/main.rs`
  help, `skills/agent-talk/SKILL.md`, `src/mcp.rs`, `src/model.rs`) in the same change.
  `README.md` is for human users and stays short.
- Caller-facing text serves two independent audiences, kept in parity on caller-observable
  behaviour:
  - **CLI (`src/main.rs` `--help` + `skills/agent-talk/SKILL.md`)** is one pair. `--help` states
    command, argument and default facts as standard CLI help (split option structs when defaults
    differ between commands). `SKILL.md` covers workflows, caller judgment, silent hazards and
    `--json` shapes without repeating `--help` flag listings.
  - **MCP (`src/mcp.rs` + `src/model.rs` doc comments)** is self-contained: MCP callers see
    neither `--help` nor `SKILL.md`, and every line sits in always-loaded tool context. Put
    cross-tool workflows and hazards in `INSTRUCTIONS`, per-tool contracts in `description`,
    parameter defaults and constraints in `*Params`, and output fields in `src/model.rs`, each
    fact in one layer.
  - Write literal, accurate technical prose grounded in real caller decisions: state principles
    over rigid bans, skip instructions agents follow by default, and avoid colloquial phrasing,
    meta-sentences about the text, or compression that drops conditions.
- Docs record decisions next to what they govern, with the reason. They state the design and
  the agent behaviour it rests on, not what the code already shows.
- Comments cite the doc section they rely on, as a repo path with anchor
  (`docs/agents/grok.md#approvals`). A fact about an agent that the docs do not cover names the
  agent version it was observed on.
- Limitations imposed by an agent and unverified facts go under Limitations in its doc;
  short-term work on agent-talk's own code goes to `.agents/TODO.md`.

## Release

`.github/workflows/release.yml` is generated by `dist generate` from `dist-workspace.toml`;
change the config and regenerate it. Pushing a `v*` tag builds the binaries and publishes the
GitHub Release; run `cargo publish` once the Release and CI workflows pass.
