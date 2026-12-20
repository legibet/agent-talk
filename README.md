# agent-talk

agent-talk lets an agent talk with another agent. It can start a session, continue or fork an
existing one, wait for a reply, read a conversation and stop a turn. It exposes plain CLI
commands and MCP tools with no built-in orchestrator, supporting Codex, Claude Code, OpenCode,
Grok CLI, Antigravity CLI, pi, Devin CLI and Mistral Vibe.

agent-talk uses each agent's official interface and works directly on the agent's own sessions. It
runs no daemon, installs no hooks and edits no agent configuration. Each command connects to the
agent, performs one operation and exits.

## Install

On macOS and Linux, install the prebuilt binary with:

```sh
curl -LsSf https://github.com/legibet/agent-talk/releases/latest/download/agent-talk-installer.sh | sh
```

The script installs `agent-talk` into `~/.local/bin`. To build from source (requires Rust 1.89+):

```sh
cargo install agent-talk
```

## Agents

agent-talk can read any session. Whether it can send to a session open in a TUI or app depends on
the agent.

| Agent                                         | Prerequisite                                           | Send to open TUI                       |
| --------------------------------------------- | ------------------------------------------------------ | -------------------------------------- |
| [Codex](docs/agents/codex.md)                 | `codex app-server daemon start` before opening the TUI | Yes (not desktop app or VS Code)       |
| [Claude Code](docs/agents/claude-code.md)     | None                                                   | No                                     |
| [OpenCode 2.x](docs/agents/opencode.md)       | Open `opencode` client or `opencode service start`     | Yes                                    |
| [Grok CLI](docs/agents/grok.md)               | None                                                   | With `--leader`                        |
| [Antigravity CLI](docs/agents/antigravity.md) | None                                                   | No                                     |
| [pi](docs/agents/pi.md)                       | None                                                   | Separate branch (not shown in the TUI) |
| [Devin CLI](docs/agents/devin.md)             | None                                                   | No                                     |
| [Mistral Vibe](docs/agents/vibe.md)           | None                                                   | No                                     |

agent-talk connects to a running daemon, service or leader when present, and never starts one
itself. Run `agent-talk status` to check what is available on your machine.

## Usage

```sh
agent-talk ls --cwd .
agent-talk new claude --wait "list the failing tests"
agent-talk send codex:<thread id> --wait "what are you working on?"
agent-talk fork claude:<session id> --wait "try the other approach from here"
agent-talk read opencode:<session id> --limit 4
agent-talk wait codex:<thread id> --receipt <receipt id>
agent-talk stop codex:<thread id> --receipt <receipt id>
agent-talk models opencode deepseek
agent-talk status
```

Each session is identified by a `<agent>:<id>` handle printed by `ls`, `new` and `fork`. Every
command accepts `--json`, and `agent-talk <command> --help` lists all options, including
`--steer`, `--model`, `--effort`, `--full-access` and `--timeout`.

agent-talk never approves tool calls. Sessions it starts run unattended and decline remaining
approval prompts. Approval prompts in sessions you started are left for you.

## Skill

The repository includes a skill that teaches agents to use the CLI. Install it with
[skills](https://github.com/vercel-labs/skills):

```sh
npx skills add legibet/agent-talk -g
```

## MCP

`agent-talk mcp` serves `models`, `ls`, `new`, `fork`, `send`, `read`, `wait` and `stop` over
stdio, returning the same JSON as `--json`. Register it with your agent, for example:

```sh
claude mcp add --scope user talk -- "$(command -v agent-talk)" mcp
```

## Documentation

- [docs/behaviour.md](docs/behaviour.md) covers receipts, steering, stopping, approvals, settings,
  provenance, MCP and error codes.
- [docs/agents/](docs/agents/) documents each agent's interface, caveats and limitations.
- [docs/architecture.md](docs/architecture.md) explains the design, process model and local state.

## License

MIT
