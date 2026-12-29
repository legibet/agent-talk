//! The `claude` CLI as a child process: command line and `claude agents --json --all`.
//! Spawning into a run log and reading it are `agents::child`.

use crate::agents::child::{agent_cmd, check_flag_value};
use crate::agents::decode::or_default;
use crate::agents::lifecycle::ApprovalPolicy;
use crate::model::Result;
use serde::Deserialize;
use std::process::Stdio;
use tokio::process::Command;

/// What one `claude -p` turn runs with.
pub struct TurnArgs<'a> {
    /// `--session-id <id>` (a new session), `--resume <id>`, or `--resume <source>
    /// --fork-session --session-id <id>` (a fork).
    pub session: &'a [&'a str],
    /// `--name`, on a new session.
    pub name: Option<&'a str>,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub full_access: bool,
    pub policy: ApprovalPolicy,
}

/// `claude -p` for one turn. `--resume` restores the model from the transcript but neither the
/// effort nor the permission mode (docs/agents/claude-code.md#settings), so those pass again on
/// every turn.
pub fn command(a: &TurnArgs<'_>) -> Result<Command> {
    // A nested `claude -p` with the inherited CLAUDECODE=1 runs normally (observed on
    // claude 2.1.333).
    let mut cmd = agent_cmd("claude");
    cmd.args([
        "-p",
        "--verbose",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
    ])
    .args(a.session);
    if let Some(m) = a.model {
        check_flag_value("--model", m)?;
        cmd.args(["--model", m]);
    }
    if let Some(e) = a.effort {
        check_flag_value("--effort", e)?;
        // CLAUDE_CODE_EFFORT_LEVEL silently overrides --effort (docs/agents/claude-code.md#settings).
        cmd.args(["--effort", e])
            .env_remove("CLAUDE_CODE_EFFORT_LEVEL");
    }
    if a.full_access {
        cmd.args(["--permission-mode", "bypassPermissions"]);
    }
    match a.policy {
        // Claude's default: it denies whatever would prompt, tells the model, and
        // reports system/permission_denied and result.permission_denials.
        ApprovalPolicy::Observe => {}
        // Also tells the model not to retry anything that needs approval.
        ApprovalPolicy::Deny => {
            cmd.args(["--permission-prompts", "none"]);
        }
    }
    if let Some(n) = a.name {
        check_flag_value("--name", n)?;
        cmd.args(["--name", n]);
    }
    Ok(cmd)
}

/// One entry of `claude agents --json --all` (docs/agents/claude-code.md#writers-and-liveness).
/// `kind: interactive` also covers running `claude -p` processes, so it does not tell a TUI
/// from a headless run.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentEntry {
    /// Strict with `pid`: a value of an unexpected type fails the listing (see `agents`); an
    /// absent one is accepted, since ended background sessions have no pid.
    pub session_id: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub cwd: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub kind: Option<String>,
    /// While the process is alive: `busy`, `waiting` or `idle`.
    #[serde(default, deserialize_with = "or_default")]
    pub status: Option<String>,
    /// What a `waiting` session waits for (`permission prompt`, `input needed`, …).
    #[serde(default, deserialize_with = "or_default")]
    pub waiting_for: Option<String>,
    pub pid: Option<u32>,
    #[serde(default, deserialize_with = "or_default")]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub started_at: Option<i64>,
}

/// Why `claude agents` gave no listing.
#[derive(Debug)]
pub enum AgentsError {
    /// `claude` is not on PATH: Claude Code is not installed for agent-talk.
    Missing,
    Failed(String),
}

impl std::fmt::Display for AgentsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AgentsError::Missing => f.write_str("`claude` is not on PATH"),
            AgentsError::Failed(e) => f.write_str(e),
        }
    }
}

/// `claude agents --json --all`, each entry decoded.
pub async fn agents() -> std::result::Result<Vec<AgentEntry>, AgentsError> {
    let out = match agent_cmd("claude")
        .args(["agents", "--json", "--all"])
        .stdin(Stdio::null())
        .output()
        .await
    {
        Ok(out) => out,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Err(AgentsError::Missing),
        Err(e) => return Err(AgentsError::Failed(format!("claude agents: {e}"))),
    };
    if !out.status.success() {
        return Err(AgentsError::Failed(format!(
            "claude agents exited with {}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    // Every entry must decode (a session id or pid of the wrong type fails; the other fields
    // default): a dropped one could be the process that is writing the session, and the
    // caller would then proceed as if nothing ran it.
    serde_json::from_slice(&out.stdout)
        .map_err(|e| AgentsError::Failed(format!("claude agents --json: unexpected output: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A pid of another type fails the whole listing, so `send` refuses rather than write
    /// into a session a live process may hold; an absent pid (an ended background session)
    /// and an odd optional field keep the entry. Entries as claude 2.1.333 lists them.
    #[test]
    fn agent_entries_fail_closed_on_pid() {
        let live = r#"{"pid":49025,"cwd":"/Users/me/projects/demo","kind":"interactive","startedAt":1796129038626,"sessionId":"bb3eee6f-1c61-483d-9f2c-89203f7c4484","name":"demo","status":"busy"}"#;
        let ended = r#"{"id":"ec25f0fd","cwd":7,"kind":"background","startedAt":1782488106232,"sessionId":"ec25f0fd-c1fd-4139-af29-0776eb301383","name":"report","state":"failed"}"#;
        let entries: Vec<AgentEntry> = serde_json::from_str(&format!("[{live},{ended}]")).unwrap();
        assert_eq!(entries[0].pid, Some(49025));
        assert_eq!((entries[1].pid, entries[1].cwd.as_deref()), (None, None));
        let odd_pid = live.replace("49025", "\"49025\"");
        assert!(serde_json::from_str::<Vec<AgentEntry>>(&format!("[{odd_pid},{ended}]")).is_err());
    }

    #[test]
    fn command_validates_option_values() {
        use crate::model::ErrorCode;

        let base = TurnArgs {
            session: &["--session-id", "id"],
            name: Some("my-session"),
            model: Some("gemini-3.8-flash"),
            effort: Some("high"),
            full_access: false,
            policy: ApprovalPolicy::Observe,
        };
        let cmd = command(&base).unwrap();
        let argv: Vec<&str> = cmd
            .as_std()
            .get_args()
            .map(|a| a.to_str().unwrap())
            .collect();
        assert_eq!(
            argv,
            [
                "-p",
                "--verbose",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--session-id",
                "id",
                "--model",
                "gemini-3.8-flash",
                "--effort",
                "high",
                "--name",
                "my-session",
            ]
        );

        let empty = TurnArgs {
            name: Some(""),
            model: Some(""),
            effort: Some(""),
            ..base
        };
        assert!(command(&empty).is_ok());

        for bad in ["-", "--dangerously-skip-permissions"] {
            let err = command(&TurnArgs {
                model: Some(bad),
                ..base
            })
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::Precondition);
            assert!(err.message.contains("--model"), "{}", err.message);

            let err = command(&TurnArgs {
                effort: Some(bad),
                ..base
            })
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::Precondition);
            assert!(err.message.contains("--effort"), "{}", err.message);

            let err = command(&TurnArgs {
                name: Some(bad),
                ..base
            })
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::Precondition);
            assert!(err.message.contains("--name"), "{}", err.message);
        }
    }
}
