//! One `agy -p "" --input-format stream-json --output-format stream-json` child: its command
//! line, its start-up, and what its run log (stdout) says about the turn. Narrow; unknown
//! events are tolerated. Spawning into the run log and reading it are `agents::child`.

use crate::agents::Settings;
use crate::agents::child::{Runs, check_flag_value};
use crate::agents::decode::or_default;
use crate::agents::history::first_line;
use crate::model::{
    self, AgentError, Approval, ApprovalOutcome, Error, ErrorCode, Result, TurnStatus,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;
use std::process::ExitStatus;
use std::time::Duration;
use tokio::process::Child;

/// `agy -p` arguments for one turn. The model and effort pass as given: agent-talk adds no
/// default effort, so a model alias without one runs at agy's default for it. Nothing here
/// persists across runs (docs/agents/antigravity.md#settings), so every turn passes all of
/// it again.
pub fn args(conversation: Option<&str>, settings: &Settings) -> Result<Vec<String>> {
    let mut args: Vec<String> = [
        "-p",
        "",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
    ]
    .map(String::from)
    .to_vec();
    if let Some(m) = &settings.model {
        check_flag_value("--model", m)?;
        args.extend(["--model".into(), m.clone()]);
    }
    if let Some(e) = &settings.effort {
        check_flag_value("--effort", e)?;
        args.extend(["--effort".into(), e.clone()]);
    }
    if settings.full_access {
        args.push("--dangerously-skip-permissions".into());
    }
    if let Some(c) = conversation {
        args.extend(["--conversation".into(), c.into()]);
    }
    Ok(args)
}

#[derive(Debug, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    Init {
        conversation_id: String,
    },
    StepUpdate {
        step_update: StepUpdate,
    },
    /// Turn end, whatever its payload holds.
    Result {
        #[serde(default)]
        result: Value,
    },
    #[serde(other)]
    Other,
}

#[derive(Debug, Deserialize)]
pub struct StepUpdate {
    step_index: i64,
    /// user_input | agent_response | tool | system_message
    step_type: String,
    /// ACTIVE | DONE | ERROR
    #[serde(default, deserialize_with = "or_default")]
    state: String,
    #[serde(default, deserialize_with = "or_default")]
    text_delta: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    tool_name: String,
    /// `{name, parameters, output?, error?}`
    #[serde(default)]
    tool_info: Value,
}

/// The `result` event's payload. The event ends the turn whatever its fields hold, and the
/// payload passes through as `AgentError.data`, so it stays as agy wrote it.
#[derive(Debug)]
pub struct RunResult(Value);

impl RunResult {
    /// SUCCESS | ERROR
    fn status(&self) -> Option<&str> {
        self.0["status"].as_str()
    }

    fn error(&self) -> Option<&str> {
        self.0["error"].as_str()
    }

    /// SIGINT, which `agent-talk stop` sends, ended the turn
    /// (docs/agents/antigravity.md#sending-and-turn-end).
    fn interrupted(&self) -> bool {
        self.0["finished_reason"] == "interrupted"
    }

    /// Tools headless agy denied because they needed a prompt
    /// (docs/agents/antigravity.md#approvals); passed through as `Approval.raw`.
    fn denied_actions(&self) -> &[Value] {
        self.0["denied_actions"]
            .as_array()
            .map_or(&[], Vec::as_slice)
    }
}

/// One run-log line; an error for a line that is not JSON or a known event whose shape
/// does not fit. Unknown events are `Other`.
pub fn decode(line: &str) -> serde_json::Result<Event> {
    serde_json::from_str(line)
}

/// What a run log says about one `agy -p` process (one input line, so one turn).
#[derive(Default)]
pub struct Run {
    pub conversation_id: Option<String>,
    /// Step index of the user step: the turn id.
    user_step: Option<i64>,
    /// Text of each agent_response step, in order (deltas joined).
    replies: Vec<(i64, String)>,
    /// Tool steps that ended in a permission denial, in order.
    denied_steps: Vec<DeniedStep>,
    pub result: Option<RunResult>,
}

/// A tool step whose update reported a permission denial: its index and what it ran.
struct DeniedStep {
    step: i64,
    /// The command line, else the tool's name.
    detail: String,
}

/// Whether a tool step's `ERROR` update is a permission denial. Every tool error has
/// `type` `TOOL_ERROR`; only the message tells a denial apart (agy 1.6.4:
/// `permission check failed for command "<command>": user denied permission …`). A failure by
/// a `deny` rule of the user's starts the same way, and `denied_actions` does not list it.
fn is_denial(tool_info: &Value) -> bool {
    tool_info["error"]["message"].as_str().is_some_and(|m| {
        m.starts_with("permission check failed") && m.contains(": user denied permission")
    })
}

impl Run {
    pub fn from_log(path: &Path) -> Run {
        let mut run = Run::default();
        let text = std::fs::read_to_string(path).unwrap_or_default();
        for ev in text.lines().filter_map(|l| decode(l).ok()) {
            run.apply(ev);
        }
        run
    }

    pub fn apply(&mut self, ev: Event) {
        match ev {
            Event::Init { conversation_id } => self.conversation_id = Some(conversation_id),
            Event::StepUpdate { step_update: s } => match s.step_type.as_str() {
                "user_input" if self.user_step.is_none() => self.user_step = Some(s.step_index),
                "agent_response" => {
                    let delta = s.text_delta.as_deref().unwrap_or("");
                    match self.replies.last_mut() {
                        Some((i, text)) if *i == s.step_index => text.push_str(delta),
                        _ => self.replies.push((s.step_index, delta.to_string())),
                    }
                }
                "tool" if s.state == "ERROR" && is_denial(&s.tool_info) => {
                    let command = s.tool_info["parameters"]["CommandLine"].as_str();
                    self.denied_steps.push(DeniedStep {
                        step: s.step_index,
                        detail: first_line(command.unwrap_or(&s.tool_name), 120),
                    });
                }
                _ => {}
            },
            Event::Result { result } => self.result = Some(RunResult(result)),
            Event::Other => {}
        }
    }

    /// The last agent response with text. `result.response` joins every response of the
    /// turn (commentary included), so it is not the reply.
    fn final_text(&self) -> Option<String> {
        self.replies
            .iter()
            .rev()
            .map(|(_, t)| t.trim_end())
            .find(|t| !t.is_empty())
            .map(String::from)
    }

    /// agy took the message: the run reported the user step.
    pub fn taken(&self) -> bool {
        self.user_step.is_some()
    }

    pub fn turn_id(&self) -> Option<String> {
        self.user_step.map(|s| s.to_string())
    }

    /// The turn, once the run ended with `result`.
    pub fn turn(&self, handle: String) -> Option<model::Turn> {
        let result = self.result.as_ref()?;
        let failed = result.status() != Some("SUCCESS");
        Some(model::Turn {
            handle,
            turn_id: self.turn_id().unwrap_or_default(),
            status: if result.interrupted() {
                TurnStatus::Interrupted
            } else if failed {
                TurnStatus::Failed
            } else {
                TurnStatus::Completed
            },
            error: failed.then(|| json!({"status": result.status(), "error": result.error()})),
            final_text: self.final_text(),
            // `duration_seconds`, `num_turns` and `usage` are conversation totals on a resumed
            // conversation, not this turn's.
            duration_ms: None,
            basis: Some("result event of the agy -p process agent-talk started".into()),
        })
    }

    /// `result.denied_actions` as approvals, each with the tool step it denied: the denied
    /// steps' updates pair with the entries in order (docs/agents/antigravity.md#approvals).
    /// Unless there is exactly one denied step per entry, no step is named.
    pub fn denials(&self, handle: &str, receipt_id: &str) -> Vec<Approval> {
        let denied = self
            .result
            .as_ref()
            .map_or(&[][..], RunResult::denied_actions);
        let steps = (self.denied_steps.len() == denied.len()).then_some(&self.denied_steps);
        denied
            .iter()
            .enumerate()
            .map(|(i, d)| {
                let step = steps.map(|s| &s[i]);
                let action = format!(
                    "denied: {} ({})",
                    d["display_name"].as_str().unwrap_or("tool"),
                    d["action"].as_str().unwrap_or("unknown action")
                );
                Approval {
                    handle: handle.into(),
                    turn_id: self.turn_id(),
                    item_id: step.map(|s| s.step.to_string()),
                    // Antigravity gives no id: the receipt and the position make it unique
                    // and replayable.
                    request_id: json!(format!("{receipt_id}/{i}")),
                    kind: "denied_action".into(),
                    summary: match step {
                        Some(s) => format!("{action}: {}", s.detail),
                        None => action,
                    },
                    outcome: ApprovalOutcome::Denied,
                    raw: d.clone(),
                }
            })
            .collect()
    }
}

/// Why a run ended without taking the message: the `result` error, else its stderr or how it
/// exited (`Runs::startup_error`).
pub fn agent_error(
    runs: &Runs,
    receipt_id: &str,
    run: &Run,
    status: Option<ExitStatus>,
) -> AgentError {
    let mut e = runs.startup_error(receipt_id, status);
    if let Some(result) = &run.result {
        if let Some(m) = result.error().filter(|m| !m.is_empty()) {
            e.message = m.to_string();
        }
        e.data = Some(result.0.clone());
    }
    e
}

/// Until the run log shows `init`: the id of the conversation a new run created. agy
/// emits it at startup, before it reads stdin.
pub async fn wait_init(child: &mut Child, runs: &Runs, receipt_id: &str) -> Result<String> {
    loop {
        let exited = child
            .try_wait()
            .map_err(|e| Error::transport("agy process", e))?;
        let run = Run::from_log(&runs.log(receipt_id));
        if let Some(id) = run.conversation_id {
            return Ok(id);
        }
        if let Some(status) = exited {
            return Err(Error::from_agent(
                ErrorCode::Precondition,
                agent_error(runs, receipt_id, &run, Some(status)),
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Literal stream-json lines from the agy 1.2.16 probes (`init.tools` trimmed).
    const INIT: &str = r#"{"event":"init","conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","init":{"model":"gemini-3.8-flash","cwd":"/Users/me/projects/demo","tools":["run_command"],"permission_mode":"always-proceed"}}"#;
    const SLEEP_RUN: &[&str] = &[
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":0,"state":"DONE","step_type":"user_input"}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":1,"state":"DONE","step_type":"agent_response","duration_seconds":4.61709,"usage":{"input_tokens":12341,"output_tokens":243,"thinking_tokens":130,"cache_read_tokens":0,"total_tokens":12584}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"sleep 25"}}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":3,"state":"DONE","step_type":"agent_response","text_delta":"I have launched `sleep 25` and will wait for it to finish.\n","duration_seconds":2.951253,"usage":{"input_tokens":12808,"output_tokens":80,"thinking_tokens":63,"cache_read_tokens":0,"total_tokens":12888}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":4,"state":"DONE","step_type":"system_message","duration_seconds":0.000266}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":5,"state":"ACTIVE","step_type":"agent_response","text_delta":"DONE1"}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","step_index":5,"state":"DONE","step_type":"agent_response","text_delta":"\n","duration_seconds":1.838562,"usage":{"input_tokens":13136,"output_tokens":53,"thinking_tokens":51,"cache_read_tokens":0,"total_tokens":13189}}}"#,
        r#"{"event":"result","result":{"conversation_id":"06615f44-46a4-4237-8139-581ebfb0c167","status":"SUCCESS","response":"I have launched `sleep 25` and will wait for it to finish.\nDONE1\n","duration_seconds":31.833063,"num_turns":1,"usage":{"input_tokens":38285,"output_tokens":376,"thinking_tokens":244,"cache_read_tokens":0,"total_tokens":38661}}}"#,
    ];
    // A denied command (agy 1.5.21, Default mode; path shortened, `usage` dropped): the tool
    // step's `ERROR` update, then a successful `result` with `denied_actions`.
    const DENIED_RUN: &[&str] = &[
        r#"{"event":"step_update","step_update":{"conversation_id":"ce6f5bc7-f080-4976-9291-6a2ec3db72dc","step_index":0,"state":"DONE","step_type":"user_input"}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"ce6f5bc7-f080-4976-9291-6a2ec3db72dc","step_index":2,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"touch /tmp/outside/denied.txt"}}}}"#,
        r#"{"event":"step_update","step_update":{"conversation_id":"ce6f5bc7-f080-4976-9291-6a2ec3db72dc","step_index":2,"state":"ERROR","step_type":"tool","tool_name":"run_command","duration_seconds":1.350446,"tool_info":{"name":"run_command","parameters":{"CommandLine":"touch /tmp/outside/denied.txt"},"error":{"type":"TOOL_ERROR","message":"permission check failed for unsandboxed \"touch /tmp/outside/denied.txt\": user denied permission to run command:\ntouch /tmp/outside/denied.txt\nDo not attempt to circumvent this denial by rephrasing the command, using alternative tools/scripts (e.g. python, sh, curl), or accessing the same target resource. Proceed without performing this action."}}}}"#,
        r#"{"event":"result","result":{"conversation_id":"ce6f5bc7-f080-4976-9291-6a2ec3db72dc","status":"SUCCESS","response":"","duration_seconds":9.71167,"num_turns":1,"denied_actions":[{"action":"command","display_name":"Bash"}]}}"#,
    ];
    // An ordinary tool error (agy 1.5.x, real line; conversation id and path replaced).
    const READ_ERROR: &str = r#"{"event":"step_update","step_update":{"conversation_id":"ce6f5bc7-f080-4976-9291-6a2ec3db72dc","step_index":1,"state":"ERROR","step_type":"tool","tool_name":"read_file","duration_seconds":0.39786,"tool_info":{"name":"read_file","parameters":{"Path":"/tmp/demo/prompts.py"},"error":{"type":"TOOL_ERROR","message":"file does not exist"}}}}"#;
    // An invalid model selection: no init, an error result (agy exit 1).
    const MODEL_ERROR: &str = r#"{"event":"result","result":{"conversation_id":"","status":"ERROR","response":"","error":"invalid model selection (--model \"gemini-3.8-flash\" --effort \"bogus\"): invalid --effort \"bogus\" (valid: low, medium, high, xhigh, max)","duration_seconds":0,"num_turns":0,"usage":{"input_tokens":0,"output_tokens":0,"thinking_tokens":0,"cache_read_tokens":0,"total_tokens":0},"finished_reason":"error"}}"#;

    fn run(lines: &[&str]) -> Run {
        let mut run = Run::default();
        for l in lines {
            run.apply(decode(l).expect("decodes"));
        }
        run
    }

    #[test]
    fn stream_events() {
        let mut lines = vec![INIT];
        lines.extend(SLEEP_RUN);
        let r = run(&lines);
        assert_eq!(
            r.conversation_id.as_deref(),
            Some("06615f44-46a4-4237-8139-581ebfb0c167")
        );
        assert_eq!(r.turn_id().as_deref(), Some("0"));
        let t = r.turn("antigravity:x".into()).unwrap();
        assert_eq!(t.status, TurnStatus::Completed);
        // The last reply, not result.response (which joins the commentary in).
        assert_eq!(t.final_text.as_deref(), Some("DONE1"));
        assert!(r.denials("antigravity:x", "r").is_empty());

        // An ordinary tool error earlier in the turn is not a denied step.
        let mut lines = vec![INIT, DENIED_RUN[0], READ_ERROR];
        lines.extend(&DENIED_RUN[1..]);
        let r = run(&lines);
        assert_eq!(r.turn("x".into()).unwrap().status, TurnStatus::Completed);
        let a = r.denials("antigravity:x", "r");
        assert_eq!(a.len(), 1);
        assert_eq!(
            (
                a[0].outcome,
                a[0].summary.as_str(),
                a[0].turn_id.as_deref(),
                a[0].item_id.as_deref()
            ),
            (
                ApprovalOutcome::Denied,
                "denied: Bash (command): touch /tmp/outside/denied.txt",
                Some("0"),
                Some("2")
            )
        );
        // Without the denied step's update the denial names no step, not the ordinary error.
        let r = run(&[INIT, DENIED_RUN[0], READ_ERROR, DENIED_RUN[3]]);
        let a = r.denials("antigravity:x", "r");
        assert_eq!(
            (a[0].summary.as_str(), a[0].item_id.as_deref()),
            ("denied: Bash (command)", None)
        );

        let r = run(&[MODEL_ERROR]);
        assert!(r.conversation_id.is_none() && r.turn_id().is_none());
        let t = r.turn("x".into()).unwrap();
        assert_eq!(t.status, TurnStatus::Failed);
        assert_eq!(t.error.unwrap()["status"], "ERROR");

        // SIGINT, which `agent-talk stop` sends, during a tool step (agy 1.5.20).
        let interrupted = r#"{"event":"result","result":{"conversation_id":"548798fd-2c97-4c6c-b7a0-e58fffd5cbdc","status":"ERROR","response":"","error":"interrupted","duration_seconds":7.573992,"num_turns":1,"finished_reason":"interrupted"}}"#;
        let t = run(&[INIT, SLEEP_RUN[0], interrupted]).turn("x".into());
        assert_eq!(t.unwrap().status, TurnStatus::Interrupted);

        // No result yet: no turn.
        assert!(run(&[INIT, SLEEP_RUN[0]]).turn("x".into()).is_none());
    }

    /// A result event ends the turn whatever its payload holds: odd fields read as absent,
    /// and a result without a payload is a failed turn, not a turn left running.
    #[test]
    fn any_result_ends_the_turn() {
        let odd = r#"{"event":"result","result":{"status":"SUCCESS","response":7,"denied_actions":null,"duration_seconds":"x"}}"#;
        let r = run(&[INIT, SLEEP_RUN[0], odd]);
        assert_eq!(r.turn("x".into()).unwrap().status, TurnStatus::Completed);
        assert!(r.denials("x", "r").is_empty());

        let t = run(&[INIT, r#"{"event":"result"}"#]).turn("x".into());
        assert_eq!(t.unwrap().status, TurnStatus::Failed);
    }

    #[test]
    fn args_pass_only_what_is_given() {
        assert_eq!(
            args(Some("c"), &Settings::default()).unwrap(),
            [
                "-p",
                "",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--conversation",
                "c"
            ]
        );
        let settings = Settings {
            model: Some("gemini-3.8-flash".into()),
            effort: Some("low".into()),
            full_access: true,
        };
        assert_eq!(
            args(None, &settings).unwrap()[6..],
            [
                "--model",
                "gemini-3.8-flash",
                "--effort",
                "low",
                "--dangerously-skip-permissions"
            ]
        );
    }

    #[test]
    fn args_reject_leading_dash_values() {
        let empty = Settings {
            model: Some(String::new()),
            effort: Some(String::new()),
            full_access: false,
        };
        assert!(args(None, &empty).is_ok());

        for bad in ["-", "--dangerously-skip-permissions"] {
            let err = args(
                None,
                &Settings {
                    model: Some(bad.into()),
                    ..Settings::default()
                },
            )
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::Precondition);
            assert!(err.message.contains("--model"), "{}", err.message);

            let err = args(
                None,
                &Settings {
                    effort: Some(bad.into()),
                    ..Settings::default()
                },
            )
            .unwrap_err();
            assert_eq!(err.code, ErrorCode::Precondition);
            assert!(err.message.contains("--effort"), "{}", err.message);
        }
    }
}
