//! stdout of `claude -p --output-format stream-json`, as written to a run log. Narrow;
//! unknown event types and subtypes are tolerated.

use super::transcript::tool_summary;
use crate::agents::decode::{entries, or_default};
use crate::agents::history::first_line;
use crate::model::{self, Approval, ApprovalOutcome, TurnStatus};
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::Path;

#[derive(Debug)]
pub enum StreamEvent {
    Init(Init),
    /// `system/permission_denied`: Claude's own rules denied a tool that would have prompted;
    /// the model is told and nothing is pending (docs/agents/claude-code.md#approvals). Kept
    /// as claude wrote it.
    PermissionDenied(Value),
    Result(ResultEvent),
    Other,
}

/// `system/init`: the process started a turn.
#[derive(Debug, Deserialize)]
pub struct Init {
    #[serde(default, deserialize_with = "or_default")]
    pub session_id: Option<String>,
    /// The input lines the turn answers: agent-talk's one line, by its uuid; none for a turn
    /// runtime input started.
    #[serde(default, deserialize_with = "entries")]
    user_message_uuids: Vec<String>,
}

/// The `result` event: a turn ended. It ends the turn whatever its fields hold, so it
/// stays as claude wrote it, read through accessors.
#[derive(Debug)]
pub struct ResultEvent(Value);

impl ResultEvent {
    /// The input line whose turn this ends; `null` for a turn runtime input started.
    fn user_message_uuid(&self) -> Option<&str> {
        self.0["user_message_uuid"].as_str()
    }

    /// `success`, or the error kind (`error_max_turns`, …).
    fn subtype(&self) -> Option<&str> {
        self.0["subtype"].as_str()
    }

    fn is_error(&self) -> bool {
        self.0["is_error"].as_bool() == Some(true)
    }

    /// The final reply, or the error message.
    fn result(&self) -> Option<&str> {
        self.0["result"].as_str()
    }

    fn duration_ms(&self) -> Option<i64> {
        self.0["duration_ms"].as_i64()
    }

    /// Tools claude denied during the turn.
    fn permission_denials(&self) -> &[Value] {
        self.0["permission_denials"]
            .as_array()
            .map_or(&[], Vec::as_slice)
    }

    /// The turn this event ends, of a `claude -p` process agent-talk started.
    pub fn turn(&self, handle: String, turn_id: String) -> model::Turn {
        let failed = self.subtype() != Some("success") || self.is_error();
        let ev = &self.0;
        // SIGINT, which `agent-talk stop` sends, ends the turn `aborted_tools` or
        // `aborted_streaming` (docs/agents/claude-code.md#sending-and-turn-end).
        let aborted = ev["terminal_reason"]
            .as_str()
            .is_some_and(|r| r.starts_with("aborted"));
        model::Turn {
            handle,
            turn_id,
            status: if aborted {
                TurnStatus::Interrupted
            } else if failed {
                TurnStatus::Failed
            } else {
                TurnStatus::Completed
            },
            error: failed.then(|| {
                let message = self
                    .result()
                    .filter(|s| !s.is_empty())
                    .or_else(|| ev["errors"][0].as_str());
                json!({
                    "subtype": ev["subtype"],
                    "message": message,
                    "api_error_status": ev["api_error_status"],
                    "terminal_reason": ev["terminal_reason"],
                })
            }),
            final_text: self.result().map(String::from),
            duration_ms: self.duration_ms(),
            basis: Some("result event of the claude -p process agent-talk started".into()),
        }
    }
}

/// One run-log line; an error for a line that is not JSON, or a `system/init` that does not
/// fit. Unknown event types and subtypes are `Other`.
pub fn decode(line: &str) -> serde_json::Result<StreamEvent> {
    let raw: Value = serde_json::from_str(line)?;
    Ok(match (raw["type"].as_str(), raw["subtype"].as_str()) {
        (Some("system"), Some("init")) => StreamEvent::Init(Init::deserialize(&raw)?),
        (Some("system"), Some("permission_denied")) => StreamEvent::PermissionDenied(raw),
        (Some("result"), _) => StreamEvent::Result(ResultEvent(raw)),
        _ => StreamEvent::Other,
    })
}

/// A live denial carries a message. The result lists the tool input instead.
fn denial_summary(raw: &Value) -> String {
    let tool = raw["tool_name"].as_str().unwrap_or("tool");
    match raw["message"].as_str() {
        Some(m) => format!(
            "denied: {} {}",
            tool_summary(tool, &Value::Null),
            first_line(m, 160)
        ),
        None => format!("denied: {}", tool_summary(tool, &raw["tool_input"])),
    }
}

#[derive(PartialEq, Eq)]
enum Origin {
    Prompt,
    Runtime,
}

/// What a run log says about one `claude -p` process and the turn of agent-talk's input line.
#[derive(Default)]
pub struct Run {
    /// The current turn can be a runtime notification, even before the prompt's
    /// result arrives (docs/agents/claude-code.md#sending-and-turn-end).
    current: Option<Origin>,
    /// The input line's uuid, as the `system/init` of its turn lists it: Claude took the
    /// input. A turn runtime input started lists none, and one can come first: the notice
    /// that a background command of the resumed session did not finish
    /// (docs/agents/claude-code.md#sending-and-turn-end).
    prompt: Option<String>,
    /// The `result` that ends agent-talk's turn. Background work the turn started runs on in
    /// the process, and the turns it starts end in `result` events of their own, which are
    /// not kept (docs/agents/claude-code.md#sending-and-turn-end).
    pub result: Option<ResultEvent>,
    /// Live denials from the prompt's turn, then any others listed in its result.
    denials: Vec<Value>,
}

impl Run {
    pub fn from_log(path: &Path) -> Run {
        let mut run = Run::default();
        let bytes = std::fs::read(path).unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        for ev in text.lines().filter_map(|l| decode(l).ok()) {
            run.apply(ev);
            if run.result.is_some() {
                break;
            }
        }
        run
    }

    pub fn apply(&mut self, ev: StreamEvent) {
        // Events after the turn's `result` belong to the turns its background work starts.
        if self.result.is_some() {
            return;
        }
        match ev {
            StreamEvent::Init(init) => {
                self.current = Some(match init.user_message_uuids.into_iter().next() {
                    Some(uuid) => {
                        self.prompt.get_or_insert(uuid);
                        Origin::Prompt
                    }
                    None => Origin::Runtime,
                });
            }
            StreamEvent::PermissionDenied(raw) if self.current == Some(Origin::Prompt) => {
                self.denials.push(raw);
            }
            // A `result` before `system/init` ends a run that never started the turn
            // (`--resume` of an unknown session); after it, only the input line's own does.
            StreamEvent::Result(r)
                if self.current.is_none()
                    || self
                        .prompt
                        .as_deref()
                        .is_some_and(|p| r.user_message_uuid() == Some(p)) =>
            {
                for d in r.permission_denials() {
                    let id = d["tool_use_id"].as_str();
                    if id.is_none() || !self.denials.iter().any(|x| x["tool_use_id"].as_str() == id)
                    {
                        self.denials.push(d.clone());
                    }
                }
                self.result = Some(r);
            }
            _ => {}
        }
    }

    /// Claude took the input: the run reported the `init` of its turn, or a `result` without
    /// any.
    pub fn started(&self) -> bool {
        self.prompt.is_some() || self.result.is_some()
    }

    /// The input line's uuid, as the `system/init` of its turn lists it.
    pub fn prompt(&self) -> Option<&str> {
        self.prompt.as_deref()
    }

    /// The turn's denials as approvals (docs/agents/claude-code.md#approvals).
    pub fn denials(&self, handle: &str, turn_id: &str) -> impl Iterator<Item = Approval> {
        self.denials.iter().map(|raw| {
            let id = raw["tool_use_id"].as_str();
            Approval {
                handle: handle.into(),
                turn_id: Some(turn_id.into()),
                item_id: id.map(String::from),
                request_id: json!(id),
                kind: "permission_denial".into(),
                summary: denial_summary(raw),
                outcome: ApprovalOutcome::Denied,
                raw: raw.clone(),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A `claude -p` run whose turn started a background Bash command (claude 2.1.333; usage,
    // tool lists and other long fields trimmed, the cwd anonymized): the turn's init and
    // result, then the init and result of the turn the command's completion notice started.
    const INIT: &str = r#"{"type":"system","subtype":"init","cwd":"/Users/me/projects/demo","session_id":"6b6ea314-61a2-427e-8548-0b373aefe5ee","tools":["Bash","Agent"],"mcp_servers":[],"model":"claude-sonnet-5-5","permissionMode":"bypassPermissions","claude_code_version":"2.1.333","user_message_uuids":["0a5e44e6-19a9-4bf5-8d6d-028c5db679aa"],"uuid":"794ead9b-690d-420f-937c-0405054b183b"}"#;
    const RESULT: &str = r#"{"type":"result","subtype":"success","is_error":false,"result":"started","num_turns":2,"duration_ms":3818,"stop_reason":"end_turn","terminal_reason":"completed","permission_denials":[],"api_error_status":null,"session_id":"6b6ea314-61a2-427e-8548-0b373aefe5ee","uuid":"d7192cf9-3f14-42ed-a797-30e74d9ed9b2","user_message_uuid":"0a5e44e6-19a9-4bf5-8d6d-028c5db679aa","user_message_uuids":["0a5e44e6-19a9-4bf5-8d6d-028c5db679aa"],"queued_turn_count":0,"result_index":0}"#;
    const RUNTIME_INIT: &str = r#"{"type":"system","subtype":"init","cwd":"/Users/me/projects/demo","session_id":"6b6ea314-61a2-427e-8548-0b373aefe5ee","tools":["Bash","Agent"],"mcp_servers":[],"model":"claude-sonnet-5-5","permissionMode":"bypassPermissions","claude_code_version":"2.1.333","user_message_uuids":null,"uuid":"6cf3c226-2873-4f00-becc-fa67d5e4b5be"}"#;
    const RUNTIME_RESULT: &str = r#"{"type":"result","subtype":"success","is_error":false,"result":"The background command finished. It exited with code 0, so `bg-marker` should now exist.","num_turns":1,"duration_ms":910,"stop_reason":"end_turn","terminal_reason":"completed","permission_denials":[],"api_error_status":null,"session_id":"6b6ea314-61a2-427e-8548-0b373aefe5ee","uuid":"42949593-6cdf-4dec-9424-573451159df6","user_message_uuid":null,"user_message_uuids":null,"queued_turn_count":0,"result_index":1}"#;

    // The permissions probe (claude 2.1.288).
    const PERMISSION_DENIED: &str = r#"{"type": "system", "subtype": "permission_denied", "tool_name": "Bash", "tool_use_id": "toolu_01BxEqv4rpsNSRPRaFGnwrQR", "message": "touch in '/Users/me/projects/demo/claude-probes/approval-test-a.txt' needs approval.", "uuid": "143bd9ef-e98d-4bc4-97f6-4b7faa4e96a4", "session_id": "297f263c-340e-496b-9698-f010b8d4aee7"}"#;

    #[test]
    fn stream_events() {
        let mut run = Run::default();
        run.apply(decode(INIT).unwrap());
        assert!(run.started());
        run.apply(decode(RESULT).unwrap());
        let r = run.result.as_ref().unwrap();
        let t = r.turn("claude:s".into(), "fd2165bd".into());
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("started"));
        assert!(t.error.is_none());
        let failed = RESULT.replace(r#""subtype":"success""#, r#""subtype":"error_max_turns""#);
        let StreamEvent::Result(failed) = decode(&failed).unwrap() else {
            panic!("a result event");
        };
        assert_eq!(
            failed.turn("x".into(), "y".into()).status,
            TurnStatus::Failed
        );
        // SIGINT, which `agent-talk stop` sends (claude 2.1.332): the result of an aborted turn.
        let aborted = RESULT
            .replace(
                r#""subtype":"success""#,
                r#""subtype":"error_during_execution""#,
            )
            .replace(r#""is_error":false"#, r#""is_error":true"#)
            .replace(
                r#""terminal_reason":"completed""#,
                r#""terminal_reason":"aborted_tools""#,
            );
        let StreamEvent::Result(aborted) = decode(&aborted).unwrap() else {
            panic!("a result event");
        };
        assert_eq!(
            aborted.turn("x".into(), "y".into()).status,
            TurnStatus::Interrupted
        );
        // A result whose fields do not fit still ends the turn, without an init before it.
        let odd = RESULT
            .replace(r#""permission_denials":[]"#, r#""permission_denials":null"#)
            .replace(r#""is_error":false"#, r#""is_error":"no""#);
        let mut run = Run::default();
        run.apply(decode(&odd).unwrap());
        assert!(run.started());
        assert!(run.denials("x", "y").next().is_none());
        let t = run.result.as_ref().unwrap().turn("x".into(), "y".into());
        assert_eq!(
            (t.status, t.final_text.as_deref()),
            (TurnStatus::Completed, Some("started"))
        );
        assert!(matches!(
            decode(PERMISSION_DENIED).unwrap(),
            StreamEvent::PermissionDenied(ref raw)
                if raw["tool_use_id"] == "toolu_01BxEqv4rpsNSRPRaFGnwrQR"
        ));
    }

    #[test]
    fn failed_resume_reports_the_error_without_a_reply() {
        let mut run = Run::default();
        let event = r#"{"type":"result","subtype":"error_during_execution","is_error":true,
            "result":null,"errors":["No conversation found with session ID: s"]}"#;
        run.apply(decode(event).unwrap());
        let t = run.result.unwrap().turn("claude:s".into(), "u".into());
        assert_eq!(t.status, TurnStatus::Failed);
        assert_eq!(
            t.error.unwrap()["message"],
            "No conversation found with session ID: s"
        );
        assert!(t.final_text.is_none());
    }

    /// Claude 2.1.358 can report the background turn's denial before the prompt's result.
    #[test]
    fn runtime_turn_result_is_not_the_runs() {
        let mut run = Run::default();
        for l in [
            INIT,
            RUNTIME_INIT,
            PERMISSION_DENIED,
            RESULT,
            RUNTIME_RESULT,
        ] {
            run.apply(decode(l).unwrap());
        }
        assert!(run.denials("x", "y").next().is_none());
        let t = run.result.unwrap().turn("x".into(), "y".into());
        assert_eq!(
            (t.final_text.as_deref(), t.duration_ms),
            (Some("started"), Some(3818))
        );
    }

    /// A resumed session whose background command did not finish opens with a turn of the
    /// runtime's own (claude 2.1.353): its init lists no input and its result is not the
    /// run's, and the input is taken only at the init that lists it.
    #[test]
    fn runtime_turn_before_the_input_is_not_the_runs() {
        let mut run = Run::default();
        for l in [RUNTIME_INIT, PERMISSION_DENIED, RUNTIME_RESULT] {
            run.apply(decode(l).unwrap());
        }
        assert!(!run.started() && run.result.is_none());
        for l in [INIT, RESULT] {
            run.apply(decode(l).unwrap());
        }
        assert_eq!(run.prompt(), Some("0a5e44e6-19a9-4bf5-8d6d-028c5db679aa"));
        let t = run.result.as_ref().unwrap().turn("x".into(), "y".into());
        assert_eq!(t.final_text.as_deref(), Some("started"));
        assert!(run.denials("x", "y").next().is_none());
    }

    #[test]
    fn from_log_recovers_events_past_invalid_utf8() {
        let path = std::env::temp_dir().join(format!("claude-log-{}.ndjson", uuid::Uuid::new_v4()));
        let mut bytes = Vec::new();
        bytes.extend_from_slice(INIT.as_bytes());
        bytes.extend_from_slice(b"\njunk \xff\xfe\n");
        bytes.extend_from_slice(RESULT.as_bytes());
        bytes.push(b'\n');
        std::fs::write(&path, bytes).unwrap();
        let run = Run::from_log(&path);
        std::fs::remove_file(&path).unwrap();

        assert_eq!(run.prompt(), Some("0a5e44e6-19a9-4bf5-8d6d-028c5db679aa"));
        let t = run
            .result
            .as_ref()
            .unwrap()
            .turn("claude:s".into(), "u".into());
        assert_eq!(t.final_text.as_deref(), Some("started"));
    }
}
