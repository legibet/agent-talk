//! Vibe's history entries as agent-talk messages and turns
//! (docs/agents/vibe.md#sessions-and-history). An entry is a `PublicHistoryEntry` of the
//! app-server protocol, as `session/history/list` returns it: a `message` (user or
//! assistant text), a `reasoning`, an `effect` (a tool call with its state) or a `callback`
//! (an approval request). Messages and tool calls are normalized; the rest stays in
//! `--raw`.

use crate::agents::history::tool_detail;
use crate::model::{Approval, ApprovalOutcome, Message, Phase, Role, Turn, TurnStatus};
use serde_json::Value;

fn is_assistant(entry: &Value) -> bool {
    entry["type"] == "message" && entry["role"] == "assistant"
}

/// The text blocks of a message entry, joined as Vibe joins them.
fn text(entry: &Value) -> String {
    let blocks = entry["content"].as_array().into_iter().flatten();
    let texts: Vec<&str> = blocks
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .collect();
    texts.join("\n\n")
}

/// A tool call as one line: its name, state and the argument that says most.
fn tool_line(entry: &Value) -> String {
    let name = entry["title"].as_str().unwrap_or("tool");
    let status = entry["state"]["status"].as_str().unwrap_or("unknown");
    let detail = tool_detail(
        &entry["detail"]["input"],
        &["command", "file_path", "path", "url", "pattern", "query"],
    );
    format!("[{name}] {status}{detail}")
}

fn timestamp(entry: &Value) -> Option<String> {
    let ms = entry["createdAt"].as_i64()?;
    Some(jiff::Timestamp::from_millisecond(ms).ok()?.to_string())
}

/// For each entry, whether it is the reply that ended its turn: an assistant message with
/// no later message or tool call in the turn. Text still being written is not one, nor text
/// Vibe discarded when the turn was cut or failed mid-reply. The messages a fork copied have
/// no turn, so one of them is a reply when a user message, an entry of a turn or nothing
/// comes next.
fn replies(entries: &[Value]) -> Vec<bool> {
    let mut out = vec![false; entries.len()];
    // The message or tool call after the entry at hand.
    let mut next: Option<&Value> = None;
    for (i, e) in entries.iter().enumerate().rev() {
        if !matches!(e["type"].as_str(), Some("message" | "effect")) {
            continue;
        }
        let partial = e["generationStatus"] == "in_progress" || e["outcome"]["type"] == "discarded";
        if is_assistant(e) && !partial {
            out[i] = match (next, e["turnId"].as_str()) {
                (None, _) => true,
                (Some(n), Some(turn)) => n["turnId"] != turn,
                (Some(n), None) => n["role"] == "user" || n["turnId"].is_string(),
            };
        }
        next = Some(e);
    }
    out
}

/// The messages of `entries`, oldest first, each tagged with its entry's index. A message a
/// fork copied reads under its own entry id as its turn id. `active` is the turn still
/// running, whose latest text is not a reply yet.
pub fn messages(entries: &[Value], active: Option<&str>) -> Vec<(usize, Message)> {
    let replies = replies(entries);
    let message = |(i, e): (usize, &Value)| {
        let id = e["id"].as_str()?;
        let turn = e["turnId"].as_str();
        let (role, phase, text) = match (e["type"].as_str()?, e["role"].as_str()) {
            ("message", Some("user")) => (Role::User, Phase::Prompt, text(e)),
            ("message", Some("assistant")) => {
                let ended = turn.is_none() || turn != active;
                let phase = if replies[i] && ended {
                    Phase::Final
                } else {
                    Phase::Commentary
                };
                (Role::Assistant, phase, text(e))
            }
            ("effect", _) => (Role::Assistant, Phase::Other, tool_line(e)),
            _ => return None,
        };
        if text.is_empty() {
            return None;
        }
        Some((
            i,
            Message {
                turn_id: turn.unwrap_or(id).to_string(),
                item_id: id.to_string(),
                role,
                phase,
                text,
                from: None,
                timestamp: timestamp(e),
            },
        ))
    };
    entries.iter().enumerate().filter_map(message).collect()
}

/// The ended turn `turn` (a `PublicTurn`) with `entries`, its own, oldest first: its status
/// and error as Vibe reports them, its reply from the entries, since a turn carries none,
/// and the tool calls Vibe denied in it. `basis` says where `turn` was read.
pub fn turn(handle: &str, turn: &Value, entries: &[Value], basis: &str) -> (Turn, Vec<Approval>) {
    let turn_id = turn["id"].as_str().unwrap_or_default();
    let (status, error) = match turn["status"].as_str().unwrap_or_default() {
        "completed" => (TurnStatus::Completed, None),
        "interrupted" => (TurnStatus::Interrupted, None),
        "failed" => (TurnStatus::Failed, Some(turn["error"].clone())),
        _ => (TurnStatus::Unknown, Some(turn.clone())),
    };
    let reply = replies(entries).iter().position(|r| *r);
    let duration = turn["completedAt"]
        .as_i64()
        .zip(turn["startedAt"].as_i64())
        .map(|(end, start)| end - start);
    let denied = entries
        .iter()
        .filter(|e| e["type"] == "effect" && e["state"]["error"]["code"] == "tool_denied")
        .map(|e| Approval {
            handle: handle.to_string(),
            turn_id: Some(turn_id.to_string()),
            item_id: e["id"].as_str().map(String::from),
            request_id: e["toolCallId"].clone(),
            kind: "tool_denied".into(),
            summary: tool_line(e),
            outcome: ApprovalOutcome::Denied,
            raw: e.clone(),
        })
        .collect();
    let turn = Turn {
        handle: handle.to_string(),
        turn_id: turn_id.to_string(),
        status,
        error,
        final_text: reply.map(|i| text(&entries[i])),
        duration_ms: duration,
        basis: Some(basis.to_string()),
    };
    (turn, denied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Entries in the shape Vibe 3.2.7 returns them, trimmed to the fields read
    // (docs/agents/vibe.md#sessions-and-history).

    fn message(id: &str, turn: Option<&str>, role: &str, text: &str) -> Value {
        json!({"id": id, "turnId": turn, "type": "message", "role": role,
            "content": [{"type": "text", "text": text}], "createdAt": 1_797_755_740_793_i64})
    }

    fn effect(id: &str, turn: &str, state: &Value) -> Value {
        json!({"id": id, "turnId": turn, "type": "effect", "title": "file_system.bash",
            "detail": {"input": {"command": "echo hi"}}, "state": state, "toolCallId": "GaaPjdMO3"})
    }

    fn reasoning(id: &str, turn: &str) -> Value {
        json!({"id": id, "turnId": turn, "type": "reasoning", "text": "thinking"})
    }

    fn view(entries: &[Value], active: Option<&str>) -> Vec<(String, Phase, String)> {
        messages(entries, active)
            .into_iter()
            .map(|(_, m)| (m.turn_id, m.phase, m.text))
            .collect()
    }

    /// The reply is the assistant text with no tool call after it in its turn; text before
    /// a tool call is commentary, and so is the latest text of the turn still running.
    #[test]
    fn the_reply_is_the_text_after_the_last_tool_call() {
        let entries = [
            message("u1", Some("t1"), "user", "run it"),
            reasoning("r1", "t1"),
            message("a1", Some("t1"), "assistant", "I'll run it"),
            effect("e1", "t1", &json!({"status": "completed"})),
            message("a2", Some("t1"), "assistant", "done"),
            reasoning("r2", "t1"),
            message("u2", Some("t2"), "user", "again"),
            message("a3", Some("t2"), "assistant", "running it"),
        ];
        let row = |t: &str, p, text: &str| (t.to_string(), p, text.to_string());
        let mut rows = [
            row("t1", Phase::Prompt, "run it"),
            row("t1", Phase::Commentary, "I'll run it"),
            row("t1", Phase::Other, "[file_system.bash] completed echo hi"),
            row("t1", Phase::Final, "done"),
            row("t2", Phase::Prompt, "again"),
            row("t2", Phase::Final, "running it"),
        ];
        assert_eq!(view(&entries, None), rows);
        rows[5].1 = Phase::Commentary;
        assert_eq!(view(&entries, Some("t2")), rows);
    }

    /// Text Vibe discarded when a turn was cut mid-reply is commentary, and the turn has no
    /// reply; text blocks are joined as paragraphs.
    #[test]
    fn discarded_text_is_not_a_reply() {
        let mut cut = message("a2", Some("t1"), "assistant", "The answer is");
        cut["outcome"] = json!({"type": "discarded", "cause": "interrupt"});
        let mut two = message("a1", Some("t1"), "assistant", "First.");
        two["content"] =
            json!([{"type": "text", "text": "First."}, {"type": "text", "text": "Second."}]);
        let entries = [message("u1", Some("t1"), "user", "explain"), two, cut];
        let rows = view(&entries, None);
        assert_eq!(rows[1].1, Phase::Commentary);
        assert_eq!(rows[1].2, "First.\n\nSecond.");
        assert_eq!(rows[2].1, Phase::Commentary);
        let ended = json!({"id": "t1", "status": "interrupted"});
        assert_eq!(turn("vibe:s", &ended, &entries, "test").0.final_text, None);
    }

    /// A fork's copied messages have no turn: each reads under its own id, and the text
    /// before a user message or before the fork's first turn is the reply.
    #[test]
    fn copied_messages_read_without_turns() {
        let entries = [
            message("imported-0", None, "user", "remember walnut"),
            message("imported-1", None, "assistant", "noting it"),
            message("imported-2", None, "assistant", "ok"),
            message("u1", Some("t1"), "user", "which word?"),
            message("a1", Some("t1"), "assistant", "walnut"),
        ];
        let phases: Vec<(String, Phase)> = view(&entries, None)
            .into_iter()
            .map(|(turn, phase, _)| (turn, phase))
            .collect();
        let row = |t: &str, p| (t.to_string(), p);
        assert_eq!(
            phases,
            [
                row("imported-0", Phase::Prompt),
                row("imported-1", Phase::Commentary),
                row("imported-2", Phase::Final),
                row("t1", Phase::Prompt),
                row("t1", Phase::Final),
            ]
        );
    }

    /// A turn takes its status from Vibe and its reply from its entries; a tool call Vibe
    /// denied is reported with it, and a turn that ended on a tool call has no reply.
    #[test]
    fn a_turn_reports_status_reply_and_denials() {
        let denied = json!({"status": "failed", "error": {"code": "tool_denied",
            "message": "Tool execution denied by approval callback"}});
        let entries = [
            message("u1", Some("t1"), "user", "run it"),
            effect("e1", "t1", &denied),
            message("a1", Some("t1"), "assistant", "Command denied."),
        ];
        let ended =
            json!({"id": "t1", "status": "completed", "startedAt": 1000, "completedAt": 3500});
        let (t, approvals) = turn("vibe:s", &ended, &entries, "test");
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("Command denied."));
        assert_eq!(t.duration_ms, Some(2500));
        assert_eq!(approvals.len(), 1);
        assert_eq!(approvals[0].outcome, ApprovalOutcome::Denied);
        assert_eq!(approvals[0].item_id.as_deref(), Some("e1"));

        let cut = json!({"id": "t1", "status": "interrupted", "error": null});
        let (t, _) = turn("vibe:s", &cut, &entries[..2], "test");
        assert_eq!((t.status, t.final_text), (TurnStatus::Interrupted, None));
        let failed = json!({"id": "t1", "status": "failed", "error": {"code": "backend_error"}});
        let (t, _) = turn("vibe:s", &failed, &entries[..1], "test");
        assert_eq!(t.status, TurnStatus::Failed);
        assert_eq!(t.error.unwrap()["code"], "backend_error");
    }
}
