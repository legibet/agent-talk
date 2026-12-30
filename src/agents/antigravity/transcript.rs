//! Conversation transcripts, `brain/<id>/.system_generated/logs/transcript_full.jsonl`:
//! decoding, turn boundaries and normalized messages. Pure apart from reading the file;
//! the records are narrow and unknown fields and step types are tolerated.

use crate::agents::decode::{or_default, read_entries};
use crate::agents::history::{first_line, tool_detail};
use crate::agents::strip_provenance;
use crate::model::{Caller, Error, Message, Phase, Result, Role, TurnStatus};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

/// One line of `transcript_full.jsonl`: one step, written when it first finishes or runs.
#[derive(Debug, Deserialize)]
struct Step {
    #[serde(default, deserialize_with = "or_default")]
    step_index: Option<i64>,
    /// USER_INPUT | PLANNER_RESPONSE | SYSTEM_MESSAGE | GENERIC | RUN_COMMAND | …
    /// Required: a line without it is not a step.
    #[serde(rename = "type")]
    kind: String,
    /// USER_EXPLICIT | MODEL | SYSTEM
    #[serde(default, deserialize_with = "or_default")]
    source: String,
    #[serde(default, deserialize_with = "or_default")]
    status: String,
    #[serde(default, deserialize_with = "or_default")]
    created_at: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    content: Option<String>,
    /// Why a step ended in ERROR, such as a denied permission.
    #[serde(default, deserialize_with = "or_default")]
    error: Option<String>,
    #[serde(default)]
    tool_calls: ToolCalls,
}

/// A step's tool calls: absent is none. A list this version cannot read whole, or any
/// other shape (`null` included), may hold calls, so it never makes a step a reply; the
/// calls it can read are kept.
#[derive(Debug)]
enum ToolCalls {
    Known(Vec<ToolCall>),
    Unknown(Vec<ToolCall>),
}

impl Default for ToolCalls {
    fn default() -> Self {
        ToolCalls::Known(Vec::new())
    }
}

impl<'de> Deserialize<'de> for ToolCalls {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Ok(match read_entries(d)? {
            (calls, true) => ToolCalls::Known(calls),
            (calls, false) => ToolCalls::Unknown(calls),
        })
    }
}

impl ToolCalls {
    fn calls(&self) -> &[ToolCall] {
        match self {
            ToolCalls::Known(calls) | ToolCalls::Unknown(calls) => calls,
        }
    }
}

#[derive(Debug, Deserialize)]
struct ToolCall {
    #[serde(default, deserialize_with = "or_default")]
    name: String,
    /// The tool's arguments as JSON values (`"CommandLine": "ls"`).
    #[serde(default)]
    args: Value,
}

impl Step {
    fn is_user(&self) -> bool {
        self.kind == "USER_INPUT"
    }

    fn text(&self) -> &str {
        self.content.as_deref().unwrap_or("").trim()
    }

    fn is_planner(&self) -> bool {
        self.kind == "PLANNER_RESPONSE"
    }

    fn is_canceled_response(&self) -> bool {
        self.is_planner() && self.status == "CANCELED"
    }

    /// A planner response with text and no tool call: a reply that can end a turn.
    fn is_reply(&self) -> bool {
        self.is_planner()
            && self.status != "CANCELED"
            && matches!(&self.tool_calls, ToolCalls::Known(c) if c.is_empty())
            && !self.text().is_empty()
    }

    /// A tool's own step (GENERIC, RUN_COMMAND, VIEW_FILE, …). System bookkeeping steps
    /// (CHECKPOINT, CONVERSATION_HISTORY) are not.
    fn is_tool(&self) -> bool {
        !matches!(
            self.kind.as_str(),
            "USER_INPUT" | "PLANNER_RESPONSE" | "SYSTEM_MESSAGE"
        ) && self.source != "SYSTEM"
    }
}

/// A transcript line kept both raw (for `--raw`) and decoded (decoding is best-effort).
pub struct Entry {
    raw: String,
    /// `None` for a line that is not a step object.
    step: Option<Step>,
}

impl Entry {
    /// The original line as JSON, parsed lazily for `read --raw`.
    pub fn raw_value(&self) -> Value {
        serde_json::from_str(&self.raw).unwrap_or_else(|_| json!({"unparsed": self.raw}))
    }
}

pub fn parse_entries(text: &str) -> Vec<Entry> {
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| Entry {
            step: serde_json::from_str::<Step>(l).ok(),
            raw: l.to_owned(),
        })
        .collect()
}

/// The transcript's entries; none when it does not exist (yet).
pub fn load(path: &Path) -> Result<Vec<Entry>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(parse_entries(&text)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(Error::transport(path.display(), e)),
    }
}

/// Whether the transcript has any line, and the first prompt's first line, reading no
/// further than the first USER_INPUT. An unreadable transcript has neither.
pub fn preview(path: &Path) -> (bool, Option<String>) {
    let Ok(f) = File::open(path) else {
        return (false, None);
    };
    let mut any = false;
    for l in BufReader::new(f).lines().map_while(std::result::Result::ok) {
        if l.trim().is_empty() {
            continue;
        }
        any = true;
        if let Ok(s) = serde_json::from_str::<Step>(&l)
            && s.is_user()
        {
            return (
                true,
                Some(first_line(strip_provenance(user_text(s.text())), 200)),
            );
        }
    }
    (any, None)
}

/// Line position of the USER_INPUT step whose index is `turn_id`.
pub fn user_input(lines: &[Entry], turn_id: &str) -> Option<usize> {
    // Only the decimal form names a step: `07` is no turn id.
    let index = turn_id
        .parse::<i64>()
        .ok()
        .filter(|n| n.to_string() == turn_id)?;
    lines.iter().position(|l| {
        l.step
            .as_ref()
            .is_some_and(|s| s.is_user() && s.step_index == Some(index))
    })
}

/// The user's text in a USER_INPUT step: agy wraps it in `<USER_REQUEST>` and appends
/// metadata blocks (`<ADDITIONAL_METADATA>`, `<USER_SETTINGS_CHANGE>`, …) after it.
fn user_text(content: &str) -> &str {
    match content.strip_prefix("<USER_REQUEST>\n") {
        Some(rest) => rest
            .split_once("\n</USER_REQUEST>")
            .map_or(rest, |(t, _)| t),
        None => content,
    }
}

/// A SYSTEM_MESSAGE step's message without Antigravity's preamble.
fn system_text(content: &str) -> &str {
    content
        .split_once("<SYSTEM_MESSAGE>\n")
        .and_then(|(_, rest)| rest.split_once("\n</SYSTEM_MESSAGE>"))
        .map_or(content, |(t, _)| t)
        .trim()
}

/// `[tool_use name] detail` for one call of a planner response.
fn tool_summary(call: &ToolCall) -> String {
    let detail = tool_detail(&call.args, &["CommandLine", "toolSummary"]);
    format!("[tool_use {}]{detail}", call.name)
}

/// Normalized messages with their line position, oldest first. A turn is the run of lines
/// from one USER_INPUT to the next, its id that step's index; its last reply is `final`,
/// earlier or canceled planner text `commentary`, tool calls and tool steps `other`. A SYSTEM_MESSAGE
/// is a user message from `runtime`; the caller fills in `from` of the other user messages.
pub fn messages(lines: &[Entry]) -> Vec<(usize, Message)> {
    let mut finals = HashSet::new();
    let mut last_reply = None;
    for (i, l) in lines.iter().enumerate() {
        match &l.step {
            Some(s) if s.is_user() => finals.extend(last_reply.take()),
            // A canceled response keeps earlier commentary from becoming the final reply.
            Some(s) if s.is_canceled_response() => last_reply = None,
            Some(s) if s.is_reply() => last_reply = Some(i),
            _ => {}
        }
    }
    finals.extend(last_reply);

    let mut out = Vec::new();
    let mut turn_id = String::new();
    // Tool names of the latest planner responses, consumed by the tool steps that follow.
    let mut pending_tools: VecDeque<String> = VecDeque::new();
    for (i, l) in lines.iter().enumerate() {
        let Some(s) = &l.step else { continue };
        let step = s.step_index.map(|n| n.to_string()).unwrap_or_default();
        if s.is_user() {
            turn_id.clone_from(&step);
        }
        let msg = |item_id: String, role, phase, text: String, from| Message {
            turn_id: turn_id.clone(),
            item_id,
            role,
            phase,
            text,
            from,
            timestamp: s.created_at.clone(),
        };
        let item = format!("{step}:{i}");
        if s.is_user() {
            out.push((
                i,
                msg(
                    item,
                    Role::User,
                    Phase::Prompt,
                    user_text(s.text()).to_string(),
                    None,
                ),
            ));
        } else if s.kind == "SYSTEM_MESSAGE" {
            out.push((
                i,
                msg(
                    item,
                    Role::User,
                    Phase::Other,
                    system_text(s.text()).to_string(),
                    Some(Caller::RUNTIME),
                ),
            ));
        } else if s.is_planner() {
            if !s.text().is_empty() {
                let phase = if finals.contains(&i) {
                    Phase::Final
                } else {
                    Phase::Commentary
                };
                out.push((
                    i,
                    msg(
                        item.clone(),
                        Role::Assistant,
                        phase,
                        s.text().to_string(),
                        None,
                    ),
                ));
            }
            let calls = s.tool_calls.calls();
            if !calls.is_empty() {
                pending_tools.extend(calls.iter().map(|c| c.name.clone()));
                let text = calls.iter().map(tool_summary).collect::<Vec<_>>();
                out.push((
                    i,
                    msg(
                        format!("{item}:tools"),
                        Role::Assistant,
                        Phase::Other,
                        text.join("\n"),
                        None,
                    ),
                ));
            }
        } else if s.is_tool() {
            let name = pending_tools
                .pop_front()
                .unwrap_or_else(|| s.kind.to_lowercase());
            let text = match &s.error {
                Some(e) => format!("[{name}] {}: {}", s.status, first_line(e, 200)),
                None => format!("[{name}] {}", s.status),
            };
            out.push((i, msg(item, Role::Assistant, Phase::Other, text, None)));
        }
    }
    out
}

/// The turn the USER_INPUT at line `start` began, from the transcript alone: (span end,
/// bounded), bounded when a later USER_INPUT ends it, else the span so far.
pub fn turn_span(lines: &[Entry], start: usize) -> (usize, bool) {
    match lines[start + 1..]
        .iter()
        .position(|l| l.step.as_ref().is_some_and(Step::is_user))
    {
        Some(n) => (start + 1 + n, true),
        None => (lines.len(), false),
    }
}

/// What the span records before checking liveness: a cancellation, a reply, or no ending.
pub fn turn_outcome(span: &[Entry]) -> (TurnStatus, Option<&str>) {
    let mut model_steps = span
        .iter()
        .rev()
        .filter_map(|l| l.step.as_ref())
        .filter(|s| s.is_planner() || s.is_tool());
    match model_steps.next() {
        Some(s) if s.is_canceled_response() => (
            TurnStatus::Interrupted,
            Some(s.text()).filter(|text| !text.is_empty()),
        ),
        Some(s) if s.is_reply() => (TurnStatus::Completed, Some(s.text())),
        _ => (
            TurnStatus::Unknown,
            model_steps.find(|s| s.is_reply()).map(Step::text),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Literal transcript lines (brain/<id>/.system_generated/logs/transcript_full.jsonl, agy
    // 1.2.16, three conversations; paths shortened): a chat with a runtime system message, an
    // open turn whose last step is a tool step, and a turn whose tool step stays RUNNING
    // (background task) before the reply.
    const CHAT: &str = r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-10-03T12:59:21Z","content":"<USER_REQUEST>\nRemember the word: banana. Reply OK.\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-10-03T06:59:21-06:00.\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from None to Gemini 3.8 Flash (Low). No need to comment on this change if the user doesn't ask about it. If reporting what model you are, please use a human readable name instead of the exact string.\n</USER_SETTINGS_CHANGE>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-10-03T12:59:22Z","input_tokens":12330,"cache_read_tokens":0,"output_tokens":24,"content":"OK"}
{"step_index":2,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-10-03T12:59:31Z","content":"<USER_REQUEST>\nWhat word did I ask you to remember?\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-10-03T06:59:31-06:00.\n</ADDITIONAL_METADATA>"}
{"step_index":3,"source":"SYSTEM","type":"SYSTEM_MESSAGE","status":"DONE","created_at":"2026-10-03T12:59:32Z","content":"The following is a <SYSTEM_MESSAGE> not actually sent by the user. It is provided by the system as important information to pay attention to.\n\n<SYSTEM_MESSAGE>\n[Message] timestamp=2026-10-03T12:59:31Z sender=system priority=MESSAGE_PRIORITY_LOW content=[Notice] All your subagents and background tasks have been stopped due to server restart. If you want a subagent to continue working, it needs to be revived by sending it a new message. If resuming work, please check on status and restart as needed.\n</SYSTEM_MESSAGE>"}
{"step_index":4,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-10-03T12:59:32Z","input_tokens":12563,"cache_read_tokens":0,"output_tokens":26,"content":"You asked me to remember **banana**."}"#;

    const TOOL_OPEN: &str = r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-10-03T13:07:54Z","content":"<USER_REQUEST>\nRun 'ls' and reply with the number of files.\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-10-03T07:07:54-06:00.\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from None to Gemini 3.8 Flash (High). No need to comment on this change if the user doesn't ask about it. If reporting what model you are, please use a human readable name instead of the exact string.\n</USER_SETTINGS_CHANGE>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-10-03T13:07:54Z","input_tokens":12325,"cache_read_tokens":0,"output_tokens":356,"tool_calls":[{"name":"run_command","args":{"CommandLine":"ls","Cwd":"/Users/me/projects/demo","WaitMsBeforeAsync":5000,"toolAction":"Listing directory","toolSummary":"List directory contents"}}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"DONE","created_at":"2026-10-03T13:07:58Z","content":"Created At: 2026-10-03T07:07:58-06:00\nCompleted At: 2026-10-03T07:07:59-06:00\n\nThe command exited with code 0.\nOutput:\nc1.txt\t\tc5.txt\t\te1.txt\t\terr.txt\t\tto.err\r\nc2.txt\t\td1.txt\t\te2.txt\t\tmarker.txt\tto.json\r\nc3.txt\t\td2.txt\t\te3.txt\t\treq.txt\t\tto2.err\r\nc4.txt\t\td3.txt\t\te4.txt\t\tt1.json\r\n\n"}"#;

    const BACKGROUND: &str = r#"{"step_index":0,"source":"USER_EXPLICIT","type":"USER_INPUT","status":"DONE","created_at":"2026-10-03T13:00:34Z","content":"<USER_REQUEST>\nRun 'sleep 60' in the shell, then reply DONE.\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-10-03T07:00:34-06:00.\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection` from None to Gemini 3.8 Flash (Low). No need to comment on this change if the user doesn't ask about it. If reporting what model you are, please use a human readable name instead of the exact string.\n</USER_SETTINGS_CHANGE>"}
{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-10-03T13:00:34Z","input_tokens":12341,"cache_read_tokens":0,"output_tokens":357,"tool_calls":[{"name":"run_command","args":{"CommandLine":"sleep 60","Cwd":"/Users/me/projects/demo","WaitMsBeforeAsync":500,"toolAction":"Running sleep command","toolSummary":"Run sleep 60"}}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"RUNNING","created_at":"2026-10-03T13:00:38Z","content":"Created At: 2026-10-03T07:00:38-06:00\nTool is running as a background task with task id: 1e880a1a-480a-4b24-8456-e971eb1f5656/task-2\nTask Description: sleep 60\nTask logs are available at: file:///Users/me/.gemini/antigravity-cli/brain/1e880a1a-480a-4b24-8456-e971eb1f5656/.system_generated/tasks/task-2.log\nYOU MUST TAKE ONE OF THE FOLLOWING TWO ACTIONS: A) either proceed to other relevant work (if any) or, B) simply update the user with a short message (that you have launched the command and will wait for it to finish) and end the turn.\n DO NOTHING ELSE."}
{"step_index":3,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-10-03T13:00:38Z","input_tokens":12924,"cache_read_tokens":0,"output_tokens":53,"content":"I have started `sleep 60` in the background and will wait for it to complete."}"#;

    fn view(lines: &[Entry]) -> Vec<(usize, String, &'static str, &'static str, String)> {
        messages(lines)
            .into_iter()
            .map(|(i, m)| (i, m.turn_id, m.role.as_str(), m.phase.as_str(), m.text))
            .collect()
    }

    fn row(
        i: usize,
        turn: &str,
        role: &'static str,
        phase: &'static str,
        text: &str,
    ) -> (usize, String, &'static str, &'static str, String) {
        (i, turn.into(), role, phase, text.into())
    }

    #[test]
    fn transcript_messages() {
        let chat = parse_entries(CHAT);
        assert_eq!(
            view(&chat),
            vec![
                row(
                    0,
                    "0",
                    "user",
                    "prompt",
                    "Remember the word: banana. Reply OK."
                ),
                row(1, "0", "assistant", "final", "OK"),
                row(
                    2,
                    "2",
                    "user",
                    "prompt",
                    "What word did I ask you to remember?"
                ),
                row(
                    3,
                    "2",
                    "user",
                    "other",
                    "[Message] timestamp=2026-10-03T12:59:31Z sender=system priority=MESSAGE_PRIORITY_LOW content=[Notice] All your subagents and background tasks have been stopped due to server restart. If you want a subagent to continue working, it needs to be revived by sending it a new message. If resuming work, please check on status and restart as needed."
                ),
                row(
                    4,
                    "2",
                    "assistant",
                    "final",
                    "You asked me to remember **banana**."
                ),
            ]
        );
        assert_eq!(messages(&chat)[3].1.from, Some(Caller::RUNTIME));

        let tools = parse_entries(TOOL_OPEN);
        assert_eq!(
            view(&tools),
            vec![
                row(
                    0,
                    "0",
                    "user",
                    "prompt",
                    "Run 'ls' and reply with the number of files."
                ),
                row(1, "0", "assistant", "other", "[tool_use run_command] ls"),
                row(2, "0", "assistant", "other", "[run_command] DONE"),
            ]
        );
        let m = messages(&tools);
        assert_eq!(
            (m[1].1.item_id.as_str(), m[2].1.item_id.as_str()),
            ("1:1:tools", "2:2")
        );

        assert_eq!(
            view(&parse_entries(BACKGROUND)),
            vec![
                row(
                    0,
                    "0",
                    "user",
                    "prompt",
                    "Run 'sleep 60' in the shell, then reply DONE."
                ),
                row(
                    1,
                    "0",
                    "assistant",
                    "other",
                    "[tool_use run_command] sleep 60"
                ),
                row(2, "0", "assistant", "other", "[run_command] RUNNING"),
                row(
                    3,
                    "0",
                    "assistant",
                    "final",
                    "I have started `sleep 60` in the background and will wait for it to complete."
                ),
            ]
        );
    }

    #[test]
    fn transcript_turn_bounds() {
        let chat = parse_entries(CHAT);
        assert_eq!(user_input(&chat, "2"), Some(2));
        assert_eq!(user_input(&chat, "02"), None);
        // Step 1 is a planner response, not a USER_INPUT.
        assert_eq!(user_input(&chat, "1"), None);
        // Turn 0 is bounded by the next USER_INPUT and ends with a reply.
        assert_eq!(turn_span(&chat, 0), (2, true));
        assert_eq!(
            turn_outcome(&chat[0..2]),
            (TurnStatus::Completed, Some("OK"))
        );
        // The last turn is open; its reply follows a system message.
        assert_eq!(turn_span(&chat, 2), (5, false));
        assert_eq!(
            turn_outcome(&chat[2..5]),
            (
                TurnStatus::Completed,
                Some("You asked me to remember **banana**.")
            )
        );
        // An open turn whose last step is a tool step has no reply yet.
        let tools = parse_entries(TOOL_OPEN);
        assert_eq!(turn_span(&tools, 0), (3, false));
        assert_eq!(turn_outcome(&tools), (TurnStatus::Unknown, None));
    }

    /// A denied tool step shows the first line of its error (agy 1.5.21; path shortened).
    #[test]
    fn denied_step_shows_its_error() {
        let lines = r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-01T13:33:39Z","model":"gemini-4-neon-low","input_tokens":9979,"cache_read_tokens":0,"output_tokens":218,"tool_calls":[{"name":"run_command","args":{"CommandLine":"touch /tmp/outside/denied.txt","WaitMsBeforeAsync":5000,"toolSummary":"Touch file outside workspace"}}]}
{"step_index":2,"source":"MODEL","type":"GENERIC","status":"ERROR","error":"permission check failed for unsandboxed \"touch /tmp/outside/denied.txt\": user denied permission to run command:\ntouch /tmp/outside/denied.txt\nDo not attempt to circumvent this denial by rephrasing the command, using alternative tools/scripts (e.g. python, sh, curl), or accessing the same target resource. Proceed without performing this action.","created_at":"2026-12-01T13:33:48Z","content":"Created At: 2026-12-01T06:33:48-07:00\nCompleted At: 2026-12-01T06:33:49-07:00\nEncountered error in step execution: permission check failed for unsandboxed \"touch /tmp/outside/denied.txt\": user denied permission to run command:\ntouch /tmp/outside/denied.txt\nDo not attempt to circumvent this denial by rephrasing the command, using alternative tools/scripts (e.g. python, sh, curl), or accessing the same target resource. Proceed without performing this action."}"#;
        let texts: Vec<String> = messages(&parse_entries(lines))
            .into_iter()
            .map(|(_, m)| m.text)
            .collect();
        assert_eq!(
            texts,
            [
                "[tool_use run_command] touch /tmp/outside/denied.txt",
                "[run_command] ERROR: permission check failed for unsandboxed \"touch /tmp/outside/denied.txt\": user denied permission to run command:",
            ]
        );
    }

    /// A planner step whose `tool_calls` this version cannot read whole may hold calls: it
    /// is not a reply, so it does not end the turn. The calls it can read are kept.
    #[test]
    fn unknown_tool_calls_are_not_a_reply() {
        let reply = r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","content":"OK"}"#;
        let with = |calls: &str| reply.replace(r#""content""#, &format!(r#"{calls}"content""#));
        for calls in [
            r#""tool_calls":"x","#,
            r#""tool_calls":["x"],"#,
            r#""tool_calls":null,"#,
        ] {
            assert_eq!(
                turn_outcome(&parse_entries(&with(calls))),
                (TurnStatus::Unknown, None),
                "{calls}"
            );
        }
        let user = CHAT.lines().next().unwrap();
        let mixed = with(r#""tool_calls":[{"name":"run_command","args":{}},42],"#);
        let entries = parse_entries(&format!("{user}\n{mixed}"));
        assert_eq!(turn_outcome(&entries), (TurnStatus::Unknown, None));
        let tools = messages(&entries)
            .into_iter()
            .find(|(_, m)| m.item_id.ends_with(":tools"))
            .map(|(_, m)| m.text);
        assert_eq!(tools.as_deref(), Some("[tool_use run_command]"));
        assert_eq!(
            turn_outcome(&parse_entries(reply)),
            (TurnStatus::Completed, Some("OK"))
        );
        assert_eq!(
            turn_outcome(&parse_entries(
                &reply.replace(r#""content""#, r#""tool_calls":[],"content""#)
            )),
            (TurnStatus::Completed, Some("OK"))
        );
    }

    /// The preview is the first prompt without its wrapper; history is any line at all.
    #[test]
    fn transcript_preview() {
        let dir = std::env::temp_dir().join(format!("bagy-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("transcript.jsonl");
        std::fs::write(&path, CHAT).unwrap();
        assert_eq!(
            preview(&path),
            (true, Some("Remember the word: banana. Reply OK.".into()))
        );
        std::fs::write(&path, "\n{\"note\":\"not a step\"}\n").unwrap();
        assert_eq!(preview(&path), (true, None));
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(preview(&path), (false, None));
    }

    #[test]
    fn unparsable_line_materializes_unparsed_raw_value() {
        let text = format!("{}\nnot-json-line\n", CHAT.lines().next().unwrap());
        let entries = parse_entries(&text);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].raw_value()["type"], "USER_INPUT");
        assert_eq!(entries[1].raw_value(), json!({"unparsed": "not-json-line"}));

        // ToolCalls decodes identically from &Value as from &str.
        let val: Value = serde_json::from_str(
            r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","tool_calls":[{"name":"run_command","args":{}},42],"content":"OK"}"#,
        )
        .unwrap();
        let step = Step::deserialize(&val).unwrap();
        assert!(matches!(step.tool_calls, ToolCalls::Unknown(ref c) if c.len() == 1));
    }
}
