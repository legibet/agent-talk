//! pi session files, `<agent dir>/sessions/--<cwd>--/<timestamp>_<id>.jsonl`: finding and
//! decoding them, the live branch, turn boundaries and normalized messages
//! (docs/agents/pi.md#sessions-and-history).
//! The records are narrow: every field defaults when absent or when it does not fit, unknown
//! entry types, roles, content shapes and block types are tolerated, and content of an unknown
//! shape never ends a turn.

use crate::agents::decode::{self, or_default};
use crate::agents::history::{first_line, tool_detail};
use crate::agents::strip_provenance;
use crate::model::{self, Caller, Error, ErrorCode, Message, Phase, Result, Role, TurnStatus};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};

/// `message` of a `message` entry (pi's `AgentMessage`).
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Body {
    #[serde(default, deserialize_with = "or_default")]
    pub role: String,
    #[serde(default)]
    content: Content,
    #[serde(default, deserialize_with = "or_default")]
    pub stop_reason: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub error_message: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub is_error: Option<bool>,
    #[serde(default, deserialize_with = "or_default")]
    pub tool_name: Option<String>,
    /// Unix milliseconds; the one value shared by a run-log event and the persisted entry.
    #[serde(default, deserialize_with = "or_default")]
    pub timestamp: Option<i64>,
}

type Content = decode::Content<Block>;

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum Block {
    Text {
        #[serde(default)]
        text: String,
    },
    ToolCall {
        #[serde(default)]
        name: String,
        #[serde(default)]
        arguments: Value,
    },
    /// thinking, image, …
    #[serde(other)]
    Other,
}

impl Content {
    /// The text blocks joined; a string content as is.
    fn text(&self) -> String {
        match self {
            Content::Text(s) => s.clone(),
            content => content
                .blocks()
                .iter()
                .filter_map(|b| match b {
                    Block::Text { text } => Some(text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n"),
        }
    }
}

impl Body {
    pub fn text(&self) -> String {
        self.content.text()
    }

    fn tool_calls(&self) -> Vec<String> {
        self.content
            .blocks()
            .iter()
            .filter_map(|b| match b {
                Block::ToolCall { name, arguments } => Some(tool_summary(name, arguments)),
                _ => None,
            })
            .collect()
    }

    /// The assistant message pi's loop ends at: a `final` reply, and the end of a turn read
    /// from the session file (docs/agents/pi.md#sending-and-turn-end). A failed or aborted
    /// message is one whatever it holds, any other when it has no tool calls to execute;
    /// content this version cannot read whole is not known to be free of them.
    pub fn is_reply(&self) -> bool {
        self.role == "assistant"
            && (matches!(self.stop_reason.as_deref(), Some("error" | "aborted"))
                || match &self.content {
                    Content::Text(_) => true,
                    Content::Blocks(b) => !b.iter().any(|b| matches!(b, Block::ToolCall { .. })),
                    Content::Unknown(_) => false,
                })
    }

    /// A user message that starts a turn; content this version cannot read whole may be
    /// anything, so it starts none (and ends none).
    fn is_prompt(&self) -> bool {
        self.role == "user" && !matches!(self.content, Content::Unknown(_))
    }
}

/// The decoded part of one entry.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Line {
    #[serde(rename = "type", default, deserialize_with = "or_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "or_default")]
    pub id: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub parent_id: Option<String>,
    /// ISO 8601.
    #[serde(default, deserialize_with = "or_default")]
    pub timestamp: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub message: Option<Body>,
    /// `session` header: the working directory pi runs the session in.
    #[serde(default, deserialize_with = "or_default")]
    pub cwd: Option<String>,
    /// `session_info`: the display name.
    #[serde(default, deserialize_with = "or_default")]
    pub name: Option<String>,
    /// `context_edit`: the entry whose content later model context sees edited, or, with a
    /// `null` replacement, not at all (an auto-retried failure).
    #[serde(default, deserialize_with = "or_default")]
    pub target_id: Option<String>,
    #[serde(default)]
    pub replacement: Value,
    /// `custom_message`: text an extension injected into the context.
    #[serde(default, deserialize_with = "or_default")]
    content: Option<Content>,
}

impl Line {
    pub fn is_prompt(&self) -> bool {
        self.kind == "message" && self.message.as_ref().is_some_and(Body::is_prompt)
    }
}

/// An entry kept both raw (for `--raw`) and decoded (best-effort).
pub struct Entry {
    pub raw: Value,
    pub line: Line,
}

pub fn load(path: &Path) -> Result<Vec<Entry>> {
    let text = std::fs::read_to_string(path).map_err(|e| Error::transport(path.display(), e))?;
    Ok(parse(&text))
}

/// The entries of a session file's text; lines that are not JSON are skipped.
pub fn parse(text: &str) -> Vec<Entry> {
    text.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .map(|raw| Entry {
            line: Line::deserialize(&raw).unwrap_or_default(),
            raw,
        })
        .collect()
}

/// Indices of the live branch: the newest entry (the leaf pi takes on load) and its
/// `parentId` ancestry. A second writer leaves other branches in the file
/// (docs/agents/pi.md#writers-and-liveness); they are excluded.
pub fn live_branch(entries: &[Entry]) -> HashSet<usize> {
    let by_id: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, e)| e.line.id.as_deref().map(|id| (id, i)))
        .collect();
    let mut branch = HashSet::new();
    let mut next = entries.iter().rposition(|e| e.line.id.is_some());
    while let Some(i) = next {
        if !branch.insert(i) {
            break;
        }
        next = entries[i]
            .line
            .parent_id
            .as_deref()
            .and_then(|p| by_id.get(p).copied());
    }
    branch
}

/// What ended a turn in the file.
#[derive(Clone, Copy)]
pub enum TurnEnd {
    /// The assistant message the turn ended at (`Body::is_reply`).
    Reply(usize),
    /// A later user message; the reply, if any, was not recorded on this branch.
    LaterPrompt(usize),
}

/// The first entry on the live branch after the prompt at `start` that ends its turn. A
/// failed message that pi retried is hidden by a later `context_edit` with a `null`
/// replacement and does not count; an edit with content keeps the entry.
pub fn turn_end(entries: &[Entry], branch: &HashSet<usize>, start: usize) -> Option<TurnEnd> {
    let hidden: HashSet<&str> = entries
        .iter()
        .enumerate()
        .filter(|(i, e)| {
            branch.contains(i) && e.line.kind == "context_edit" && e.line.replacement.is_null()
        })
        .filter_map(|(_, e)| e.line.target_id.as_deref())
        .collect();
    entries
        .iter()
        .enumerate()
        .skip(start + 1)
        .filter(|(i, _)| branch.contains(i))
        .find_map(|(i, e)| {
            if e.line.is_prompt() {
                return Some(TurnEnd::LaterPrompt(i));
            }
            let hidden = e.line.id.as_deref().is_some_and(|id| hidden.contains(id));
            match &e.line.message {
                Some(m) if m.is_reply() && !hidden => Some(TurnEnd::Reply(i)),
                _ => None,
            }
        })
}

/// Turn status pi's `stopReason` means.
fn status(stop_reason: Option<&str>) -> TurnStatus {
    match stop_reason {
        Some("stop" | "length") => TurnStatus::Completed,
        Some("error") => TurnStatus::Failed,
        Some("aborted") => TurnStatus::Interrupted,
        _ => TurnStatus::Unknown,
    }
}

/// Turn ended by the assistant message `reply`, from a run log or the session file: its
/// `stopReason` gives the status, its text the reply. No duration: pi stamps an assistant
/// message when its request starts, not when the reply ends
/// (docs/agents/pi.md#sending-and-turn-end).
pub fn reply_turn(
    handle: String,
    turn_id: String,
    reply: Option<&Body>,
    basis: String,
) -> model::Turn {
    let stop = reply.and_then(|m| m.stop_reason.as_deref());
    let status = status(stop);
    model::Turn {
        handle,
        turn_id,
        status,
        error: (status != TurnStatus::Completed).then(|| {
            serde_json::json!({
                "stop_reason": stop,
                "message": reply.and_then(|m| m.error_message.as_deref()),
            })
        }),
        final_text: reply.map(Body::text).filter(|t| !t.is_empty()),
        duration_ms: None,
        basis: Some(basis),
    }
}

/// Turn derived from the live branch, from the prompt at `start` to `end`.
pub fn transcript_turn(
    handle: String,
    entries: &[Entry],
    start: usize,
    end: TurnEnd,
) -> model::Turn {
    let turn_id = entries[start].line.id.clone().unwrap_or_default();
    match end {
        TurnEnd::Reply(i) => {
            let reply = entries[i].line.message.as_ref();
            let basis = format!(
                "session file: last assistant message {} of the turn, stopReason {} (best effort; a pi process may still be writing)",
                entries[i].line.id.as_deref().unwrap_or("?"),
                reply
                    .and_then(|m| m.stop_reason.as_deref())
                    .unwrap_or("absent")
            );
            reply_turn(handle, turn_id, reply, basis)
        }
        TurnEnd::LaterPrompt(i) => model::Turn {
            handle,
            turn_id,
            status: TurnStatus::Unknown,
            error: Some(serde_json::json!({
                "message": "a later user message follows the prompt on the live branch and no reply that ends the turn was recorded between them",
            })),
            final_text: None,
            duration_ms: None,
            basis: Some(format!(
                "session file: later user message {} (best effort)",
                entries[i].line.id.as_deref().unwrap_or("?")
            )),
        },
    }
}

/// Messages on the live branch with their entry index, oldest first. A turn's id is the id
/// of its user message; steer and follow-up messages are user messages too and start a turn
/// of their own here (the file does not mark them, docs/agents/pi.md#sessions-and-history).
pub fn messages(entries: &[Entry], branch: &HashSet<usize>) -> Vec<(usize, Message)> {
    let mut out = Vec::new();
    let mut turn_id = "";
    for (i, e) in entries.iter().enumerate() {
        let Some(id) = e.line.id.as_deref() else {
            continue;
        };
        if !branch.contains(&i) {
            continue;
        }
        if e.line.is_prompt() {
            turn_id = id;
        }
        if let Some(m) = to_message(&e.line, turn_id, id) {
            out.push((i, m));
        }
    }
    out
}

/// Normalize one entry. `message` entries with a user, assistant or tool-result role carry
/// content, and `custom_message` entries are text an extension put before the model
/// (`from: runtime`); system messages, extension state, usage and the rest stay in `--raw`.
/// Thinking-only messages yield nothing.
fn to_message(line: &Line, turn_id: &str, item_id: &str) -> Option<Message> {
    let (role, phase, text, from) = match line.kind.as_str() {
        "message" => {
            let body = line.message.as_ref()?;
            match body.role.as_str() {
                "user" if body.is_prompt() => (Role::User, Phase::Prompt, body.text(), None),
                // Content not read whole: shown, but it started no turn.
                "user" => (Role::User, Phase::Other, body.text(), None),
                "toolResult" => {
                    let tag = if body.is_error == Some(true) {
                        "[tool_result error]"
                    } else {
                        "[tool_result]"
                    };
                    let name = body.tool_name.as_deref().unwrap_or("");
                    (
                        Role::User,
                        Phase::Other,
                        format!("{tag} {name} {}", first_line(&body.text(), 120))
                            .trim()
                            .to_string(),
                        None,
                    )
                }
                "assistant" => {
                    let text = body.text();
                    let tools = body.tool_calls();
                    if !text.is_empty() {
                        let phase = if body.is_reply() {
                            Phase::Final
                        } else {
                            Phase::Commentary
                        };
                        (Role::Assistant, phase, text, None)
                    } else if !tools.is_empty() {
                        (Role::Assistant, Phase::Other, tools.join("\n"), None)
                    } else if let Some(err) = &body.error_message {
                        (
                            Role::Assistant,
                            Phase::Other,
                            format!("[error] {err}"),
                            None,
                        )
                    } else {
                        return None;
                    }
                }
                _ => return None,
            }
        }
        "custom_message" => {
            let text = line.content.as_ref()?.text();
            if text.is_empty() {
                return None;
            }
            (Role::User, Phase::Other, text, Some(Caller::RUNTIME))
        }
        _ => return None,
    };
    Some(Message {
        turn_id: turn_id.into(),
        item_id: item_id.into(),
        role,
        phase,
        text,
        from,
        timestamp: line.timestamp.clone(),
    })
}

pub fn tool_summary(name: &str, arguments: &Value) -> String {
    let detail = tool_detail(
        arguments,
        &["command", "path", "file_path", "pattern", "url", "query"],
    );
    format!("[tool_call {name}]{detail}")
}

/// What `ls` shows of a session file.
#[derive(Default)]
pub struct Head {
    /// The working directory the `session` header records.
    pub cwd: Option<String>,
    /// The newest `session_info` (`--name` and `/name` append one at any point, pi 1.0.3).
    pub name: Option<String>,
    /// The first prompt's first line.
    pub preview: Option<String>,
}

/// Narrow record for post-head `session_info` scans so false-positive `toolResult` lines
/// mentioning `"session_info"` skip `message` without allocating `serde_json::Value` trees.
#[derive(Debug, Default, Deserialize)]
struct SessionInfoLine {
    #[serde(rename = "type", default, deserialize_with = "or_default")]
    kind: String,
    #[serde(default, deserialize_with = "or_default")]
    name: Option<String>,
}

#[inline]
fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    let Some((&first, rest)) = needle.split_first() else {
        return true;
    };
    let mut slice = haystack;
    while slice.len() >= needle.len() {
        let Some(pos) = slice[..=slice.len() - needle.len()]
            .iter()
            .position(|&b| b == first)
        else {
            return false;
        };
        if slice[pos + 1..pos + needle.len()] == *rest {
            return true;
        }
        slice = &slice[pos + 1..];
    }
    false
}

pub fn head(path: &Path) -> Head {
    let mut head = Head::default();
    let Ok(f) = File::open(path) else {
        return head;
    };
    let mut reader = BufReader::new(f);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let need_cwd = head.cwd.is_none() && contains_bytes(&buf, b"\"session\"");
        let need_preview = head.preview.is_none() && contains_bytes(&buf, b"\"user\"");
        if need_cwd || need_preview {
            let Ok(line) = serde_json::from_slice::<Line>(&buf) else {
                continue;
            };
            match line.kind.as_str() {
                "session" if head.cwd.is_none() => head.cwd = line.cwd,
                "session_info" => head.name = line.name,
                _ if head.preview.is_none() && line.is_prompt() => {
                    head.preview = line
                        .message
                        .map(|m| first_line(strip_provenance(&m.text()), 200));
                }
                _ => {}
            }
        } else if contains_bytes(&buf, b"\"session_info\"")
            && let Ok(line) = serde_json::from_slice::<SessionInfoLine>(&buf)
            && line.kind == "session_info"
        {
            head.name = line.name;
        }
    }
    head
}

/// The working directory the session header, the file's first line, records.
pub fn cwd(path: &Path) -> Option<String> {
    let first = BufReader::new(File::open(path).ok()?)
        .lines()
        .next()?
        .ok()?;
    let header: Line = serde_json::from_str(&first).ok()?;
    if header.kind == "session" {
        header.cwd
    } else {
        None
    }
}

/// The directory pi keeps a cwd's sessions in: the leading separator removed and `/`, `\`
/// and `:` replaced by `-`, between `--` (pi 1.0.3 `session-manager.js`).
pub fn dir_name(cwd: &str) -> String {
    let body: String = cwd
        .strip_prefix(['/', '\\'])
        .unwrap_or(cwd)
        .chars()
        .map(|c| {
            if matches!(c, '/' | '\\' | ':') {
                '-'
            } else {
                c
            }
        })
        .collect();
    format!("--{body}--")
}

/// Session ids pi accepts for `--session-id` (pi 1.0.3): alphanumerics, `.`, `_` and `-`,
/// starting and ending alphanumeric. Anything else is refused before it reaches a path.
pub fn check_id(id: &str) -> Result<()> {
    let ok = id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        && id.starts_with(|c: char| c.is_ascii_alphanumeric())
        && id.ends_with(|c: char| c.is_ascii_alphanumeric());
    if ok {
        Ok(())
    } else {
        Err(Error::new(
            ErrorCode::Precondition,
            format!(
                "invalid pi session id {id}; pi accepts alphanumerics, '.', '_' and '-', starting and ending alphanumeric"
            ),
        ))
    }
}

/// Every session file under `sessions`, with its id: `<cwd dir>/<timestamp>_<id>.jsonl`.
/// pi's timestamp has no `_` (`:` and `.` become `-`), so the id is what follows the first
/// one; a name without a valid id is skipped.
pub fn files(sessions: &Path) -> impl Iterator<Item = (String, PathBuf)> {
    std::fs::read_dir(sessions)
        .into_iter()
        .flatten()
        .flatten()
        .flat_map(|d| std::fs::read_dir(d.path()).into_iter().flatten().flatten())
        .filter_map(|f| {
            let name = f.file_name().into_string().ok()?;
            let id = name.strip_suffix(".jsonl")?.split_once('_')?.1;
            check_id(id).ok()?;
            Some((id.to_string(), f.path()))
        })
}

/// The session file of `id` under any cwd directory of `sessions`. Ids are unique per cwd
/// only; a second match is an error, not a guess.
pub fn find(sessions: &Path, id: &str) -> Result<Option<PathBuf>> {
    let mut hits: Vec<PathBuf> = files(sessions)
        .filter(|(i, _)| i == id)
        .map(|(_, path)| path)
        .collect();
    hits.sort();
    match hits.len() {
        0 => Ok(None),
        1 => Ok(hits.pop()),
        _ => Err(Error::new(
            ErrorCode::Precondition,
            format!(
                "session id {id} exists in more than one pi project directory: {}",
                hits.iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Literal entries from the probes of 2026-10-07 (pi 1.0.3; system prompt and usage trimmed).
    const FILE: &str = r#"{"type":"session","version":3,"id":"5384ce3e-1111-4222-8333-444444444444","timestamp":"2026-10-07T12:32:33.000Z","cwd":"/tmp/work"}
{"type":"session_info","id":"deca4f66","parentId":null,"timestamp":"2026-10-07T12:32:33.001Z","name":"probe1"}
{"type":"model_change","id":"71617668","parentId":"deca4f66","timestamp":"2026-10-07T12:32:33.200Z","provider":"deepseek","modelId":"deepseek-flash"}
{"type":"message","id":"22eab53a","parentId":"71617668","timestamp":"2026-10-07T12:32:33.300Z","message":{"role":"system","content":"","sections":{"preamble":"You are..."},"timestamp":1791376353300}}
{"type":"message","id":"4924e440","parentId":"22eab53a","timestamp":"2026-10-07T12:32:33.301Z","message":{"role":"user","content":[{"type":"text","text":"[from codex:abc via agent-talk; answer in your final response]\n\nRun sleep then reply done"}],"timestamp":1791376353300}}
{"type":"custom","id":"c0ffee01","parentId":"4924e440","timestamp":"2026-10-07T12:32:33.400Z","customType":"lovely-dev-tools.llm-call-constraints","data":{}}
{"type":"message","id":"11195ee5","parentId":"c0ffee01","timestamp":"2026-10-07T12:32:34.000Z","message":{"role":"assistant","content":[{"type":"text","text":"Running it."},{"type":"toolCall","id":"call_1","name":"bash","arguments":{"command":"sleep 25"}}],"provider":"deepseek","model":"deepseek-flash","stopReason":"toolUse","timestamp":1791376354000}}
{"type":"message","id":"be0ff72d","parentId":"11195ee5","timestamp":"2026-10-07T12:32:59.000Z","message":{"role":"toolResult","toolCallId":"call_1","toolName":"bash","content":[{"type":"text","text":""}],"isError":false,"timestamp":1791376379000}}
{"type":"message","id":"81a95062","parentId":"be0ff72d","timestamp":"2026-10-07T12:32:59.100Z","message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":"529 overloaded","timestamp":1791376379100}}
{"type":"context_edit","id":"ce000001","parentId":"81a95062","timestamp":"2026-10-07T12:32:59.200Z","targetId":"81a95062","replacement":null}
{"type":"message","id":"3cdeb9ba","parentId":"ce000001","timestamp":"2026-10-07T12:33:01.000Z","message":{"role":"assistant","content":[{"type":"text","text":"done"}],"provider":"deepseek","model":"deepseek-flash","stopReason":"stop","timestamp":1791376381000}}
{"type":"message","id":"0e04f0f2","parentId":"3cdeb9ba","timestamp":"2026-10-07T12:34:00.000Z","message":{"role":"user","content":[{"type":"text","text":"Reply with exactly B"}],"timestamp":1791376440000}}
{"type":"message","id":"7664d1ae","parentId":"0e04f0f2","timestamp":"2026-10-07T12:34:01.000Z","message":{"role":"assistant","content":[{"type":"text","text":"B"}],"stopReason":"stop","timestamp":1791376441000}}
{"type":"context_edit","id":"ce000002","parentId":"3cdeb9ba","timestamp":"2026-10-07T12:34:05.000Z","targetId":"3cdeb9ba","replacement":{"content":[{"type":"text","text":"done (edited)"}]}}
{"type":"message","id":"87eef124","parentId":"ce000002","timestamp":"2026-10-07T12:34:10.000Z","message":{"role":"user","content":[{"type":"text","text":"Reply with exactly A"}],"timestamp":1791376450000}}
"#;

    fn idx(entries: &[Entry], id: &str) -> usize {
        entries
            .iter()
            .position(|e| e.line.id.as_deref() == Some(id))
            .unwrap()
    }

    /// The live branch is the newest entry's ancestry: the second writer's branch (B) is
    /// left out, the turn with a retried failure ends at the retry, and a `context_edit`
    /// that replaces the final's content does not hide it.
    #[test]
    fn live_branch_turns_and_messages() {
        let e = parse(FILE);
        let branch = live_branch(&e);
        assert!(branch.contains(&idx(&e, "87eef124")));
        assert!(branch.contains(&idx(&e, "3cdeb9ba")));
        assert!(!branch.contains(&idx(&e, "0e04f0f2")));
        assert!(!branch.contains(&idx(&e, "7664d1ae")));

        let start = idx(&e, "4924e440");
        let Some(TurnEnd::Reply(i)) = turn_end(&e, &branch, start) else {
            panic!("expected a reply")
        };
        assert_eq!(e[i].line.id.as_deref(), Some("3cdeb9ba"));
        let t = transcript_turn("pi:s".into(), &e, start, TurnEnd::Reply(i));
        assert_eq!(
            (t.status, t.final_text.as_deref()),
            (TurnStatus::Completed, Some("done"))
        );
        assert_eq!(t.turn_id, "4924e440");
        // The last prompt has no reply yet.
        assert!(turn_end(&e, &branch, idx(&e, "87eef124")).is_none());

        let msgs = messages(&e, &branch);
        let view: Vec<(&str, &str, &str)> = msgs
            .iter()
            .map(|(_, m)| (m.role.as_str(), m.phase.as_str(), m.item_id.as_str()))
            .collect();
        assert_eq!(
            view,
            [
                ("user", "prompt", "4924e440"),
                ("assistant", "commentary", "11195ee5"),
                ("user", "other", "be0ff72d"),
                ("assistant", "other", "81a95062"),
                ("assistant", "final", "3cdeb9ba"),
                ("user", "prompt", "87eef124"),
            ]
        );
        assert!(
            msgs.iter()
                .all(|(_, m)| m.turn_id == "4924e440" || m.turn_id == "87eef124")
        );
        assert_eq!(msgs[2].1.text, "[tool_result] bash");
        assert_eq!(msgs[3].1.text, "[error] 529 overloaded");
        assert_eq!(
            msgs[0].1.timestamp.as_deref(),
            Some("2026-10-07T12:32:33.301Z")
        );
    }

    /// Content this version cannot read whole is tolerated but never a reply, and never
    /// a prompt; the blocks it can read are kept.
    #[test]
    fn unknown_content_is_not_a_reply() {
        let body = |content: &str| -> Body {
            serde_json::from_str(&format!(
                r#"{{"role":"assistant","content":{content},"stopReason":"stop"}}"#
            ))
            .unwrap()
        };
        let odd = body(r#"{"kind":"future"}"#);
        assert!(!odd.is_reply() && odd.text().is_empty());
        let bare = body(r#"[{"type":"text"}]"#);
        assert!(bare.is_reply() && bare.text().is_empty());
        assert!(!body("[42]").is_reply());
        let mixed = body(r#"[{"type":"text","text":"hi"},42]"#);
        assert!(!mixed.is_reply() && mixed.text() == "hi");

        let entries = parse(concat!(
            r#"{"type":"message","id":"u0","message":{"role":"user","content":"hi"}}"#,
            "\n",
            r#"{"type":"message","id":"a0","parentId":"u0","message":{"role":"assistant","content":[{"type":"text","text":"hi"},42]}}"#,
            "\n",
            r#"{"type":"message","id":"u1","parentId":"a0","message":{"role":"user","content":[{"type":"text","text":"more"},42]}}"#,
        ));
        assert!(entries[0].line.is_prompt() && !entries[2].line.is_prompt());
        // Shown, but as neither a final reply nor a prompt.
        let msgs = messages(&entries, &live_branch(&entries));
        let view: Vec<(&str, Phase, &str)> = msgs
            .iter()
            .map(|(_, m)| (m.item_id.as_str(), m.phase, m.text.as_str()))
            .collect();
        assert_eq!(
            view,
            [
                ("u0", Phase::Prompt, "hi"),
                ("a0", Phase::Commentary, "hi"),
                ("u1", Phase::Other, "more")
            ]
        );
    }

    /// An aborted or failed message ends the turn although it holds a tool call: SIGTERM
    /// while the model wrote one left this shape (pi 1.11.0).
    #[test]
    fn aborted_tool_call_ends_the_turn() {
        for (stop, status) in [
            ("aborted", Some(TurnStatus::Interrupted)),
            ("error", Some(TurnStatus::Failed)),
            ("toolUse", None),
        ] {
            let e = parse(&format!(
                "{}\n{}",
                r#"{"type":"message","id":"u","message":{"role":"user","content":"go"}}"#,
                format_args!(
                    r#"{{"type":"message","id":"a","parentId":"u","message":{{"role":"assistant","content":[{{"type":"thinking","thinking":"hm"}},{{"type":"toolCall","id":"c","name":"bash","arguments":{{}}}}],"stopReason":"{stop}"}}}}"#
                ),
            ));
            let turn = turn_end(&e, &live_branch(&e), 0)
                .map(|end| transcript_turn("pi:s".into(), &e, 0, end).status);
            assert_eq!(turn, status, "{stop}");
        }
    }

    /// `custom_message` content is a string or blocks, read like a message's; content of
    /// another shape yields no message.
    #[test]
    fn custom_messages() {
        let e = parse(concat!(
            r#"{"type":"custom_message","id":"c1","customType":"x","content":"summary","display":true}"#,
            "\n",
            r#"{"type":"custom_message","id":"c2","parentId":"c1","content":[{"type":"text","text":"a"},{"type":"image","data":""},{"type":"text","text":"b"}]}"#,
            "\n",
            r#"{"type":"custom_message","id":"c3","parentId":"c2","content":{"odd":1}}"#,
            "\n",
            r#"{"type":"custom_message","id":"c4","parentId":"c3","content":[{"type":"text","text":"c"},42]}"#,
        ));
        let msgs = messages(&e, &live_branch(&e));
        let view: Vec<(&str, &str)> = msgs
            .iter()
            .map(|(_, m)| (m.item_id.as_str(), m.text.as_str()))
            .collect();
        assert_eq!(view, [("c1", "summary"), ("c2", "a\nb"), ("c4", "c")]);
        assert_eq!(msgs[0].1.from, Some(Caller::RUNTIME));
    }

    /// The id is what follows the first `_` of the file name, and `find` compares it whole:
    /// `b` is not found in `…_a_b.jsonl`.
    #[test]
    fn session_files() {
        let dir = std::env::temp_dir().join(format!("pi-sessions-{}", std::process::id()));
        let file = |d: &str, name: &str| {
            std::fs::create_dir_all(dir.join(d)).unwrap();
            std::fs::write(dir.join(d).join(name), "").unwrap();
            dir.join(d).join(name)
        };
        let b = file("--x--", "2026-10-07T12-32-33-000Z_b.jsonl");
        let ab = file("--y--", "2026-10-07T12-32-34-000Z_a_b.jsonl");
        file("--y--", "notes.jsonl");
        file("--y--", "2026-10-07T12-32-35-000Z_-bad.jsonl");
        let mut ids: Vec<String> = files(&dir).map(|(id, _)| id).collect();
        ids.sort();
        assert_eq!(ids, ["a_b", "b"]);
        assert_eq!(find(&dir, "b").unwrap(), Some(b));
        assert_eq!(find(&dir, "a_b").unwrap(), Some(ab));
        assert_eq!(find(&dir, "a").unwrap(), None);
        file("--z--", "2026-10-07T12-32-36-000Z_b.jsonl");
        assert!(find(&dir, "b").is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn paths_and_ids() {
        assert_eq!(dir_name("/Users/me/proj"), "--Users-me-proj--");
        assert_eq!(dir_name("C:\\work\\x"), "--C--work-x--");
        assert!(check_id("5384ce3e-1111-4222-8333-444444444444").is_ok());
        assert!(check_id("a.b_c-d").is_ok());
        assert!(check_id("-abc").is_err());
        assert!(check_id("bad/id").is_err());
        assert!(check_id("").is_err());
        assert_eq!(status(Some("stop")), TurnStatus::Completed);
        assert_eq!(status(Some("error")), TurnStatus::Failed);
        assert_eq!(status(Some("aborted")), TurnStatus::Interrupted);
        assert_eq!(status(None), TurnStatus::Unknown);
    }

    #[test]
    fn head_reads_cwd_preview_and_renames() {
        let dir = std::env::temp_dir().join(format!("pi-head-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let write = |name: &str, body: &str| {
            let p = dir.join(name);
            std::fs::write(&p, body).unwrap();
            p
        };

        // Standard transcript: cwd, initial session_info, provenance-stripped first prompt.
        let h = head(&write("base.jsonl", FILE));
        assert_eq!(h.cwd.as_deref(), Some("/tmp/work"));
        assert_eq!(h.name.as_deref(), Some("probe1"));
        assert_eq!(h.preview.as_deref(), Some("Run sleep then reply done"));

        // Spaced JSON, malformed lines, unknown user content shape, false-positive toolResult
        // payloads mentioning "user" and "session_info", and multiple late renames.
        let rich = concat!(
            "{not valid json\n",
            r#"{"type": "session", "cwd": "/tmp/spaced"}"#,
            "\n",
            r#"{"type":"message","message":{"role":"toolResult","content":[{"type":"text","text":"output mentioning \"user\" and \"session_info\""}]}}"#,
            "\n",
            r#"{"type":"message","message":{"role":"user","content":{"kind":"future"}}}"#,
            "\n",
            r#"{"type": "message", "message": {"role": "user", "content": "[from codex:abc via agent-talk; answer in your final response]\n\nFirst real prompt\nsecond line"}}"#,
            "\n",
            r#"{"type":"session_info","name":"first-name"}"#,
            "\n",
            r#"{"type":"message","message":{"role":"toolResult","content":[{"type":"text","text":"{\"type\":\"session_info\",\"name\":\"spoofed\"}"}]}}"#,
            "\n",
            r#"{"type":"session_info","name":"latest-name"}"#,
            "\n",
            "truncated line with \"session_info\"",
            "\n",
            r#"{"type":"message","message":{"role":"user","content":"Later prompt ignored"}}"#,
            "\n",
        );
        let h = head(&write("rich.jsonl", rich));
        assert_eq!(h.cwd.as_deref(), Some("/tmp/spaced"));
        assert_eq!(h.name.as_deref(), Some("latest-name"));
        assert_eq!(h.preview.as_deref(), Some("First real prompt"));

        // A later session_info with null or absent name clears head.name back to None.
        let cleared = concat!(
            r#"{"type":"session","cwd":"/tmp/clear"}"#,
            "\n",
            r#"{"type":"message","message":{"role":"user","content":"hello"}}"#,
            "\n",
            r#"{"type":"session_info","name":"named"}"#,
            "\n",
            r#"{"type":"session_info","name":null}"#,
            "\n",
        );
        let h = head(&write("cleared.jsonl", cleared));
        assert_eq!(h.cwd.as_deref(), Some("/tmp/clear"));
        assert_eq!(h.name, None);
        assert_eq!(h.preview.as_deref(), Some("hello"));

        let omitted = concat!(
            r#"{"type":"session","cwd":"/tmp/omit"}"#,
            "\n",
            r#"{"type":"session_info","name":"named"}"#,
            "\n",
            r#"{"type":"session_info"}"#,
            "\n",
        );
        let h = head(&write("omitted.jsonl", omitted));
        assert_eq!(h.cwd.as_deref(), Some("/tmp/omit"));
        assert_eq!(h.name, None);
        assert_eq!(h.preview, None);

        // Missing file returns default Head.
        let h = head(&dir.join("missing.jsonl"));
        assert_eq!(h.cwd, None);
        assert_eq!(h.name, None);
        assert_eq!(h.preview, None);

        std::fs::remove_dir_all(&dir).unwrap();
    }
}
