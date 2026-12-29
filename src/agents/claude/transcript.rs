//! Session transcripts, `~/.claude/projects/<cwd-slug>/<session>.jsonl`: decoding, the
//! live branch, turn boundaries and normalized messages. Pure apart from reading the file;
//! the records are narrow and unknown fields, line types and block types are tolerated.

use crate::agents::decode::{self, or_default};
use crate::agents::history::{first_line, tool_detail};
use crate::agents::strip_provenance;
use crate::model::{self, Caller, Error, Message, Phase, Result, Role, TurnStatus};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

type Content = decode::Content<Block>;

/// `message` of a transcript `user`/`assistant` line.
#[derive(Debug, Deserialize)]
#[serde(from = "RawBody")]
struct Body {
    content: Content,
    stop_reason: Option<String>,
    /// The string content, or the text blocks joined: computed once, at decode.
    text: String,
}

#[derive(Deserialize)]
struct RawBody {
    #[serde(default)]
    content: Content,
    #[serde(default, deserialize_with = "or_default")]
    stop_reason: Option<String>,
}

impl From<RawBody> for Body {
    fn from(b: RawBody) -> Body {
        let text = match &b.content {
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
        };
        Body {
            content: b.content,
            stop_reason: b.stop_reason,
            text,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Block {
    Text {
        text: String,
    },
    ToolUse {
        name: String,
        #[serde(default)]
        input: Value,
    },
    ToolResult {
        #[serde(default)]
        content: Value,
        #[serde(default, deserialize_with = "or_default")]
        is_error: bool,
    },
    /// thinking, image, …
    #[serde(other)]
    Other,
}

impl Body {
    fn tool_result_only(&self) -> bool {
        matches!(&self.content, Content::Blocks(b)
            if !b.is_empty() && b.iter().all(|b| matches!(b, Block::ToolResult { .. })))
    }

    /// Content that starts a turn: read whole, and not only tool results. Content this
    /// version cannot read whole may be tool results, so it starts no turn (and ends none).
    fn is_input(&self) -> bool {
        !matches!(self.content, Content::Unknown(_)) && !self.tool_result_only()
    }
}

/// One transcript line. Every field but `type` defaults when absent or when it does not
/// fit (docs/architecture.md#decoding-agent-records).
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each bool is an independent flag of Claude's transcript line"
)]
struct Line {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, deserialize_with = "or_default")]
    subtype: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    parent_uuid: Option<String>,
    /// Set where `parentUuid` is null after a compaction boundary.
    #[serde(default, deserialize_with = "or_default")]
    logical_parent_uuid: Option<String>,
    /// Shared by a turn's prompt line and its tool_result lines.
    #[serde(default, deserialize_with = "or_default")]
    prompt_id: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    is_sidechain: bool,
    #[serde(default, deserialize_with = "or_default")]
    is_meta: bool,
    /// The summary a compaction puts in place of the earlier conversation.
    #[serde(default, deserialize_with = "or_default")]
    is_compact_summary: bool,
    #[serde(default, deserialize_with = "or_default")]
    message: Option<Body>,
    #[serde(default, deserialize_with = "or_default")]
    cwd: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    entrypoint: Option<String>,
    /// `{"type":"custom-title"}` line: the session name (`claude --name`, `/rename`).
    #[serde(default, deserialize_with = "or_default")]
    custom_title: Option<String>,
    /// `{"type":"last-prompt"}` line: the leaf the session continues from.
    #[serde(default, deserialize_with = "or_default")]
    leaf_uuid: Option<String>,
    #[serde(default, deserialize_with = "or_default")]
    timestamp: Option<String>,
    /// Who produced a user line: `{"kind":"human"}`, `{"kind":"task-notification",…}`.
    /// Only `kind` is read; a shape that does not fit is no origin.
    #[serde(default)]
    origin: Value,
    /// `typed`, `sdk`, `system`, …
    #[serde(default, deserialize_with = "or_default")]
    prompt_source: Option<String>,
    /// What opened the model turn this line starts: `human`, `sdk`, `peer`, `scheduled`, ….
    #[serde(default, deserialize_with = "or_default")]
    turn_origin: Option<String>,
    /// Recorded without a model turn: a task notification whose report was already delivered,
    /// and its companion meta line.
    #[serde(default, deserialize_with = "or_default")]
    queue_transcript_only: bool,
    /// Set on the `[Request interrupted by user]` line.
    #[serde(default, deserialize_with = "or_default")]
    interrupted_message_id: Option<String>,
}

impl Line {
    /// The message text of a `user` line.
    fn user_text(&self) -> Option<&str> {
        if self.kind != "user" {
            return None;
        }
        self.message.as_ref().map(|m| m.text.as_str())
    }

    /// A `user` line holding only tool results.
    fn is_tool_result(&self) -> bool {
        self.kind == "user" && self.message.as_ref().is_some_and(Body::tool_result_only)
    }

    /// The line a TUI appends when the user presses Esc mid-turn; the turn ends there and
    /// no `system/turn_duration` is written. Structural marker: `interruptedMessageId`
    /// (no isMeta, origin or promptSource on it). Without it, the text decides
    /// (`[Request interrupted by user]`, `… for tool use]`).
    fn is_interrupt(&self) -> bool {
        self.kind == "user"
            && (self.interrupted_message_id.is_some()
                || self
                    .user_text()
                    .is_some_and(|t| t.starts_with("[Request interrupted by user")))
    }

    /// Local command bookkeeping: a slash command (`<command-name>…`,
    /// `<local-command-stdout>…`) and the output of a `!` command (`<bash-stdout>…`), whose
    /// `<bash-input>` line is the prompt. These lines carry no flag (no `origin`, no
    /// `promptSource`; only the companion `<local-command-caveat>` line has `isMeta`), so the
    /// leading tag is the marker.
    fn is_local_command(&self) -> bool {
        self.user_text().is_some_and(|t| {
            let t = t.trim_start();
            ["<command-name>", "<local-command-", "<bash-stdout>"]
                .iter()
                .any(|tag| t.starts_with(tag))
        })
    }

    /// User input injected by the Claude Code runtime, not typed or sent by a client:
    /// interrupt lines, `origin.kind` other than `human` (e.g. `task-notification`) or
    /// `promptSource: system`. Lines without either flag fall back to the leading tag.
    fn is_runtime(&self) -> bool {
        if self.kind != "user" {
            return false;
        }
        if self.is_interrupt() {
            return true;
        }
        match (self.origin["kind"].as_str(), self.prompt_source.as_deref()) {
            (Some(k), _) if k != "human" => true,
            (_, Some("system")) => true,
            (None, None) => self.user_text().is_some_and(|t| {
                let t = t.trim_start();
                t.starts_with("<task-notification>") || t.starts_with("<system-reminder>")
            }),
            _ => false,
        }
    }

    /// A user line that starts a turn: content that is not only tool results, and not a
    /// compaction summary, a sub-agent line, local-command bookkeeping, an interrupt marker or a
    /// line recorded without a model turn. A meta line starts one only when it carries a
    /// `turnOrigin` (a sub-agent hand-back, a scheduled prompt;
    /// docs/agents/claude-code.md#sessions-and-history).
    fn is_prompt(&self) -> bool {
        self.kind == "user"
            && !self.is_sidechain
            && (!self.is_meta || self.turn_origin.is_some())
            && !self.queue_transcript_only
            && !self.is_compact_summary
            && !self.is_interrupt()
            && !self.is_local_command()
            && self.message.as_ref().is_some_and(Body::is_input)
    }

    fn is_turn_duration(&self) -> bool {
        self.kind == "system" && self.subtype.as_deref() == Some("turn_duration")
    }

    fn parent(&self) -> Option<&str> {
        self.parent_uuid
            .as_deref()
            .or(self.logical_parent_uuid.as_deref())
    }
}

/// A transcript line kept both raw (for `--raw` and tolerant id reads) and decoded
/// (decoding is best-effort).
pub struct Entry {
    pub raw: Value,
    line: Option<Line>,
}

impl Entry {
    pub fn uuid(&self) -> Option<&str> {
        self.raw["uuid"].as_str()
    }

    pub fn is_prompt(&self) -> bool {
        self.line.as_ref().is_some_and(Line::is_prompt)
    }
}

fn parse_entries(text: &str) -> Vec<Entry> {
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| match serde_json::from_str::<Value>(l) {
            Ok(raw) => {
                let line = Line::deserialize(&raw).ok();
                Some(Entry { raw, line })
            }
            // A line still being written; the next read sees it whole.
            Err(e) => {
                tracing::debug!("skipping unparsable transcript line: {e}");
                None
            }
        })
        .collect()
}

pub fn load(path: &Path) -> Result<Vec<Entry>> {
    let text = std::fs::read_to_string(path).map_err(|e| Error::transport(path.display(), e))?;
    Ok(parse_entries(&text))
}

/// Indices of `idx` and its ancestors, following `parentUuid` (or `logicalParentUuid`).
fn ancestry(entries: &[Entry], by_uuid: &HashMap<&str, usize>, idx: usize) -> HashSet<usize> {
    let mut out = HashSet::new();
    let mut cur = Some(idx);
    while let Some(i) = cur {
        // A parent cycle would loop forever.
        if !out.insert(i) {
            break;
        }
        cur = entries[i]
            .line
            .as_ref()
            .and_then(Line::parent)
            .and_then(|p| by_uuid.get(p).copied());
    }
    out
}

/// Lines on the live branch: the newest main-chain line, if it descends from the newest
/// `last-prompt.leafUuid`, else that leaf, and its ancestry. A concurrent `--resume`
/// leaves orphaned branches in the file (docs/agents/claude-code.md#writers-and-liveness); they
/// are excluded.
pub fn live_branch(entries: &[Entry]) -> HashSet<usize> {
    let by_uuid: HashMap<&str, usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, e)| e.uuid().map(|u| (u, i)))
        .collect();
    let newest = entries.iter().rposition(|e| {
        e.uuid().is_some()
            && e.line.as_ref().is_some_and(|l| {
                !l.is_sidechain && matches!(l.kind.as_str(), "user" | "assistant" | "system")
            })
    });
    let leaf_prompt = entries
        .iter()
        .rev()
        .filter_map(|e| e.line.as_ref())
        .find(|l| l.kind == "last-prompt")
        .and_then(|l| l.leaf_uuid.as_deref())
        .and_then(|u| by_uuid.get(u).copied());
    let mut live: HashSet<usize> = match (newest, leaf_prompt) {
        (Some(n), Some(l)) => {
            let chain = ancestry(entries, &by_uuid, n);
            if chain.contains(&l) {
                chain
            } else {
                ancestry(entries, &by_uuid, l)
            }
        }
        (Some(i), None) | (None, Some(i)) => ancestry(entries, &by_uuid, i),
        (None, None) => HashSet::new(),
    };
    // Parallel tool calls: each tool_result hangs off its own tool_use line and only
    // one of them is on the chain. Keep the siblings that belong to a live turn
    // (same promptId); a concurrent resume's synthesized tool_result carries that
    // other process's promptId and stays out.
    let live_prompts: HashSet<&str> = live
        .iter()
        .filter_map(|&i| entries[i].line.as_ref())
        .filter(|l| l.is_prompt())
        .filter_map(|l| l.prompt_id.as_deref())
        .collect();
    let siblings: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter(|(i, e)| {
            !live.contains(i)
                && e.line.as_ref().is_some_and(|l| {
                    l.is_tool_result()
                        && l.prompt_id
                            .as_deref()
                            .is_some_and(|p| live_prompts.contains(p))
                        && l.parent()
                            .and_then(|p| by_uuid.get(p))
                            .is_some_and(|p| live.contains(p))
                })
        })
        .map(|(i, _)| i)
        .collect();
    live.extend(siblings);
    live
}

/// What ended a turn in the transcript.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnEnd {
    /// `system/turn_duration` at this line: an interactive session finished the turn.
    Duration(usize),
    /// `[Request interrupted by user]` at this line (Esc in a TUI).
    Interrupt(usize),
    /// The next turn's prompt is at this line.
    NextPrompt(usize),
    /// No end marker, and no live process holds the session any more.
    ProcessGone,
}

/// The first line on the live branch after the prompt at `start` that ends its turn.
/// Interactive sessions (entrypoint `cli`) write `system/turn_duration` at turn end, or an
/// interrupt line on Esc; -p sessions write no marker, so in the file only the next prompt
/// ends their turns, and otherwise the end of every writing process does
/// (docs/agents/claude-code.md#sending-and-turn-end).
pub fn turn_end(entries: &[Entry], branch: &HashSet<usize>, start: usize) -> Option<TurnEnd> {
    (start + 1..entries.len())
        .filter(|i| branch.contains(i))
        .find_map(|i| {
            let l = entries[i].line.as_ref()?;
            if l.is_turn_duration() {
                Some(TurnEnd::Duration(i))
            } else if l.is_interrupt() {
                Some(TurnEnd::Interrupt(i))
            } else if l.is_prompt() {
                Some(TurnEnd::NextPrompt(i))
            } else {
                None
            }
        })
}

/// Turn derived from the live-branch lines from the prompt at `start` to `end`.
/// `agent_status` is the session's status in `claude agents`, reported in the basis.
pub fn transcript_turn(
    handle: String,
    entries: &[Entry],
    branch: &HashSet<usize>,
    start: usize,
    end: TurnEnd,
    agent_status: Option<&str>,
) -> model::Turn {
    let stop = match end {
        // The turn_duration line belongs to the turn it closes.
        TurnEnd::Duration(i) => i + 1,
        TurnEnd::Interrupt(i) | TurnEnd::NextPrompt(i) => i,
        TurnEnd::ProcessGone => entries.len(),
    };
    let assistants: Vec<(&Entry, &Line)> = (start..stop)
        .filter(|i| branch.contains(i))
        .filter_map(|i| Some((&entries[i], entries[i].line.as_ref()?)))
        .filter(|(_, l)| l.kind == "assistant")
        .collect();
    // An assistant line Claude wrote in place of a reply the API refused.
    let is_api_error = |e: &Entry| e.raw["isApiErrorMessage"] == true;
    let final_text = assistants
        .iter()
        .rev()
        .filter(|(e, _)| !is_api_error(e))
        .filter_map(|(_, l)| l.message.as_ref())
        .map(|m| m.text.as_str())
        .find(|t| !t.is_empty())
        .map(String::from);
    // A turn the API refused ends at such a line, and the TUI closes it with
    // `turn_duration` like any other (docs/agents/claude-code.md#sending-and-turn-end).
    let api_error = assistants
        .last()
        .filter(|(e, _)| is_api_error(e))
        .map(|(e, l)| {
            json!({
                "type": e.raw["error"],
                "status": e.raw["apiErrorStatus"],
                "message": l.message.as_ref().map(|m| m.text.as_str()),
            })
        });
    // Without a marker, the last assistant line stopping on end_turn is the only hint.
    let by_stop_reason = if assistants
        .last()
        .and_then(|(_, l)| l.message.as_ref())
        .and_then(|m| m.stop_reason.as_deref())
        == Some("end_turn")
    {
        TurnStatus::Completed
    } else {
        TurnStatus::Unknown
    };
    let (status, duration_ms, basis) = match end {
        TurnEnd::Duration(i) => {
            let td = &entries[i].raw;
            (
                TurnStatus::Completed,
                td["durationMs"].as_i64(),
                format!(
                    "transcript-derived, best effort: system/turn_duration after the prompt (pendingBackgroundAgentCount {}; claude agents status {})",
                    td["pendingBackgroundAgentCount"].as_i64().unwrap_or(0),
                    agent_status.unwrap_or("not listed")
                ),
            )
        }
        TurnEnd::Interrupt(_) => (
            TurnStatus::Interrupted,
            None,
            "transcript-derived, best effort: '[Request interrupted by user]' after the prompt"
                .into(),
        ),
        TurnEnd::NextPrompt(_) => (
            by_stop_reason,
            None,
            "transcript-derived: a later user message exists".into(),
        ),
        TurnEnd::ProcessGone => (
            by_stop_reason,
            None,
            "transcript-derived: no live process holds the session".into(),
        ),
    };
    model::Turn {
        handle,
        turn_id: entries[start].uuid().unwrap_or_default().into(),
        status: match (&api_error, end) {
            (Some(_), TurnEnd::Interrupt(_)) | (None, _) => status,
            (Some(_), _) => TurnStatus::Failed,
        },
        error: api_error,
        final_text,
        duration_ms,
        basis: Some(basis),
    }
}

/// Messages on the live branch with their line index, oldest first. A turn's id is the
/// uuid of its prompt line; a tool_result line joins its own prompt's turn through
/// `promptId`, even when it is written after a later prompt.
pub fn messages(entries: &[Entry], branch: &HashSet<usize>) -> Vec<(usize, Message)> {
    let mut out = Vec::new();
    let mut turns_by_prompt: HashMap<&str, &str> = HashMap::new();
    let mut turn_id = "";
    for (i, e) in entries.iter().enumerate() {
        let (Some(line), Some(uuid)) = (&e.line, e.uuid()) else {
            continue;
        };
        if !branch.contains(&i) || line.is_sidechain {
            continue;
        }
        if line.is_prompt() {
            turn_id = uuid;
            if let Some(p) = &line.prompt_id {
                turns_by_prompt.insert(p, uuid);
            }
        }
        let this_turn = match (line.kind.as_str(), line.prompt_id.as_deref()) {
            ("user", Some(p)) => turns_by_prompt.get(p).copied().unwrap_or(turn_id),
            _ => turn_id,
        };
        if let Some(m) = to_message(line, this_turn, uuid) {
            out.push((i, m));
        }
    }
    out
}

/// Normalize one transcript line. Only `user` and `assistant` lines carry content;
/// thinking-only lines yield nothing. Meta lines that start no turn, compaction summaries and
/// local slash-command bookkeeping are not messages (they stay in `--raw`); runtime-injected
/// input, a meta line that starts a turn among it, is kept with `from: runtime`.
fn to_message(line: &Line, turn_id: &str, item_id: &str) -> Option<Message> {
    if (line.is_meta && !line.is_prompt()) || line.is_compact_summary || line.is_local_command() {
        return None;
    }
    let body = line.message.as_ref()?;
    let (role, phase, text) = match line.kind.as_str() {
        "user" if body.tool_result_only() => (Role::User, Phase::Other, tool_result_summary(body)),
        "user" if line.is_interrupt() => (Role::User, Phase::Other, "[interrupted]".to_string()),
        "user" if line.is_runtime() || !body.is_input() => {
            (Role::User, Phase::Other, body.text.clone())
        }
        "user" => (Role::User, Phase::Prompt, body.text.clone()),
        "assistant" => {
            if body.text.is_empty() {
                let tools: Vec<String> = body
                    .content
                    .blocks()
                    .iter()
                    .filter_map(|b| match b {
                        Block::ToolUse { name, input } => Some(tool_summary(name, input)),
                        _ => None,
                    })
                    .collect();
                if tools.is_empty() {
                    return None;
                }
                (Role::Assistant, Phase::Other, tools.join("\n"))
            } else {
                let phase = if body.stop_reason.as_deref() == Some("end_turn") {
                    Phase::Final
                } else {
                    Phase::Commentary
                };
                (Role::Assistant, phase, body.text.clone())
            }
        }
        _ => return None,
    };
    Some(Message {
        turn_id: turn_id.into(),
        item_id: item_id.into(),
        role,
        phase,
        text,
        from: line.is_runtime().then_some(Caller::RUNTIME),
        timestamp: line.timestamp.clone(),
    })
}

pub fn tool_summary(name: &str, input: &Value) -> String {
    let detail = tool_detail(
        input,
        &[
            "command",
            "file_path",
            "path",
            "pattern",
            "url",
            "description",
        ],
    );
    format!("[tool_use {name}]{detail}")
}

fn tool_result_summary(body: &Body) -> String {
    let mut parts = Vec::new();
    for b in body.content.blocks() {
        if let Block::ToolResult { content, is_error } = b {
            let text = match content {
                Value::String(s) => s.clone(),
                Value::Array(items) => items
                    .iter()
                    .filter_map(|i| i["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => String::new(),
            };
            let tag = if *is_error {
                "[tool_result error]"
            } else {
                "[tool_result]"
            };
            parts.push(
                format!("{tag} {}", first_line(&text, 120))
                    .trim()
                    .to_string(),
            );
        }
    }
    parts.join("\n")
}

/// What the start of a transcript says about its session.
#[derive(Default)]
pub struct Head {
    pub cwd: Option<String>,
    pub name: Option<String>,
    /// The first prompt.
    pub preview: Option<String>,
    pub entrypoint: Option<String>,
}

/// The head of a transcript: its lines up to the first prompt.
pub fn head(path: &Path) -> Head {
    let mut head = Head::default();
    let Ok(f) = File::open(path) else {
        return head;
    };
    // `ls` reads the head of every session it lists: a transcript without a prompt near its
    // start (local commands only, a prompt after a long run of meta lines) is not read to
    // its end.
    for l in BufReader::new(f)
        .lines()
        .map_while(std::result::Result::ok)
        .take(2000)
    {
        let Ok(line) = serde_json::from_str::<Line>(&l) else {
            continue;
        };
        head.cwd = head.cwd.or(line.cwd.clone());
        head.name = head.name.or(line.custom_title.clone());
        head.entrypoint = head.entrypoint.or(line.entrypoint.clone());
        if line.is_prompt() {
            head.preview = line
                .message
                .as_ref()
                .map(|m| first_line(strip_provenance(&m.text), 200));
            break;
        }
    }
    head
}

/// Project directory name Claude uses for a cwd: every UTF-16 unit that is not ASCII
/// alphanumeric becomes `-` (an astral character two of them). Claude cuts a name over
/// `SLUG_CUT` units there and appends `-<hash>` of the cwd (read in the Claude Code 2.1.333
/// binary; docs/agents/claude-code.md#sessions-and-history).
pub fn slug(cwd: &str) -> String {
    let units: Vec<u16> = cwd.encode_utf16().collect();
    let mut name: String = units
        .iter()
        .map(|&u| char::from_u32(u.into()).filter(char::is_ascii_alphanumeric))
        .map(|c| c.unwrap_or('-'))
        .collect();
    if name.len() > SLUG_CUT {
        // `h * 31 + unit` in wrapping i32, over the UTF-16 units of the cwd itself.
        let hash = units
            .iter()
            .fold(0i32, |h, &u| h.wrapping_mul(31).wrapping_add(u.into()));
        name.truncate(SLUG_CUT);
        name.push('-');
        name.push_str(&base36(hash.unsigned_abs()));
    }
    name
}

const SLUG_CUT: usize = 200;

/// `Number.prototype.toString(36)`: lowercase digits.
fn base36(mut n: u32) -> String {
    const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = Vec::new();
    loop {
        out.push(DIGITS[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    out.reverse();
    String::from_utf8(out).expect("base36 digits are ASCII")
}

#[cfg(test)]
mod tests {
    use super::*;

    // Literal samples: transcript lines from
    // ~/.claude/projects/<slug>/37648f74-….jsonl.

    const USER_LINE: &str = r#"{"parentUuid":null,"isSidechain":false,"promptId":"529ea16b-7924-402d-94f9-89123e5a0f9e","type":"user","message":{"role":"user","content":"Reply with the single word pong."},"uuid":"fd2165bd-f040-4bc7-95d7-79241d222fbb","timestamp":"2026-10-03T12:33:43.295Z","permissionMode":"default","promptSource":"sdk","turnOrigin":"sdk","turnPosition":{"promptIndex":0,"turnIndex":1},"userType":"external","entrypoint":"sdk-cli","cwd":"/Users/me/projects/demo","sessionId":"37648f74-4df1-44ca-8ba1-bbe20ba3f8ff","version":"2.1.288","gitBranch":"HEAD"}"#;

    const ATTACHMENT_LINE: &str = r#"{"parentUuid":"fd2165bd-f040-4bc7-95d7-79241d222fbb","isSidechain":false,"type":"attachment","uuid":"02c63a74-aa3c-435f-8a85-1e873d755883","sessionId":"37648f74-4df1-44ca-8ba1-bbe20ba3f8ff"}"#;

    const ASSISTANT_LINE: &str = r#"{"parentUuid":"02c63a74-aa3c-435f-8a85-1e873d755883","isSidechain":false,"message":{"model":"claude-sonnet-5-5","id":"msg_011CffJyfGSEsRKWWTTKLQan","type":"message","role":"assistant","content":[{"type":"text","text":"pong"}],"container":null,"stop_reason":"end_turn","stop_sequence":null,"stop_details":null,"input_transformations":[],"diagnostics":null,"context_management":null},"apiBlockIndex":0,"requestId":"req_011CffJyefxk4AUaMLanQ46x","type":"assistant","uuid":"ef3a61c5-486b-400b-bce2-11e12cd41331","timestamp":"2026-10-03T12:33:45.925Z","userType":"external","entrypoint":"sdk-cli","cwd":"/Users/me/projects/demo","sessionId":"37648f74-4df1-44ca-8ba1-bbe20ba3f8ff","version":"2.1.288","gitBranch":"HEAD"}"#;

    const NEXT_USER_LINE: &str = r#"{"parentUuid":"ef3a61c5-486b-400b-bce2-11e12cd41331","isSidechain":false,"promptId":"18821898-a885-453c-ba93-8cf55e55d405","type":"user","message":{"role":"user","content":"Which single word did you reply with just before? Answer with that word only."},"uuid":"b475aedd-640d-45c0-8278-f1902361e4bd","timestamp":"2026-10-03T12:34:05.328Z","entrypoint":"sdk-cli","cwd":"/Users/me/projects/demo","sessionId":"37648f74-4df1-44ca-8ba1-bbe20ba3f8ff"}"#;

    // Captured from a stream-json probe run (2026-10-03).
    const TOOL_RESULT_LINE: &str = r#"{"type":"user","message":{"role":"user","content":[{"tool_use_id":"toolu_01UbJPaVihK2S9yynAdZR9Ta","type":"tool_result","content":"hello","is_error":false}]},"parent_tool_use_id":null,"session_id":"94f6d5f6-37b4-41b0-ab38-6e8de10bbf1b","uuid":"a1eb0645-8581-4d46-aa2e-c7763595805f","timestamp":"2026-10-03T14:56:28.783Z","tool_use_result":{"stdout":"hello","stderr":"","interrupted":false,"isImage":false,"noOutputExpected":false}}"#;

    fn line(s: &str) -> Line {
        serde_json::from_str(s).unwrap()
    }

    fn handle() -> String {
        "claude:s".into()
    }

    #[test]
    fn transcript_lines() {
        let user = line(USER_LINE);
        assert!(user.is_prompt());
        let m = to_message(&user, "t", "fd2165bd-f040-4bc7-95d7-79241d222fbb").unwrap();
        assert_eq!((m.role, m.phase), (Role::User, Phase::Prompt));
        assert_eq!(m.text, "Reply with the single word pong.");

        let tool = line(TOOL_RESULT_LINE);
        assert!(!tool.is_prompt());
        let m = to_message(&tool, "t", "i").unwrap();
        assert_eq!(m.text, "[tool_result] hello");

        let assistant = line(ASSISTANT_LINE);
        let m = to_message(&assistant, "t", "i").unwrap();
        assert_eq!(
            (m.role, m.phase, m.text.as_str()),
            (Role::Assistant, Phase::Final, "pong")
        );
    }

    #[test]
    fn turn_boundaries_from_transcript() {
        let text = [USER_LINE, ATTACHMENT_LINE, ASSISTANT_LINE, NEXT_USER_LINE].join("\n");
        let entries = parse_entries(&text);
        let live = live_branch(&entries);
        assert_eq!(live.len(), 4);
        assert_eq!(turn_end(&entries, &live, 0), Some(TurnEnd::NextPrompt(3)));
        assert_eq!(turn_end(&entries, &live, 3), None);
        let t = transcript_turn(handle(), &entries, &live, 0, TurnEnd::NextPrompt(3), None);
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("pong"));
    }

    // From the parent interactive transcript (claude 2.1.288), parent rewired to
    // ASSISTANT_LINE.
    const TURN_DURATION_LINE: &str = r#"{"parentUuid":"ef3a61c5-486b-400b-bce2-11e12cd41331","isSidechain":false,"type":"system","subtype":"turn_duration","durationMs":45007,"messageCount":684,"pendingBackgroundAgentCount":1,"timestamp":"2026-10-03T15:11:19.977Z","uuid":"3f82b4db-0000-0000-0000-000000000000","sessionId":"1be3c3b1-e4db-4aad-85e9-09ae4a2a161b"}"#;

    #[test]
    fn turn_duration_marks_turn_end() {
        let text = [
            USER_LINE,
            ATTACHMENT_LINE,
            ASSISTANT_LINE,
            TURN_DURATION_LINE,
        ]
        .join("\n");
        let entries = parse_entries(&text);
        let live = live_branch(&entries);
        let end = turn_end(&entries, &live, 0);
        assert_eq!(end, Some(TurnEnd::Duration(3)));
        let t = transcript_turn(handle(), &entries, &live, 0, end.unwrap(), None);
        assert_eq!(
            (t.status, t.duration_ms),
            (TurnStatus::Completed, Some(45007))
        );
    }

    /// A turn the API refused: a line Claude wrote in the reply's place, then
    /// `turn_duration` (Claude Code 2.1.322, a TUI started with an unknown model; the
    /// attachment lines between prompt and reply cut to the last one, without its content).
    #[test]
    fn api_error_fails_the_turn() {
        let lines = [
            r#"{"parentUuid":null,"isSidechain":false,"promptId":"e5fa8cb1-dd84-4ad1-92bf-bae4c0ead63d","type":"user","message":{"role":"user","content":"Reply with just: hi"},"uuid":"02f12e12-6161-4017-af81-e916c3dadece","timestamp":"2026-11-11T08:33:34.947Z","promptSource":"typed","turnOrigin":"human"}"#,
            r#"{"parentUuid":"02f12e12-6161-4017-af81-e916c3dadece","isSidechain":false,"type":"attachment","uuid":"f2574abb-bad2-48a2-88bb-ec0516c6fe59"}"#,
            r#"{"parentUuid":"f2574abb-bad2-48a2-88bb-ec0516c6fe59","isSidechain":false,"type":"assistant","uuid":"6332ee13-383d-4439-abe7-bd6d6bd6c0c0","timestamp":"2026-11-11T08:33:36.133Z","message":{"id":"277d7211-d18a-4d64-bc4f-f489e660214e","model":"<synthetic>","role":"assistant","stop_reason":"stop_sequence","stop_sequence":"","type":"message","content":[{"type":"text","text":"There's an issue with the selected model (claude-sonnet-0-0)."}]},"error":"model_not_found","isApiErrorMessage":true,"apiErrorStatus":404}"#,
            r#"{"parentUuid":"6332ee13-383d-4439-abe7-bd6d6bd6c0c0","isSidechain":false,"type":"system","subtype":"turn_duration","durationMs":1207,"messageCount":16,"timestamp":"2026-11-11T08:33:36.139Z","uuid":"9db1cd2c-b980-41fb-90d6-3b00c25191ba","isMeta":false}"#,
        ];
        let entries = parse_entries(&lines.join("\n"));
        let live = live_branch(&entries);
        let end = turn_end(&entries, &live, 0).unwrap();
        let t = transcript_turn(handle(), &entries, &live, 0, end, None);
        assert_eq!((t.status, t.final_text), (TurnStatus::Failed, None));
        let error = t.error.unwrap();
        assert_eq!(
            (&error["type"], &error["status"]),
            (&json!("model_not_found"), &json!(404))
        );
    }

    /// A `!` command in the TUI: the input line is the prompt, the output line is not one
    /// (Claude Code 2.1.322).
    #[test]
    fn bash_mode_is_one_turn() {
        let input = line(
            r#"{"parentUuid":"c2f14350-3e36-467b-979a-aac1d87f01fb","isSidechain":false,"promptId":"5a09c96b-e09c-496e-bffc-8f41003fd1f9","type":"user","message":{"role":"user","content":"<bash-input>echo hi</bash-input>"},"uuid":"7557647c-d162-4ff8-9212-2288c462b46e","timestamp":"2026-11-11T08:28:22.120Z"}"#,
        );
        let output = line(
            r#"{"parentUuid":"7557647c-d162-4ff8-9212-2288c462b46e","isSidechain":false,"promptId":"5a09c96b-e09c-496e-bffc-8f41003fd1f9","type":"user","message":{"role":"user","content":"<bash-stdout>hi</bash-stdout><bash-stderr></bash-stderr>"},"uuid":"0b7e3cd3-da58-40e0-a393-26b9c00b5a1d","timestamp":"2026-11-11T08:28:22.864Z","turnOrigin":"human"}"#,
        );
        assert!(input.is_prompt());
        assert!(!output.is_prompt());
        assert!(to_message(&output, "t", "i").is_none());
    }

    /// A concurrent resume (B) branches off A's tool_use; A's later lines are the live
    /// leaf, B's turn is orphaned. a3b is a parallel tool_result sibling of A.
    #[test]
    fn orphaned_branch_is_excluded() {
        let lines = [
            r#"{"type":"user","uuid":"a1","parentUuid":null,"promptId":"pa","message":{"role":"user","content":"sleep then first"}}"#,
            r#"{"type":"assistant","uuid":"a2","parentUuid":"a1","message":{"role":"assistant","content":[{"type":"tool_use","name":"Bash","input":{"command":"sleep 20"}}],"stop_reason":"tool_use"}}"#,
            r#"{"type":"user","uuid":"b1","parentUuid":"a2","promptId":"pb","message":{"role":"user","content":[{"type":"tool_result","content":"[Tool call interrupted]","is_error":true}]}}"#,
            r#"{"type":"user","uuid":"b2","parentUuid":"b1","promptId":"pb","message":{"role":"user","content":"second"}}"#,
            r#"{"type":"assistant","uuid":"b3","parentUuid":"b2","message":{"role":"assistant","content":[{"type":"text","text":"second"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"last-prompt","leafUuid":"b3"}"#,
            r#"{"type":"user","uuid":"a3","parentUuid":"a2","promptId":"pa","message":{"role":"user","content":[{"type":"tool_result","content":""}]}}"#,
            r#"{"type":"user","uuid":"a3b","parentUuid":"a2","promptId":"pa","message":{"role":"user","content":[{"type":"tool_result","content":"parallel"}]}}"#,
            r#"{"type":"assistant","uuid":"a4","parentUuid":"a3","message":{"role":"assistant","content":[{"type":"text","text":"first"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"last-prompt","leafUuid":"a4"}"#,
        ];
        let entries = parse_entries(&lines.join("\n"));
        let live = live_branch(&entries);
        let uuids: HashSet<&str> = live.iter().filter_map(|&i| entries[i].uuid()).collect();
        assert_eq!(uuids, HashSet::from(["a1", "a2", "a3", "a3b", "a4"]));
        assert_eq!(turn_end(&entries, &live, 0), None);
    }

    /// When `newest` descends from `last-prompt.leafUuid`, `live_branch` keeps `newest`
    /// and its full ancestry (including lines written after `leafUuid`).
    #[test]
    fn live_branch_keeps_newest_descending_from_leaf_prompt() {
        let lines = [
            r#"{"type":"user","uuid":"u1","parentUuid":null,"message":{"role":"user","content":"one"}}"#,
            r#"{"type":"assistant","uuid":"a1","parentUuid":"u1","message":{"role":"assistant","content":[{"type":"text","text":"r1"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"last-prompt","leafUuid":"a1"}"#,
            r#"{"type":"user","uuid":"u2","parentUuid":"a1","message":{"role":"user","content":"two"}}"#,
            r#"{"type":"assistant","uuid":"a2","parentUuid":"u2","message":{"role":"assistant","content":[{"type":"text","text":"r2"}],"stop_reason":"end_turn"}}"#,
        ];
        let entries = parse_entries(&lines.join("\n"));
        let live = live_branch(&entries);
        let uuids: HashSet<&str> = live.iter().filter_map(|&i| entries[i].uuid()).collect();
        assert_eq!(uuids, HashSet::from(["u1", "a1", "u2", "a2"]));
    }

    /// When `newest` is on a diverged branch that does not descend from `last-prompt.leafUuid`,
    /// `live_branch` falls back to `leafUuid` and its ancestry.
    #[test]
    fn live_branch_falls_back_to_leaf_prompt_on_diverged_newest() {
        let lines = [
            r#"{"type":"user","uuid":"u1","parentUuid":null,"message":{"role":"user","content":"one"}}"#,
            r#"{"type":"assistant","uuid":"a1","parentUuid":"u1","message":{"role":"assistant","content":[{"type":"text","text":"r1"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"user","uuid":"b1","parentUuid":"a1","message":{"role":"user","content":"main"}}"#,
            r#"{"type":"assistant","uuid":"b2","parentUuid":"b1","message":{"role":"assistant","content":[{"type":"text","text":"main reply"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"last-prompt","leafUuid":"b2"}"#,
            r#"{"type":"user","uuid":"c1","parentUuid":"a1","message":{"role":"user","content":"orphan"}}"#,
            r#"{"type":"assistant","uuid":"c2","parentUuid":"c1","message":{"role":"assistant","content":[{"type":"text","text":"orphan reply"}],"stop_reason":"end_turn"}}"#,
        ];
        let entries = parse_entries(&lines.join("\n"));
        let live = live_branch(&entries);
        let uuids: HashSet<&str> = live.iter().filter_map(|&i| entries[i].uuid()).collect();
        assert_eq!(uuids, HashSet::from(["u1", "a1", "b1", "b2"]));
    }

    /// Parent cycles (via `parentUuid` or `logicalParentUuid`) terminate without looping.
    #[test]
    fn live_branch_terminates_on_parent_cycle() {
        let parent_cycle = [
            r#"{"type":"user","uuid":"u1","parentUuid":"a1","message":{"role":"user","content":"one"}}"#,
            r#"{"type":"assistant","uuid":"a1","parentUuid":"u1","message":{"role":"assistant","content":[{"type":"text","text":"r1"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"user","uuid":"u2","parentUuid":"a1","message":{"role":"user","content":"two"}}"#,
        ];
        let entries = parse_entries(&parent_cycle.join("\n"));
        let live = live_branch(&entries);
        let uuids: HashSet<&str> = live.iter().filter_map(|&i| entries[i].uuid()).collect();
        assert_eq!(uuids, HashSet::from(["u1", "a1", "u2"]));

        let logical_cycle = [
            r#"{"type":"system","subtype":"compact_boundary","uuid":"c1","parentUuid":null,"logicalParentUuid":"c2"}"#,
            r#"{"type":"system","subtype":"compact_boundary","uuid":"c2","parentUuid":null,"logicalParentUuid":"c1"}"#,
        ];
        let entries = parse_entries(&logical_cycle.join("\n"));
        let live = live_branch(&entries);
        let uuids: HashSet<&str> = live.iter().filter_map(|&i| entries[i].uuid()).collect();
        assert_eq!(uuids, HashSet::from(["c1", "c2"]));
    }

    /// After a compaction the boundary line has `parentUuid: null` and points back
    /// through `logicalParentUuid`; the lines before it stay on the live branch.
    #[test]
    fn compaction_boundary_keeps_earlier_lines() {
        // Boundary shape from a real interactive transcript (compactMetadata trimmed).
        let boundary = r#"{"parentUuid":null,"logicalParentUuid":"ef3a61c5-486b-400b-bce2-11e12cd41331","isSidechain":false,"type":"system","subtype":"compact_boundary","content":"Conversation compacted","level":"info","uuid":"c0000000-0000-0000-0000-000000000000"}"#;
        let next = NEXT_USER_LINE.replace(
            r#""parentUuid":"ef3a61c5-486b-400b-bce2-11e12cd41331""#,
            r#""parentUuid":"c0000000-0000-0000-0000-000000000000""#,
        );
        let text = [
            USER_LINE,
            ATTACHMENT_LINE,
            ASSISTANT_LINE,
            boundary,
            next.as_str(),
        ]
        .join("\n");
        let entries = parse_entries(&text);
        let live = live_branch(&entries);
        assert_eq!(live.len(), 5);
        assert_eq!(turn_end(&entries, &live, 0), Some(TurnEnd::NextPrompt(4)));
    }

    // From ~/.claude/projects/-Users-me-projects/8369ab5f-….jsonl (environment fields trimmed).
    const CAVEAT_LINE: &str = r#"{"parentUuid":null,"isSidechain":false,"promptId":"8c54d57d-da40-4a60-8fae-c792739881d1","type":"user","message":{"role":"user","content":"<local-command-caveat>The command below was run directly in Claude Code, not sent to you as a request, and its output goes straight to the user. It's recorded here as context for later messages.</local-command-caveat>"},"isMeta":true,"uuid":"37b40075-0fb8-486d-9c10-05e54bebca93","timestamp":"2026-10-03T15:33:34.419Z"}"#;
    const COMMAND_LINE: &str = r#"{"parentUuid":"37b40075-0fb8-486d-9c10-05e54bebca93","isSidechain":false,"promptId":"8c54d57d-da40-4a60-8fae-c792739881d1","type":"user","message":{"role":"user","content":"<command-name>/model</command-name>\n            <command-message>model</command-message>\n            <command-args></command-args>"},"uuid":"aaf0d84f-2ae0-4227-b5f1-57c1ef0b5b73","timestamp":"2026-10-03T15:33:34.419Z"}"#;
    const COMMAND_STDOUT_LINE: &str = r#"{"parentUuid":"aaf0d84f-2ae0-4227-b5f1-57c1ef0b5b73","isSidechain":false,"promptId":"8c54d57d-da40-4a60-8fae-c792739881d1","type":"user","message":{"role":"user","content":"<local-command-stdout>Set model to `Opus 5.5` for this session only</local-command-stdout>"},"uuid":"c95a4fb4-c4c7-40c6-a138-27ff570d2045","timestamp":"2026-10-03T15:33:34.419Z"}"#;
    // Claude Code 2.1.322, the text cut.
    const COMPACT_SUMMARY_LINE: &str = r#"{"parentUuid":"d6eff052-b478-4f7a-9e3e-21821b416731","isSidechain":false,"promptId":"63139ad9-daa3-46f3-adc5-95d720cba089","type":"user","message":{"role":"user","content":"This session is being continued from a previous conversation that ran out of context."},"isVisibleInTranscriptOnly":true,"isCompactSummary":true,"uuid":"6fe4a251-eb4f-4bb9-a321-052dac61a9f6","timestamp":"2026-11-10T20:56:38.981Z"}"#;
    const HUMAN_LINE: &str = r#"{"parentUuid":"77641974-744f-4f93-ad1c-5ba473af9235","isSidechain":false,"promptId":"2fc91780-b4f8-4acb-9a8b-7877f3e622fb","type":"user","message":{"role":"user","content":"reply with the single word hello"},"uuid":"3f96dc4b-d6dd-4989-8564-9ec7918b62f7","timestamp":"2026-10-03T15:33:49.026Z","origin":{"kind":"human"},"promptSource":"typed","turnOrigin":"human"}"#;
    const TASK_NOTIFICATION_LINE: &str = r#"{"parentUuid":"b9116c14-dd32-42d0-ba3e-8e144fc36dcf","isSidechain":false,"promptId":"2855a424-3eed-4042-97c9-b87ad47c1cbc","type":"user","message":{"role":"user","content":"<task-notification>\n<task-id>bgevs17w6</task-id>\n<status>completed</status>\n</task-notification>"},"uuid":"e3fa3913-1d7e-4069-aaf3-2d1cf966a11e","timestamp":"2026-10-03T15:43:41.194Z","origin":{"kind":"task-notification","producer":"session-task"},"promptSource":"system","turnOrigin":"task_notification"}"#;

    #[test]
    fn local_commands_meta_and_runtime_input() {
        for s in [
            CAVEAT_LINE,
            COMMAND_LINE,
            COMMAND_STDOUT_LINE,
            COMPACT_SUMMARY_LINE,
        ] {
            let l = line(s);
            assert!(!l.is_prompt());
            assert!(to_message(&l, "t", "i").is_none());
        }
        let human = line(HUMAN_LINE);
        assert!(human.is_prompt() && !human.is_runtime());
        let m = to_message(&human, "t", "i").unwrap();
        assert_eq!(m.from, None);
        assert_eq!(m.timestamp.as_deref(), Some("2026-10-03T15:33:49.026Z"));
        let task = line(TASK_NOTIFICATION_LINE);
        assert!(task.is_prompt() && task.is_runtime());
        let m = to_message(&task, "t", "i").unwrap();
        assert_eq!(
            (m.role, m.phase, m.from),
            (Role::User, Phase::Other, Some(Caller::RUNTIME))
        );
        // No flags (older transcripts): the leading tag decides.
        let bare = line(
            r#"{"type":"user","uuid":"x","message":{"role":"user","content":"<system-reminder>x</system-reminder>"}}"#,
        );
        assert!(bare.is_runtime());
    }

    /// A local slash command or an isMeta line between the prompt and the reply does not
    /// end the turn.
    #[test]
    fn local_command_and_meta_lines_do_not_end_the_turn() {
        // Prompt → caveat (isMeta) → /model → its stdout → assistant, rewired into one chain.
        let caveat = CAVEAT_LINE.replace(
            r#""parentUuid":null"#,
            r#""parentUuid":"fd2165bd-f040-4bc7-95d7-79241d222fbb""#,
        );
        let assistant = ASSISTANT_LINE.replace(
            "02c63a74-aa3c-435f-8a85-1e873d755883",
            "c95a4fb4-c4c7-40c6-a138-27ff570d2045",
        );
        let text = [
            USER_LINE,
            caveat.as_str(),
            COMMAND_LINE,
            COMMAND_STDOUT_LINE,
            assistant.as_str(),
        ]
        .join("\n");
        let entries = parse_entries(&text);
        let live = live_branch(&entries);
        assert_eq!(live.len(), 5);
        assert_eq!(turn_end(&entries, &live, 0), None);
        let t = transcript_turn(handle(), &entries, &live, 0, TurnEnd::ProcessGone, None);
        assert_eq!(t.final_text.as_deref(), Some("pong"));
    }

    // From ~/.claude/projects/-Users-me-projects/a55180c7-….jsonl: Esc during a TUI turn.
    const INTERRUPT_LINE: &str = r#"{"parentUuid":"27fad0b7-9d51-4afc-871d-d7150f29a6eb","isSidechain":false,"promptId":"23d5e927-4c25-4549-86ee-dcdfa9494f42","type":"user","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]},"uuid":"ae5ff31e-679b-4e1a-934d-3f810a42e1dd","timestamp":"2026-10-03T16:02:24.937Z","interruptedMessageId":"msg_011CffatPWd87URezyHScx6K","session_id":"a55180c7-9408-4e91-ad9f-1ddfa9c152c0","userType":"external","entrypoint":"cli","cwd":"/Users/me/projects","sessionId":"a55180c7-9408-4e91-ad9f-1ddfa9c152c0","version":"2.1.288","gitBranch":"HEAD"}"#;

    /// Prompt → unfinished assistant line → `interrupt`, as one transcript.
    fn interrupted_turn(interrupt: &str) -> Vec<Entry> {
        let assistant = ASSISTANT_LINE
            .replace("\"stop_reason\":\"end_turn\"", "\"stop_reason\":null")
            .replace(
                "ef3a61c5-486b-400b-bce2-11e12cd41331",
                "27fad0b7-9d51-4afc-871d-d7150f29a6eb",
            );
        parse_entries(&[USER_LINE, ATTACHMENT_LINE, assistant.as_str(), interrupt].join("\n"))
    }

    #[test]
    fn esc_interrupt_ends_the_turn() {
        let l = line(INTERRUPT_LINE);
        assert!(l.is_interrupt() && l.is_runtime() && !l.is_prompt());
        let m = to_message(&l, "t", "i").unwrap();
        assert_eq!(
            (m.role, m.phase, m.text.as_str(), m.from),
            (
                Role::User,
                Phase::Other,
                "[interrupted]",
                Some(Caller::RUNTIME)
            )
        );
        let entries = interrupted_turn(INTERRUPT_LINE);
        let live = live_branch(&entries);
        assert_eq!(live.len(), 4);
        let end = turn_end(&entries, &live, 0);
        assert_eq!(end, Some(TurnEnd::Interrupt(3)));
        let t = transcript_turn(handle(), &entries, &live, 0, end.unwrap(), None);
        assert_eq!(t.status, TurnStatus::Interrupted);
    }

    /// Without `interruptedMessageId` the text alone marks the interrupt.
    #[test]
    fn interrupt_detected_from_text_only() {
        let interrupt = INTERRUPT_LINE
            .replace(
                r#""interruptedMessageId":"msg_011CffatPWd87URezyHScx6K","#,
                "",
            )
            .replace(
                "[Request interrupted by user]",
                "[Request interrupted by user for tool use]",
            );
        assert!(!interrupt.contains("interruptedMessageId"));
        let entries = interrupted_turn(&interrupt);
        let live = live_branch(&entries);
        let end = turn_end(&entries, &live, 0);
        assert_eq!(end, Some(TurnEnd::Interrupt(3)));
        let t = transcript_turn(handle(), &entries, &live, 0, end.unwrap(), None);
        assert_eq!(t.status, TurnStatus::Interrupted);
    }

    /// The flags of a line are independent: an interrupt marker ends the turn even when it is
    /// also meta, only tool results, or has no message; meta hides a line that starts no turn; a tool result
    /// from the runtime is shown as such; a `null` flag reads as false.
    #[test]
    fn line_flags_combine() {
        let meta_interrupt = r#"{"parentUuid":"27fad0b7-9d51-4afc-871d-d7150f29a6eb","isSidechain":false,"type":"user","message":{"role":"user","content":"[Request interrupted by user]"},"isMeta":true,"interruptedMessageId":"msg_1","uuid":"i1"}"#;
        let tool_result_interrupt = r#"{"parentUuid":"27fad0b7-9d51-4afc-871d-d7150f29a6eb","isSidechain":false,"type":"user","message":{"role":"user","content":[{"type":"tool_result","content":"stopped","is_error":null}]},"interruptedMessageId":"msg_1","uuid":"i2"}"#;
        let bare_interrupt = r#"{"parentUuid":"27fad0b7-9d51-4afc-871d-d7150f29a6eb","isSidechain":null,"isMeta":null,"type":"user","interruptedMessageId":"msg_1","uuid":"i3"}"#;
        for s in [meta_interrupt, tool_result_interrupt, bare_interrupt] {
            let entries = interrupted_turn(s);
            let live = live_branch(&entries);
            assert_eq!(live.len(), 4, "{s}");
            assert_eq!(
                turn_end(&entries, &live, 0),
                Some(TurnEnd::Interrupt(3)),
                "{s}"
            );
        }
        assert!(to_message(&line(meta_interrupt), "t", "i").is_none());
        let m = to_message(&line(tool_result_interrupt), "t", "i").unwrap();
        assert_eq!(
            (m.text.as_str(), m.from),
            ("[tool_result] stopped", Some(Caller::RUNTIME))
        );

        let meta_assistant = ASSISTANT_LINE.replace(r#""isSidechain":false"#, r#""isMeta":true"#);
        assert!(to_message(&line(&meta_assistant), "t", "i").is_none());

        let runtime_tool_result = r#"{"type":"user","uuid":"x","message":{"role":"user","content":[{"type":"tool_result","content":"done"}]},"origin":{"kind":"task-notification"}}"#;
        let m = to_message(&line(runtime_tool_result), "t", "i").unwrap();
        assert_eq!(
            (m.phase, m.text.as_str(), m.from),
            (Phase::Other, "[tool_result] done", Some(Caller::RUNTIME))
        );
    }

    /// A tool_result written after a later prompt still belongs to its own prompt's turn.
    #[test]
    fn tool_result_joins_its_own_prompts_turn() {
        let lines = [
            r#"{"type":"user","uuid":"a1","parentUuid":null,"promptId":"pa","message":{"role":"user","content":"first"}}"#,
            r#"{"type":"assistant","uuid":"a2","parentUuid":"a1","message":{"role":"assistant","content":[{"type":"tool_use","name":"Bash","input":{"command":"sleep 5"}}],"stop_reason":"tool_use"}}"#,
            r#"{"type":"user","uuid":"b1","parentUuid":"a2","promptId":"pb","message":{"role":"user","content":"second"}}"#,
            r#"{"type":"user","uuid":"a3","parentUuid":"a2","promptId":"pa","message":{"role":"user","content":[{"type":"tool_result","content":"done"}]}}"#,
            r#"{"type":"assistant","uuid":"b2","parentUuid":"b1","message":{"role":"assistant","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"}}"#,
            r#"{"type":"last-prompt","leafUuid":"b2"}"#,
        ];
        let entries = parse_entries(&lines.join("\n"));
        let turns: Vec<(String, String)> = messages(&entries, &live_branch(&entries))
            .into_iter()
            .map(|(_, m)| (m.item_id, m.turn_id))
            .collect();
        let expected = [
            ("a1", "a1"),
            ("a2", "a1"),
            ("b1", "b1"),
            ("a3", "a1"),
            ("b2", "b1"),
        ]
        .map(|(i, t)| (i.to_string(), t.to_string()));
        assert_eq!(turns, expected);
    }

    // A TUI turn that launched a background sub-agent, the agent's hand-back, the notification
    // recorded after it, and a message posted to the inbox socket (Claude Code 2.1.333; tool
    // lines, queue operations and environment fields cut, texts shortened, uuids known only by
    // their prefix zero-padded, the inbox post rewired onto the notification).
    const BACKGROUND_AGENT_LINES: [&str; 11] = [
        r#"{"parentUuid":null,"isSidechain":false,"promptId":"0a7489dd-0000-0000-0000-000000000000","type":"user","message":{"role":"user","content":"Use the Agent tool with run_in_background set to true and model haiku. Reply launched."},"uuid":"3d4d2edf-0000-0000-0000-000000000000","timestamp":"2026-12-01T13:32:10.000Z","origin":{"kind":"human"},"promptSource":"typed","turnOrigin":"human","turnPromptId":"0a7489dd-0000-0000-0000-000000000000","turnPosition":{"promptIndex":1,"turnIndex":1}}"#,
        r#"{"parentUuid":"3d4d2edf-0000-0000-0000-000000000000","isSidechain":false,"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"launched"}],"stop_reason":"end_turn"},"uuid":"788cb239-0000-0000-0000-000000000000"}"#,
        r#"{"parentUuid":"788cb239-0000-0000-0000-000000000000","isSidechain":false,"type":"system","subtype":"turn_duration","durationMs":5120,"pendingBackgroundAgentCount":1,"uuid":"be12e5ee-0000-0000-0000-000000000000","isMeta":false}"#,
        r#"{"parentUuid":"be12e5ee-0000-0000-0000-000000000000","isSidechain":false,"promptId":"95959747-51db-4f75-a3f1-fb93209092b7","type":"user","message":{"role":"user","content":"<system-reminder>\n<tools-used-before-summary>Bash</tools-used-before-summary>\n</system-reminder>"},"isMeta":true,"turnCompanion":true,"uuid":"560ab739-cd8a-44e1-a1b1-748f5fda63e7"}"#,
        r#"{"parentUuid":"560ab739-cd8a-44e1-a1b1-748f5fda63e7","isSidechain":false,"promptId":"95959747-51db-4f75-a3f1-fb93209092b7","type":"user","message":{"role":"user","content":"Another Claude session sent a message:\n<agent-message from=\"a2528784976d9983b\">\n[Subagent hand-back] The report follows:\n  pineapple\n</agent-message>"},"isMeta":true,"uuid":"d684c964-c9c0-4f76-939b-6babed779931","timestamp":"2026-12-01T13:32:43.938Z","origin":{"kind":"peer","from":"a2528784976d9983b","senderTaskId":"a2528784976d9983b","handback":true,"name":"general-purpose","handbackToolUseId":"toolu_01AU11LiYTF9XXNce3qkFfa4"},"promptSource":"system","queueSkipSlashCommands":true,"turnOrigin":"peer","turnPromptId":"95959747-51db-4f75-a3f1-fb93209092b7","turnPosition":{"promptIndex":1,"turnIndex":2},"version":"2.1.333"}"#,
        r#"{"parentUuid":"d684c964-c9c0-4f76-939b-6babed779931","isSidechain":false,"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"The background agent finished and reported back: pineapple."}],"stop_reason":"end_turn"},"uuid":"ddb5aeee-0000-0000-0000-000000000000"}"#,
        r#"{"parentUuid":"ddb5aeee-0000-0000-0000-000000000000","isSidechain":false,"type":"system","subtype":"turn_duration","durationMs":2210,"pendingBackgroundAgentCount":1,"uuid":"c723a5fc-48be-43d3-bb32-c4a0c65ccd53","isMeta":false}"#,
        r#"{"parentUuid":"c723a5fc-48be-43d3-bb32-c4a0c65ccd53","isSidechain":false,"promptId":"539db905-cebf-46b6-8e23-da0146b6203b","type":"user","message":{"role":"user","content":"<system-reminder>\n<tools-used-before-summary>SubagentHandback</tools-used-before-summary>\n</system-reminder>"},"isMeta":true,"turnCompanion":true,"uuid":"abd5feda-d67f-4307-a38b-41bacde98c22","timestamp":"2026-12-01T13:32:44.690Z","rowSource":"recorded","queueSkipAttachments":true,"queueTranscriptOnly":true,"version":"2.1.333"}"#,
        r#"{"parentUuid":"abd5feda-d67f-4307-a38b-41bacde98c22","isSidechain":false,"promptId":"539db905-cebf-46b6-8e23-da0146b6203b","type":"user","message":{"role":"user","content":"<task-notification>\n<task-id>a2528784976d9983b</task-id>\n<status>completed</status>\n<result>This agent's report was delivered to you as a message from \"a2528784976d9983b\" (its SubagentHandback call). Read it there; it is not repeated here.</result>\n</task-notification>"},"uuid":"5a564cb6-e6c3-4023-bda2-4b248242d54b","origin":{"kind":"task-notification","producer":"session-task","runId":"0mx4qkz3a-1c37e66b"},"promptSource":"system","queueTranscriptOnly":true,"version":"2.1.333"}"#,
        r#"{"parentUuid":"5a564cb6-e6c3-4023-bda2-4b248242d54b","isSidechain":false,"promptId":"f2f5f8fa-fcdb-45f1-a8ee-359c118aa197","type":"user","message":{"role":"user","content":"Another Claude session sent a message:\n[probe] Reply with the single word mango."},"isMeta":true,"uuid":"b5e2f2c0-23e7-434b-b615-d029580bd077","timestamp":"2026-12-01T13:34:17.113Z","origin":{"kind":"peer","from":"unknown","verifiedPeerPid":62301},"promptSource":"system","turnOrigin":"peer","turnPromptId":"f2f5f8fa-fcdb-45f1-a8ee-359c118aa197","turnPosition":{"promptIndex":1,"turnIndex":3},"version":"2.1.333"}"#,
        r#"{"parentUuid":"b5e2f2c0-23e7-434b-b615-d029580bd077","isSidechain":false,"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"mango"}],"stop_reason":"end_turn"},"uuid":"e0e0e0e0-0000-0000-0000-000000000000"}"#,
    ];

    /// A sub-agent's hand-back is a meta line with a `turnOrigin`: it starts a turn of its own,
    /// shown from the runtime, and its answer is not a second reply of the launching turn.
    #[test]
    fn handback_starts_its_own_turn() {
        let entries = parse_entries(&BACKGROUND_AGENT_LINES.join("\n"));
        let live = live_branch(&entries);
        assert_eq!(turn_end(&entries, &live, 0), Some(TurnEnd::Duration(2)));
        let t = transcript_turn(handle(), &entries, &live, 0, TurnEnd::Duration(2), None);
        assert_eq!(t.final_text.as_deref(), Some("launched"));

        assert!(!entries[3].is_prompt(), "turn companion");
        assert!(entries[4].is_prompt(), "hand-back");
        assert_eq!(turn_end(&entries, &live, 4), Some(TurnEnd::Duration(6)));
        let t = transcript_turn(handle(), &entries, &live, 4, TurnEnd::Duration(6), None);
        assert_eq!(
            (t.turn_id.as_str(), t.final_text.as_deref()),
            (
                "d684c964-c9c0-4f76-939b-6babed779931",
                Some("The background agent finished and reported back: pineapple.")
            )
        );
        let msgs = messages(&entries, &live);
        let (_, m) = msgs.iter().find(|(i, _)| *i == 4).unwrap();
        assert_eq!(
            (m.phase, m.from.as_ref(), m.turn_id.as_str()),
            (
                Phase::Other,
                Some(&Caller::RUNTIME),
                "d684c964-c9c0-4f76-939b-6babed779931"
            )
        );
        assert!(msgs.iter().all(|(i, _)| *i != 3), "companion hidden");
    }

    /// A notification recorded with `queueTranscriptOnly` had no model turn: it starts none,
    /// and the next turn's reply stays with that turn.
    #[test]
    fn transcript_only_notification_starts_no_turn() {
        let entries = parse_entries(&BACKGROUND_AGENT_LINES.join("\n"));
        let live = live_branch(&entries);
        assert!(!entries[7].is_prompt() && !entries[8].is_prompt());
        assert_eq!(turn_end(&entries, &live, 9), None);
        let turns: Vec<(usize, String)> = messages(&entries, &live)
            .into_iter()
            .filter(|(i, _)| *i >= 8)
            .map(|(i, m)| (i, m.turn_id))
            .collect();
        let peer = "b5e2f2c0-23e7-434b-b615-d029580bd077";
        let handback = "d684c964-c9c0-4f76-939b-6babed779931";
        assert_eq!(
            turns,
            [(8, handback), (9, peer), (10, peer)].map(|(i, t)| (i, t.to_string()))
        );
    }

    /// Content this version cannot read whole starts no turn: it neither begins a turn
    /// of its own nor ends the one before it. The blocks it can read are kept.
    #[test]
    fn unknown_content_starts_no_turn() {
        let text = format!(
            "{USER_LINE}\n{ASSISTANT_LINE}\n{}\n{}\n{}",
            r#"{"type":"user","uuid":"u2","parentUuid":"ef3a61c5-486b-400b-bce2-11e12cd41331","message":{"role":"user","content":{"kind":"future"}}}"#,
            r#"{"type":"user","uuid":"u3","parentUuid":"u2","message":{"role":"user","content":[42]}}"#,
            r#"{"type":"user","uuid":"u4","parentUuid":"u3","message":{"role":"user","content":[{"type":"text","text":"hi"},{"type":"tool_result","content":"ok"},"odd"]}}"#,
        );
        let entries = parse_entries(&text);
        let branch = live_branch(&entries);
        assert_eq!(turn_end(&entries, &branch, 0), None);
        let line = |i: usize| entries[i].line.as_ref().unwrap();
        for i in 2..5 {
            assert!(
                !line(i).is_prompt() && !line(i).is_tool_result(),
                "line {i}"
            );
        }
        assert_eq!(line(4).message.as_ref().unwrap().text, "hi");
        // Shown, but not as a prompt.
        let msgs = messages(&entries, &branch);
        let (_, m) = msgs.iter().find(|(i, _)| *i == 4).unwrap();
        assert_eq!((m.phase, m.text.as_str()), (Phase::Other, "hi"));
    }

    /// Expected names are from Claude Code's own function (2.1.333): the sanitized cwd,
    /// cut at 200 UTF-16 units with `-<hash>` appended when longer.
    #[test]
    fn slug_matches_project_dirs() {
        assert_eq!(
            slug("/Users/me/projects/demo/experiments"),
            "-Users-me-projects-demo-experiments"
        );
        let a = |n: usize| format!("/Users/me/projects/{}", "a".repeat(n - 19));
        let cut = slug(&a(200));
        assert_eq!(cut.len(), 200);
        assert_eq!(slug(&a(201)), format!("{cut}-km5rys"));
        assert_eq!(slug(&a(260)), format!("{cut}-9aimxf"));
        // Non-ASCII counts per UTF-16 unit: one dash per unit, two for an astral char.
        assert_eq!(slug("/Users/me/项目/😀x"), "-Users-me------x");
        let long = format!("/Users/me/{}/x", "é".repeat(195));
        assert_eq!(slug(&long), format!("-Users-me-{}-37awmp", "-".repeat(190)));
    }
}
