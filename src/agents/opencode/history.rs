//! OpenCode history rows and the rules read from them
//! (docs/agents/opencode.md#sending-and-turn-end): where a turn ends and what it answered,
//! the turn of a page that starts mid-turn, and the messages `read` shows.
//!
//! A row (`Session.Message.*`) stays the `Value` the service sent and is read field by
//! field: a field of an unexpected type reads as absent and never hides its row
//! (docs/architecture.md#decoding-agent-records). `read` shows `user`, `synthetic` and
//! `assistant` rows; an `idle` row, written at an execution's end, ends a turn; `system`,
//! `compaction`, `skill`, `shell` and `{agent,model,location}-switched` rows are skipped.

use super::handle;
use super::transport::Service;
use crate::agents::history::{RemoteHistory, first_line};
use crate::model::{self, Error, ErrorCode, Message, Phase, Result, Role, TurnStatus};
use serde_json::Value;

/// How many history pages (newest first) `find_span` scans for a user message. An older
/// message counts as not in history, so `wait` on it ends with `E_PRECONDITION`.
const SPAN_PAGES: usize = 40;

fn id(row: &Value) -> &str {
    row["id"].as_str().unwrap_or_default()
}

/// The error of an assistant step, or of the `idle` row of a failed execution.
fn error(row: &Value) -> Option<&Value> {
    Some(&row["error"]).filter(|e| !e.is_null())
}

/// An assistant step that an interrupt cut off.
fn aborted(row: &Value) -> bool {
    row["type"] == "assistant" && row["error"]["type"] == "aborted"
}

/// The parts of an assistant step: `text`, `tool`, `reasoning`, and anything newer.
fn parts(row: &Value) -> &[Value] {
    row["content"].as_array().map_or(&[], Vec::as_slice)
}

/// The texts of the row's text parts.
fn texts(row: &Value) -> impl Iterator<Item = &str> {
    parts(row)
        .iter()
        .filter(|p| p["type"] == "text")
        .filter_map(|p| p["text"].as_str())
}

/// The `synthetic` row the service writes after a step that its restart or a configuration
/// reload cut off, before it goes on with the turn
/// (docs/agents/opencode.md#sending-and-turn-end).
fn resume_notice(row: &Value) -> bool {
    row["type"] == "synthetic"
        && matches!(
            row["metadata"]["notice"].as_str(),
            Some("restart" | "reload")
        )
}

/// The `synthetic` row that has the model go on after a step that reached the output limit or
/// had no visible output. Only its text tells it from other input: it has no metadata, and
/// rows written while the step ran can stand between the two (opencode dev-1625).
fn continue_request(row: &Value) -> bool {
    row["type"] == "synthetic"
        && row["text"].as_str().is_some_and(|t| {
            t.starts_with("Your last response hit the output token limit")
                || t.starts_with("Your previous response had no visible output")
        })
}

/// The `synthetic` row the service puts into a fork, read with the fork's first prompt
/// (docs/agents/opencode.md#sessions-and-history).
fn fork_notice(row: &Value) -> bool {
    row["type"] == "synthetic" && id(row).starts_with("msg_fork_notice_")
}

/// A `synthetic` row a plugin adds to the context before a step (an active goal, persistent
/// reasoning): it starts nothing, and the prompt delivered with that step follows it
/// (docs/agents/opencode.md#sending-and-turn-end).
fn reminder(row: &Value) -> bool {
    let metadata = &row["metadata"];
    row["type"] == "synthetic"
        && ((metadata["source"] == "goal" && metadata["reminder"] == true)
            || !metadata["openai.persistent-reminder"].is_null())
}

/// A row that hands the model input: a user message, or a `synthetic` row (a background result,
/// a fork notice) other than a reminder or one that has the model go on with its reply.
fn input(row: &Value) -> bool {
    row["type"] == "user"
        || (row["type"] == "synthetic"
            && !reminder(row)
            && !resume_notice(row)
            && !continue_request(row))
}

/// A row that can stand between a step and the row that shows how the turn went on: a changed
/// setting, a compaction or a reminder.
fn aside(row: &Value) -> bool {
    reminder(row)
        || matches!(
            row["type"].as_str(),
            Some(
                "model-switched" | "agent-switched" | "location-switched" | "system" | "compaction"
            )
        )
}

/// Whether the turn went on after an aborted step, given the rows `after` it, oldest first.
fn resumed<'a>(mut after: impl Iterator<Item = &'a Value>) -> bool {
    after.find(|r| !aside(r)).is_some_and(resume_notice)
}

/// The index of the part `read` shows as a final reply: the last text part of a step that
/// finished with `stop`, or the text a step was cut off at, which the model is told not to
/// repeat: at the output limit, or aborted in a turn that went on in the rows `after` it. Text
/// before a tool call is not the answer (docs/agents/opencode.md#sending-and-turn-end).
fn reply_part(row: &Value, after: &[Value]) -> Option<usize> {
    let text = parts(row).iter().rposition(|p| p["type"] == "text")?;
    let cut_off = row["finish"] == "length" || (aborted(row) && resumed(after.iter()));
    let replied = row["finish"] == "stop" || (cut_off && text + 1 == parts(row).len());
    replied.then_some(text)
}

/// The text of `reply_part`.
fn reply<'r>(row: &'r Value, after: &[Value]) -> Option<&'r str> {
    let part = &parts(row)[reply_part(row, after)?];
    Some(part["text"].as_str().unwrap_or_default())
}

/// A tool part's name or status; an empty string is unknown.
fn or_unknown(v: &Value) -> &str {
    v.as_str().filter(|s| !s.is_empty()).unwrap_or("?")
}

/// Everything in history from a user message to the end of its turn.
pub struct Span {
    user: Value,
    /// Rows after the user message, oldest first, through the row that ended the turn.
    after: Vec<Value>,
    end: Option<End>,
}

/// How the turn ended in history (docs/agents/opencode.md#sending-and-turn-end).
enum End {
    /// The `idle` row an execution end writes.
    Idle,
    /// The service delivered another prompt after the reply, before going idle.
    Answered,
    /// An interrupt with reason `shutdown` (message-less permission reject, service going
    /// down) writes no `idle`; the aborted step is the turn's last row, followed by
    /// another execution's input or by nothing while the session is inactive.
    Aborted,
}

/// Setting changes and reminders can appear between a finished reply and the next prompt. An
/// aborted step needs an immediate successor to distinguish shutdown from a restart
/// (docs/agents/opencode.md#sending-and-turn-end).
fn turn_end<'a>(row: &Value, mut after: impl Iterator<Item = &'a Value>) -> Option<End> {
    if row["type"] == "idle" {
        return Some(End::Idle);
    }
    if aborted(row) {
        return (after.next()?["type"] == "user").then_some(End::Aborted);
    }
    if row["type"] != "assistant" || row["finish"] != "stop" {
        return None;
    }
    let next = after.find(|r| !aside(r))?;
    (next["type"] == "user").then_some(End::Answered)
}

impl Span {
    /// `after`: what follows the user message in history, oldest first.
    fn new(user: Value, mut after: Vec<Value>) -> Span {
        let end = (0..after.len()).find_map(|i| {
            let end = turn_end(&after[i], after[i + 1..].iter())?;
            after.truncate(i + 1);
            Some(end)
        });
        Span { user, after, end }
    }

    /// The last row is an aborted step and nothing tells yet whether the execution went on.
    pub fn undecided_abort(&self) -> bool {
        self.end.is_none() && self.after.last().is_some_and(aborted)
    }

    /// End the turn at its trailing aborted step: nothing runs in the session any more.
    pub fn end_at_abort(&mut self) {
        if self.undecided_abort() {
            self.end = Some(End::Aborted);
        }
    }

    /// The turn, once it ended.
    pub fn turn(&self, session_id: &str) -> Option<model::Turn> {
        let last = self.after.last()?;
        let (status, ended_at, basis) = match self.end.as_ref()? {
            End::Idle => (
                match last["outcome"].as_str() {
                    Some("succeeded") => TurnStatus::Completed,
                    Some("failed") => TurnStatus::Failed,
                    Some("interrupted") => TurnStatus::Interrupted,
                    _ => TurnStatus::Unknown,
                },
                last["time"]["created"].as_i64(),
                "history: the idle row after the message",
            ),
            End::Answered => (
                TurnStatus::Completed,
                last["time"]["completed"].as_i64(),
                "history: the reply ended before the next prompt was delivered",
            ),
            End::Aborted => (
                TurnStatus::Interrupted,
                last["time"]["completed"].as_i64(),
                "history: an interrupted step with no idle row after it",
            ),
        };
        // Joined inputs share the reply to the last one. A restart or the output limit can
        // split the reply across steps; a failed or interrupted turn can end in partial text.
        let last_input = self.after.iter().rposition(input);
        let batch = &self.after[last_input.map_or(0, |i| i + 1)..];
        let assistants = batch.iter().filter(|r| r["type"] == "assistant");
        let mut replies: Vec<&str> = batch
            .iter()
            .enumerate()
            .filter_map(|(i, r)| reply(r, &batch[i + 1..]))
            .collect();
        let last_text = assistants.clone().rev().find_map(|r| texts(r).last());
        if (replies.is_empty() || status != TurnStatus::Completed)
            && replies.last().copied() != last_text
        {
            replies.extend(last_text);
        }
        let final_text = (!replies.is_empty()).then(|| replies.join("\n\n"));
        // A successful restart can leave an aborted step in history. A failure can
        // have only an idle row (docs/agents/opencode.md#sending-and-turn-end).
        let error = match status {
            TurnStatus::Completed => None,
            _ => error(last)
                .or_else(|| assistants.rev().find_map(error))
                .cloned(),
        };
        Some(model::Turn {
            handle: handle(session_id),
            turn_id: id(&self.user).into(),
            status,
            error,
            final_text,
            duration_ms: match (self.user["time"]["created"].as_i64(), ended_at) {
                (Some(s), Some(e)) => Some(e - s),
                _ => None,
            },
            basis: Some(basis.into()),
        })
    }
}

/// Find the user message `msg_id` in history (newest pages first) and what followed it.
pub async fn find_span(svc: &Service, session_id: &str, msg_id: &str) -> Result<Option<Span>> {
    let mut cursor: Option<String> = None;
    let mut newer: Vec<Value> = Vec::new(); // newest first
    for _ in 0..SPAN_PAGES {
        let (rows, next) = svc.history(session_id, cursor.as_deref()).await?;
        if rows.is_empty() {
            return Ok(None);
        }
        for row in rows {
            if id(&row) == msg_id {
                return Ok(Some(Span::new(row, newer.into_iter().rev().collect())));
            }
            newer.push(row);
        }
        match next {
            Some(c) => cursor = Some(c),
            None => return Ok(None),
        }
    }
    Ok(None)
}

/// The id of the user message that started the turn containing the user message
/// `msg_id`, for `stop` (docs/agents/opencode.md#sending-and-turn-end). `None` when
/// something else started it, or when its start lies beyond `SPAN_PAGES`.
pub async fn turn_start(svc: &Service, session_id: &str, msg_id: &str) -> Result<Option<String>> {
    let mut rows: Vec<Value> = Vec::new(); // newest first
    let mut cursor: Option<String> = None;
    for _ in 0..SPAN_PAGES {
        let (page, next) = svc.history(session_id, cursor.as_deref()).await?;
        let whole = page.is_empty() || next.is_none();
        rows.extend(page);
        if let Some(turn) = current_turn(&rows, whole) {
            return Ok(starter(turn, msg_id)?.map(String::from));
        }
        match next {
            Some(c) => cursor = Some(c),
            None => break,
        }
    }
    Ok(None)
}

/// The running turn, newest first. A page may end between a reply and the next prompt.
/// Keep reading until we see the boundary or reach the start of history.
fn current_turn(rows: &[Value], whole: bool) -> Option<&[Value]> {
    let before = (0..rows.len()).find(|&i| turn_end(&rows[i], rows[..i].iter().rev()).is_some());
    match before {
        Some(i) => Some(&rows[..i]),
        None => whole.then_some(rows),
    }
}

/// For stop, the named message must still be in this turn, and its first input must be
/// a user message. A fork notice or a reminder does not count. A shutdown can leave an ambiguous
/// aborted step without an idle row, unless a resume notice shows that the turn went on
/// (docs/agents/opencode.md#limitations).
fn starter<'a>(turn: &'a [Value], msg_id: &str) -> Result<Option<&'a str>> {
    if !turn.iter().any(|r| id(r) == msg_id && r["type"] == "user") {
        return Ok(None);
    }
    let kind = |r: &Value, kinds: &[&str]| r["type"].as_str().is_some_and(|k| kinds.contains(&k));
    let cut_short = (1..turn.len()).any(|step| {
        aborted(&turn[step])
            && !resumed(turn[..step].iter().rev())
            && turn[..step].iter().any(|r| kind(r, &["user", "synthetic"]))
    });
    if cut_short {
        return Err(Error::new(
            ErrorCode::Precondition,
            "an interrupted step in this session is followed by another message, so history does not show whether one turn or two ran since; stop does not interrupt what may be another turn",
        ));
    }
    let start = turn
        .iter()
        .rfind(|r| kind(r, &["user", "synthetic", "assistant"]) && !fork_notice(r) && !reminder(r));
    Ok(start.filter(|r| r["type"] == "user").map(id))
}

/// The turn in force before the fetched rows, as `messages` carries it: none when they start
/// with a user message or are all of history. Otherwise history is walked back to the newest
/// user message, whose turn it is, or to the newest `idle`, after which the first `synthetic`
/// row opened the turn, if any. `None` when neither lies within `SPAN_PAGES`.
pub async fn turn_before(
    svc: &Service,
    session_id: &str,
    history: &RemoteHistory,
) -> Result<Option<String>> {
    let (Some(oldest), Some(older)) = (history.records().first(), history.older()) else {
        return Ok(None);
    };
    if oldest["type"] == "user" {
        return Ok(None);
    }
    let mut rows: Vec<Value> = Vec::new(); // newest first
    let mut cursor = older.to_owned();
    for _ in 0..SPAN_PAGES {
        let (page, next) = svc.history(session_id, Some(&cursor)).await?;
        let whole = page.is_empty() || next.is_none();
        rows.extend(page);
        let (turn, decided) = turn_behind(&rows);
        if decided || whole {
            return Ok(turn);
        }
        match next {
            Some(c) => cursor = c,
            None => break,
        }
    }
    Ok(None)
}

/// The turn `messages` leaves in force after `rows` (newest first), and whether the rows
/// reach back to a user message or an `idle`; when they do not, the turn holds only if they
/// start history.
fn turn_behind(rows: &[Value]) -> (Option<String>, bool) {
    // The oldest synthetic row since the last idle, the one that opened the execution.
    let mut opened = None;
    for row in rows {
        match row["type"].as_str() {
            Some("user") => return (Some(id(row).into()), true),
            Some("idle") => return (opened, true),
            Some("synthetic") if !reminder(row) => opened = Some(id(row).into()),
            _ => {}
        }
    }
    (opened, false)
}

fn timestamp(ms: Option<i64>) -> Option<String> {
    ms.and_then(|ms| jiff::Timestamp::from_millisecond(ms).ok())
        .map(|t| t.to_string())
}

/// Background commands can put a whole build log in one row. Keep its first and last
/// 1,024 characters, the job header and the end of the output; agent replies remain intact.
fn synthetic_text(row: &Value, text: &str) -> String {
    const EDGE: usize = 1024;
    if matches!(
        row["metadata"]["source"].as_str(),
        Some("shell" | "codemode")
    ) {
        let mut chars = text.char_indices();
        if let Some((head, _)) = chars.nth(EDGE)
            && let Some((tail, _)) = chars.nth_back(EDGE - 1)
        {
            return format!(
                "[synthetic] {}\n… (shortened; agent-talk read --all --raw prints it whole) …\n{}",
                &text[..head],
                &text[tail..]
            );
        }
    }
    format!("[synthetic] {text}")
}

/// The messages of history rows, oldest first, each with the index of its row; `turn` is
/// the turn in force before the first row (`turn_before`). The caller fills in prompt senders.
///
/// A user message starts a turn. So does a `synthetic` row that opens an execution, after an
/// `idle` or at the start of history: a background result, which no agent-talk message
/// started (docs/agents/opencode.md#sending-and-turn-end). One inside an execution (a
/// restart notice, a result delivered while the execution ran) belongs to its turn. A reminder
/// ahead of the row that opens the turn belongs to none.
pub fn messages(rows: &[Value], mut turn: Option<String>) -> Vec<(usize, Message)> {
    let mut out = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        let kind = row["type"].as_str().unwrap_or_default();
        let id = id(row);
        match kind {
            "user" => turn = Some(id.into()),
            "synthetic" if turn.is_none() && !reminder(row) => turn = Some(id.into()),
            "idle" => turn = None,
            _ => {}
        }
        let turn_id = turn.clone().unwrap_or_default();
        let mut push = |item_id: String, role, phase, text: String, timestamp| {
            let turn_id = turn_id.clone();
            out.push((
                i,
                Message {
                    turn_id,
                    item_id,
                    role,
                    phase,
                    text,
                    from: (kind == "synthetic").then_some(model::Caller::RUNTIME),
                    timestamp,
                },
            ));
        };
        let text = row["text"].as_str().unwrap_or_default();
        let created = timestamp(row["time"]["created"].as_i64());
        match kind {
            "user" => push(id.into(), Role::User, Phase::Prompt, text.into(), created),
            "synthetic" => push(
                id.into(),
                Role::User,
                Phase::Other,
                synthetic_text(row, text),
                created,
            ),
            "assistant" => {
                let at = timestamp(row["time"]["completed"].as_i64()).or(created);
                let reply = reply_part(row, &rows[i + 1..]);
                for (p, part) in parts(row).iter().enumerate() {
                    let (phase, text) = match part["type"].as_str() {
                        Some("text") => (
                            if Some(p) == reply {
                                Phase::Final
                            } else {
                                Phase::Commentary
                            },
                            part["text"].as_str().unwrap_or_default().into(),
                        ),
                        // The input cut like the other adapters' tool summaries; `--raw`
                        // keeps it whole.
                        Some("tool") => (
                            Phase::Other,
                            format!(
                                "[tool {}] {} {}",
                                or_unknown(&part["name"]),
                                or_unknown(&part["state"]["status"]),
                                first_line(&part["state"]["input"].to_string(), 120)
                            ),
                        ),
                        _ => continue,
                    };
                    push(
                        format!("{id}#{p}"),
                        Role::Assistant,
                        phase,
                        text,
                        at.clone(),
                    );
                }
                if let Some(e) = error(row) {
                    push(
                        format!("{id}#error"),
                        Role::Assistant,
                        Phase::Other,
                        format!("[error] {e}"),
                        at,
                    );
                }
            }
            _ => {}
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Shapes observed on opencode 2.0.22.
    #[test]
    fn span_turn_from_history() {
        let user = json!({"id":"msg_u","time":{"created":1000},"text":"reply one","type":"user"});
        let assistant = json!({"id":"msg_a","time":{"created":1200,"completed":1900},"type":"assistant",
            "agent":"build","model":{"id":"m","providerID":"p"},"content":[{"type":"text","text":"one"}],"finish":"stop"});
        let idle =
            json!({"id":"msg_i","time":{"created":2000},"type":"idle","outcome":"succeeded"});
        // Rows of a later execution are not part of the turn.
        let later = json!({"id":"msg_u2","time":{"created":5000},"text":"two","type":"user"});
        let span = Span::new(user.clone(), vec![assistant.clone(), idle, later.clone()]);
        let t = span.turn("ses_x").unwrap();
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("one"));
        assert_eq!(t.duration_ms, Some(1000));
        assert_eq!(t.handle, "opencode:ses_x");
        assert_eq!(t.turn_id, "msg_u");

        // A user interrupt: aborted step, then its own idle.
        let interrupted = json!({"id":"msg_b","time":{"created":1200,"completed":1900},"type":"assistant","agent":"build",
            "model":{"id":"m","providerID":"p"},"finish":"error","error":{"type":"aborted","message":"Step interrupted"},
            "content":[{"type":"tool","id":"call_1","name":"shell","state":{"status":"error","input":{"command":"sleep 25"}}}]});
        let idle_interrupted =
            json!({"id":"msg_j","time":{"created":3000},"type":"idle","outcome":"interrupted"});
        let span = Span::new(user.clone(), vec![interrupted.clone(), idle_interrupted]);
        let t = span.turn("ses_x").unwrap();
        assert_eq!(t.status, TurnStatus::Interrupted);
        assert_eq!(t.final_text, None);
        assert_eq!(t.error.unwrap()["type"], "aborted");
        assert_eq!(t.duration_ms, Some(2000));

        // A failed execution (2.2.7, an unknown model): no assistant row, the error on idle.
        let idle_failed = json!({"id":"msg_f","time":{"created":1500},"type":"idle","outcome":"failed",
            "error":{"type":"provider.no-route","message":"Model unavailable: deepseek/no-such-model"}});
        let t = Span::new(user.clone(), vec![idle_failed])
            .turn("ses_x")
            .unwrap();
        assert_eq!(t.status, TurnStatus::Failed);
        assert_eq!(t.error.unwrap()["type"], "provider.no-route");

        // A shutdown-reason interrupt (docs/agents/opencode.md#sending-and-turn-end): no
        // idle; the next execution's rows must not become this turn's reply.
        let idle_later =
            json!({"id":"msg_k","time":{"created":6000},"type":"idle","outcome":"succeeded"});
        let span = Span::new(
            user.clone(),
            vec![
                interrupted.clone(),
                later,
                assistant.clone(),
                idle_later.clone(),
            ],
        );
        let t = span.turn("ses_x").unwrap();
        assert_eq!(t.status, TurnStatus::Interrupted);
        assert_eq!(t.final_text, None);
        assert_eq!(t.duration_ms, Some(900));
        assert_eq!(span.after.len(), 1);

        // Resumed after a service restart: the turn goes on.
        let restart = json!({"id":"msg_s","type":"synthetic","text":"The server restarted…","metadata":{"notice":"restart"}});
        let span = Span::new(user.clone(), vec![interrupted.clone(), restart.clone()]);
        assert!(!span.undecided_abort() && span.turn("ses_x").is_none());
        let resumed = Span::new(
            user.clone(),
            vec![interrupted.clone(), restart, assistant, idle_later],
        )
        .turn("ses_x")
        .unwrap();
        assert_eq!(resumed.status, TurnStatus::Completed);
        assert_eq!(resumed.final_text.as_deref(), Some("one"));
        assert!(resumed.error.is_none());

        // Nothing after the aborted step yet: undecided until nothing runs any more.
        let mut span = Span::new(user, vec![interrupted]);
        assert!(span.undecided_abort());
        span.end_at_abort();
        assert_eq!(span.turn("ses_x").unwrap().status, TurnStatus::Interrupted);
    }

    /// A queued prompt starts its own turn. A steer can join somebody else's.
    #[test]
    fn turn_start_is_its_oldest_input() {
        /// The starter's id; `-` when it is nobody's message, `?` when the rows do not
        /// reach it.
        fn start<'a>(rows: &'a [Value], msg: &str, whole: bool) -> &'a str {
            match current_turn(rows, whole) {
                Some(rows) => starter(rows, msg).unwrap().unwrap_or("-"),
                None => "?",
            }
        }
        let row = |id: &str, kind: &str| json!({"id": id, "type": kind});
        let aborted = json!({"id":"msg_x","type":"assistant","error":{"type":"aborted"}});
        // Newest first: the steer joined the first turn, the queued message got its own.
        let rows = [
            row("queued", "user"),
            json!({"type":"assistant","finish":"stop"}),
            row("steer", "user"),
            row("step", "assistant"),
            row("switched", "model-switched"),
            row("own", "user"),
            row("idle", "idle"),
            row("older", "user"),
        ];
        assert_eq!(start(&rows, "queued", false), "queued");
        assert_eq!(start(&rows[2..], "steer", false), "own");
        assert_eq!(start(&rows[2..], "own", false), "own");
        assert_eq!(start(&rows, "own", false), "-");
        assert_eq!(start(&rows[2..6], "steer", false), "?");
        assert_eq!(start(&rows[2..6], "steer", true), "own");
        assert_eq!(start(&rows, "absent", true), "-");
        assert_eq!(start(&rows, "idle", true), "-");

        // An execution that a service-written row started is nobody's message.
        let rows = [
            row("steer", "user"),
            row("notice", "synthetic"),
            row("idle", "idle"),
        ];
        assert_eq!(start(&rows, "steer", false), "-");
        // A fork's notice waits for the first prompt, which starts the turn.
        let rows = [
            row("first", "user"),
            row("msg_fork_notice_ses_x", "synthetic"),
            row("idle", "idle"),
        ];
        assert_eq!(start(&rows, "first", false), "first");

        // So does the first prompt after a plugin's reminder; a background result behind one
        // still opens the turn.
        let reminder =
            json!({"id":"goal","type":"synthetic","metadata":{"source":"goal","reminder":true}});
        let rows = [row("own", "user"), reminder.clone(), row("idle", "idle")];
        assert_eq!(start(&rows, "own", false), "own");
        let rows = [
            row("steer", "user"),
            row("result", "synthetic"),
            reminder,
            row("idle", "idle"),
        ];
        assert_eq!(start(&rows, "steer", false), "-");

        // A `shutdown` interrupt ends an execution without an `idle`: the aborted step
        // directly before a user message bounds the next one.
        let rows = [row("next", "user"), aborted.clone(), row("own", "user")];
        assert_eq!(start(&rows, "next", false), "next");
        // With anything else between, the step may have ended the execution or not, and
        // neither message proves who started what runs now.
        for between in ["model-switched", "synthetic", "assistant"] {
            let rows = [
                row("next", "user"),
                row("between", between),
                aborted.clone(),
                row("own", "user"),
            ];
            for msg in ["next", "own"] {
                assert!(starter(current_turn(&rows, true).unwrap(), msg).is_err());
            }
        }
        // The service's notice shows that the turn went on, also behind a setting changed while
        // the step ran.
        for notice in ["restart", "reload"] {
            let rows = [
                row("steer", "user"),
                json!({"id":"notice","type":"synthetic","metadata":{"notice":notice}}),
                row("switched", "model-switched"),
                aborted.clone(),
                row("own", "user"),
            ];
            assert_eq!(start(&rows, "steer", true), "own");
        }
        // An aborted step with no input after it is the running execution's own.
        let rows = [row("more", "assistant"), aborted, row("own", "user")];
        assert_eq!(start(&rows, "own", true), "own");
    }

    /// `wait` reports as the final reply what `read` marks `final`: the last text part of
    /// the last step that stopped, not every text of that step.
    #[test]
    fn wait_and_read_agree_on_the_reply() {
        let page = [
            json!({"id":"msg_u","time":{"created":1},"text":"two","type":"user"}),
            json!({"id":"msg_a1","time":{"created":2,"completed":3},"type":"assistant","finish":"stop",
                "content":[{"type":"text","text":"working"},{"type":"tool","name":"shell","state":{"status":"completed"}},{"type":"text","text":"two"}]}),
            json!({"id":"msg_a2","time":{"created":4,"completed":5},"type":"assistant","finish":"stop",
                "content":[{"type":"reasoning","text":"done"}]}),
            json!({"id":"msg_i","time":{"created":6},"type":"idle","outcome":"succeeded"}),
        ];
        let finals: Vec<String> = messages(&page, None)
            .into_iter()
            .filter(|(_, m)| m.phase == Phase::Final)
            .map(|(_, m)| m.text)
            .collect();
        let span = Span::new(page[0].clone(), page[1..].to_vec());
        let t = span.turn("ses_x").unwrap();
        assert_eq!(finals, ["two"]);
        assert_eq!(t.final_text.as_deref(), Some("two"));

        // Interrupted before any step stopped: no final message, the last text instead.
        let cut = json!({"id":"msg_b","time":{"created":2,"completed":3},"type":"assistant","finish":"error",
            "error":{"type":"aborted"},"content":[{"type":"text","text":"first"},{"type":"text","text":"second"}]});
        let idle = json!({"id":"msg_j","time":{"created":4},"type":"idle","outcome":"interrupted"});
        let span = Span::new(page[0].clone(), vec![cut, idle]);
        assert_eq!(
            span.turn("ses_x").unwrap().final_text.as_deref(),
            Some("second")
        );
    }

    /// A service restart cut the reply step off after its text streamed; the resumed turn
    /// added a short follow-up. Order and texts (shortened) from a real session (opencode
    /// 2.4.x, 2026-11-30), the cut step closed as the source of dev-1615 does.
    #[test]
    fn a_reply_cut_off_by_a_restart_is_part_of_the_answer() {
        let rows = [
            json!({"id":"msg_u","time":{"created":1},"type":"user","text":"review this"}),
            json!({"id":"msg_a1","time":{"created":2,"completed":3},"type":"assistant","finish":"tool-calls",
                "content":[{"type":"text","text":"Looking."},{"type":"tool","name":"execute","state":{"status":"completed","input":{"code":"x"}}}]}),
            json!({"id":"msg_a2","time":{"created":4,"firstToken":5,"streamed":6,"completed":9},"type":"assistant","finish":"error",
                "error":{"type":"aborted","message":"Step interrupted"},
                "content":[{"type":"reasoning","text":"**Refining**"},{"type":"text","text":"The full review."}]}),
            json!({"id":"msg_s","time":{"created":7},"type":"synthetic","metadata":{"notice":"restart"},
                "text":"The server restarted while you were working. Continue from where you left off without repeating completed work."}),
            json!({"id":"msg_y","time":{"created":8},"type":"system","metadata":{"notice":"instructions"},"text":"The Code Mode tool catalog has changed."}),
            json!({"id":"msg_r","time":{"created":8},"type":"synthetic","metadata":{"openai.persistent-reminder":{"clock":1}},"text":"The time is 08:39."}),
            json!({"id":"msg_a3","time":{"created":8,"completed":10},"type":"assistant","finish":"stop",
                "content":[{"type":"reasoning","text":""},{"type":"text","text":"My recommendation stands."}]}),
            json!({"id":"msg_i","time":{"created":11},"type":"idle","outcome":"succeeded"}),
        ];
        let finals: Vec<String> = messages(&rows, None)
            .into_iter()
            .filter(|(_, m)| m.phase == Phase::Final)
            .map(|(_, m)| m.text)
            .collect();
        assert_eq!(finals, ["The full review.", "My recommendation stands."]);
        let t = Span::new(rows[0].clone(), rows[1..].to_vec())
            .turn("ses_x")
            .unwrap();
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(
            t.final_text.as_deref(),
            Some("The full review.\n\nMy recommendation stands.")
        );

        // Text the step went on from to a tool call is not the answer.
        let mut cut = rows[2].clone();
        let tool = json!({"type":"tool","name":"shell","state":{"status":"error"}});
        cut["content"].as_array_mut().unwrap().push(tool);
        assert_eq!(reply_part(&cut, &rows[3..]), None);
    }

    /// The service asks the model to go on when a step reaches the output limit or shows nothing.
    /// A setting changed while a step ran stands before the request. Rows as the source of
    /// dev-1625 writes them.
    #[test]
    fn a_reply_cut_off_at_the_output_limit_is_part_of_the_answer() {
        let mut rows = [
            json!({"id":"msg_u","type":"user","text":"explain"}),
            json!({"id":"msg_a1","type":"assistant","finish":"length","content":[{"type":"text","text":"Part one"}]}),
            json!({"id":"msg_m","type":"model-switched"}),
            json!({"id":"msg_s1","type":"synthetic","text":"Your last response hit the output token limit (stop reason: length). Do not apologize, recap, or repeat yourself."}),
            json!({"id":"msg_e","type":"assistant","finish":"stop","content":[{"type":"reasoning","text":"…"}]}),
            json!({"id":"msg_s2","type":"synthetic","text":"Your previous response had no visible output. Continue and produce a visible response."}),
            json!({"id":"msg_a2","type":"assistant","finish":"stop","content":[{"type":"text","text":"Part two"}]}),
            json!({"id":"msg_i","type":"idle","outcome":"succeeded"}),
        ];
        let reply = |rows: &[Value]| {
            Span::new(rows[0].clone(), rows[1..].to_vec())
                .turn("ses_x")
                .unwrap()
                .final_text
        };
        assert_eq!(reply(&rows).as_deref(), Some("Part one\n\nPart two"));

        // Interrupted while it went on: the partial text follows what it had replied.
        rows[6]["finish"] = json!("error");
        rows[6]["error"] = json!({"type": "aborted"});
        rows[7]["outcome"] = json!("interrupted");
        assert_eq!(reply(&rows).as_deref(), Some("Part one\n\nPart two"));
    }

    /// A steer delivered after a tool step joins the outstanding prompt.
    #[test]
    fn joined_messages_share_the_last_reply() {
        let rows = [
            json!({"id":"msg_u1","type":"user","text":"count"}),
            json!({"id":"msg_a1","type":"assistant","finish":"tool-calls","content":[{"type":"text","text":"1 2 3"}]}),
            json!({"id":"msg_u2","type":"user","text":"steered"}),
            json!({"id":"msg_a2","type":"assistant","finish":"stop","content":[{"type":"text","text":"steered"}]}),
            json!({"id":"msg_i","type":"idle","outcome":"succeeded"}),
        ];
        for at in [0, 2] {
            let t = Span::new(rows[at].clone(), rows[at + 1..].to_vec())
                .turn("ses_x")
                .unwrap();
            assert_eq!(t.final_text.as_deref(), Some("steered"));
        }

        // An execution that fails before answering its last input answers neither message
        // with the reply to the first.
        let failed = json!({"id":"msg_i","type":"idle","outcome":"failed","error":{"type":"provider.no-route"}});
        let rows = [rows[0].clone(), rows[1].clone(), rows[2].clone(), failed];
        for at in [0, 2] {
            let t = Span::new(rows[at].clone(), rows[at + 1..].to_vec())
                .turn("ses_x")
                .unwrap();
            assert_eq!(t.status, TurnStatus::Failed);
            assert_eq!(t.final_text, None);
        }
    }

    /// OpenCode delivers a queued message after the first reply, before the shared idle.
    #[test]
    fn a_later_prompt_cannot_replace_a_finished_reply() {
        let user = json!({"type":"user","id":"first","time":{"created":10}});
        let reply = json!({"type":"assistant","finish":"stop","time":{"completed":40},
            "content":[{"type":"text","text":"first answer"}]});
        let queued = json!({"type":"user","id":"second"});
        let mut after = vec![reply, queued.clone()];
        let first = |rows: &[Value]| Span::new(user.clone(), rows.to_vec()).turn("s").unwrap();
        let t = first(&after);
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.duration_ms, Some(30));
        assert_eq!(t.final_text.as_deref(), Some("first answer"));

        after.push(json!({"type":"idle","outcome":"failed","error":{"type":"provider.no-route"}}));
        assert_eq!(first(&after).status, TurnStatus::Completed);
        assert!(first(&after).error.is_none());
        let second = Span::new(queued, after[2..].to_vec()).turn("s").unwrap();
        assert_eq!(second.status, TurnStatus::Failed);
        assert!(second.final_text.is_none());
    }

    /// A settings change can reach history while the previous reply is streaming, and a
    /// plugin's reminder before the next prompt.
    #[test]
    fn settings_between_a_reply_and_a_prompt_keep_their_turns_separate() {
        let first = json!({"type":"user","id":"first"});
        let reply =
            json!({"type":"assistant","finish":"stop","content":[{"type":"text","text":"one"}]});
        let second = json!({"type":"user","id":"second"});
        let mut rows = vec![
            reply,
            json!({"type":"model-switched"}),
            json!({"type":"system"}),
            json!({"type":"synthetic","metadata":{"openai.persistent-reminder":{"clock":1}}}),
        ];
        assert!(Span::new(first.clone(), rows.clone()).turn("s").is_none());
        rows.push(second);
        let t = Span::new(first.clone(), rows.clone()).turn("s").unwrap();
        assert_eq!(t.final_text.as_deref(), Some("one"));

        rows.reverse();
        assert!(current_turn(&rows[..4], false).is_none());
        rows.push(first);
        let turn = current_turn(&rows, false).unwrap();
        assert_eq!(starter(turn, "second").unwrap(), Some("second"));
        assert_eq!(starter(turn, "first").unwrap(), None);
    }

    /// A background result opens an execution of its own after the turn that started the
    /// work ended: it is a turn of its own, in `read` and for `wait`. Shapes from a real
    /// session (opencode 2.4.3, 2026-12-01), texts shortened.
    #[test]
    fn a_background_result_is_a_turn_of_its_own() {
        let rows = [
            json!({"id":"msg_u","type":"user","text":"start a subagent"}),
            json!({"id":"msg_a1","type":"assistant","finish":"tool-calls","content":[{"type":"tool","name":"subagent","state":{"status":"completed"}}]}),
            json!({"id":"msg_a2","type":"assistant","finish":"stop","content":[{"type":"text","text":"Launched; I will report back."}]}),
            json!({"id":"msg_i1","type":"idle","outcome":"succeeded"}),
            json!({"id":"msg_r","type":"synthetic","metadata":{"openai.persistent-reminder":{"clock":1}},"text":"The time is 08:39."}),
            json!({"id":"msg_bg","type":"synthetic","metadata":{"source":"subagent"},"text":"<background-result kind=\"subagent\">KIWI</background-result>"}),
            json!({"id":"msg_a3","type":"assistant","finish":"stop","content":[{"type":"text","text":"KIWI"}]}),
            json!({"id":"msg_i2","type":"idle","outcome":"succeeded"}),
            json!({"id":"msg_u2","type":"user","text":"more"}),
            json!({"id":"msg_s","type":"synthetic","metadata":{"notice":"restart"},"text":"The server restarted…"}),
        ];
        let turns: Vec<(String, String)> = messages(&rows, None)
            .into_iter()
            .map(|(_, m)| (m.item_id, m.turn_id))
            .collect();
        let turn = |item: &str| &turns.iter().find(|(i, _)| i == item).unwrap().1;
        assert_eq!(turn("msg_a2#0"), "msg_u");
        assert_eq!(turn("msg_r"), "");
        assert_eq!(turn("msg_bg"), "msg_bg");
        assert_eq!(turn("msg_a3#0"), "msg_bg");
        // A restart notice inside an execution keeps its turn.
        assert_eq!(turn("msg_s"), "msg_u2");

        let reply = |at: usize| {
            Span::new(rows[at].clone(), rows[at + 1..].to_vec())
                .turn("ses_x")
                .unwrap()
                .final_text
        };
        assert_eq!(reply(0).as_deref(), Some("Launched; I will report back."));
        assert_eq!(reply(5).as_deref(), Some("KIWI"));

        // A page that starts anywhere carries the turn `messages` gives the whole history.
        let whole = messages(&rows, None);
        for k in 1..rows.len() {
            let older: Vec<Value> = rows[..k].iter().rev().cloned().collect();
            let (before, _) = turn_behind(&older);
            let page: Vec<(usize, String)> = messages(&rows[k..], before)
                .into_iter()
                .map(|(i, m)| (i + k, m.turn_id))
                .collect();
            let expected: Vec<(usize, String)> = whole
                .iter()
                .filter(|(i, _)| *i >= k)
                .map(|(i, m)| (*i, m.turn_id.clone()))
                .collect();
            assert_eq!(page, expected, "page from row {k}");
        }
        // Rows that reach neither a user message nor an idle do not tell.
        assert!(!turn_behind(&[rows[6].clone(), rows[5].clone()]).1);
    }

    #[test]
    fn messages_group_by_user_message_and_phase() {
        let page = [
            json!({"id":"msg_u1","time":{"created":1},"text":"slow","type":"user"}),
            json!({"id":"msg_a1","time":{"created":2,"completed":3},"type":"assistant","agent":"build","model":{"id":"m","providerID":"p"},
                "finish":"tool-calls","content":[{"type":"reasoning","text":"hmm"},{"type":"tool","name":"shell","state":{"status":"completed","input":{"command":"sleep 1"}}}]}),
            json!({"id":"msg_u2","time":{"created":4},"text":"two","type":"user"}),
            json!({"id":"msg_a2","time":{"created":5,"completed":6},"type":"assistant","agent":"build","model":{"id":"m","providerID":"p"},
                "finish":"stop","content":[{"type":"text","text":"working"},{"type":"text","text":"two"}]}),
            json!({"id":"msg_i","time":{"created":7},"type":"idle","outcome":"succeeded"}),
        ];
        let m = messages(&page, None);
        let brief: Vec<(&str, &str, &str, &str)> = m
            .iter()
            .map(|(_, m)| {
                (
                    m.turn_id.as_str(),
                    m.role.as_str(),
                    m.phase.as_str(),
                    m.text.as_str(),
                )
            })
            .collect();
        assert_eq!(
            brief,
            vec![
                ("msg_u1", "user", "prompt", "slow"),
                (
                    "msg_u1",
                    "assistant",
                    "other",
                    "[tool shell] completed {\"command\":\"sleep 1\"}"
                ),
                ("msg_u2", "user", "prompt", "two"),
                ("msg_u2", "assistant", "commentary", "working"),
                ("msg_u2", "assistant", "final", "two"),
            ]
        );
        assert_eq!(m[1].1.item_id, "msg_a1#1");
        // A page starting mid-turn takes the turn id handed in.
        let m = messages(&page[1..2], Some("msg_u0".into()));
        assert_eq!(m[0].1.turn_id, "msg_u0");
        // An empty tool name or status is unknown.
        let tool = json!({"id":"msg_a","type":"assistant","content":[{"type":"tool","name":"","state":{"status":""}}]});
        assert_eq!(messages(&[tool], None)[0].1.text, "[tool ?] ? null");
        // A long input, such as a whole file to write, is cut.
        let content = "x".repeat(500);
        let write = json!({"id":"msg_w","type":"assistant","content":[{"type":"tool","name":"write",
            "state":{"status":"completed","input":{"path":"a.txt","content":content}}}]});
        let text = &messages(&[write], None)[0].1.text;
        assert!(text.starts_with("[tool write] completed {\"content\":\"xxx"));
        assert!(text.ends_with('…') && text.chars().count() < 160, "{text}");
    }

    #[test]
    fn long_background_output_keeps_both_ends_without_cutting_agent_replies() {
        let text = format!("job started\n{}\nexit 1", "界".repeat(50_000));
        let row = |source| json!({"type":"synthetic","metadata":{"source":source},"text":text});
        let rows = [row("shell"), row("codemode"), row("subagent")];
        let messages = messages(&rows, None);
        for (_, m) in &messages[..2] {
            assert_eq!(m.from, Some(model::Caller::RUNTIME));
            assert!(m.text.starts_with("[synthetic] job started"));
            assert!(m.text.ends_with("exit 1"));
            assert!(m.text.chars().count() < 2200);
        }
        assert!(messages[2].1.text.ends_with(&text));
    }

    /// A field of an unexpected type reads as absent; it does not hide its row, so the
    /// user message is still found and its reply still read.
    #[test]
    fn odd_fields_keep_their_rows() {
        let page = [
            json!({"id":"msg_u","time":{"created":1.5},"text":"go","type":"user"}),
            json!({"id":"msg_a1","time":{"created":2},"type":"assistant","finish":5,
                "content":[{"type":"text","text":7},{"type":"tool","name":"shell","state":"odd"}]}),
            json!({"id":"msg_a2","time":{"created":3,"completed":"4"},"type":"assistant","finish":"stop",
                "content":[{"type":"text","text":"done"}]}),
            json!({"id":"msg_i","time":{"created":5},"type":"idle","outcome":"succeeded"}),
        ];
        let brief: Vec<(String, &str, String)> = messages(&page, None)
            .into_iter()
            .map(|(_, m)| (m.item_id, m.phase.as_str(), m.text))
            .collect();
        assert_eq!(
            brief,
            [
                ("msg_u".into(), "prompt", "go".into()),
                ("msg_a1#0".into(), "commentary", String::new()),
                ("msg_a1#1".into(), "other", "[tool shell] ? null".into()),
                ("msg_a2#0".into(), "final", "done".into()),
            ]
        );
        let t = Span::new(page[0].clone(), page[1..].to_vec())
            .turn("ses_x")
            .unwrap();
        assert_eq!(t.turn_id, "msg_u");
        assert_eq!(t.status, TurnStatus::Completed);
        assert_eq!(t.final_text.as_deref(), Some("done"));
        assert_eq!(t.duration_ms, None);
    }
}
