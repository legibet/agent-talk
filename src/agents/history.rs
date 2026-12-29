//! Paging a session's history for `read` (docs/behaviour.md#reading-and-waiting): the query,
//! the page, and how a page is cut out of an agent's records.

use crate::model::{Error, ErrorCode, Message, Page, Phase, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// What `read` returns: the newest `limit` messages, or the newest before the page a
/// previous read's `next_cursor` names.
pub struct ReadQuery {
    pub limit: usize,
    /// The cursor a previous read returned: an item id, or a `Boundary` for Codex and
    /// OpenCode.
    pub cursor: Option<String>,
    /// Every message; the default is prompts and final replies.
    pub all: bool,
}

impl ReadQuery {
    pub fn shows(&self, m: &Message) -> bool {
        self.all || matches!(m.phase, Phase::Prompt | Phase::Final)
    }
}

pub struct ReadPage {
    pub messages: Page<Message>,
    /// The agent's raw records covering the same span (Codex turns, Claude and Antigravity
    /// transcript lines, Grok `updates.jsonl` lines, OpenCode message rows, pi session
    /// entries), for `--raw`.
    pub raw: Vec<Value>,
}

/// One page cut out of a history whose messages are tagged with the index of the record
/// they came from, oldest first.
pub struct Cut {
    pub messages: Vec<(usize, Message)>,
    /// The records the page spans: from the first kept message's record through the
    /// cursor's record or the newest kept message's, whichever is later, else to the end.
    pub records: std::ops::Range<usize>,
    /// Shown messages exist before the page.
    pub more: bool,
}

impl Cut {
    /// The page `q` asks for out of a history read whole (a file or a database), ending before
    /// the item its cursor names. `records` is the number of records the messages came from.
    pub fn local(q: &ReadQuery, messages: Vec<(usize, Message)>, records: usize) -> Result<Cut> {
        cut(q, q.cursor.as_deref(), messages, records, false)
    }

    /// The message the next page ends before, when there is a next page.
    fn cursor_item(&self) -> Option<&(usize, Message)> {
        self.more.then(|| self.messages.first()).flatten()
    }

    /// The page of a local history, with `raw` the agent's records of `self.records`; its
    /// cursor is the id of the item the page starts with.
    pub fn into_page(self, raw: Vec<Value>) -> ReadPage {
        ReadPage {
            messages: Page {
                next_cursor: self.cursor_item().map(|(_, m)| m.item_id.clone()),
                items: self.messages.into_iter().map(|(_, m)| m).collect(),
            },
            raw,
        }
    }
}

/// Cuts the page `q` asks for, ending before the item `before` names. `records` is the
/// number of records the messages came from and `older` whether records exist before them
/// (a remote history fetched newest first stops once the page is full).
fn cut(
    q: &ReadQuery,
    before: Option<&str>,
    messages: Vec<(usize, Message)>,
    records: usize,
    older: bool,
) -> Result<Cut> {
    // The cursor's position in `messages`, the end when there is none.
    let cursor = match before {
        Some(c) => messages
            .iter()
            .position(|(_, m)| m.item_id == c)
            .ok_or_else(|| Error::new(ErrorCode::Precondition, format!("unknown cursor {c}")))?,
        None => messages.len(),
    };
    let cursor_record = messages.get(cursor).map_or(records, |(i, _)| *i);
    let mut shown: Vec<_> = messages
        .into_iter()
        .take(cursor)
        .filter(|(_, m)| q.shows(m))
        .collect();
    let page = shown.split_off(shown.len().saturating_sub(q.limit));
    let start = page.first().map_or(cursor_record, |(i, _)| *i);
    let end = page
        .last()
        .map_or(cursor_record, |(i, _)| cursor_record.max(i + 1));
    Ok(Cut {
        messages: page,
        records: start..end,
        more: older || !shown.is_empty(),
    })
}

/// `read` cursor of a remote history: the item a page starts with and the agent's cursor
/// that fetched the page holding it, so the next read refetches at most one extra page.
#[derive(Serialize, Deserialize)]
struct Boundary {
    item: String,
    page: Option<String>,
}

/// A remote history (Codex turns, OpenCode message rows) fetched newest first, page by
/// page, until it holds the page `read` asks for.
pub struct RemoteHistory<M = ()> {
    /// Records oldest first.
    records: Vec<Value>,
    /// For each record, the agent cursor that fetched its page.
    fetched_with: Vec<Option<String>>,
    /// The agent cursor of the next older page, when one exists.
    older: Option<String>,
    /// The item the page ends before, from the `Boundary` the caller passed.
    before: Option<String>,
    /// The page cut on the final fetch iteration.
    cut: Cut,
    /// Metadata returned by `normalize` on the final fetch iteration.
    meta: M,
}

impl<M> RemoteHistory<M> {
    /// `fetch` returns the page an agent cursor names (the newest without one), records
    /// newest first, and the cursor of the next older page. `normalize` turns records,
    /// oldest first, into messages tagged with their record's index and caller metadata
    /// retained from the final iteration.
    pub async fn fetch(
        q: &ReadQuery,
        mut fetch: impl AsyncFnMut(Option<&str>) -> Result<(Vec<Value>, Option<String>)>,
        mut normalize: impl FnMut(&[Value]) -> Result<(Vec<(usize, Message)>, M)>,
    ) -> Result<RemoteHistory<M>> {
        let (before, mut cursor) = match &q.cursor {
            Some(c) => {
                let b: Boundary = serde_json::from_str(c).map_err(|_| {
                    Error::new(ErrorCode::Precondition, format!("invalid cursor {c}"))
                })?;
                (Some(b.item), b.page)
            }
            None => (None, None),
        };
        let mut records = Vec::new();
        let mut fetched_with = Vec::new();
        loop {
            let (page, next) = fetch(cursor.as_deref()).await?;
            fetched_with.splice(0..0, std::iter::repeat_n(cursor.clone(), page.len()));
            records.splice(0..0, page.into_iter().rev());
            let (messages, meta) = normalize(&records)?;
            let cut = cut(
                q,
                before.as_deref(),
                messages,
                records.len(),
                next.is_some(),
            )?;
            match next {
                Some(c) if cut.messages.len() < q.limit => cursor = Some(c),
                older => {
                    return Ok(RemoteHistory {
                        records,
                        fetched_with,
                        older,
                        before,
                        cut,
                        meta,
                    });
                }
            }
        }
    }

    /// The fetched records, oldest first.
    pub fn records(&self) -> &[Value] {
        &self.records
    }

    /// The agent cursor of the next older page, when one exists.
    pub fn older(&self) -> Option<&str> {
        self.older.as_deref()
    }

    /// Turns the retained cut and metadata from `fetch` into a `ReadPage` without re-cutting.
    pub fn into_page(self) -> (ReadPage, M) {
        let Self {
            records,
            fetched_with,
            cut,
            meta,
            ..
        } = self;
        (finish_page(records, &fetched_with, cut), meta)
    }

    /// Re-cuts the page `q` asks for out of freshly normalized `messages` from `records()`.
    pub fn page_with(self, q: &ReadQuery, messages: Vec<(usize, Message)>) -> Result<ReadPage> {
        let cut = cut(
            q,
            self.before.as_deref(),
            messages,
            self.records.len(),
            self.older.is_some(),
        )?;
        Ok(finish_page(self.records, &self.fetched_with, cut))
    }
}

fn finish_page(mut records: Vec<Value>, fetched_with: &[Option<String>], cut: Cut) -> ReadPage {
    let next_cursor = cut.cursor_item().map(|(i, m)| {
        let b = Boundary {
            item: m.item_id.clone(),
            page: fetched_with[*i].clone(),
        };
        serde_json::to_string(&b).expect("serializable")
    });
    ReadPage {
        messages: Page {
            next_cursor,
            items: cut.messages.into_iter().map(|(_, m)| m).collect(),
        },
        raw: records.drain(cut.records).collect(),
    }
}

/// The first non-blank line of `s`, trimmed and cut to `n` characters.
pub fn first_line(s: &str, n: usize) -> String {
    let line = s
        .lines()
        .find(|l| !l.trim().is_empty())
        .unwrap_or("")
        .trim();
    match line.char_indices().nth(n) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line.to_owned(),
    }
}

/// A short suffix for a tool or approval summary. Each adapter names the arguments
/// worth showing, in order of preference.
pub fn tool_detail(input: &Value, keys: &[&str]) -> String {
    keys.iter()
        .find_map(|k| input[k].as_str())
        .map(|s| format!(" {}", first_line(s, 120)))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Role;

    fn tagged(items: &[(usize, Role, Phase)]) -> Vec<(usize, Message)> {
        items
            .iter()
            .map(|&(record, role, phase)| {
                (
                    record,
                    Message {
                        turn_id: String::new(),
                        item_id: format!("{record}-{phase}"),
                        role,
                        phase,
                        text: String::new(),
                        from: None,
                        timestamp: None,
                    },
                )
            })
            .collect()
    }

    /// Two turns, the second one a tool call between the prompt and the reply, over
    /// five records; records 0 and 4 hold no message (a hidden marker at each end).
    const HISTORY: &[(usize, Role, Phase)] = &[
        (1, Role::User, Phase::Prompt),
        (1, Role::Assistant, Phase::Final),
        (2, Role::User, Phase::Prompt),
        (3, Role::Assistant, Phase::Other),
        (3, Role::Assistant, Phase::Final),
    ];

    fn ids(c: &Cut) -> Vec<&str> {
        c.messages.iter().map(|(_, m)| m.item_id.as_str()).collect()
    }

    #[test]
    fn read_pages_newest_first_counting_shown_messages() {
        let q = ReadQuery {
            limit: 2,
            cursor: None,
            all: false,
        };
        // The newest two shown messages skip the tool call; the raw span runs to the end.
        let c = cut(&q, None, tagged(HISTORY), 5, false).unwrap();
        assert_eq!(ids(&c), ["2-prompt", "3-final"]);
        assert_eq!((c.records.clone(), c.more), (2..5, true));
        let c = cut(&q, Some("2-prompt"), tagged(HISTORY), 5, false).unwrap();
        assert_eq!(ids(&c), ["1-prompt", "1-final"]);
        assert_eq!((c.records.clone(), c.more), (1..2, false));
        // With every message, a page can end inside a record, which the raw span then
        // includes; a remote history that may hold older records reports more.
        let all = ReadQuery { all: true, ..q };
        let c = cut(&all, Some("3-final"), tagged(HISTORY), 5, true).unwrap();
        assert_eq!(ids(&c), ["2-prompt", "3-other"]);
        assert_eq!((c.records.clone(), c.more), (2..4, true));
        assert!(cut(&all, Some("2-prompt"), tagged(&HISTORY[3..]), 5, false).is_err());
    }

    /// Reading a remote history page by page returns every message once, in order, and a
    /// next page starts at the agent page holding its boundary instead of the newest.
    #[tokio::test]
    async fn remote_history_pages_across_agent_pages() {
        // Six records, one prompt each, served newest first two at a time.
        let agent_page = |cursor: Option<&str>| match cursor {
            None => (vec![5, 4], Some("p2")),
            Some("p2") => (vec![3, 2], Some("p4")),
            Some("p4") => (vec![1, 0], None),
            Some(c) => panic!("unknown agent cursor {c}"),
        };
        let normalize = |records: &[Value]| -> Vec<(usize, Message)> {
            records
                .iter()
                .enumerate()
                .map(|(i, r)| {
                    let (_, mut m) = tagged(&[(i, Role::User, Phase::Prompt)]).remove(0);
                    m.item_id = r["n"].to_string();
                    (i, m)
                })
                .collect()
        };
        let mut q = ReadQuery {
            limit: 3,
            cursor: None,
            all: false,
        };
        let mut pages = Vec::new();
        loop {
            let mut fetched = Vec::new();
            let mut normalize_calls = 0usize;
            let h = RemoteHistory::fetch(
                &q,
                async |c: Option<&str>| {
                    fetched.push(c.map(String::from));
                    let (records, next) = agent_page(c);
                    let records = records.into_iter().map(|n| serde_json::json!({"n": n}));
                    Ok((records.collect(), next.map(String::from)))
                },
                |records| {
                    normalize_calls += 1;
                    Ok((normalize(records), records.len()))
                },
            )
            .await
            .unwrap();
            let record_count = h.records().len();
            let (page, meta) = h.into_page();
            assert_eq!(normalize_calls, fetched.len());
            assert_eq!(meta, record_count);
            let ids: Vec<String> = page
                .messages
                .items
                .iter()
                .map(|m| m.item_id.clone())
                .collect();
            let raw: Vec<String> = page.raw.iter().map(|r| r["n"].to_string()).collect();
            assert_eq!(ids, raw);
            pages.push((ids, fetched));
            match page.messages.next_cursor {
                Some(c) => q.cursor = Some(c),
                None => break,
            }
        }
        let some = |c: &str| Some(c.to_string());
        assert_eq!(pages.len(), 2);
        assert_eq!(pages[0].0, ["3", "4", "5"]);
        assert_eq!(pages[0].1, [None, some("p2")]);
        assert_eq!(pages[1].0, ["0", "1", "2"]);
        assert_eq!(pages[1].1, [some("p2"), some("p4")]);
    }

    #[tokio::test]
    async fn remote_history_page_with_preserves_cursors_and_raw_slices() {
        let agent_page = |cursor: Option<&str>| match cursor {
            None => (vec![5, 4], Some("p2")),
            Some("p2") => (vec![3, 2], Some("p4")),
            Some("p4") => (vec![1, 0], None),
            Some(c) => panic!("unknown agent cursor {c}"),
        };
        let normalize = |records: &[Value], turn: &str| {
            let messages = records.iter().enumerate().map(|(i, r)| {
                let (_, mut m) = tagged(&[(i, Role::User, Phase::Prompt)]).remove(0);
                m.item_id = r["n"].to_string();
                m.turn_id = turn.to_owned();
                (i, m)
            });
            messages.collect::<Vec<_>>()
        };

        let mut q = ReadQuery {
            limit: 3,
            cursor: None,
            all: false,
        };
        let h = RemoteHistory::fetch(
            &q,
            async |c: Option<&str>| {
                let (records, next) = agent_page(c);
                let records = records.into_iter().map(|n| serde_json::json!({"n": n}));
                Ok((records.collect(), next.map(String::from)))
            },
            |records| Ok((normalize(records, ""), ())),
        )
        .await
        .unwrap();
        let replaced = normalize(h.records(), "turn-prior");
        let page = h.page_with(&q, replaced).unwrap();
        assert_eq!(
            page.messages
                .items
                .iter()
                .map(|m| (m.item_id.as_str(), m.turn_id.as_str()))
                .collect::<Vec<_>>(),
            [
                ("3", "turn-prior"),
                ("4", "turn-prior"),
                ("5", "turn-prior")
            ]
        );
        assert_eq!(
            page.raw
                .iter()
                .map(|r| r["n"].to_string())
                .collect::<Vec<_>>(),
            ["3", "4", "5"]
        );

        q.cursor = page.messages.next_cursor;
        assert!(q.cursor.is_some());
        let mut fetched = Vec::new();
        let h2 = RemoteHistory::fetch(
            &q,
            async |c: Option<&str>| {
                fetched.push(c.map(String::from));
                let (records, next) = agent_page(c);
                let records = records.into_iter().map(|n| serde_json::json!({"n": n}));
                Ok((records.collect(), next.map(String::from)))
            },
            |records| Ok((normalize(records, ""), ())),
        )
        .await
        .unwrap();
        let replaced2 = normalize(h2.records(), "turn-root");
        let page2 = h2.page_with(&q, replaced2).unwrap();
        assert_eq!(fetched, [Some("p2".to_string()), Some("p4".to_string())]);
        assert_eq!(
            page2
                .messages
                .items
                .iter()
                .map(|m| (m.item_id.as_str(), m.turn_id.as_str()))
                .collect::<Vec<_>>(),
            [("0", "turn-root"), ("1", "turn-root"), ("2", "turn-root")]
        );
        assert_eq!(
            page2
                .raw
                .iter()
                .map(|r| r["n"].to_string())
                .collect::<Vec<_>>(),
            ["0", "1", "2"]
        );
        assert_eq!(page2.messages.next_cursor, None);
    }
}
