//! What one command observes of a prompt on its ACP connection
//! (docs/agents/grok.md#sending-and-turn-end): its acceptance, the turn it runs as, the
//! agent text, the permission requests it raises, and the end of the turn. The authority for
//! the end is the `session/prompt` response, or for a steer message the joined turn's
//! `_x.ai/session/prompt_complete`.

use super::handle;
use super::updates;
use crate::agents::acp::{self, Conn, Event, Response};
use crate::agents::history::first_line;
use crate::agents::lifecycle::{ApprovalPolicy, record, resolve};
use crate::model::{self, Approval, ApprovalOutcome, Error, ErrorCode, Progress, Result};
use crate::store::Store;
use serde_json::{Value, json};
use std::collections::HashSet;

const REQUEST_PERMISSION: &str = "session/request_permission";

/// Which prompt is watched.
enum Kind {
    /// This command's own `session/prompt`, submitted with `prompt_id`. `response` is its
    /// response until it arrives.
    Prompt {
        prompt_id: String,
        response: Option<Response>,
        accepted: bool,
        running: bool,
    },
    /// A steer message the agent acknowledged (`_x.ai/interject`): the `interjectionId` it
    /// was sent with, whether `_x.ai/session/interjection` reported it yet, and the turn it
    /// joined once known.
    Steer {
        interjection_id: String,
        delivered: bool,
        joined: Option<String>,
    },
}

pub struct Watch<'s> {
    store: &'s Store,
    session_id: String,
    receipt_id: String,
    kind: Kind,
    /// The prompt's response while the events before it drain: a step dropped then (a stop
    /// that came at that moment) leaves it for the next.
    end: Option<End>,
    policy: ApprovalPolicy,
    /// Attached through a leader, where other clients' permission requests arrive too.
    shared: bool,
    /// agent-talk sent `session/cancel` (direct mode): every permission request of the
    /// prompt is answered `cancelled`.
    cancelling: bool,
    /// The prompt the session runs now (`runningPromptId`).
    running_prompt: Option<String>,
    /// Agent text of the prompt since its last tool call.
    text: String,
    /// The prompt's tool calls.
    tools: HashSet<String>,
    /// Direct mode: tool calls whose permission request Grok resolved without an answer
    /// from agent-talk. No other client exists, so Grok withdrew it; the prompt's end says
    /// why.
    withdrawn: HashSet<String>,
    pub approvals: Vec<Approval>,
}

/// How the watched turn ended.
pub struct End {
    pub turn_id: String,
    /// `{stopReason, _meta}`: the `session/prompt` result, or the same shape made of the
    /// notification that ended a steer's turn; for a prompt also an error response.
    pub result: Result<Value>,
}

impl<'s> Watch<'s> {
    pub fn prompt(
        store: &'s Store,
        session_id: &str,
        receipt_id: &str,
        prompt_id: &str,
        response: Response,
        policy: ApprovalPolicy,
        shared: bool,
    ) -> Self {
        let kind = Kind::Prompt {
            prompt_id: prompt_id.to_string(),
            response: Some(response),
            accepted: false,
            running: false,
        };
        Watch::new(store, session_id, receipt_id, kind, policy, shared, None)
    }

    /// `running`: the prompt the session ran when the leader acknowledged the message
    /// (`runningPromptId` at load).
    pub fn steer(
        store: &'s Store,
        session_id: &str,
        receipt_id: &str,
        interjection_id: &str,
        running: Option<String>,
        policy: ApprovalPolicy,
    ) -> Self {
        let kind = Kind::Steer {
            interjection_id: interjection_id.to_string(),
            delivered: false,
            joined: None,
        };
        Watch::new(store, session_id, receipt_id, kind, policy, true, running)
    }

    fn new(
        store: &'s Store,
        session_id: &str,
        receipt_id: &str,
        kind: Kind,
        policy: ApprovalPolicy,
        shared: bool,
        running_prompt: Option<String>,
    ) -> Self {
        Watch {
            store,
            session_id: session_id.to_string(),
            receipt_id: receipt_id.to_string(),
            kind,
            end: None,
            policy,
            shared,
            cancelling: false,
            running_prompt,
            text: String::new(),
            tools: HashSet::new(),
            withdrawn: HashSet::new(),
            approvals: Vec::new(),
        }
    }

    /// The watched prompt's id: a prompt's own, or the turn a steer message joined.
    fn prompt_id(&self) -> Option<&str> {
        match &self.kind {
            Kind::Prompt { prompt_id, .. } => Some(prompt_id),
            Kind::Steer { joined, .. } => joined.as_deref(),
        }
    }

    fn running(&self) -> bool {
        match &self.kind {
            Kind::Prompt { running, .. } => *running,
            Kind::Steer { joined, .. } => joined.is_some(),
        }
    }

    /// The agent took the message: always for a steer message, whose ack is the acceptance.
    pub fn accepted(&self) -> bool {
        match &self.kind {
            Kind::Prompt { accepted, .. } => *accepted,
            Kind::Steer { .. } => true,
        }
    }

    /// Whether the prompt's response has arrived.
    pub fn ended(&self) -> bool {
        matches!(self.kind, Kind::Prompt { response: None, .. })
    }

    /// How far the prompt got, for an observation that ended without a result.
    pub fn progress(&self) -> Progress {
        if self.running() {
            Progress::Running
        } else if self.accepted() {
            Progress::Pending
        } else {
            Progress::Unknown
        }
    }

    pub fn final_text(&self) -> Option<String> {
        (!self.text.is_empty()).then(|| self.text.clone())
    }

    /// Record the acceptance of a prompt, once.
    fn accept(&mut self) -> Result<()> {
        if let Kind::Prompt {
            prompt_id,
            accepted: accepted @ false,
            ..
        } = &mut self.kind
        {
            let p = Some(prompt_id.as_str());
            self.store.accept(&self.receipt_id, p, p, None)?;
            *accepted = true;
        }
        Ok(())
    }

    /// A steer message joined the turn `prompt_id`.
    fn join(&mut self, prompt_id: String) -> Result<()> {
        self.store
            .accept(&self.receipt_id, None, Some(&prompt_id), None)?;
        if let Kind::Steer { joined, .. } = &mut self.kind {
            *joined = Some(prompt_id);
        }
        Ok(())
    }

    /// A steer message that found no turn running: once the leader reported the
    /// interjection, the fallback turn Grok starts for it is the one `prompt` names.
    fn join_fallback(&mut self, prompt: Option<&str>) -> Result<()> {
        if let Kind::Steer {
            delivered: true,
            joined: None,
            ..
        } = self.kind
            && let Some(p) = prompt.filter(|p| p.starts_with("interject-fallback-"))
        {
            self.join(p.to_string())?;
        }
        Ok(())
    }

    /// agent-talk sent `session/cancel`: answer each request still pending `cancelled`, as ACP
    /// requires, and every later one of the prompt too (docs/behaviour.md#approvals).
    /// Unanswered, Grok would resolve it itself without a decision
    /// (docs/agents/grok.md#approvals). An answer that cannot be written leaves the request
    /// pending.
    pub async fn cancel(&mut self, conn: &Conn) {
        self.cancelling = true;
        for a in self
            .approvals
            .iter_mut()
            .filter(|a| a.outcome == ApprovalOutcome::Pending)
        {
            if let Err(e) = conn.respond(&a.request_id, acp::cancelled()).await {
                tracing::warn!("{e}");
                return;
            }
            a.outcome = ApprovalOutcome::Cancelled;
            record(self.store, a);
        }
    }

    /// Events until the turn ends.
    pub async fn finish(&mut self, conn: &mut Conn) -> Result<End> {
        loop {
            if let Some(end) = self.step(conn).await? {
                return Ok(end);
            }
        }
    }

    /// Events until the prompt is accepted; the end of the turn when it came first.
    pub async fn until_accepted(&mut self, conn: &mut Conn) -> Result<Option<End>> {
        while !self.accepted() {
            if let Some(end) = self.step(conn).await? {
                return Ok(Some(end));
            }
        }
        Ok(None)
    }

    /// Events until the prompt runs; the end of the turn when it came first.
    pub async fn until_running(&mut self, conn: &mut Conn) -> Result<Option<End>> {
        while !self.running() {
            if let Some(end) = self.step(conn).await? {
                return Ok(Some(end));
            }
        }
        Ok(None)
    }

    /// One event, or the prompt's response; `Some` once the turn ended.
    async fn step(&mut self, conn: &mut Conn) -> Result<Option<End>> {
        enum Next {
            Response(End),
            Event(Option<Event>),
        }
        if let Some(end) = self.end.take() {
            self.settle_withdrawn(&end.result);
            return Ok(Some(end));
        }
        let next = match &mut self.kind {
            Kind::Prompt {
                prompt_id,
                response: Some(response),
                ..
            } => tokio::select! {
                biased;
                result = response => Next::Response(End { turn_id: prompt_id.clone(), result }),
                ev = conn.next_event() => Next::Event(ev),
            },
            _ => Next::Event(conn.next_event().await),
        };
        match next {
            Next::Response(end) => {
                if let Kind::Prompt { response, .. } = &mut self.kind {
                    *response = None;
                }
                if end.result.is_ok() {
                    self.accept()?;
                }
                self.end = Some(end);
                // The reader pushed the turn's last notifications before it resolved the
                // response, and the biased select took the response first: the text chunks
                // still buffered belong to this turn. The turn is over: an answer that fails
                // to reach the child now does not change its outcome.
                for ev in conn.drain() {
                    if let Err(e) = self.on_event(conn, ev).await {
                        tracing::warn!("after the turn ended: {e}");
                    }
                }
                let end = self.end.take();
                if let Some(end) = &end {
                    self.settle_withdrawn(&end.result);
                }
                Ok(end)
            }
            Next::Event(Some(ev)) => self.on_event(conn, ev).await,
            // Never reached with a response pending: the reader drops the waiters before
            // the event channels close, so the biased select above has already taken the
            // response (or its loss).
            Next::Event(None) => Err(Error::new(
                ErrorCode::Transport,
                "grok agent exited while agent-talk was observing; outcome unknown",
            )),
        }
    }

    /// One event from the agent; `Some` when it ends a steer message's turn.
    async fn on_event(&mut self, conn: &Conn, ev: Event) -> Result<Option<End>> {
        match ev {
            Event::Request(r) if r.method == REQUEST_PERMISSION => {
                let (mut a, answer) = self.on_permission(r.id, r.params);
                // Declined only once the answer is written; one that could not be written
                // leaves the request pending, recorded as such (docs/behaviour.md#approvals).
                let sent = match answer {
                    Some(answer) => conn.respond(&a.request_id, answer).await,
                    None => Ok(()),
                };
                if sent.is_err() {
                    a.outcome = ApprovalOutcome::Pending;
                }
                self.add_approval(a);
                sent?;
                Ok(None)
            }
            // agent-talk offers no client capabilities.
            Event::Request(r) => {
                conn.respond_error(&r.id, -32601, "not supported by agent-talk")
                    .await?;
                Ok(None)
            }
            Event::Notification { method, params } => self.on_notification(&method, &params),
        }
    }

    /// A notification; `Some` when it ends a steer message's turn.
    fn on_notification(&mut self, method: &str, params: &Value) -> Result<Option<End>> {
        if params["sessionId"] != self.session_id.as_str() {
            return Ok(None);
        }
        match method {
            // The queue lists the prompt (its id is the promptId) and then names it
            // running; the first is the earliest proof of acceptance (direct mode: 20 to
            // 60 ms after the request, grok 1.0.97).
            "_x.ai/queue/changed" => {
                let running = params["runningPromptId"].as_str();
                if let Kind::Prompt { prompt_id, .. } = &self.kind {
                    let listed = params["entries"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|e| e["id"] == prompt_id.as_str());
                    let runs = running == Some(prompt_id.as_str());
                    if listed || runs {
                        self.accept()?;
                    }
                    if runs && let Kind::Prompt { running, .. } = &mut self.kind {
                        *running = true;
                    }
                }
                self.join_fallback(running)?;
                self.running_prompt = running.map(String::from);
            }
            "_x.ai/session/interjection" => {
                if let Kind::Steer {
                    interjection_id,
                    delivered: delivered @ false,
                    ..
                } = &mut self.kind
                    && params["interjectionId"].as_str() == Some(interjection_id.as_str())
                {
                    *delivered = true;
                    // Joined the running turn; with none running, Grok starts a fallback
                    // turn, named by the queue or its first update.
                    if let Some(p) = self.running_prompt.clone() {
                        self.join(p)?;
                    }
                }
            }
            "session/update" => {
                let p = params["_meta"]["promptId"].as_str();
                self.join_fallback(p)?;
                if p.is_none() || p != self.prompt_id() {
                    return Ok(None);
                }
                if let Kind::Prompt { running, .. } = &mut self.kind {
                    *running = true;
                }
                self.accept()?;
                let u = &params["update"];
                match updates::kind(u) {
                    "agent_message_chunk" => self
                        .text
                        .push_str(u["content"]["text"].as_str().unwrap_or("")),
                    "tool_call" => {
                        self.text.clear();
                        if let Some(id) = u["toolCallId"].as_str() {
                            self.tools.insert(id.to_string());
                        }
                    }
                    _ => {}
                }
            }
            "_x.ai/session/prompt_complete" => {
                if let Kind::Steer {
                    joined: Some(joined),
                    ..
                } = &self.kind
                    && params["promptId"].as_str() == Some(joined.as_str())
                {
                    // Unlike the prompt's result, it has the detail at the top level.
                    return Ok(Some(End {
                        turn_id: joined.clone(),
                        result: Ok(json!({"stopReason": params["stopReason"], "_meta": params})),
                    }));
                }
            }
            "_x.ai/session_notification" => {
                let u = &params["update"];
                match updates::kind(u) {
                    // Someone answered (or agent-talk's own answer took effect). In direct
                    // mode only Grok itself can resolve a request agent-talk left open.
                    "interaction_resolved" => {
                        if let Some(call_id) = u["tool_call_id"].as_str() {
                            if self.shared {
                                resolve(self.store, &mut self.approvals, |a| {
                                    a.item_id.as_deref() == Some(call_id)
                                });
                            } else {
                                self.withdrawn.insert(call_id.to_string());
                            }
                        }
                    }
                    // A fallback turn gets no `prompt_complete`
                    // (docs/agents/grok.md#sending-and-turn-end). The update is the detail
                    // of a turn that did not complete, as in updates.jsonl.
                    "turn_completed" => {
                        if let Kind::Steer {
                            joined: Some(joined),
                            ..
                        } = &self.kind
                            && joined.starts_with("interject-fallback-")
                            && u["prompt_id"].as_str() == Some(joined.as_str())
                        {
                            return Ok(Some(End {
                                turn_id: joined.clone(),
                                result: Ok(json!({"stopReason": u["stop_reason"], "_meta": u})),
                            }));
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        Ok(None)
    }

    /// A permission request: the approval to record and the answer to send before it, if
    /// any. Under `deny` the ones for this prompt's
    /// tool calls (matched by `toolCallId`; through a leader, other clients' turns raise
    /// them too) get the `reject_once` option. Once agent-talk cancelled the turn, the
    /// prompt's requests get `cancelled`.
    fn on_permission(&self, request_id: Value, params: Value) -> (Approval, Option<Value>) {
        let call = &params["toolCall"];
        let call_id = call["toolCallId"].as_str().map(String::from);
        let ours = !self.shared || call_id.as_ref().is_some_and(|c| self.tools.contains(c));
        let answer = match self.policy {
            _ if !ours => None,
            _ if self.cancelling => Some(acp::cancelled()),
            ApprovalPolicy::Deny => acp::reject_once(&params),
            ApprovalPolicy::Observe => None,
        };
        // As `read` shows the tool call: name and main argument.
        let summary = match updates::tool_name(call) {
            Some(name) => first_line(&format!("{name}{}", updates::tool_detail(call)), 160),
            None => "permission request".into(),
        };
        let a = Approval {
            handle: handle(&self.session_id),
            turn_id: if ours {
                self.prompt_id().map(String::from)
            } else {
                None
            },
            item_id: call_id,
            request_id,
            kind: REQUEST_PERMISSION.into(),
            summary,
            outcome: match answer {
                None => ApprovalOutcome::Pending,
                Some(_) if self.cancelling => ApprovalOutcome::Cancelled,
                Some(_) => ApprovalOutcome::Declined,
            },
            raw: params,
        };
        (a, answer)
    }

    /// Direct mode, at the prompt's end: the requests Grok withdrew. A shutdown of the child
    /// (`cancelTrigger: shutdown`, after a signal or a closed stdin) ran none of their tools
    /// and ended the turn cancelled, so they are `cancelled`; on any other end `resolved`
    /// (docs/agents/grok.md#approvals).
    fn settle_withdrawn(&mut self, result: &Result<Value>) {
        let shutdown = result
            .as_ref()
            .is_ok_and(|v| v["_meta"]["cancelTrigger"] == "shutdown");
        for a in self.approvals.iter_mut().filter(|a| {
            a.outcome == ApprovalOutcome::Pending
                && a.item_id
                    .as_ref()
                    .is_some_and(|c| self.withdrawn.contains(c))
        }) {
            a.outcome = if shutdown {
                ApprovalOutcome::Cancelled
            } else {
                ApprovalOutcome::Resolved
            };
            record(self.store, a);
        }
    }

    fn add_approval(&mut self, a: Approval) {
        record(self.store, &a);
        self.approvals.push(a);
    }

    /// The turn as `result` reports it; `final_text` is the agent text after the last
    /// tool call, from the live updates. `note` is appended to the basis.
    pub fn turn(
        &self,
        handle: String,
        turn_id: String,
        result: &Value,
        basis: &str,
        note: Option<&str>,
    ) -> model::Turn {
        let (status, error) = updates::status(
            result["stopReason"].as_str().unwrap_or(""),
            &result["_meta"],
        );
        model::Turn {
            handle,
            turn_id,
            status,
            error,
            final_text: self.final_text(),
            duration_ms: None,
            basis: Some(match note {
                Some(n) => format!("{basis}; {n}"),
                None => basis.into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::Outgoing;
    use crate::model::{Caller, ReceiptState, TurnStatus};
    use crate::store::NewIntent;
    use serde_json::json;

    // Frames as captured on the grok version each test names (1.0.46 where none is named),
    // with the session id filled in and elided fields dropped.

    const SESSION: &str = "01a107e9-eede-7e82-8808-76482c1baa7e";

    fn store_with_intent(client_msg_id: &str) -> Store {
        let store = Store::memory();
        let message = Outgoing {
            text: "x",
            delivered: "x",
            from: &Caller::UNKNOWN,
            depth: 0,
        };
        store
            .insert_intent(&NewIntent {
                receipt_id: "r",
                handle: &handle(SESSION),
                client_msg_id,
                message: &message,
            })
            .unwrap();
        store
    }

    /// A prompt watch whose `session/prompt` response has not arrived.
    fn prompt<'s>(
        store: &'s Store,
        prompt_id: &str,
        policy: ApprovalPolicy,
        shared: bool,
    ) -> Watch<'s> {
        let kind = Kind::Prompt {
            prompt_id: prompt_id.into(),
            response: None,
            accepted: false,
            running: false,
        };
        Watch::new(store, SESSION, "r", kind, policy, shared, None)
    }

    fn frame(w: &mut Watch<'_>, method: &str, params: &str) -> Option<End> {
        let params: Value = serde_json::from_str(&params.replace("$S", SESSION)).unwrap();
        w.on_notification(method, &params).unwrap()
    }

    fn receipt(store: &Store) -> crate::model::Receipt {
        store.receipt("r").unwrap().unwrap()
    }

    /// A queued prompt is accepted when the queue lists it, and runs when the queue names
    /// it running.
    #[test]
    fn queue_changed_accepts_then_runs_the_prompt() {
        let store = store_with_intent("l1-y-queued");
        let mut w = prompt(&store, "l1-y-queued", ApprovalPolicy::Deny, true);
        frame(
            &mut w,
            "_x.ai/queue/changed",
            r#"{"sessionId":"01a10000-0000-7000-8000-000000000000","entries":[{"id":"l1-y-queued","version":0,"kind":"prompt","text":"Remember the codeword BETA. Reply with exactly OK-BETA.","position":0}]}"#,
        );
        assert_eq!(
            receipt(&store).state,
            ReceiptState::Pending,
            "another session"
        );
        frame(
            &mut w,
            "_x.ai/queue/changed",
            r#"{"sessionId":"$S","entries":[{"id":"l1-y-queued","version":0,"kind":"prompt","text":"Remember the codeword BETA. Reply with exactly OK-BETA.","position":0}],"runningPromptId":"l1-long-x","runningText":"Run exactly this shell command …","runningKind":"prompt"}"#,
        );
        let r = receipt(&store);
        assert_eq!(r.state, ReceiptState::Accepted);
        assert_eq!(r.turn_id.as_deref(), Some("l1-y-queued"));
        assert_eq!(w.progress(), Progress::Pending);
        frame(
            &mut w,
            "_x.ai/queue/changed",
            r#"{"sessionId":"$S","entries":[],"runningPromptId":"l1-y-queued","runningText":"Remember the codeword BETA. Reply with exactly OK-BETA.","runningKind":"prompt"}"#,
        );
        assert_eq!(w.progress(), Progress::Running);
    }

    /// A steer message joins the turn running when the leader reports its interjection id
    /// (frames of grok 1.0.97), and its turn ends with that turn's `prompt_complete`. Another
    /// client's interjection, with or without an id, is not the one, whatever its text.
    #[test]
    fn steer_message_joins_the_running_turn() {
        let store = store_with_intent("c");
        store.accept("r", None, None, None).unwrap();
        let mut w = Watch::steer(
            &store,
            SESSION,
            "r",
            "c",
            Some("l1-long-x".into()),
            ApprovalPolicy::Observe,
        );
        frame(
            &mut w,
            "_x.ai/session/interjection",
            r#"{"sessionId":"$S","text":"Also end your final reply with the word KIWI."}"#,
        );
        frame(
            &mut w,
            "_x.ai/session/interjection",
            r#"{"sessionId":"$S","text":"Also end your final reply with the word KIWI.","interjectionId":"at-int-1"}"#,
        );
        assert_eq!(receipt(&store).turn_id, None);
        frame(
            &mut w,
            "_x.ai/session/interjection",
            r#"{"sessionId":"$S","text":"Also end your final reply with the word KIWI.","interjectionId":"c"}"#,
        );
        assert_eq!(receipt(&store).turn_id.as_deref(), Some("l1-long-x"));
        frame(
            &mut w,
            "session/update",
            r#"{"sessionId":"$S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"DONE. Codeword GAMMA."}},"_meta":{"promptId":"l1-long-x"}}"#,
        );
        let end = frame(
            &mut w,
            "_x.ai/session/prompt_complete",
            r#"{"sessionId":"$S","promptId":"l1-long-x","stopReason":"end_turn","agentResult":null}"#,
        )
        .expect("the joined turn ended");
        let t = w.turn(
            "grok:s".into(),
            end.turn_id,
            &end.result.unwrap(),
            "b",
            None,
        );
        assert_eq!(
            (t.turn_id.as_str(), t.status, t.final_text.as_deref()),
            (
                "l1-long-x",
                TurnStatus::Completed,
                Some("DONE. Codeword GAMMA.")
            )
        );
        // A cancelled turn keeps the reason, which the notification has at its top level.
        let end = frame(
            &mut w,
            "_x.ai/session/prompt_complete",
            r#"{"sessionId":"$S","promptId":"l1-long-x","stopReason":"cancelled","agentResult":null,"cancelTrigger":"probe"}"#,
        )
        .expect("the joined turn ended");
        let t = w.turn(
            "grok:s".into(),
            end.turn_id,
            &end.result.unwrap(),
            "b",
            None,
        );
        assert_eq!(t.status, TurnStatus::Interrupted);
        assert_eq!(t.error.unwrap()["cancelTrigger"], "probe");
    }

    /// A steer message that finds no turn running starts a fallback turn, which ends at its
    /// `turn_completed` (frames of grok 1.0.77 and the interjection id of 1.0.97, the usage cut). Another client's fallback
    /// turn before the interjection is not the one, and the turn can end without agent text.
    #[test]
    fn steer_fallback_turn_ends_at_turn_completed() {
        let store = store_with_intent("c");
        store.accept("r", None, None, None).unwrap();
        let fallback = "interject-fallback-01a1c99c-63f8-7083-abdf-8531e675abb1";
        let completed = |prompt: &str, stop: &str| {
            format!(
                r#"{{"sessionId":"$S","update":{{"sessionUpdate":"turn_completed","prompt_id":"{prompt}","stop_reason":"{stop}"}}}}"#
            )
        };
        let mut w = Watch::steer(&store, SESSION, "r", "c", None, ApprovalPolicy::Observe);
        frame(
            &mut w,
            "session/update",
            r#"{"sessionId":"$S","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"theirs"}},"_meta":{"promptId":"interject-fallback-other"}}"#,
        );
        let other = completed("interject-fallback-other", "end_turn");
        assert!(frame(&mut w, "_x.ai/session_notification", &other).is_none());
        frame(
            &mut w,
            "_x.ai/session/interjection",
            r#"{"sessionId":"$S","text":"hi","interjectionId":"c"}"#,
        );
        assert_eq!(receipt(&store).turn_id, None);
        frame(
            &mut w,
            "_x.ai/queue/changed",
            r#"{"sessionId":"$S","entries":[],"runningPromptId":"interject-fallback-01a1c99c-63f8-7083-abdf-8531e675abb1","runningKind":"prompt"}"#,
        );
        assert_eq!(receipt(&store).turn_id.as_deref(), Some(fallback));
        let end = frame(
            &mut w,
            "_x.ai/session_notification",
            &completed(fallback, "cancelled"),
        )
        .expect("the fallback turn ended");
        let t = w.turn(
            "grok:s".into(),
            end.turn_id,
            &end.result.unwrap(),
            "b",
            None,
        );
        assert_eq!(
            (t.turn_id.as_str(), t.status, t.final_text),
            (fallback, TurnStatus::Interrupted, None)
        );
        assert_eq!(t.error.unwrap()["prompt_id"], fallback);
    }

    const PERMISSION: &str = r#"{"sessionId":"$S","toolCall":{"toolCallId":"call-f3cb…-0","kind":"execute","title":"Execute `env | grep -iE 'grok' | sort`","rawInput":{"variant":"Bash","command":"env | grep -iE 'grok' | sort"},"_meta":{"x.ai/tool":{"name":"run_terminal_command","read_only":false}}},"options":[{"optionId":"always-allow","kind":"allow_always","name":"Yes, and don't ask again for bash commands"},{"optionId":"allow-once","kind":"allow_once","name":"Yes, proceed"},{"optionId":"reject-once","kind":"reject_once","name":"No, and tell Grok what to do differently"},{"optionId":"reject-always","kind":"reject_always","name":"No, and don't ask again for this command"}]}"#;

    fn permission(w: &mut Watch<'_>, id: u64, params: &str) -> Option<Value> {
        let params = serde_json::from_str(&params.replace("$S", SESSION)).unwrap();
        let (a, answer) = w.on_permission(json!(id), params);
        w.add_approval(a);
        answer
    }

    /// In direct mode every request is this prompt's: `deny` answers `reject_once`;
    /// `observe` leaves it pending.
    #[test]
    fn deny_answers_reject_once() {
        let store = store_with_intent("p");
        let mut w = prompt(&store, "p", ApprovalPolicy::Deny, false);
        assert_eq!(
            permission(&mut w, 0, PERMISSION),
            Some(json!({"outcome": {"outcome": "selected", "optionId": "reject-once"}}))
        );
        let a = &w.approvals[..];
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].outcome, ApprovalOutcome::Declined);
        assert_eq!(
            (a[0].turn_id.as_deref(), a[0].item_id.as_deref()),
            (Some("p"), Some("call-f3cb…-0"))
        );
        assert_eq!(
            a[0].summary,
            "run_terminal_command env | grep -iE 'grok' | sort"
        );

        let mut w = prompt(&store, "p", ApprovalPolicy::Observe, false);
        assert_eq!(permission(&mut w, 0, PERMISSION), None);
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Pending);
    }

    /// Through a leader only requests for this prompt's tool calls are answered; the
    /// others stay pending until `interaction_resolved` reports someone answered them.
    #[test]
    fn leader_requests_match_our_tool_calls() {
        let store = store_with_intent("p");
        let mut w = prompt(&store, "p", ApprovalPolicy::Deny, true);
        assert_eq!(
            permission(&mut w, 0, PERMISSION),
            None,
            "another client's turn"
        );
        assert_eq!(w.approvals[0].turn_id, None);
        frame(
            &mut w,
            "session/update",
            r#"{"sessionId":"$S","update":{"sessionUpdate":"tool_call","toolCallId":"call-3b49b159-0","title":"run_terminal_command","rawInput":{"command":"env | grep GROK_SESSION_ID"},"_meta":{"x.ai/tool":{"version":1,"name":"run_terminal_command","kind":"execute","namespace":"grok_build","label":"Run Command","read_only":false}}},"_meta":{"promptId":"p"}}"#,
        );
        let ours = PERMISSION.replace("call-f3cb…-0", "call-3b49b159-0");
        assert!(permission(&mut w, 1, &ours).is_some());
        assert_eq!(w.approvals[1].outcome, ApprovalOutcome::Declined);

        frame(
            &mut w,
            "_x.ai/session_notification",
            r#"{"sessionId":"$S","update":{"sessionUpdate":"interaction_resolved","tool_call_id":"call-f3cb…-0"}}"#,
        );
        let outcomes: Vec<_> = w.approvals.iter().map(|a| a.outcome).collect();
        assert_eq!(
            outcomes,
            [ApprovalOutcome::Resolved, ApprovalOutcome::Declined]
        );
    }

    /// The turn's last text chunk and its response arrive together: the chunk the reader
    /// buffered before it resolved the response still counts for the turn.
    #[tokio::test]
    async fn text_buffered_with_the_response_is_kept() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = store_with_intent("p");
        // An agent that answers `initialize`, then writes the last chunk and the prompt's
        // response in one go.
        let chunk = json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": SESSION, "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "pong"}}, "_meta": {"promptId": "p"}}});
        let script = format!(
            "read l; echo '{}'; read l; echo '{chunk}'; echo '{}'; read l",
            json!({"jsonrpc": "2.0", "id": 1, "result": {}}),
            json!({"jsonrpc": "2.0", "id": 2, "result": {"stopReason": "end_turn"}}),
        );
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = crate::agents::acp::spawn(cmd, "test agent").await.unwrap();
        let response = conn.submit("session/prompt", json!({})).await.unwrap();
        let mut w = Watch::prompt(
            &store,
            SESSION,
            "r",
            "p",
            response,
            ApprovalPolicy::Deny,
            false,
        );
        // Both lines are read before the watcher first polls.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let end = w.finish(&mut conn).await.unwrap();
        assert!(end.result.is_ok());
        assert_eq!(w.final_text().as_deref(), Some("pong"));
        conn.close().await;
    }

    /// A `reject_once` answer that cannot be written leaves the request pending, recorded
    /// as such, and the failure propagates.
    #[tokio::test]
    async fn unwritable_answer_leaves_the_request_pending() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = store_with_intent("p");
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{}}}"#,
            PERMISSION.replace("$S", SESSION).replace('\'', "")
        );
        // Answers `initialize`, writes the request and exits before any answer.
        let script = format!(
            "read l; echo '{}'; echo '{request}'",
            json!({"jsonrpc": "2.0", "id": 1, "result": {}}),
        );
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = crate::agents::acp::spawn(cmd, "test agent").await.unwrap();
        let Some(Event::Request(r)) = conn.next_event().await else {
            panic!("the request comes first");
        };
        assert!(conn.next_event().await.is_none(), "then the agent is gone");
        let mut w = prompt(&store, "p", ApprovalPolicy::Deny, false);
        let e = w.on_event(&conn, Event::Request(r)).await.err();
        assert_eq!(e.map(|e| e.code), Some(crate::model::ErrorCode::Transport));
        assert_eq!(w.approvals.len(), 1);
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Pending);
        conn.close().await;
    }

    /// Through a leader, a tool call's update and its permission request arrive back to
    /// back; read in that order, the request is this prompt's and `deny` answers it even
    /// when both are buffered before the watcher polls.
    #[tokio::test]
    async fn buffered_permission_request_follows_its_tool_call() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = store_with_intent("p");
        let tool_call = r#"{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"$S","update":{"sessionUpdate":"tool_call","toolCallId":"call-3b49b159-0","title":"run_terminal_command","rawInput":{"command":"env"},"_meta":{"x.ai/tool":{"name":"run_terminal_command","kind":"execute","read_only":false}}},"_meta":{"promptId":"p"}}}"#;
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":7,"method":"session/request_permission","params":{}}}"#,
            PERMISSION
                .replace("call-f3cb…-0", "call-3b49b159-0")
                .replace('\'', "")
        );
        // An agent that answers `initialize`, then writes both frames in one go, and ends
        // the turn once the answer arrives.
        let script = format!(
            "read l; echo '{}'; read l; echo '{}'; echo '{}'; read answer; echo '{}'; read l",
            json!({"jsonrpc": "2.0", "id": 1, "result": {}}),
            tool_call.replace("$S", SESSION),
            request.replace("$S", SESSION),
            json!({"jsonrpc": "2.0", "id": 2, "result": {"stopReason": "end_turn"}}),
        );
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = crate::agents::acp::spawn(cmd, "test agent").await.unwrap();
        let response = conn.submit("session/prompt", json!({})).await.unwrap();
        let mut w = Watch::prompt(
            &store,
            SESSION,
            "r",
            "p",
            response,
            ApprovalPolicy::Deny,
            true,
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        // Bounded: a request read out of order would never be answered and never end.
        let end = tokio::time::timeout(std::time::Duration::from_secs(10), w.finish(&mut conn))
            .await
            .expect("the turn ends once the request is answered")
            .unwrap();
        assert!(end.result.is_ok());
        assert_eq!(w.approvals.len(), 1);
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Declined);
        conn.close().await;
    }

    /// In direct mode, after agent-talk's `session/cancel` the request left pending on the
    /// user's session is answered `cancelled`, after the cancel, and stays `cancelled` when
    /// Grok then reports the interaction resolved (1.0.70).
    #[tokio::test]
    async fn cancel_answers_the_pending_request_cancelled() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = store_with_intent("p");
        let request = format!(
            r#"{{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{}}}"#,
            PERMISSION.replace("$S", SESSION).replace('\'', "")
        );
        let resolved = json!({"jsonrpc": "2.0", "method": "_x.ai/session_notification", "params": {"sessionId": SESSION, "update": {"sessionUpdate": "interaction_resolved", "tool_call_id": "call-f3cb…-0"}}});
        let expect = |pattern: &str| {
            format!("read l; case \"$l\" in *'{pattern}'*) ;; *) echo \"$l\" >&2; exit 1;; esac")
        };
        // Ends the turn only when the cancel comes first and the request then gets
        // `cancelled`; anything else ends the connection.
        let script = [
            "read l".into(),
            format!(
                "echo '{}'",
                json!({"jsonrpc": "2.0", "id": 1, "result": {}})
            ),
            "read l".into(),
            format!("echo '{request}'"),
            expect(r#""method":"session/cancel""#),
            expect(r#""outcome":{"outcome":"cancelled"}"#),
            format!("echo '{resolved}'"),
            format!(
                "echo '{}'",
                json!({"jsonrpc": "2.0", "id": 2, "result": {"stopReason": "cancelled"}})
            ),
            "read l".into(),
        ]
        .join("; ");
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = crate::agents::acp::spawn(cmd, "test agent").await.unwrap();
        let response = conn.submit("session/prompt", json!({})).await.unwrap();
        let mut w = Watch::prompt(
            &store,
            SESSION,
            "r",
            "p",
            response,
            ApprovalPolicy::Observe,
            false,
        );
        // The deadline passes while the request waits for the user.
        let observed =
            tokio::time::timeout(std::time::Duration::from_millis(200), w.finish(&mut conn)).await;
        assert!(observed.is_err(), "the turn waits for the request");
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Pending);
        conn.notify("session/cancel", json!({"sessionId": SESSION}))
            .await
            .unwrap();
        w.cancel(&conn).await;
        let end = tokio::time::timeout(std::time::Duration::from_secs(10), w.finish(&mut conn))
            .await
            .expect("the turn ends once the request got `cancelled`")
            .unwrap();
        assert_eq!(end.result.unwrap()["stopReason"], "cancelled");
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Cancelled);
        conn.close().await;
    }

    /// In direct mode a shutdown of the child (here SIGTERM, grok 1.0.97) resolves the request
    /// agent-talk left open and ends the turn with `cancelTrigger: shutdown`: the request is
    /// `cancelled`, not resolved by someone else.
    #[tokio::test]
    async fn shutdown_cancels_the_open_request() {
        let _children = crate::agents::acp::SPAWN_LOCK.lock().await;
        let store = store_with_intent("p2-sigterm");
        let request = r#"{"jsonrpc":"2.0","id":0,"method":"session/request_permission","params":{"sessionId":"$S","toolCall":{"toolCallId":"call-07bb3a20-eb9a-45e0-8d43-a0c882a0e6bb-0","kind":"execute","title":"Execute `touch sigterm.txt`","rawInput":{"variant":"Bash","command":"touch sigterm.txt","is_background":false},"_meta":{"x.ai/tool":{"version":1,"name":"run_terminal_command","kind":"execute","read_only":false},"x.ai/autoAsk":"ruleAsks"}},"options":[{"optionId":"always-allow","kind":"allow_always"},{"optionId":"allow-once","kind":"allow_once"},{"optionId":"reject-once","kind":"reject_once"},{"optionId":"reject-always","kind":"reject_always"}]}}"#;
        let resolved = r#"{"jsonrpc":"2.0","method":"_x.ai/session_notification","params":{"sessionId":"$S","update":{"sessionUpdate":"interaction_resolved","tool_call_id":"call-07bb3a20-eb9a-45e0-8d43-a0c882a0e6bb-0"}}}"#;
        let response = r#"{"jsonrpc":"2.0","id":2,"result":{"stopReason":"cancelled","_meta":{"sessionId":"$S","requestId":"p2-sigterm","promptId":"p2-sigterm","cancellationCategory":"MidTurnAbort","cancellationContext":{"trigger":"shutdown"},"cancelTrigger":"shutdown"}}}"#;
        let script = [
            "read l".into(),
            format!(
                "echo '{}'",
                json!({"jsonrpc": "2.0", "id": 1, "result": {}})
            ),
            "read l".into(),
            format!("echo '{}'", request.replace("$S", SESSION)),
            format!("echo '{}'", resolved.replace("$S", SESSION)),
            format!("echo '{}'", response.replace("$S", SESSION)),
            "read l".into(),
        ]
        .join("; ");
        let mut cmd = tokio::process::Command::new("sh");
        cmd.args(["-c", &script]);
        let mut conn = crate::agents::acp::spawn(cmd, "test agent").await.unwrap();
        let response = conn.submit("session/prompt", json!({})).await.unwrap();
        let mut w = Watch::prompt(
            &store,
            SESSION,
            "r",
            "p2-sigterm",
            response,
            ApprovalPolicy::Observe,
            false,
        );
        let end = tokio::time::timeout(std::time::Duration::from_secs(10), w.finish(&mut conn))
            .await
            .expect("the turn ends")
            .unwrap();
        assert_eq!(end.result.unwrap()["stopReason"], "cancelled");
        assert_eq!(w.approvals.len(), 1);
        assert_eq!(w.approvals[0].outcome, ApprovalOutcome::Cancelled);
        conn.close().await;
    }

    /// Fields of a permission request that do not fit leave the rest usable: `deny` still
    /// finds `reject_once` and the tool call.
    #[test]
    fn odd_permission_fields_still_decline() {
        let store = store_with_intent("p");
        let mut w = prompt(&store, "p", ApprovalPolicy::Deny, false);
        let odd = PERMISSION
            .replace(r#""kind":"allow_always""#, r#""kind":null"#)
            .replace(r#""title":"Execute"#, r#""title":7,"x":"Execute"#);
        assert_eq!(
            permission(&mut w, 0, &odd),
            Some(json!({"outcome": {"outcome": "selected", "optionId": "reject-once"}}))
        );
        assert_eq!(w.approvals[0].item_id.as_deref(), Some("call-f3cb…-0"));
    }
}
