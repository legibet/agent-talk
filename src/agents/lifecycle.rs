//! The receipt and approval lifecycle, and the bounds of an observation. These are
//! agent-talk's semantics, not an agent's, so they are implemented once here and the adapters
//! supply the agent plumbing (docs/architecture.md#adapters).

use crate::agents::TurnRef;
use crate::agents::child::{exited, running_child};
use crate::model::{
    Approval, ApprovalOutcome, Error, ErrorCode, Outcome, Progress, Receipt, ReceiptState, Result,
    Turn,
};
use crate::store::Store;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tokio::time::Instant;

/// How often the command holding a turn looks for a stop request.
const STOP_POLL: Duration = Duration::from_secs(1);

/// How agent-talk treats approval requests that reach it while it observes a turn
/// (docs/behaviour.md#approvals). Every subscribed client receives them, and any answer
/// resolves them for all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalPolicy {
    /// Never answer; record the request and report it as pending. Sessions agent-talk did
    /// not start: the user answers in their own client. The one answer is ACP's `cancelled`,
    /// once agent-talk cancels the turn itself (Grok in direct mode, Devin).
    Observe,
    /// Decline, never accept: Codex answers `decline`, OpenCode `reject` with a message,
    /// Claude gets `--permission-prompts none`, Grok and Devin `reject_once`; Antigravity, pi
    /// and Vibe have nothing to answer. Sessions agent-talk started, where nobody else would answer.
    Deny,
}

/// Deny on sessions agent-talk started, observe on the others.
pub fn approval_policy(store: &Store, handle: &str) -> Result<ApprovalPolicy> {
    Ok(if store.is_owned(handle)? {
        ApprovalPolicy::Deny
    } else {
        ApprovalPolicy::Observe
    })
}

/// The submission failed. An agent response is a definitive refusal: `rejected`. A lost
/// outcome (connection lost, HTTP 5xx, undecodable reply, no response in time, Ctrl-C)
/// is `unknown`, to be recovered with `wait --receipt`.
pub fn submit_failed(store: &Store, receipt_id: &str, e: Error) -> Error {
    let state = if e.code.is_unknown_outcome() {
        ReceiptState::Unknown
    } else {
        ReceiptState::Rejected
    };
    if let Err(store_err) = store.settle_unaccepted(receipt_id, state, e.agent_error.as_deref()) {
        tracing::warn!("{store_err}");
    }
    e
}

/// The agent child that was to take the message failed to spawn or exited before taking
/// it: `rejected` whatever the error, since nothing ran (docs/architecture.md#adapters).
pub fn reject_unstarted(store: &Store, receipt_id: &str, e: Error) -> Error {
    let agent_error = e.agent_error.as_deref();
    if let Err(store_err) = store.settle_unaccepted(receipt_id, ReceiptState::Rejected, agent_error)
    {
        tracing::warn!("{store_err}");
    }
    e
}

pub fn record(store: &Store, a: &Approval) {
    if let Err(e) = store.insert_approval(a) {
        tracing::warn!("{e}");
    }
}

/// Someone answered a request: the pending approvals `answered` matches are resolved.
pub fn resolve(store: &Store, approvals: &mut [Approval], answered: impl Fn(&Approval) -> bool) {
    for a in approvals
        .iter_mut()
        .filter(|a| a.outcome == ApprovalOutcome::Pending && answered(a))
    {
        a.outcome = ApprovalOutcome::Resolved;
        record(store, a);
    }
}

/// The receipt a `wait --receipt` targets: known, on this handle, not rejected.
pub fn wait_receipt(store: &Store, handle: &str, receipt_id: &str) -> Result<Receipt> {
    let rec = store.receipt(receipt_id)?.ok_or_else(|| {
        Error::new(
            ErrorCode::Precondition,
            format!("unknown receipt {receipt_id}"),
        )
    })?;
    if rec.handle != handle {
        return Err(Error::new(
            ErrorCode::Precondition,
            format!("receipt {receipt_id} belongs to {}", rec.handle),
        ));
    }
    if rec.state == ReceiptState::Rejected {
        let mut e = Error::new(ErrorCode::Precondition, "the intent was rejected");
        e.agent_error = rec.agent_error.clone().map(Box::new);
        e.receipt = Some(Box::new(rec));
        return Err(e);
    }
    Ok(rec)
}

/// The receipt of the turn a `stop` names, for the agents whose turn runs in a child
/// agent-talk spawned for the receipt: no receipt, no child to stop
/// (docs/behaviour.md#stopping).
pub fn stop_receipt(store: &Store, handle: &str, target: &TurnRef) -> Result<Receipt> {
    match target {
        TurnRef::Receipt(r) => wait_receipt(store, handle, r),
        TurnRef::Turn(t) => store
            .receipt_by_turn(handle, t)?
            .ok_or_else(|| not_started_here(handle, t)),
    }
}

/// `stop` refuses a turn that no agent-talk message started (docs/behaviour.md#stopping).
pub fn not_started_here(handle: &str, turn_id: &str) -> Error {
    Error::new(
        ErrorCode::Precondition,
        format!(
            "no agent-talk message started turn {turn_id} of {handle}; stop ends only a turn that an agent-talk message started, and leaves any other to the client that runs it"
        ),
    )
}

/// `agent-talk stop` for a turn that needs the connection of the command that sent it (Grok
/// in direct mode, Devin, Vibe; docs/behaviour.md#stopping): leave the request for that command,
/// which cancels the turn once it reads it (`stop_requested`), and return once its agent
/// child is gone. `false` when no child holds the turn; nothing is asked then.
pub async fn request_stop(store: &Store, receipt_id: &str) -> Result<bool> {
    let Some(pid) = running_child(store, receipt_id).await? else {
        return Ok(false);
    };
    store.insert_stop(receipt_id)?;
    exited(pid).await;
    Ok(true)
}

/// Resolves once `agent-talk stop` asked for the turn of `receipt_id` to end. The command
/// that holds a Grok, Devin or Vibe turn races its observation against this; the request comes
/// from another process, so the store is polled (docs/architecture.md#adapters).
pub async fn stop_requested(store: &Store, receipt_id: &str) {
    loop {
        match store.stopped(receipt_id) {
            Ok(true) => return,
            Ok(false) => {}
            Err(e) => tracing::warn!("{e}"),
        }
        tokio::time::sleep(STOP_POLL).await;
    }
}

/// Settle an observed turn. The receipt is reloaded; when the outcome is unknown
/// (deadline, Ctrl-C, transport loss) a still-pending receipt becomes `unknown` and the
/// error reports `progress`, or `waiting` when an approval was unanswered as observation
/// ended (still pending, or withdrawn by agent-talk's cancel). Approvals seen during the
/// observation travel with the outcome either way. A store failure never hides the outcome's
/// error, and a success whose receipt cannot be read becomes an error naming the receipt.
pub fn settle(
    store: &Store,
    handle: String,
    res: Result<Option<Turn>>,
    receipt_id: Option<&str>,
    approvals: Vec<Approval>,
    progress: Progress,
) -> Result<Outcome> {
    let unknown_outcome = matches!(&res, Err(e) if e.code.is_unknown_outcome());
    if unknown_outcome
        && let Some(r) = receipt_id
        && let Err(e) = store.settle_unaccepted(r, ReceiptState::Unknown, None)
    {
        tracing::warn!("receipt {r}: {e}");
    }
    match res {
        Ok(turn) => {
            // An accepted message without its receipt would let the caller send it again, so a
            // receipt that cannot be read makes this an error naming it, with the approvals seen.
            let receipt = match receipt_id {
                None => None,
                Some(r) => match store.receipt(r) {
                    Ok(Some(rec)) => Some(rec),
                    read => {
                        let why = read.err().map_or("no such receipt".into(), |e| e.message);
                        let mut e = Error::new(
                            ErrorCode::Transport,
                            format!("receipt {r} of {handle} could not be read: {why}"),
                        );
                        e.approvals = approvals;
                        return Err(e);
                    }
                },
            };
            Ok(Outcome {
                handle,
                receipt,
                turn,
                approvals,
                from: None,
            })
        }
        Err(mut e) => {
            // No row means nothing was recorded, and the error stands as it is. A store error
            // is named to the caller only where the message may have been accepted, since the
            // receipt id is then the only way to find it.
            if e.receipt.is_none()
                && let Some(r) = receipt_id
            {
                match store.receipt(r) {
                    Ok(rec) => e.receipt = rec.map(Box::new),
                    Err(store_err) if unknown_outcome => {
                        e.message = format!(
                            "{}; receipt {r} of {handle} could not be read: {}",
                            e.message, store_err.message
                        );
                    }
                    Err(store_err) => tracing::warn!("receipt {r}: {store_err}"),
                }
            }
            if unknown_outcome {
                let waiting = approvals.iter().any(|a| {
                    matches!(
                        a.outcome,
                        ApprovalOutcome::Pending | ApprovalOutcome::Cancelled
                    )
                });
                e.state = Some(if waiting { Progress::Waiting } else { progress });
            }
            e.approvals = approvals;
            Err(e)
        }
    }
}

/// Whether Ctrl-C and SIGTERM end observation. Once tokio listens for a signal, its default
/// action never returns for the life of the process, so only the CLI, which exits after one
/// operation, listens; `agent-talk mcp` keeps the default actions (docs/behaviour.md#mcp-server).
static INTERRUPTIBLE: AtomicBool = AtomicBool::new(false);

/// Let Ctrl-C and SIGTERM end observation in this process.
pub fn interrupt_on_signals() {
    INTERRUPTIBLE.store(true, Ordering::Relaxed);
}

/// Resolves on Ctrl-C or SIGTERM (Claude Code's Bash tool sends SIGTERM when it stops a
/// background command); never when signals are not enabled for this process.
async fn interrupted() {
    if !INTERRUPTIBLE.load(Ordering::Relaxed) {
        return std::future::pending().await;
    }
    let term = async {
        match signal(SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = term => {}
    }
}

/// Run `fut` until it finishes, the deadline passes, or Ctrl-C or SIGTERM arrives. Without a
/// deadline only a signal ends it early.
pub async fn bounded<T>(
    deadline: Option<Instant>,
    fut: impl Future<Output = Result<T>>,
) -> Result<T> {
    let until = async {
        match deadline {
            Some(d) => tokio::time::sleep_until(d).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        r = fut => r,
        () = until => Err(Error::new(
            ErrorCode::Timeout,
            "deadline passed before the turn ended; wait can still report the outcome",
        )),
        () = interrupted() => Err(Error::new(
            ErrorCode::Interrupted,
            "interrupted before the turn ended; wait can still report the outcome",
        )),
    }
}

/// `e` with what the observation was still waiting for, when the deadline or a signal ended
/// it.
pub fn note_waiting(mut e: Error, waiting_for: &str) -> Error {
    if matches!(e.code, ErrorCode::Timeout | ErrorCode::Interrupted) && !waiting_for.is_empty() {
        e.message = format!("{}; {waiting_for}", e.message);
    }
    e
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::Outgoing;
    use crate::model::{AgentError, Caller};
    use crate::store::NewIntent;

    fn pending(store: &Store, id: &str) {
        let message = Outgoing {
            text: "x",
            delivered: "x",
            from: &Caller::UNKNOWN,
            depth: 0,
        };
        store
            .insert_intent(&NewIntent {
                receipt_id: id,
                handle: "codex:t",
                client_msg_id: &format!("c-{id}"),
                message: &message,
            })
            .unwrap();
    }

    fn state(store: &Store, id: &str) -> ReceiptState {
        store.receipt(id).unwrap().unwrap().state
    }

    /// An accepted message whose receipt cannot be read is not a success, which the caller
    /// could take as a message without a receipt and send again. A refusal before anything
    /// was recorded stays as the agent gave it.
    #[test]
    fn unreadable_receipt_is_no_success() {
        let s = Store::memory();
        let refusal = Error::new(ErrorCode::Precondition, "no such session");
        let e = settle(
            &s,
            "codex:t".into(),
            Err(refusal),
            Some("gone"),
            Vec::new(),
            Progress::Running,
        )
        .unwrap_err();
        assert_eq!(e.message, "no such session");
        assert!(e.receipt.is_none());
        let denied = Approval {
            handle: "codex:t".into(),
            turn_id: None,
            item_id: None,
            request_id: serde_json::json!(0),
            kind: "item/commandExecution/requestApproval".into(),
            summary: "rm x".into(),
            outcome: ApprovalOutcome::Declined,
            raw: serde_json::Value::Null,
        };
        let e = settle(
            &s,
            "codex:t".into(),
            Ok(None),
            Some("gone"),
            vec![denied],
            Progress::Running,
        )
        .unwrap_err();
        assert!(
            e.message.contains("gone") && e.message.contains("codex:t"),
            "{}",
            e.message
        );
        assert_eq!(
            e.approvals.len(),
            1,
            "the approvals seen stay with the error"
        );
    }

    /// A lost outcome keeps the intent recoverable, only an agent refusal is final, and
    /// neither overwrites an acceptance another command already recorded.
    #[test]
    fn submission_failures_settle_by_certainty() {
        let s = Store::memory();
        pending(&s, "lost");
        submit_failed(&s, "lost", Error::new(ErrorCode::Timeout, "no response"));
        assert_eq!(state(&s, "lost"), ReceiptState::Unknown);
        // Later proof of delivery (history, queue, inbox, run log).
        s.accept("lost", None, Some("turn-1"), None).unwrap();
        assert_eq!(state(&s, "lost"), ReceiptState::Accepted);

        pending(&s, "refused");
        let agent_error = AgentError {
            code: -32600,
            message: "stale turn".into(),
            data: None,
        };
        submit_failed(
            &s,
            "refused",
            Error::from_agent(ErrorCode::Precondition, agent_error),
        );
        assert_eq!(state(&s, "refused"), ReceiptState::Rejected);

        pending(&s, "raced");
        s.accept("raced", Some("q1"), None, None).unwrap();
        s.settle_unaccepted("raced", ReceiptState::Unknown, None)
            .unwrap();
        assert_eq!(state(&s, "raced"), ReceiptState::Accepted);
    }

    /// `wait` and `stop` take only a receipt of the session they name, and `stop` refuses a
    /// turn that no agent-talk message started.
    #[test]
    fn turn_refs_stay_within_their_session() {
        let s = Store::memory();
        pending(&s, "r1");
        s.accept("r1", None, Some("turn-1"), None).unwrap();
        let receipt = |r: &str| TurnRef::Receipt(r.into());
        let turn = |t: &str| TurnRef::Turn(t.into());
        let found = |handle, target| stop_receipt(&s, handle, &target).map(|r| r.receipt_id);
        assert_eq!(found("codex:t", receipt("r1")).unwrap(), "r1");
        assert_eq!(found("codex:t", turn("turn-1")).unwrap(), "r1");
        for (handle, target) in [
            ("codex:other", receipt("r1")),
            ("codex:other", turn("turn-1")),
            ("codex:t", turn("turn-2")),
            ("codex:t", receipt("r2")),
        ] {
            let e = found(handle, target).unwrap_err();
            assert_eq!(e.code, ErrorCode::Precondition, "{handle}: {}", e.message);
        }
        let e = wait_receipt(&s, "codex:other", "r1").unwrap_err();
        assert_eq!(e.code, ErrorCode::Precondition);
    }

    /// A deadline that passed while an approval was unanswered reports `waiting`, also when
    /// agent-talk's cancel then withdrew the request.
    #[test]
    fn unanswered_approval_at_the_deadline_is_waiting() {
        let s = Store::memory();
        let approval = |outcome| Approval {
            handle: "devin:s".into(),
            turn_id: None,
            item_id: None,
            request_id: serde_json::json!(0),
            kind: "session/request_permission".into(),
            summary: "touch x".into(),
            outcome,
            raw: serde_json::Value::Null,
        };
        let progress = |outcome| {
            let deadline = Error::new(ErrorCode::Timeout, "deadline");
            let approvals = vec![approval(outcome)];
            settle(
                &s,
                "devin:s".into(),
                Err(deadline),
                None,
                approvals,
                Progress::Running,
            )
            .unwrap_err()
            .state
        };
        assert_eq!(progress(ApprovalOutcome::Pending), Some(Progress::Waiting));
        assert_eq!(
            progress(ApprovalOutcome::Cancelled),
            Some(Progress::Waiting)
        );
        assert_eq!(progress(ApprovalOutcome::Declined), Some(Progress::Running));
    }
}
