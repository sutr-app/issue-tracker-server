//! Human-input wait records, execution counters, and the latest
//! awaiting-review completion kept in Issue metadata so consumers can decide
//! from the Issue view without scanning history.

use crate::{
    error::TrackerError,
    manager::operations::DISPLAY_SAFE_TEXT_MAX_CHARS,
    model::{ExecutionCounters, IssueMetadata, IssueState},
    tracker::{
        artifact_fs::reject_secret,
        conversion::instant,
        issue_write::{MAX_FREE_TEXT_BYTES, MAX_RUN_ID_BYTES, blank_or_control},
    },
    v1,
};
use prost::Message;

/// One completion this large can be listed 16 times within the 4 MiB
/// response limit; larger ones are summarized so a page stays bounded.
const MAX_LATEST_AWAITING_REVIEW_BYTES: usize = 256 * 1024;

/// The Manager's display-safe length rule. Control characters are rejected
/// anywhere, not only inside the trimmed text, because the value is stored as
/// sent rather than normalized.
fn display_safe(value: &str) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && trimmed.chars().count() <= DISPLAY_SAFE_TEXT_MAX_CHARS
        && !value.chars().any(char::is_control)
}

/// Details are free-form explanations, so line structure is preserved while
/// other control characters stay rejected.
fn bounded_detail(value: &str) -> bool {
    !value.trim().is_empty()
        && value.len() <= MAX_FREE_TEXT_BYTES
        && !value
            .chars()
            .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
}

fn invalid(message: &str) -> TrackerError {
    TrackerError::InvalidState(message.into())
}

pub(crate) fn validate_question(question: &v1::HumanInputQuestion) -> Result<(), TrackerError> {
    match v1::HumanInputQuestionKind::try_from(question.kind) {
        Ok(v1::HumanInputQuestionKind::Unspecified) | Err(_) => {
            return Err(invalid("human input question kind is invalid"));
        }
        Ok(_) => {}
    }
    if !display_safe(&question.summary) {
        return Err(invalid("human input question summary is invalid"));
    }
    if question
        .detail
        .as_deref()
        .is_some_and(|v| !bounded_detail(v))
    {
        return Err(invalid("human input question detail is invalid"));
    }
    if question
        .run_id
        .as_deref()
        .is_some_and(|run_id| blank_or_control(run_id) || run_id.len() > MAX_RUN_ID_BYTES)
    {
        return Err(invalid("human input question run_id is invalid"));
    }
    reject_secret([
        question.summary.as_str(),
        question.detail.as_deref().unwrap_or_default(),
        question.run_id.as_deref().unwrap_or_default(),
    ])
}

pub(crate) fn validate_answer(answer: &v1::HumanInputAnswer) -> Result<(), TrackerError> {
    // An answer without content would be indistinguishable from resuming
    // without an answer while still recording who answered and when.
    if answer.summary.is_none() && answer.detail.is_none() {
        return Err(invalid("human input answer has no content"));
    }
    if answer.summary.as_deref().is_some_and(|v| !display_safe(v)) {
        return Err(invalid("human input answer summary is invalid"));
    }
    if answer.detail.as_deref().is_some_and(|v| !bounded_detail(v)) {
        return Err(invalid("human input answer detail is invalid"));
    }
    reject_secret([
        answer.summary.as_deref().unwrap_or_default(),
        answer.detail.as_deref().unwrap_or_default(),
    ])
}

fn is_waiting(metadata: &IssueMetadata) -> bool {
    metadata
        .human_input
        .as_ref()
        .is_some_and(|value| value.waiting)
}

/// Records an answer, which is accepted only when resuming a human-input wait.
pub(crate) fn admit_answer(
    metadata: &mut IssueMetadata,
    old_state: IssueState,
    new_state: IssueState,
    answer: Option<&v1::HumanInputAnswer>,
    actor_id: &str,
    timestamp: u64,
) -> Result<(), TrackerError> {
    let Some(answer) = answer else {
        return Ok(());
    };
    if !(old_state == IssueState::Blocked && new_state == IssueState::Open && is_waiting(metadata))
    {
        return Err(invalid(
            "a human input answer is allowed only when resuming a human input wait",
        ));
    }
    record_answer(metadata, answer, actor_id, timestamp);
    Ok(())
}

/// Applies the bookkeeping shared by every state change. The rules depend only
/// on the state pair: actor metadata is self-reported and cannot authorize a
/// reset, and maintenance recovery (IN_PROGRESS -> OPEN) must not reset the
/// counters, or a lease-losing failure could be retried forever.
pub(crate) fn apply_state_change(
    metadata: &mut IssueMetadata,
    old_state: IssueState,
    new_state: IssueState,
    timestamp: u64,
) {
    if old_state == IssueState::Blocked
        && new_state != IssueState::Blocked
        && let Some(human_input) = metadata.human_input.as_mut()
    {
        human_input.waiting = false;
    }
    if new_state != IssueState::AwaitingReview {
        metadata.latest_awaiting_review = None;
    }
    match (old_state, new_state) {
        (IssueState::Blocked | IssueState::Canceled, IssueState::Open) => {
            metadata.execution = ExecutionCounters {
                claim_count: 0,
                review_return_count: 0,
                counted_since: Some(timestamp),
            };
        }
        (IssueState::AwaitingReview, IssueState::Open) => {
            metadata.execution.claim_count = 0;
            metadata.execution.review_return_count =
                metadata.execution.review_return_count.saturating_add(1);
        }
        _ => {}
    }
}

pub(crate) fn record_claim(metadata: &mut IssueMetadata) {
    metadata.execution.claim_count = metadata.execution.claim_count.saturating_add(1);
}

pub(crate) fn record_question(
    metadata: &mut IssueMetadata,
    question: &v1::HumanInputQuestion,
    timestamp: u64,
) {
    // Only the latest pair is kept; earlier pairs remain in history.
    metadata.human_input = Some(v1::IssueHumanInput {
        waiting: true,
        question: Some(question.clone()),
        asked_at: Some(instant(timestamp)),
        ..Default::default()
    });
}

fn record_answer(
    metadata: &mut IssueMetadata,
    answer: &v1::HumanInputAnswer,
    actor_id: &str,
    timestamp: u64,
) {
    if let Some(human_input) = metadata.human_input.as_mut() {
        human_input.answer = Some(answer.clone());
        human_input.answered_at = Some(instant(timestamp));
        human_input.answered_by_actor_id = Some(actor_id.to_owned());
    }
}

pub(crate) fn latest_awaiting_review(
    completion: &v1::AwaitingReviewCompletion,
    timestamp: u64,
) -> v1::LatestAwaitingReview {
    latest_awaiting_review_with_limit(completion, timestamp, MAX_LATEST_AWAITING_REVIEW_BYTES)
}

pub(crate) fn latest_awaiting_review_with_limit(
    completion: &v1::AwaitingReviewCompletion,
    timestamp: u64,
    limit: usize,
) -> v1::LatestAwaitingReview {
    let truncated = completion.encoded_len() > limit;
    v1::LatestAwaitingReview {
        run_id: completion.run_id.clone(),
        full_commit_id: completion.full_commit_id.clone(),
        entered_at: Some(instant(timestamp)),
        completion: (!truncated).then(|| completion.clone()),
        truncated,
    }
}

pub(crate) fn execution_proto(
    counters: &ExecutionCounters,
    created_at: u64,
) -> v1::IssueExecutionCounters {
    v1::IssueExecutionCounters {
        claim_count: counters.claim_count,
        review_return_count: counters.review_return_count,
        counted_since: Some(instant(counters.counted_since.unwrap_or(created_at))),
    }
}
