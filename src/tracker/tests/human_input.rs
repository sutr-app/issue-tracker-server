use super::super::*;
use crate::{model::ExecutionCounters, tracker::human_input::latest_awaiting_review_with_limit};
use tempfile::TempDir;

const GATEWAY_ACTOR: &str = "issue-tracker:external-agent";

fn question(summary: &str) -> v1::HumanInputQuestion {
    v1::HumanInputQuestion {
        kind: v1::HumanInputQuestionKind::NeedsClarification as i32,
        summary: summary.into(),
        detail: Some("which API version should be used?\nv1 or v2".into()),
        run_id: Some("run-1".into()),
    }
}

fn answer(summary: &str) -> v1::HumanInputAnswer {
    v1::HumanInputAnswer {
        summary: Some(summary.into()),
        detail: Some("use v2".into()),
    }
}

async fn open_tracker() -> (TempDir, Tracker) {
    let root = TempDir::new().unwrap();
    let tracker = Tracker::open(root.path()).await.unwrap();
    (root, tracker)
}

async fn claimed(tracker: &Tracker, key: &str) -> Issue {
    let issue = tracker.create(key, "human input").await.unwrap();
    tracker
        .claim(
            issue.id,
            "worker",
            issue.revision,
            60,
            &format!("{key}-claim"),
        )
        .await
        .unwrap()
}

async fn block(
    tracker: &Tracker,
    issue: &Issue,
    operation_id: &str,
    value: &v1::HumanInputQuestion,
) -> Result<(), TrackerError> {
    tracker
        .block_issue_for_input(
            issue.id,
            issue.revision,
            operation_id,
            issue.lease_handle.as_deref(),
            Some(issue.revision),
            GATEWAY_ACTOR,
            Some("session-1"),
            "correlation-1",
            value,
        )
        .await
}

/// Claims a fresh issue and moves it into a human-input wait.
async fn waiting(tracker: &Tracker, key: &str) -> Issue {
    let issue = claimed(tracker, key).await;
    block(
        tracker,
        &issue,
        &format!("{key}-block"),
        &question("need a decision"),
    )
    .await
    .unwrap();
    tracker.get(issue.id).await.unwrap()
}

async fn resume(
    tracker: &Tracker,
    issue: &Issue,
    operation_id: &str,
    target: IssueState,
    value: Option<&v1::HumanInputAnswer>,
) -> Result<Issue, TrackerError> {
    tracker
        .transition_with_context(
            issue.id,
            target,
            issue.revision,
            operation_id,
            None,
            None,
            "human-reviewer",
            None,
            operation_id,
            None,
            None,
            value,
        )
        .await
}

#[tokio::test]
async fn block_for_input_releases_the_claim_and_records_a_waiting_question() {
    let (_root, tracker) = open_tracker().await;
    let issue = claimed(&tracker, "block").await;
    let value = question("need a decision");

    block(&tracker, &issue, "block-op", &value).await.unwrap();

    let blocked = tracker.get(issue.id).await.unwrap();
    assert_eq!(blocked.state, IssueState::Blocked);
    assert_eq!(blocked.revision, issue.revision + 1);
    assert_eq!(blocked.lease_owner, None);
    assert_eq!(blocked.lease_expires_at, None);
    let human_input = blocked.human_input.expect("question is projected");
    assert!(human_input.waiting);
    assert_eq!(human_input.question, Some(value.clone()));
    assert!(human_input.asked_at.is_some());
    assert_eq!(human_input.answer, None);
    assert!(tracker.ready(now()).await.unwrap().is_empty());

    let history = tracker.list_history(issue.id).await.unwrap();
    assert!(history.iter().any(|entry| {
        entry.state_change.as_ref().is_some_and(|change| {
            change.new_state == v1::IssueState::Blocked as i32
                && change.human_input_question.as_ref() == Some(&value)
        })
    }));

    // The same operation replays without the consumed lease handle and does
    // not write a second revision.
    tracker
        .block_issue_for_input(
            issue.id,
            issue.revision,
            "block-op",
            None,
            Some(issue.revision),
            GATEWAY_ACTOR,
            Some("session-1"),
            "correlation-1",
            &value,
        )
        .await
        .expect("identical operation replays");
    assert_eq!(
        tracker.get(issue.id).await.unwrap().revision,
        blocked.revision
    );
    let different = block(&tracker, &issue, "block-op", &question("other")).await;
    assert!(matches!(different, Err(TrackerError::IdempotencyConflict)));
}

#[tokio::test]
async fn block_for_input_rejects_invalid_requests_without_side_effects() {
    let (_root, tracker) = open_tracker().await;
    let issue = claimed(&tracker, "invalid").await;
    let invalid_questions = [
        v1::HumanInputQuestion {
            kind: v1::HumanInputQuestionKind::Unspecified as i32,
            ..question("kind missing")
        },
        v1::HumanInputQuestion {
            kind: 99,
            ..question("kind unknown")
        },
        question("   "),
        question(&"x".repeat(1_025)),
        question("line\nbreak"),
        v1::HumanInputQuestion {
            detail: Some("d".repeat(16 * 1024 + 1)),
            ..question("detail too long")
        },
        v1::HumanInputQuestion {
            detail: Some("bell\u{7}".into()),
            ..question("detail control")
        },
        v1::HumanInputQuestion {
            run_id: Some("r".repeat(257)),
            ..question("run id too long")
        },
        question("token=abc"),
        v1::HumanInputQuestion {
            detail: Some("Bearer abc".into()),
            ..question("secret detail")
        },
    ];
    for (index, value) in invalid_questions.iter().enumerate() {
        let result = block(&tracker, &issue, &format!("invalid-{index}"), value).await;
        assert!(
            matches!(
                result,
                Err(TrackerError::InvalidState(_) | TrackerError::SecretRejected)
            ),
            "question {index} must be rejected: {result:?}"
        );
    }
    let boundary = v1::HumanInputQuestion {
        detail: Some("d".repeat(16 * 1024)),
        run_id: Some("r".repeat(256)),
        ..question(&"x".repeat(1_024))
    };

    let stale = Issue {
        revision: issue.revision + 1,
        ..issue.clone()
    };
    assert!(matches!(
        block(&tracker, &stale, "stale", &boundary).await,
        Err(TrackerError::RevisionConflict { .. })
    ));
    let wrong_handle = Issue {
        lease_handle: Some("not-the-handle".into()),
        ..issue.clone()
    };
    assert!(matches!(
        block(&tracker, &wrong_handle, "wrong-handle", &boundary).await,
        Err(TrackerError::InvalidLease { .. })
    ));

    let unchanged = tracker.get(issue.id).await.unwrap();
    assert_eq!(unchanged.state, IssueState::InProgress);
    assert_eq!(unchanged.revision, issue.revision);
    assert!(unchanged.lease_owner.is_some());
    assert_eq!(unchanged.human_input, None);

    block(&tracker, &issue, "boundary", &boundary)
        .await
        .expect("boundary values are accepted");

    let open = tracker.create("not-claimed", "open issue").await.unwrap();
    assert!(matches!(
        block(&tracker, &open, "open", &question("q")).await,
        Err(TrackerError::InvalidStateTransition(_))
    ));
}

#[tokio::test]
async fn answered_resume_records_the_answer_and_ends_the_wait() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "answered").await;
    let value = answer("use v2");

    let resumed = resume(&tracker, &blocked, "resume", IssueState::Open, Some(&value))
        .await
        .unwrap();

    assert_eq!(resumed.state, IssueState::Open);
    let human_input = resumed.human_input.expect("question and answer remain");
    assert!(!human_input.waiting);
    assert_eq!(human_input.answer, Some(value.clone()));
    assert!(human_input.answered_at.is_some());
    assert_eq!(
        human_input.answered_by_actor_id.as_deref(),
        Some("human-reviewer")
    );
    assert_eq!(resumed.execution.claim_count, 0);
    assert_eq!(tracker.ready(now()).await.unwrap().len(), 1);
    let history = tracker.list_history(blocked.id).await.unwrap();
    assert!(history.iter().any(|entry| {
        entry
            .state_change
            .as_ref()
            .is_some_and(|change| change.human_input_answer.as_ref() == Some(&value))
    }));
}

#[tokio::test]
async fn unanswered_resume_keeps_the_question_and_later_blocks_are_not_waits() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "unanswered").await;
    let resumed = resume(&tracker, &blocked, "resume", IssueState::Open, None)
        .await
        .unwrap();
    let human_input = resumed.human_input.clone().expect("question remains");
    assert!(!human_input.waiting);
    assert_eq!(human_input.answer, None);

    // A later BLOCKED through the existing worker transition keeps its claim
    // and must not be mistaken for a human-input wait.
    let claim = tracker
        .claim(resumed.id, "worker", resumed.revision, 60, "reclaim")
        .await
        .unwrap();
    let legacy = tracker
        .transition(
            claim.id,
            IssueState::Blocked,
            claim.revision,
            "legacy-block",
            claim.lease_handle.as_deref(),
        )
        .await
        .unwrap();
    assert!(legacy.lease_owner.is_some());
    assert!(
        !legacy
            .human_input
            .as_ref()
            .expect("question remains")
            .waiting
    );
    let rejected = resume(
        &tracker,
        &legacy,
        "legacy-answer",
        IssueState::Open,
        Some(&answer("late")),
    )
    .await;
    assert!(matches!(rejected, Err(TrackerError::InvalidState(_))));

    // Existing claim continuation: resuming a worker-held BLOCKED keeps the
    // claim, and still resets the counters.
    let legacy = tracker.get(legacy.id).await.unwrap();
    let reopened = resume(&tracker, &legacy, "legacy-resume", IssueState::Open, None)
        .await
        .unwrap();
    assert!(reopened.lease_owner.is_some());
    assert_eq!(reopened.execution.claim_count, 0);
}

#[tokio::test]
async fn an_answer_is_rejected_outside_a_waiting_resume() {
    let (_root, tracker) = open_tracker().await;
    let open = tracker.create("plain", "plain issue").await.unwrap();
    assert!(matches!(
        resume(
            &tracker,
            &open,
            "defer",
            IssueState::Deferred,
            Some(&answer("a"))
        )
        .await,
        Err(TrackerError::InvalidState(_))
    ));
    let blocked = waiting(&tracker, "cancel").await;
    assert!(matches!(
        tracker
            .transition_with_context(
                blocked.id,
                IssueState::Canceled,
                blocked.revision,
                "cancel-with-answer",
                None,
                None,
                "human-reviewer",
                None,
                "cancel-with-answer",
                None,
                Some(&v1::transition_issue_args::TerminalReport::Cancellation(
                    v1::CancellationReport {
                        classification: v1::CancellationClass::Other as i32,
                    },
                )),
                Some(&answer("a")),
            )
            .await,
        Err(TrackerError::InvalidState(_))
    ));
    let invalid = v1::HumanInputAnswer {
        summary: Some("line\nbreak".into()),
        detail: None,
    };
    assert!(matches!(
        resume(
            &tracker,
            &blocked,
            "invalid",
            IssueState::Open,
            Some(&invalid)
        )
        .await,
        Err(TrackerError::InvalidState(_))
    ));
    let unchanged = tracker.get(blocked.id).await.unwrap();
    assert_eq!(unchanged.state, IssueState::Blocked);
    assert!(unchanged.human_input.unwrap().waiting);
}

#[tokio::test]
async fn cancel_ends_the_wait() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "cancel").await;
    let canceled = tracker
        .transition_with_context(
            blocked.id,
            IssueState::Canceled,
            blocked.revision,
            "cancel",
            None,
            None,
            "human-reviewer",
            None,
            "cancel",
            None,
            Some(&v1::transition_issue_args::TerminalReport::Cancellation(
                v1::CancellationReport {
                    classification: v1::CancellationClass::Other as i32,
                },
            )),
            None,
        )
        .await
        .unwrap();
    assert!(!canceled.human_input.unwrap().waiting);
}

#[tokio::test]
async fn execution_counters_follow_the_reset_rules() {
    let (_root, tracker) = open_tracker().await;
    let issue = tracker.create("counters", "counters").await.unwrap();
    assert_eq!(issue.execution, ExecutionCounters::default());
    assert_eq!(
        crate::tracker::conversion::issue_proto(&issue).execution,
        Some(v1::IssueExecutionCounters {
            claim_count: 0,
            review_return_count: 0,
            counted_since: Some(crate::tracker::conversion::instant(issue.created_at)),
        })
    );

    // Release keeps the count.
    let first = tracker
        .claim(issue.id, "worker", issue.revision, 60, "claim-1")
        .await
        .unwrap();
    assert_eq!(first.execution.claim_count, 1);
    let released = tracker
        .release(
            first.id,
            "worker",
            first.lease_handle.as_deref().unwrap(),
            first.revision,
            "release-1",
        )
        .await
        .unwrap();
    assert_eq!(released.execution.claim_count, 1);

    // Completion into review and a review return.
    let second = tracker
        .claim(issue.id, "worker", released.revision, 60, "claim-2")
        .await
        .unwrap();
    assert_eq!(second.execution.claim_count, 2);
    let completion = super::awaiting_review_completion("run-counters");
    tracker
        .complete_execution_to_awaiting_review(
            issue.id,
            second.revision,
            "review-1",
            second.lease_handle.as_deref(),
            Some(second.revision),
            GATEWAY_ACTOR,
            Some("run-counters"),
            "correlation",
            &completion,
        )
        .await
        .unwrap();
    let review = tracker.get(issue.id).await.unwrap();
    let latest = review
        .latest_awaiting_review
        .clone()
        .expect("latest completion is projected while awaiting review");
    assert_eq!(latest.completion, Some(completion.clone()));
    assert_eq!(latest.run_id, "run-counters");
    assert!(!latest.truncated);
    let returned = tracker
        .transition(
            issue.id,
            IssueState::Open,
            review.revision,
            "return-1",
            None,
        )
        .await
        .unwrap();
    assert_eq!(returned.latest_awaiting_review, None);
    assert_eq!(returned.execution.claim_count, 0);
    assert_eq!(returned.execution.review_return_count, 1);

    // CANCELED -> OPEN resets both counters.
    let canceled = tracker
        .transition_with_context(
            issue.id,
            IssueState::Canceled,
            returned.revision,
            "cancel",
            None,
            None,
            "human-reviewer",
            None,
            "cancel",
            None,
            Some(&v1::transition_issue_args::TerminalReport::Cancellation(
                v1::CancellationReport {
                    classification: v1::CancellationClass::Other as i32,
                },
            )),
            None,
        )
        .await
        .unwrap();
    let reopened = tracker
        .transition(
            issue.id,
            IssueState::Open,
            canceled.revision,
            "reopen",
            None,
        )
        .await
        .unwrap();
    assert_eq!(reopened.execution.review_return_count, 0);
    assert!(reopened.execution.counted_since.is_some());

    // A state change through UpdateIssue applies the same rules.
    let third = tracker
        .claim(issue.id, "worker", reopened.revision, 60, "claim-3")
        .await
        .unwrap();
    // UpdateIssue is rejected while a claim is held, so leave through the
    // unclaimed human-input wait.
    block(&tracker, &third, "block-3", &question("need a decision"))
        .await
        .unwrap();
    let blocked = tracker.get(issue.id).await.unwrap();
    assert_eq!(blocked.execution.claim_count, 1);
    let updated = tracker
        .update_issue_with_context(
            issue.id,
            &v1::IssuePatch {
                title: Some("reopened by update".into()),
                ..Default::default()
            },
            &[v1::IssueField::Title as i32],
            blocked.revision,
            "update-open",
            "human-reviewer",
            None,
            "update-open",
            Some(v1::IssueState::Open as i32),
            None,
        )
        .await
        .unwrap();
    assert_eq!(updated.execution.claim_count, 0);
    assert!(!updated.human_input.unwrap().waiting);
}

#[tokio::test]
async fn expired_claim_recovery_keeps_the_counters() {
    let (_root, tracker) = open_tracker().await;
    let issue = tracker.create("recover", "recover").await.unwrap();
    let claim = tracker
        .claim(issue.id, "worker", issue.revision, 0, "claim")
        .await
        .unwrap();
    let recovered = tracker
        .reconcile_expired_claim(issue.id, claim.revision, "recover")
        .await
        .unwrap();
    assert_eq!(recovered.state, IssueState::Open);
    assert_eq!(recovered.execution.claim_count, 1);
}

#[tokio::test]
async fn metadata_without_the_new_fields_reads_as_empty() {
    let (_root, tracker) = open_tracker().await;
    let issue = tracker.create("legacy", "legacy").await.unwrap();
    {
        let mut replica = tracker.inner.lock().await;
        let mut task = replica.get_task(issue.id).await.unwrap().unwrap();
        let mut ops = taskchampion::Operations::new();
        let mut metadata: serde_json::Value =
            serde_json::from_str(task.get_user_defined_attribute(ISSUE_METADATA_KEY).unwrap())
                .unwrap();
        let object = metadata.as_object_mut().unwrap();
        for key in ["human_input", "execution", "latest_awaiting_review"] {
            object.remove(key);
        }
        task.set_user_defined_attribute(ISSUE_METADATA_KEY, metadata.to_string(), &mut ops)
            .unwrap();
        replica.commit_operations(ops).await.unwrap();
    }
    let legacy = tracker.get(issue.id).await.unwrap();
    assert_eq!(legacy.human_input, None);
    assert_eq!(legacy.execution, ExecutionCounters::default());
    assert_eq!(legacy.latest_awaiting_review, None);
}

async fn snapshot_issue(tracker: &Tracker, operation_id: &str) -> v1::Issue {
    let record = tracker.get_operation_record(operation_id).await.unwrap();
    let Some(v1::operation_result_snapshot::Value::IssueMutation(mutation)) =
        record.result_snapshot.and_then(|snapshot| snapshot.value)
    else {
        panic!("{operation_id} marker has an issue mutation snapshot");
    };
    mutation.current.and_then(|details| details.issue).unwrap()
}

#[tokio::test]
async fn marker_snapshots_project_the_same_new_fields_as_reads() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "snapshot").await;
    let read = crate::tracker::conversion::issue_proto(&blocked);
    let snapshot = snapshot_issue(&tracker, "snapshot-block").await;
    assert!(
        snapshot
            .human_input
            .as_ref()
            .is_some_and(|value| value.waiting)
    );
    assert_eq!(snapshot.human_input, read.human_input);
    assert_eq!(snapshot.execution, read.execution);

    let resumed = resume(
        &tracker,
        &blocked,
        "snapshot-resume",
        IssueState::Open,
        Some(&answer("go")),
    )
    .await
    .unwrap();
    let read = crate::tracker::conversion::issue_proto(&resumed);
    let snapshot = snapshot_issue(&tracker, "snapshot-resume").await;
    assert!(
        read.human_input
            .as_ref()
            .is_some_and(|value| value.answer.is_some())
    );
    assert_eq!(snapshot.human_input, read.human_input);
    assert_eq!(snapshot.execution, read.execution);
}

#[tokio::test]
async fn operation_snapshots_omit_the_latest_awaiting_review() {
    let (_root, tracker) = open_tracker().await;
    let (issue_id, _, _) =
        super::create_awaiting_review_fixture(&tracker, "snapshot-review", "run-snapshot").await;
    assert!(
        tracker
            .get(issue_id)
            .await
            .unwrap()
            .latest_awaiting_review
            .is_some()
    );
    // History and reads already carry the completion; markers are kept for
    // every operation and must not duplicate it.
    let snapshot = snapshot_issue(&tracker, "snapshot-review").await;
    assert_eq!(snapshot.state, v1::IssueState::AwaitingReview as i32);
    assert_eq!(snapshot.latest_awaiting_review, None);
    let record = crate::tracker::operation_response::operation(
        "transition_issue",
        &crate::tracker::config::CallContext {
            operation_id: "live".into(),
            ..Default::default()
        },
        Some(&tracker.get(issue_id).await.unwrap()),
    );
    let Some(v1::operation_result_snapshot::Value::IssueMutation(mutation)) =
        record.result_snapshot.and_then(|snapshot| snapshot.value)
    else {
        panic!("live operation record has an issue mutation snapshot");
    };
    let live = mutation.current.and_then(|details| details.issue).unwrap();
    assert_eq!(live.latest_awaiting_review, None);
}

#[tokio::test]
async fn leaving_awaiting_review_for_a_terminal_state_clears_the_latest_completion() {
    let (_root, tracker) = open_tracker().await;
    let (issue_id, revision, _) =
        super::create_awaiting_review_fixture(&tracker, "review-done", "run-done").await;
    let done = tracker
        .transition_with_context(
            issue_id,
            IssueState::Done,
            revision,
            "approve",
            None,
            None,
            "human-reviewer",
            None,
            "approve",
            None,
            Some(&super::verified_completion_report("approved")),
            None,
        )
        .await
        .unwrap();
    assert_eq!(done.latest_awaiting_review, None);
}

#[tokio::test]
async fn deferring_a_wait_ends_it() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "defer").await;
    let deferred = resume(&tracker, &blocked, "defer", IssueState::Deferred, None)
        .await
        .unwrap();
    assert!(!deferred.human_input.unwrap().waiting);
}

#[tokio::test]
async fn block_for_input_requires_the_lease_capability() {
    let (_root, tracker) = open_tracker().await;
    let issue = claimed(&tracker, "no-handle").await;
    let without_handle = Issue {
        lease_handle: None,
        ..issue.clone()
    };
    assert!(matches!(
        block(&tracker, &without_handle, "no-handle", &question("q")).await,
        Err(TrackerError::InvalidLease { .. })
    ));
    assert_eq!(
        tracker.get(issue.id).await.unwrap().state,
        IssueState::InProgress
    );
}

#[tokio::test]
async fn answer_rules_match_display_text_and_reject_empty_answers() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "answer-rules").await;
    let empty = v1::HumanInputAnswer::default();
    assert!(matches!(
        resume(&tracker, &blocked, "empty", IssueState::Open, Some(&empty)).await,
        Err(TrackerError::InvalidState(message)) if message.contains("no content")
    ));
    // The length limit applies without surrounding whitespace.
    let padded = v1::HumanInputAnswer {
        summary: Some(format!("  {}  ", "x".repeat(1_024))),
        detail: None,
    };
    resume(
        &tracker,
        &blocked,
        "padded",
        IssueState::Open,
        Some(&padded),
    )
    .await
    .expect("surrounding whitespace does not count toward the limit");
}

#[tokio::test]
async fn answered_resume_replays_and_rejects_a_different_answer() {
    let (_root, tracker) = open_tracker().await;
    let blocked = waiting(&tracker, "answer-replay").await;
    let value = answer("use v2");
    let first = resume(&tracker, &blocked, "resume", IssueState::Open, Some(&value))
        .await
        .unwrap();
    let replayed = resume(&tracker, &blocked, "resume", IssueState::Open, Some(&value))
        .await
        .expect("identical operation replays");
    assert_eq!(replayed.revision, first.revision);
    assert!(matches!(
        resume(
            &tracker,
            &blocked,
            "resume",
            IssueState::Open,
            Some(&answer("use v1"))
        )
        .await,
        Err(TrackerError::IdempotencyConflict)
    ));
}

#[tokio::test]
async fn a_transition_without_an_answer_keeps_its_previous_marker_digest() {
    let (_root, tracker) = open_tracker().await;
    let issue = tracker.create("digest", "digest").await.unwrap();
    tracker
        .transition(
            issue.id,
            IssueState::Deferred,
            issue.revision,
            "defer",
            None,
        )
        .await
        .unwrap();
    // Digest inputs of operations recorded before answers existed; a replay
    // of such an operation must still match.
    let expected = crate::tracker::operation_log::marker_digest(&[
        issue.id.to_string().as_str(),
        IssueState::Deferred.as_str(),
        &issue.revision.to_string(),
        "",
        "",
        "",
        "",
    ]);
    let marker = {
        let mut replica = tracker.inner.lock().await;
        let task = replica.get_task(issue.id).await.unwrap().unwrap();
        serde_json::from_str::<serde_json::Value>(
            task.get_user_defined_attribute("lb.operation.defer")
                .unwrap(),
        )
        .unwrap()
    };
    assert_eq!(marker["payload_digest"].as_str(), Some(expected.as_str()));
}

#[test]
fn latest_awaiting_review_is_truncated_only_above_the_limit() {
    let completion = super::awaiting_review_completion("run-limit");
    let size = prost::Message::encoded_len(&completion);

    let full = latest_awaiting_review_with_limit(&completion, 10, size);
    assert_eq!(full.completion, Some(completion.clone()));
    assert!(!full.truncated);

    let truncated = latest_awaiting_review_with_limit(&completion, 10, size - 1);
    assert_eq!(truncated.completion, None);
    assert!(truncated.truncated);
    assert_eq!(truncated.run_id, completion.run_id);
    assert_eq!(truncated.full_commit_id, completion.full_commit_id);
    assert_eq!(
        truncated.entered_at,
        Some(crate::tracker::conversion::instant(10))
    );
}
