use super::*;
use crate::proto_types::rpc_v1::manager_consumer_service_server::ManagerConsumerService;
use crate::proto_types::rpc_v1::manager_trusted_read_service_server::ManagerTrustedReadService;

fn question(summary: &str) -> v1::HumanInputQuestion {
    v1::HumanInputQuestion {
        kind: v1::HumanInputQuestionKind::NeedsClarification as i32,
        summary: summary.into(),
        detail: Some("which API version should be used?\nv1 or v2".into()),
        run_id: Some("run-human-input".into()),
    }
}

struct ClaimedGateway {
    server: GrpcServer,
    worker: GrpcServer,
    issue_id: uuid::Uuid,
    request: rpc_v1::IssueGatewayBlockForInputRequest,
}

async fn claimed_gateway(root: &TempDir, gateway_id: &str) -> ClaimedGateway {
    let claimed = claimed_awaiting_review_gateway(root, gateway_id, "run-human-input").await;
    let request = rpc_v1::IssueGatewayBlockForInputRequest {
        issue_id: claimed.issue_id.to_string(),
        capability_id: claimed.request.capability_id,
        expected_revision: claimed.request.expected_revision,
        idempotency_key: format!("{gateway_id}-block"),
        question: Some(question("need a decision")),
    };
    ClaimedGateway {
        server: claimed.server,
        worker: claimed.worker,
        issue_id: claimed.issue_id,
        request,
    }
}

async fn block_for_input(
    worker: &GrpcServer,
    request: rpc_v1::IssueGatewayBlockForInputRequest,
) -> Result<rpc_v1::IssueGatewayMutation, rpc_v1::IssueGatewayError> {
    match IssueGateway::block_for_input(worker, Request::new(request))
        .await
        .unwrap()
        .into_inner()
        .outcome
    {
        Some(rpc_v1::issue_gateway_mutation_response::Outcome::Success(value)) => Ok(value),
        Some(rpc_v1::issue_gateway_mutation_response::Outcome::Error(error)) => Err(error),
        None => panic!("block_for_input returned no outcome"),
    }
}

async fn heartbeat_error_code(
    worker: &GrpcServer,
    request: &rpc_v1::IssueGatewayBlockForInputRequest,
    key: &str,
) -> Option<String> {
    let response = IssueGateway::heartbeat(
        worker,
        Request::new(rpc_v1::IssueGatewayHeartbeatRequest {
            issue_id: request.issue_id.clone(),
            capability_id: request.capability_id.clone(),
            expected_revision: request.expected_revision,
            idempotency_key: key.into(),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    match response.outcome {
        Some(rpc_v1::issue_gateway_mutation_response::Outcome::Error(error)) => Some(error.code),
        _ => None,
    }
}

async fn primary_transition(
    server: &GrpcServer,
    issue_id: uuid::Uuid,
    key: &str,
    expected_revision: u64,
    target_state: v1::IssueState,
    edit: impl FnOnce(&mut manager_v1::TransitionIssueArgs),
) -> manager_v1::transition_issue_result::Outcome {
    let identity = server.app.manager_store_context().await.unwrap();
    let mut args = manager_v1::TransitionIssueArgs {
        context: Some(manager_v1::ManagerWriteContext {
            method: "manager_transition_issue".into(),
            target: format!("issue:{issue_id}"),
            schema_fingerprint: identity.schema_fingerprint.clone(),
            data_root_id: identity.data_root_id.clone(),
            contract_fingerprint: identity.contract_fingerprint.clone(),
            idempotency_key: key.into(),
            correlation_id: key.into(),
            actor_audit: Some(manager_v1::ActorAudit {
                actor_id: "reviewer".into(),
                actor_kind: v1::ActorKind::Human as i32,
                ..Default::default()
            }),
        }),
        issue_id: issue_id.to_string(),
        expected_revision: Some(expected_revision),
        target_state: target_state as i32,
        ..Default::default()
    };
    edit(&mut args);
    ManagerConsumerService::transition_issue(server, Request::new(args))
        .await
        .unwrap()
        .into_inner()
        .outcome
        .expect("transition returns an outcome")
}

fn manager_error_code(outcome: &manager_v1::transition_issue_result::Outcome) -> Option<i32> {
    match outcome {
        manager_v1::transition_issue_result::Outcome::Error(error) => Some(error.code),
        manager_v1::transition_issue_result::Outcome::Success(_) => None,
    }
}

#[tokio::test]
async fn gateway_block_for_input_waits_for_a_human_and_consumes_the_capability() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input").await;
    let expected_revision = request.expected_revision.unwrap();

    let blocked = block_for_input(&worker, request.clone())
        .await
        .expect("claimed worker can wait for a human");
    assert_eq!(blocked.revision, expected_revision + 1);
    let issue = server.app.core.tracker().get(issue_id).await.unwrap();
    assert_eq!(issue.state, crate::tracker::IssueState::Blocked);
    assert_eq!(issue.lease_owner, None);
    let human_input = issue.human_input.expect("question is recorded");
    assert!(human_input.waiting);
    assert_eq!(human_input.question, request.question);

    // A replay of the same request returns the original receipt.
    assert_eq!(
        block_for_input(&worker, request.clone()).await.unwrap(),
        blocked
    );
    // The consumed capability can no longer authorize writes.
    assert_eq!(
        heartbeat_error_code(&worker, &request, "after-block-heartbeat")
            .await
            .as_deref(),
        Some("forbidden")
    );
    let conflicting = block_for_input(
        &worker,
        rpc_v1::IssueGatewayBlockForInputRequest {
            question: Some(question("a different question")),
            ..request
        },
    )
    .await
    .unwrap_err();
    assert_eq!(conflicting.code, "idempotency_conflict");
}

#[tokio::test]
async fn gateway_block_for_input_rejects_invalid_requests_and_keeps_the_capability() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input-invalid").await;

    let cases = [
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                idempotency_key: String::new(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                expected_revision: None,
                idempotency_key: "missing-revision".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                question: None,
                idempotency_key: "missing-question".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                question: Some(v1::HumanInputQuestion {
                    kind: v1::HumanInputQuestionKind::Unspecified as i32,
                    ..question("kind missing")
                }),
                idempotency_key: "missing-kind".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                question: Some(question("token=abc")),
                idempotency_key: "secret".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                question: Some(v1::HumanInputQuestion {
                    kind: 99,
                    ..question("kind unknown")
                }),
                idempotency_key: "unknown-kind".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                question: Some(question(&"x".repeat(1_025))),
                idempotency_key: "summary-too-long".into(),
                ..request.clone()
            },
            "invalid_argument",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                issue_id: uuid::Uuid::new_v4().to_string(),
                idempotency_key: "other-issue".into(),
                ..request.clone()
            },
            "forbidden",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                capability_id: "unknown".into(),
                idempotency_key: "unknown-capability".into(),
                ..request.clone()
            },
            "forbidden",
        ),
        (
            rpc_v1::IssueGatewayBlockForInputRequest {
                expected_revision: Some(request.expected_revision.unwrap() + 5),
                idempotency_key: "stale".into(),
                ..request.clone()
            },
            "revision_conflict",
        ),
    ];
    for (invalid, code) in cases {
        let key = invalid.idempotency_key.clone();
        let error = block_for_input(&worker, invalid).await.unwrap_err();
        assert_eq!(error.code, code, "{key}: {error:?}");
    }
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::InProgress
    );
    block_for_input(&worker, request)
        .await
        .expect("rejected requests did not consume the capability");
}

#[tokio::test]
async fn gateway_block_for_input_reports_an_already_blocked_issue() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        worker, request, ..
    } = claimed_gateway(&root, "gateway-human-input-blocked").await;
    let legacy = IssueGateway::transition(
        &worker,
        Request::new(rpc_v1::IssueGatewayTransitionRequest {
            issue_id: request.issue_id.clone(),
            target_state: v1::IssueState::Blocked as i32,
            capability_id: request.capability_id.clone(),
            expected_revision: request.expected_revision,
            idempotency_key: "legacy-block".into(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let revision = match legacy.outcome {
        Some(rpc_v1::issue_gateway_mutation_response::Outcome::Success(value)) => value.revision,
        outcome => panic!("legacy block failed: {outcome:?}"),
    };
    let error = block_for_input(
        &worker,
        rpc_v1::IssueGatewayBlockForInputRequest {
            expected_revision: Some(revision),
            ..request
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "precondition_failed");
    assert!(matches!(
        error.detail,
        Some(rpc_v1::issue_gateway_error::Detail::Precondition(detail))
            if detail.precondition_kind
                == rpc_v1::gateway_precondition_detail::PreconditionKind::IssueBlocked as i32
    ));
}

#[tokio::test]
async fn gateway_block_for_input_with_an_unknown_outcome_drops_the_capability() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input-unconfirmed").await;
    worker.fail_next_gateway_replay_persistence();
    let error = block_for_input(&worker, request.clone()).await.unwrap_err();
    assert_eq!(error.code, "unconfirmed");
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::Blocked
    );
    assert_eq!(
        heartbeat_error_code(&worker, &request, "after-unconfirmed")
            .await
            .as_deref(),
        Some("forbidden")
    );
}

#[tokio::test]
async fn primary_answered_resume_records_the_answer_and_is_bound_by_trusted_reads() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input-resume").await;
    let blocked = block_for_input(&worker, request).await.unwrap();
    let answer = v1::HumanInputAnswer {
        summary: Some("use v2".into()),
        detail: Some("v1 is deprecated".into()),
    };

    let resumed = primary_transition(
        &server,
        issue_id,
        "answered-resume",
        blocked.revision,
        v1::IssueState::Open,
        |args| args.human_input_answer = Some(answer.clone()),
    )
    .await;
    let operation = match resumed {
        manager_v1::transition_issue_result::Outcome::Success(mutation) => {
            mutation.operation.expect("durable operation")
        }
        outcome => panic!("answered resume failed: {outcome:?}"),
    };
    let issue = server.app.core.tracker().get(issue_id).await.unwrap();
    assert_eq!(issue.state, crate::tracker::IssueState::Open);
    let human_input = issue.human_input.expect("question and answer remain");
    assert!(!human_input.waiting);
    assert_eq!(human_input.answer, Some(answer.clone()));
    assert_eq!(
        human_input.answered_by_actor_id.as_deref(),
        Some("reviewer")
    );

    // The worker sees the answer and the reset counters in the ready list.
    let ready = IssueGateway::list_ready(
        &worker,
        Request::new(rpc_v1::IssueGatewayListReadyRequest {
            page_size: 10,
            page_token: None,
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let listed = match ready.outcome {
        Some(rpc_v1::issue_gateway_list_ready_response::Outcome::Success(page)) => page
            .issues
            .into_iter()
            .filter_map(|item| item.issue)
            .find(|issue| issue.issue_id == issue_id.to_string())
            .expect("resumed issue is ready"),
        outcome => panic!("ready list failed: {outcome:?}"),
    };
    assert_eq!(
        listed.human_input.and_then(|value| value.answer),
        Some(answer.clone())
    );
    assert_eq!(listed.execution.map(|value| value.claim_count), Some(0));

    // The answer is kept in the durable envelope, so the operation can be
    // bound to the native history.
    let identity = server.app.manager_store_context().await.unwrap();
    let history = ManagerTrustedReadService::list_issue_history(
        &server,
        Request::new(manager_v1::ListIssueHistoryArgs {
            context: Some(identity),
            issue_id: issue_id.to_string(),
            page: Some(manager_v1::PageRequest {
                page_size: 100,
                ..Default::default()
            }),
            manager_operation_id: Some(operation.operation_id.clone()),
            downstream_operation_id: Some(operation.downstream_operation_id.clone()),
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let entries = match history.outcome {
        Some(manager_v1::list_issue_history_result::Outcome::Success(page)) => page.entries,
        outcome => panic!("bound history read failed: {outcome:?}"),
    };
    assert!(entries.iter().any(|entry| {
        entry.downstream_operation_id == operation.downstream_operation_id
            && entry
                .state_change
                .as_ref()
                .is_some_and(|change| change.human_input_answer.as_ref() == Some(&answer))
    }));
}

#[tokio::test]
async fn primary_rejects_questions_and_answers_outside_a_wait() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input-primary").await;

    let forged = primary_transition(
        &server,
        issue_id,
        "primary-question",
        request.expected_revision.unwrap(),
        v1::IssueState::Blocked,
        |args| args.human_input_question = Some(question("forged")),
    )
    .await;
    assert_eq!(
        manager_error_code(&forged),
        Some(manager_v1::ManagerErrorCode::ManagerInvalidArgument as i32),
        "{forged:?}"
    );
    let unchanged = server.app.core.tracker().get(issue_id).await.unwrap();
    assert_eq!(unchanged.state, crate::tracker::IssueState::InProgress);
    assert_eq!(unchanged.human_input, None);

    // A worker-held BLOCKED is not a human-input wait.
    let legacy = IssueGateway::transition(
        &worker,
        Request::new(rpc_v1::IssueGatewayTransitionRequest {
            issue_id: request.issue_id.clone(),
            target_state: v1::IssueState::Blocked as i32,
            capability_id: request.capability_id.clone(),
            expected_revision: request.expected_revision,
            idempotency_key: "legacy-block".into(),
            ..Default::default()
        }),
    )
    .await
    .unwrap()
    .into_inner();
    let revision = match legacy.outcome {
        Some(rpc_v1::issue_gateway_mutation_response::Outcome::Success(value)) => value.revision,
        outcome => panic!("legacy block failed: {outcome:?}"),
    };
    let answered = primary_transition(
        &server,
        issue_id,
        "answer-legacy",
        revision,
        v1::IssueState::Open,
        |args| {
            args.human_input_answer = Some(v1::HumanInputAnswer {
                summary: Some("late".into()),
                detail: None,
            })
        },
    )
    .await;
    assert_eq!(
        manager_error_code(&answered),
        Some(manager_v1::ManagerErrorCode::ManagerInvalidArgument as i32),
        "{answered:?}"
    );
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::Blocked
    );
}

#[tokio::test]
async fn gateway_block_for_input_failing_before_the_manager_keeps_the_capability() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        worker,
        issue_id,
        request,
    } = claimed_gateway(&root, "gateway-human-input-unsent").await;
    worker.fail_next_gateway_store_context();
    let error = block_for_input(&worker, request.clone()).await.unwrap_err();
    assert_eq!(error.code, "unavailable");
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::InProgress
    );
    // Nothing reached the Manager, so the same key and capability still work.
    block_for_input(&worker, request)
        .await
        .expect("identical request is retried after an unsent failure");
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::Blocked
    );
}

#[tokio::test]
async fn primary_rejects_an_answer_sent_with_a_lease_capability() {
    let root = TempDir::new().unwrap();
    let ClaimedGateway {
        server,
        issue_id,
        request,
        ..
    } = claimed_gateway(&root, "gateway-human-input-answer-lease").await;
    let rejected = primary_transition(
        &server,
        issue_id,
        "answer-with-lease",
        request.expected_revision.unwrap(),
        v1::IssueState::Blocked,
        |args| {
            args.lease_handle = Some(b"any-handle".to_vec());
            args.human_input_answer = Some(v1::HumanInputAnswer {
                summary: Some("dropped otherwise".into()),
                detail: None,
            });
        },
    )
    .await;
    assert_eq!(
        manager_error_code(&rejected),
        Some(manager_v1::ManagerErrorCode::ManagerInvalidArgument as i32),
        "{rejected:?}"
    );
    assert_eq!(
        server.app.core.tracker().get(issue_id).await.unwrap().state,
        crate::tracker::IssueState::InProgress
    );
}
