//! The write path added in 0003: creating workflows and enqueuing activities
//! through operations rather than direct INSERT.
//!
//! Requires AEGIS_TEST_DATABASE_URL pointing at a fresh disposable database
//! initialized from db/migrations. Run via scripts/write-path-test.sh.

use std::{env, time::Duration};

use flow_domain::{
    ActivityFailure, ActivityId, ActivityState, ExternalEffectPolicy, RetryPolicy, WorkflowId,
    WorkflowState,
};
use flow_storage_pg::{ActivityCompletion, ActivitySpec, PgStorage, StorageError};
use serde_json::{Value, json};
use tokio_postgres::{Client, NoTls, error::SqlState};

const LEASE: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(300);

async fn connect(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .expect("connect to disposable test database");
    tokio::spawn(async move {
        connection.await.expect("PostgreSQL connection failed");
    });
    client
}

struct Ctx {
    client: Client,
    storage: PgStorage,
    queue: String,
}

impl Ctx {
    async fn connect(queue: &str) -> Option<Self> {
        let Ok(dsn) = env::var("AEGIS_TEST_DATABASE_URL") else {
            eprintln!("SKIP: run scripts/write-path-test.sh to execute the write path tests");
            return None;
        };
        Some(Self {
            client: connect(&dsn).await,
            storage: PgStorage::new(connect(&dsn).await),
            queue: queue.to_owned(),
        })
    }

    fn spec(&self, activity: ActivityId, key: &str) -> ActivitySpec {
        ActivitySpec {
            activity_id: activity,
            activity_type: "http.request".to_owned(),
            queue: self.queue.clone(),
            input: json!({"url": "https://example.invalid", "method": "GET"}),
            idempotency_key: key.to_owned(),
            effect_policy: ExternalEffectPolicy::SafeToRetry,
            retry_policy: RetryPolicy::new(4, Duration::from_secs(2), Duration::from_secs(120))
                .expect("valid policy"),
            execution_timeout: TIMEOUT,
            delay: Duration::ZERO,
        }
    }
}

fn sqlstate(error: &tokio_postgres::Error) -> Option<&str> {
    error.code().map(SqlState::code)
}

/// A caller must not be able to place a workflow or an activity straight into a
/// running state, which is what every pre-0003 test fixture did.
#[tokio::test]
async fn rows_cannot_be_created_outside_the_write_path() {
    let Some(ctx) = Ctx::connect("write-path-insert-guard").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let direct = ctx
        .client
        .execute(
            "INSERT INTO aegis.workflows(id, state) VALUES ($1, 'Running')",
            &[&workflow.as_uuid()],
        )
        .await;
    assert_eq!(
        sqlstate(&direct.expect_err("a workflow must not be insertable as Running")),
        Some("P2005")
    );

    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    let state: String = ctx
        .client
        .query_one(
            "SELECT state FROM aegis.workflows WHERE id = $1",
            &[&workflow.as_uuid()],
        )
        .await
        .expect("read workflow")
        .get("state");
    assert_eq!(state, "Created", "a workflow is born in Created");

    // Activities likewise: no forged attempt counter, no forged lease.
    let forged = ctx
        .client
        .execute(
            "INSERT INTO aegis.activities(id, workflow_id, activity_type, queue, \
                 idempotency_key, effect_policy, state, attempt) \
             VALUES ($1, $2, 'x.y', 'q', 'forged-key', 'SafeToRetry', 'Pending', 7)",
            &[&ActivityId::new().as_uuid(), &workflow.as_uuid()],
        )
        .await;
    assert_eq!(
        sqlstate(&forged.expect_err("an activity must not be insertable with attempts")),
        Some("P2005")
    );
}

/// A workflow is not claimable until it is started, which is the whole reason
/// creation and start are separate operations.
#[tokio::test]
async fn activities_become_claimable_only_after_the_workflow_starts() {
    let Some(ctx) = Ctx::connect("write-path-start").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    assert!(
        !ctx.storage
            .create_workflow(workflow)
            .await
            .expect("duplicate create"),
        "creating the same workflow twice must report that nothing was created"
    );

    let enqueued = ctx
        .storage
        .enqueue_activity(workflow, &ctx.spec(activity, "write-path:start"))
        .await
        .expect("enqueue");
    assert_eq!(enqueued.activity_id, activity);
    assert!(enqueued.created);

    // Enqueued, but the parent is still being set up.
    assert!(
        ctx.storage
            .claim_activity("w", &ctx.queue, LEASE)
            .await
            .expect("claim before start")
            .is_none(),
        "work in a Created workflow must not be claimable"
    );

    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));
    assert!(
        !ctx.storage
            .start_workflow(workflow)
            .await
            .expect("second start"),
        "a running workflow cannot be started again"
    );

    let claim = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("a started workflow releases its work");
    assert_eq!(claim.activity_id, activity);
}

/// Everything the executor needs must survive enqueue unchanged.
#[tokio::test]
async fn enqueue_persists_the_full_activity_shape() {
    let Some(ctx) = Ctx::connect("write-path-shape").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    ctx.storage
        .enqueue_activity(workflow, &ctx.spec(activity, "write-path:shape"))
        .await
        .expect("enqueue");
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    let row = ctx
        .client
        .query_one(
            "SELECT activity_type, queue, input, idempotency_key, effect_policy, state, \
                    attempt, max_attempts, backoff_base_us, backoff_cap_us, \
                    execution_timeout_us, result, error \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read enqueued activity");
    assert_eq!(row.get::<_, String>("activity_type"), "http.request");
    assert_eq!(row.get::<_, String>("queue"), ctx.queue);
    assert_eq!(
        row.get::<_, Value>("input"),
        json!({"url": "https://example.invalid", "method": "GET"})
    );
    assert_eq!(row.get::<_, String>("idempotency_key"), "write-path:shape");
    assert_eq!(row.get::<_, String>("effect_policy"), "SafeToRetry");
    assert_eq!(row.get::<_, String>("state"), "Pending");
    assert_eq!(row.get::<_, i64>("attempt"), 0);
    assert_eq!(row.get::<_, i32>("max_attempts"), 4);
    assert_eq!(row.get::<_, i64>("backoff_base_us"), 2_000_000);
    assert_eq!(row.get::<_, i64>("backoff_cap_us"), 120_000_000);
    assert_eq!(row.get::<_, i64>("execution_timeout_us"), 300_000_000);
    assert!(row.get::<_, Option<Value>>("result").is_none());
    assert!(row.get::<_, Option<Value>>("error").is_none());

    // The claim hands the executor back exactly what was enqueued.
    let claim = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("claimable");
    assert_eq!(claim.activity_type, "http.request");
    assert_eq!(claim.queue, ctx.queue);
    assert_eq!(
        claim.input,
        json!({"url": "https://example.invalid", "method": "GET"})
    );
    assert_eq!(claim.idempotency_key, "write-path:shape");
    assert_eq!(claim.retry_policy.max_attempts(), 4);
    assert_eq!(claim.retry_policy.backoff_base(), Duration::from_secs(2));
    assert_eq!(claim.retry_policy.backoff_cap(), Duration::from_secs(120));
}

/// A retried enqueue must not create a second activity, because that would mean
/// a second external effect.
#[tokio::test]
async fn enqueue_is_idempotent_on_the_idempotency_key() {
    let Some(ctx) = Ctx::connect("write-path-idempotency").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let first = ActivityId::new();
    let second = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));

    let original = ctx
        .storage
        .enqueue_activity(workflow, &ctx.spec(first, "write-path:shared-key"))
        .await
        .expect("first enqueue");
    assert!(original.created);

    // A different activity ID and a different input, but the same key: the
    // caller is asserting this is the same logical operation.
    let mut replay = ctx.spec(second, "write-path:shared-key");
    replay.input = json!({"url": "https://other.invalid"});
    let repeated = ctx
        .storage
        .enqueue_activity(workflow, &replay)
        .await
        .expect("replayed enqueue");
    assert!(!repeated.created);
    assert_eq!(
        repeated.activity_id, first,
        "a replayed enqueue must return the original activity"
    );

    let count: i64 = ctx
        .client
        .query_one(
            "SELECT count(*) FROM aegis.activities WHERE idempotency_key = $1",
            &[&"write-path:shared-key"],
        )
        .await
        .expect("count activities")
        .get(0);
    assert_eq!(count, 1, "only one activity may hold a given key");

    // The key is global, so a different workflow cannot reuse it either.
    let other_workflow = WorkflowId::new();
    assert!(
        ctx.storage
            .create_workflow(other_workflow)
            .await
            .expect("create")
    );
    let cross = ctx
        .storage
        .enqueue_activity(
            other_workflow,
            &ctx.spec(ActivityId::new(), "write-path:shared-key"),
        )
        .await
        .expect("cross-workflow enqueue");
    assert!(!cross.created);
    assert_eq!(cross.activity_id, first);
}

/// Identity and policy are fixed at enqueue: a retry must not be able to change
/// what the activity is or how often it may run.
#[tokio::test]
async fn activity_identity_and_policy_are_immutable() {
    let Some(ctx) = Ctx::connect("write-path-immutable").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    ctx.storage
        .enqueue_activity(workflow, &ctx.spec(activity, "write-path:immutable"))
        .await
        .expect("enqueue");

    for (column, value) in [
        ("activity_type", "'other.type'"),
        ("queue", "'other-queue'"),
        ("input", "'{\"tampered\":true}'::jsonb"),
        ("idempotency_key", "'write-path:tampered'"),
        ("max_attempts", "99"),
        ("execution_timeout_us", "1"),
    ] {
        let error = ctx
            .client
            .execute(
                &format!("UPDATE aegis.activities SET {column} = {value} WHERE id = $1"),
                &[&activity.as_uuid()],
            )
            .await
            .expect_err(&format!("{column} must be immutable"));
        assert_eq!(
            sqlstate(&error),
            Some("P2004"),
            "{column} was rejected, but not by the identity guard"
        );
    }
}

/// Completing a workflow is an operation with a precondition, not a raw UPDATE.
#[tokio::test]
async fn completion_requires_finished_work() {
    let Some(ctx) = Ctx::connect("write-path-completion").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    ctx.storage
        .enqueue_activity(workflow, &ctx.spec(activity, "write-path:completion"))
        .await
        .expect("enqueue");
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    // Work that has not run yet blocks completion.
    assert!(
        !ctx.storage
            .complete_workflow(workflow, WorkflowState::Completed)
            .await
            .expect("premature completion"),
        "a workflow with pending work has not succeeded"
    );

    let claim = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("claimable");

    // An unresolved external effect must not be buried under a completed
    // workflow either -- Ambiguous is neither successful nor terminal.
    assert_eq!(
        ctx.storage
            .finish_activity(
                activity,
                claim.lease_token,
                &ActivityCompletion::Ambiguous {
                    error: ActivityFailure::new("rpc.timeout", "response lost").unwrap(),
                }
            )
            .await
            .expect("finish ambiguous"),
        Some(ActivityState::Ambiguous)
    );
    assert!(
        !ctx.storage
            .complete_workflow(workflow, WorkflowState::Completed)
            .await
            .expect("completion with ambiguity"),
        "an Ambiguous activity must block completion"
    );

    // Cancelling abandons outstanding work instead of pretending it finished.
    assert!(
        ctx.storage
            .complete_workflow(workflow, WorkflowState::Cancelled)
            .await
            .expect("cancel")
    );
    let state: String = ctx
        .client
        .query_one(
            "SELECT state FROM aegis.workflows WHERE id = $1",
            &[&workflow.as_uuid()],
        )
        .await
        .expect("read workflow")
        .get("state");
    assert_eq!(state, "Cancelled");

    // A terminal workflow accepts no further work.
    let rejected = ctx
        .storage
        .enqueue_activity(
            workflow,
            &ctx.spec(ActivityId::new(), "write-path:too-late"),
        )
        .await;
    match rejected {
        Err(StorageError::Postgres(error)) => assert_eq!(sqlstate(&error), Some("P2006")),
        other => panic!("enqueueing into a cancelled workflow must fail, got {other:?}"),
    }

    // And a non-terminal target is refused before the statement is even sent.
    assert!(matches!(
        ctx.storage
            .complete_workflow(workflow, WorkflowState::Running)
            .await,
        Err(StorageError::NotTerminal(WorkflowState::Running))
    ));
}

/// A result belongs to a success and an error belongs to a failure, and both
/// are written atomically with the state change.
#[tokio::test]
async fn results_and_errors_are_stored_with_the_state_change() {
    let Some(ctx) = Ctx::connect("write-path-outputs").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let succeeding = ActivityId::new();
    let failing = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    ctx.storage
        .enqueue_activity(workflow, &ctx.spec(succeeding, "write-path:success"))
        .await
        .expect("enqueue");
    ctx.storage
        .enqueue_activity(workflow, &ctx.spec(failing, "write-path:failure"))
        .await
        .expect("enqueue");
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    let first = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("claimable");
    assert_eq!(
        ctx.storage
            .finish_activity(
                first.activity_id,
                first.lease_token,
                &ActivityCompletion::Success {
                    result: Some(json!({"status": 200, "body": "ok"})),
                }
            )
            .await
            .expect("finish success"),
        Some(ActivityState::Succeeded)
    );

    let second = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("claimable");
    assert_eq!(
        ctx.storage
            .finish_activity(
                second.activity_id,
                second.lease_token,
                &ActivityCompletion::PermanentFailure {
                    error: ActivityFailure::new("http.status_400", "bad request").unwrap(),
                }
            )
            .await
            .expect("finish failure"),
        Some(ActivityState::Failed)
    );

    let rows = ctx
        .client
        .query(
            "SELECT id, state, result, error FROM aegis.activities \
             WHERE id = ANY($1) ORDER BY state",
            &[&vec![
                first.activity_id.as_uuid(),
                second.activity_id.as_uuid(),
            ]],
        )
        .await
        .expect("read outputs");
    assert_eq!(rows.len(), 2);

    // Ordered by state: Failed before Succeeded.
    assert_eq!(rows[0].get::<_, String>("state"), "Failed");
    assert!(rows[0].get::<_, Option<Value>>("result").is_none());
    let error: Value = rows[0].get("error");
    assert_eq!(
        error,
        json!({"kind": "http.status_400", "message": "bad request"})
    );

    assert_eq!(rows[1].get::<_, String>("state"), "Succeeded");
    assert_eq!(
        rows[1].get::<_, Option<Value>>("result"),
        Some(json!({"status": 200, "body": "ok"}))
    );
    assert!(rows[1].get::<_, Option<Value>>("error").is_none());

    // Terminal is not the same as successful: one Failed activity means the
    // workflow did not succeed, and its terminal state is Failed.
    assert!(
        !ctx.storage
            .complete_workflow(workflow, WorkflowState::Completed)
            .await
            .expect("completion with a failed activity"),
        "a workflow holding a Failed activity must not be Completed"
    );
    assert!(
        ctx.storage
            .complete_workflow(workflow, WorkflowState::Failed)
            .await
            .expect("fail the workflow")
    );
}

/// Drives a fresh workflow to hold exactly `states`, through the write path.
/// Only Succeeded and Failed are produced, in the order given.
async fn workflow_holding(ctx: &Ctx, label: &str, states: &[ActivityState]) -> WorkflowId {
    let workflow = WorkflowId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    let mut planned = Vec::new();
    for (index, state) in states.iter().enumerate() {
        let activity = ActivityId::new();
        ctx.storage
            .enqueue_activity(
                workflow,
                &ctx.spec(activity, &format!("write-path:{label}:{index}")),
            )
            .await
            .expect("enqueue");
        planned.push((activity, *state));
    }
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    // Claims come back in creation order, so each one maps to its planned state.
    for (activity, state) in planned {
        let claim = ctx
            .storage
            .claim_activity("w", &ctx.queue, LEASE)
            .await
            .expect("claim")
            .expect("claimable");
        assert_eq!(
            claim.activity_id, activity,
            "claims must follow enqueue order"
        );
        let completion = match state {
            ActivityState::Succeeded => ActivityCompletion::Success { result: None },
            ActivityState::Failed => ActivityCompletion::PermanentFailure {
                error: ActivityFailure::new("write-path.failed", "deliberate").unwrap(),
            },
            other => panic!("{other:?} is not produced by this helper"),
        };
        assert_eq!(
            ctx.storage
                .finish_activity(activity, claim.lease_token, &completion)
                .await
                .expect("finish"),
            Some(state)
        );
    }
    workflow
}

/// `Completed` asserts success, not merely termination.
#[tokio::test]
async fn only_wholly_successful_workflows_may_complete() {
    let Some(ctx) = Ctx::connect("write-path-completed-strictness").await else {
        return;
    };

    for (label, states, expected) in [
        ("all-succeeded-one", vec![ActivityState::Succeeded], true),
        (
            "all-succeeded-two",
            vec![ActivityState::Succeeded, ActivityState::Succeeded],
            true,
        ),
        (
            "mixed",
            vec![ActivityState::Succeeded, ActivityState::Failed],
            false,
        ),
        ("only-failed", vec![ActivityState::Failed], false),
    ] {
        let workflow = workflow_holding(&ctx, label, &states).await;
        assert_eq!(
            ctx.storage
                .complete_workflow(workflow, WorkflowState::Completed)
                .await
                .expect("complete"),
            expected,
            "{states:?} should {} completion",
            if expected { "allow" } else { "refuse" }
        );

        // Whatever the verdict, Failed remains available as the honest outcome.
        if !expected {
            assert!(
                ctx.storage
                    .complete_workflow(workflow, WorkflowState::Failed)
                    .await
                    .expect("fail the workflow")
            );
        }
        let state: String = ctx
            .client
            .query_one(
                "SELECT state FROM aegis.workflows WHERE id = $1",
                &[&workflow.as_uuid()],
            )
            .await
            .expect("read workflow")
            .get("state");
        assert_eq!(state, if expected { "Completed" } else { "Failed" });
    }

    // A workflow with no activities completes: the rule is "no activity is in a
    // state other than Succeeded", which holds vacuously. Refusing it would
    // leave Cancelled as the only exit, which is the masquerading the strict
    // rule exists to prevent.
    let empty = workflow_holding(&ctx, "empty", &[]).await;
    assert!(
        ctx.storage
            .complete_workflow(empty, WorkflowState::Completed)
            .await
            .expect("complete an empty workflow"),
        "an empty workflow has nothing unsuccessful in it"
    );
}

/// The execution timeout bounds an attempt no matter how often the worker
/// heartbeats.
#[tokio::test]
async fn a_heartbeat_cannot_outlive_the_execution_timeout() {
    let Some(ctx) = Ctx::connect("write-path-timeout").await else {
        return;
    };

    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    let mut spec = ctx.spec(activity, "write-path:timeout");
    // A budget far shorter than the lease the worker asks for.
    spec.execution_timeout = Duration::from_millis(300);
    ctx.storage
        .enqueue_activity(workflow, &spec)
        .await
        .expect("enqueue");
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    let claim = ctx
        .storage
        .claim_activity("w", &ctx.queue, LEASE)
        .await
        .expect("claim")
        .expect("claimable");
    assert_eq!(
        claim.lease_until, claim.execution_deadline,
        "a lease must never outlive the attempt's budget"
    );

    // A heartbeat inside the budget renews, but cannot push past the deadline.
    let renewed = ctx
        .storage
        .heartbeat_activity(activity, claim.lease_token, LEASE)
        .await
        .expect("heartbeat")
        .expect("the attempt is still inside its budget");
    assert_eq!(renewed, claim.execution_deadline);

    tokio::time::sleep(Duration::from_millis(400)).await;

    // Past the deadline the worker loses both renewal and completion.
    assert!(
        ctx.storage
            .heartbeat_activity(activity, claim.lease_token, LEASE)
            .await
            .expect("late heartbeat")
            .is_none(),
        "heartbeating must not grant immortality"
    );
    assert_eq!(
        ctx.storage
            .finish_activity(
                activity,
                claim.lease_token,
                &ActivityCompletion::Success { result: None }
            )
            .await
            .expect("late finish"),
        None,
        "a timed-out attempt must not be able to complete"
    );

    // Recovery classifies it as a timeout rather than a dead worker.
    assert_eq!(
        ctx.storage
            .recover_expired(Duration::ZERO, Some(&ctx.queue))
            .await
            .expect("recover"),
        1
    );
    let row = ctx
        .client
        .query_one(
            "SELECT state, attempt, error FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read recovered activity");
    assert_eq!(row.get::<_, String>("state"), "RetryWaiting");
    assert_eq!(
        row.get::<_, i64>("attempt"),
        1,
        "a timed-out attempt is spent, not refunded"
    );
    assert_eq!(
        row.get::<_, Value>("error")["kind"],
        json!("engine.execution_timeout")
    );
}
