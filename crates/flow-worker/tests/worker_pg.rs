//! Worker integration tests against real PostgreSQL.
//!
//! Requires AEGIS_TEST_DATABASE_URL pointing at a disposable database
//! initialized from db/migrations. Run via scripts/worker-rust-test.sh.
//!
//! These tests no longer need `serial_test`: each gives its worker a queue of
//! its own, and a claim only ever considers one queue, so concurrent tests
//! cannot take each other's work.

use std::{env, time::Duration};

use async_trait::async_trait;
use flow_domain::{
    ActivityFailure, ActivityId, ActivityState, ExternalEffectPolicy, RetryPolicy, WorkflowId,
};
use flow_storage_pg::{ActivityCompletion, ActivitySpec, ClaimedActivity, PgStorage};
use flow_worker::{ActivityExecutor, RunResult, Worker, WorkerConfig};
use serde_json::json;
use tokio_postgres::{Client, NoTls};

async fn connect(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .expect("connect to disposable test database");
    tokio::spawn(async move {
        connection.await.expect("PostgreSQL connection failed");
    });
    client
}

/// Creates a started workflow holding one activity on `queue`, entirely through
/// the write path: no test inserts rows directly any more.
async fn fixture_activity(
    storage: &PgStorage,
    queue: &str,
    max_attempts: u32,
    backoff: Duration,
) -> ActivityId {
    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(storage.create_workflow(workflow).await.expect("create"));
    storage
        .enqueue_activity(
            workflow,
            &ActivitySpec {
                activity_id: activity,
                activity_type: "test.echo".to_owned(),
                queue: queue.to_owned(),
                input: json!({"queue": queue}),
                idempotency_key: format!("worker-pg:{activity}"),
                effect_policy: ExternalEffectPolicy::SafeToRetry,
                retry_policy: RetryPolicy::new(max_attempts, backoff, backoff)
                    .expect("valid policy"),
                execution_timeout: Duration::from_secs(300),
                delay: Duration::ZERO,
            },
        )
        .await
        .expect("enqueue");
    assert!(storage.start_workflow(workflow).await.expect("start"));
    activity
}

struct DelayedExecutor {
    delay: Duration,
    completion: ActivityCompletion,
}

#[async_trait]
impl ActivityExecutor for DelayedExecutor {
    async fn execute(&self, _activity: &ClaimedActivity) -> ActivityCompletion {
        tokio::time::sleep(self.delay).await;
        self.completion.clone()
    }
}

fn dsn() -> Option<String> {
    match env::var("AEGIS_TEST_DATABASE_URL") {
        Ok(dsn) => Some(dsn),
        Err(_) => {
            eprintln!(
                "SKIP: run scripts/worker-rust-test.sh to execute the worker PostgreSQL test"
            );
            None
        }
    }
}

#[tokio::test]
async fn heartbeat_keeps_a_long_running_activity_owned_until_success() {
    let Some(dsn) = dsn() else { return };
    let storage = PgStorage::new(connect(&dsn).await);
    let queue = "worker-pg-heartbeat";
    let activity = fixture_activity(&storage, queue, 3, Duration::from_secs(1)).await;

    let worker = Worker::new(
        PgStorage::new(connect(&dsn).await),
        DelayedExecutor {
            // Outlives the lease several times over, so only heartbeats keep it.
            delay: Duration::from_millis(600),
            completion: ActivityCompletion::Success {
                result: Some(json!({"echoed": true})),
            },
        },
        WorkerConfig::new(
            "worker-integration",
            queue,
            Duration::from_millis(200),
            Duration::from_millis(40),
        )
        .expect("valid config"),
    );

    assert_eq!(
        worker.run_once().await.expect("run"),
        RunResult::Finished {
            activity_id: activity,
            outcome: flow_domain::ActivityOutcome::Success,
            state: ActivityState::Succeeded,
        }
    );

    let inspector = connect(&dsn).await;
    let row = inspector
        .query_one(
            "SELECT state, attempt, worker_id, lease_token, lease_until, execution_deadline, \
                    result \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read activity");
    assert_eq!(row.get::<_, String>("state"), "Succeeded");
    assert_eq!(row.get::<_, i64>("attempt"), 1);
    assert!(row.get::<_, Option<String>>("worker_id").is_none());
    assert!(row.get::<_, Option<uuid::Uuid>>("lease_token").is_none());
    assert!(
        row.get::<_, Option<chrono::DateTime<chrono::Utc>>>("lease_until")
            .is_none()
    );
    assert!(
        row.get::<_, Option<chrono::DateTime<chrono::Utc>>>("execution_deadline")
            .is_none(),
        "the execution deadline belongs to an attempt and must be cleared"
    );
    assert_eq!(
        row.get::<_, Option<serde_json::Value>>("result"),
        Some(json!({"echoed": true})),
        "the durable result must be stored with the state change"
    );
}

#[tokio::test]
async fn a_retryable_failure_is_scheduled_using_database_time_and_the_activity_policy() {
    let Some(dsn) = dsn() else { return };
    let storage = PgStorage::new(connect(&dsn).await);
    let queue = "worker-pg-retry";
    // A 10 minute backoff could not be produced by any worker-side default.
    let backoff = Duration::from_secs(600);
    let activity = fixture_activity(&storage, queue, 3, backoff).await;

    let worker = Worker::new(
        PgStorage::new(connect(&dsn).await),
        DelayedExecutor {
            delay: Duration::ZERO,
            completion: ActivityCompletion::RetryableFailure {
                error: ActivityFailure::new("test.transient", "deliberate failure")
                    .expect("valid failure"),
                retry_delay: None,
            },
        },
        WorkerConfig::new(
            "worker-retry",
            queue,
            Duration::from_secs(1),
            Duration::from_millis(100),
        )
        .expect("valid config"),
    );

    assert_eq!(
        worker.run_once().await.expect("run"),
        RunResult::Finished {
            activity_id: activity,
            outcome: flow_domain::ActivityOutcome::RetryableFailure,
            state: ActivityState::RetryWaiting,
        }
    );

    let inspector = connect(&dsn).await;
    let row = inspector
        .query_one(
            "SELECT state, error, \
                    available_at > clock_timestamp() + INTERVAL '4 minutes' AS honours_backoff, \
                    available_at < clock_timestamp() + INTERVAL '11 minutes' AS within_backoff \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read activity");
    assert_eq!(row.get::<_, String>("state"), "RetryWaiting");
    assert!(
        row.get::<_, bool>("honours_backoff"),
        "the retry must use the activity's persisted backoff, not a worker default"
    );
    assert!(row.get::<_, bool>("within_backoff"));
    let error: serde_json::Value = row.get("error");
    assert_eq!(error["kind"], json!("test.transient"));
    assert_eq!(error["message"], json!("deliberate failure"));
}

#[tokio::test]
async fn an_exhausted_attempt_budget_fails_permanently_and_is_never_claimed_again() {
    let Some(dsn) = dsn() else { return };
    let storage = PgStorage::new(connect(&dsn).await);
    let queue = "worker-pg-exhausted";
    let activity = fixture_activity(&storage, queue, 1, Duration::from_millis(1)).await;

    let worker = Worker::new(
        PgStorage::new(connect(&dsn).await),
        DelayedExecutor {
            delay: Duration::ZERO,
            completion: ActivityCompletion::RetryableFailure {
                error: ActivityFailure::new("test.transient", "deliberate failure")
                    .expect("valid failure"),
                retry_delay: None,
            },
        },
        WorkerConfig::new(
            "worker-exhausted",
            queue,
            Duration::from_secs(1),
            Duration::from_millis(100),
        )
        .expect("valid config"),
    );

    // One attempt allowed: a retryable failure has nowhere left to go.
    assert_eq!(
        worker.run_once().await.expect("run"),
        RunResult::Finished {
            activity_id: activity,
            outcome: flow_domain::ActivityOutcome::RetryableFailure,
            state: ActivityState::Failed,
        }
    );
    assert_eq!(
        worker.run_once().await.expect("second run"),
        RunResult::Idle,
        "an activity with no attempts left must never be claimed again"
    );
}

#[tokio::test]
async fn a_worker_never_claims_another_queues_work() {
    let Some(dsn) = dsn() else { return };
    let storage = PgStorage::new(connect(&dsn).await);
    let mine = "worker-pg-isolated-mine";
    let theirs = "worker-pg-isolated-theirs";
    let foreign = fixture_activity(&storage, theirs, 3, Duration::from_secs(1)).await;

    let worker = Worker::new(
        PgStorage::new(connect(&dsn).await),
        DelayedExecutor {
            delay: Duration::ZERO,
            completion: ActivityCompletion::Success { result: None },
        },
        WorkerConfig::new(
            "worker-isolated",
            mine,
            Duration::from_secs(1),
            Duration::from_millis(100),
        )
        .expect("valid config"),
    );

    assert_eq!(worker.run_once().await.expect("run"), RunResult::Idle);

    let inspector = connect(&dsn).await;
    let state: String = inspector
        .query_one(
            "SELECT state FROM aegis.activities WHERE id = $1",
            &[&foreign.as_uuid()],
        )
        .await
        .expect("read foreign activity")
        .get("state");
    assert_eq!(state, "Pending", "the other queue's work must be untouched");
}
