//! Fencing and concurrent claiming observed through independent Tokio clients.
//!
//! Requires AEGIS_TEST_DATABASE_URL pointing at a fresh disposable database
//! initialized from db/migrations. Run via scripts/pg-rust-test.sh.

use std::{env, time::Duration};

use flow_domain::{
    ActivityFailure, ActivityId, ActivityState, ExternalEffectPolicy, LeaseToken, RetryPolicy,
    WorkflowId,
};
use flow_storage_pg::{ActivityCompletion, ActivitySpec, PgStorage};
use serde_json::json;
use tokio_postgres::{Client, NoTls};

const LEASE: Duration = Duration::from_secs(60);

async fn connect(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .expect("connect to disposable test database");
    tokio::spawn(async move {
        connection.await.expect("PostgreSQL connection failed");
    });
    client
}

/// One started workflow holding one activity, created entirely through the
/// write path.
async fn fixture_activity(storage: &PgStorage, queue: &str) -> ActivityId {
    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(storage.create_workflow(workflow).await.expect("create"));
    storage
        .enqueue_activity(
            workflow,
            &ActivitySpec {
                activity_id: activity,
                activity_type: "fencing.probe".to_owned(),
                queue: queue.to_owned(),
                input: json!({}),
                idempotency_key: format!("fencing:{activity}"),
                effect_policy: ExternalEffectPolicy::SafeToRetry,
                retry_policy: RetryPolicy::new(3, Duration::from_secs(1), Duration::from_secs(60))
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

fn failure() -> ActivityFailure {
    ActivityFailure::new("fencing.probe", "deliberate").expect("valid failure")
}

#[tokio::test]
async fn two_clients_observe_database_fencing_and_parallel_claims() {
    let Ok(dsn) = env::var("AEGIS_TEST_DATABASE_URL") else {
        eprintln!("SKIP: run scripts/pg-rust-test.sh to execute the PostgreSQL integration test");
        return;
    };

    let queue = "pg-storage-fencing";
    let setup = PgStorage::new(connect(&dsn).await);
    let single = fixture_activity(&setup, queue).await;
    let a = PgStorage::new(connect(&dsn).await);
    let b = PgStorage::new(connect(&dsn).await);

    // Two independent connections claim the same one eligible activity.
    let (left, right) = tokio::join!(
        a.claim_activity("rust-worker-a", queue, LEASE),
        b.claim_activity("rust-worker-b", queue, LEASE),
    );
    let left = left.unwrap();
    let right = right.unwrap();
    assert_eq!(left.is_some() as u8 + right.is_some() as u8, 1);
    let claim = left.or(right).unwrap();
    assert_eq!(claim.activity_id, single);
    assert_eq!(claim.attempt.value(), 1);
    assert_eq!(claim.activity_type, "fencing.probe");
    assert_eq!(claim.queue, queue);
    assert_eq!(claim.idempotency_key, format!("fencing:{single}"));
    assert_eq!(claim.retry_policy.max_attempts(), 3);
    assert!(
        claim.execution_deadline > claim.lease_until,
        "a 300s start-to-close budget must outlast a 60s lease"
    );

    // A foreign token cannot renew or finish another worker's lease.
    assert!(
        a.heartbeat_activity(single, LeaseToken::new(), LEASE)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        b.finish_activity(
            single,
            LeaseToken::new(),
            &ActivityCompletion::PermanentFailure { error: failure() }
        )
        .await
        .unwrap(),
        None
    );
    assert!(
        a.heartbeat_activity(single, claim.lease_token, LEASE)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        a.finish_activity(
            single,
            claim.lease_token,
            &ActivityCompletion::Success {
                result: Some(json!({"done": true})),
            }
        )
        .await
        .unwrap(),
        Some(ActivityState::Succeeded)
    );
    // The same completion replayed after the state change is rejected.
    assert_eq!(
        a.finish_activity(
            single,
            claim.lease_token,
            &ActivityCompletion::Success { result: None }
        )
        .await
        .unwrap(),
        None
    );

    let inspector = connect(&dsn).await;
    let audit: i64 = inspector
        .query_one(
            "SELECT count(*) FROM aegis.events \
             WHERE activity_id = $1 AND event_type = 'ActivityClaimed'",
            &[&single.as_uuid()],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(audit, 1);

    // Separate claims can proceed against separate eligible activities.
    let first = fixture_activity(&setup, queue).await;
    let second = fixture_activity(&setup, queue).await;
    let (left, right) = tokio::join!(
        a.claim_activity("rust-worker-a", queue, LEASE),
        b.claim_activity("rust-worker-b", queue, LEASE),
    );
    let left = left.unwrap().expect("worker A must claim an activity");
    let right = right.unwrap().expect("worker B must claim an activity");
    assert_ne!(left.activity_id, right.activity_id);
    assert!([first, second].contains(&left.activity_id));
    assert!([first, second].contains(&right.activity_id));
}

#[tokio::test]
async fn workers_on_separate_queues_do_not_compete() {
    let Ok(dsn) = env::var("AEGIS_TEST_DATABASE_URL") else {
        eprintln!("SKIP: run scripts/pg-rust-test.sh to execute the PostgreSQL integration test");
        return;
    };

    let setup = PgStorage::new(connect(&dsn).await);
    let left_queue = "pg-storage-queue-left";
    let right_queue = "pg-storage-queue-right";
    let on_left = fixture_activity(&setup, left_queue).await;
    let on_right = fixture_activity(&setup, right_queue).await;

    let a = PgStorage::new(connect(&dsn).await);
    let b = PgStorage::new(connect(&dsn).await);
    let (left, right) = tokio::join!(
        a.claim_activity("worker-left", left_queue, LEASE),
        b.claim_activity("worker-right", right_queue, LEASE),
    );

    // Both succeed, and each gets exactly its own queue's work.
    assert_eq!(
        left.unwrap().expect("left queue has work").activity_id,
        on_left
    );
    assert_eq!(
        right.unwrap().expect("right queue has work").activity_id,
        on_right
    );

    // A third queue sees nothing, even though work exists elsewhere.
    assert!(
        a.claim_activity("worker-empty", "pg-storage-queue-empty", LEASE)
            .await
            .unwrap()
            .is_none()
    );
}
