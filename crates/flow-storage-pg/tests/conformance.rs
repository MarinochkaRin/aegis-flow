//! Conformance between the Rust transition table and PostgreSQL's persisted
//! state machine (ADR-0002).
//!
//! PostgreSQL is authoritative for persisted transitions; `flow-domain` holds
//! the specification. These tests exist so the two cannot drift apart silently,
//! which is exactly how `Ambiguous` ended up with three outgoing edges in Rust
//! and none in SQL.
//!
//! Two complementary passes, both exhaustive by construction:
//!
//! * **Guard pass** walks every off-diagonal cell of the 6x6 matrix and probes
//!   the edge with a direct UPDATE. The database must accept exactly the edges
//!   `can_transition_to` accepts and reject the rest with SQLSTATE `P2003`.
//! * **Operation pass** asserts that each legal edge is actually *reachable*
//!   through a real storage operation, and that the operation table covers the
//!   legal edges exactly -- no legal edge may be left without an implementation.
//!
//! The diagonal is deliberately excluded: `can_transition_to(s, s)` is false
//! for every state (asserted in `flow-domain`), but an UPDATE that leaves
//! `state` unchanged is not a transition at all -- `heartbeat_activity` performs
//! exactly such updates on Running rows. Both triggers therefore fire only on an
//! actual state change.
//!
//! Requires AEGIS_TEST_DATABASE_URL pointing at a fresh disposable database
//! initialized from db/migrations. Run via scripts/conformance-test.sh.

use std::{env, time::Duration};

use flow_domain::{
    ActivityId, ActivityOutcome, ActivityState, LeaseToken, Reconciliation, WorkflowId,
    WorkflowState,
};
use flow_storage_pg::{PgStorage, StorageError};
use serial_test::serial;
use tokio_postgres::{Client, NoTls, error::SqlState};

/// SQLSTATE raised by the transition guards in 0002.
const ILLEGAL_TRANSITION: &str = "P2003";

const LEASE: Duration = Duration::from_secs(60);

/// Retry delay used for fixtures that must *not* be picked up by the global
/// `release_due_retries` sweep. Only the cell that tests the sweep makes a row
/// due, so an assertion on the released count stays meaningful.
const PARKED: Duration = Duration::from_secs(3600);

/// Every legal activity edge, with the one storage operation that performs it.
///
/// `recover_expired` also produces `Running -> RetryWaiting` and
/// `Running -> Ambiguous` depending on the effect policy. It is covered by
/// `reconciliation_resolves_an_activity_recovered_as_ambiguous` and by
/// db/tests/smoke.sql rather than being a second entry here, so that this table
/// stays a bijection with the domain's legal edges.
const OPERATIONS: &[(ActivityState, ActivityState, Operation)] = &[
    (
        ActivityState::Pending,
        ActivityState::Running,
        Operation::Claim,
    ),
    (
        ActivityState::Running,
        ActivityState::Succeeded,
        Operation::Finish(ActivityOutcome::Success),
    ),
    (
        ActivityState::Running,
        ActivityState::RetryWaiting,
        Operation::Finish(ActivityOutcome::RetryableFailure),
    ),
    (
        ActivityState::Running,
        ActivityState::Failed,
        Operation::Finish(ActivityOutcome::PermanentFailure),
    ),
    (
        ActivityState::Running,
        ActivityState::Ambiguous,
        Operation::Finish(ActivityOutcome::Ambiguous),
    ),
    (
        ActivityState::RetryWaiting,
        ActivityState::Pending,
        Operation::ReleaseDueRetries,
    ),
    (
        ActivityState::Ambiguous,
        ActivityState::Succeeded,
        Operation::Reconcile(Reconciliation::ConfirmedSuccess),
    ),
    (
        ActivityState::Ambiguous,
        ActivityState::Failed,
        Operation::Reconcile(Reconciliation::ConfirmedFailure),
    ),
    (
        ActivityState::Ambiguous,
        ActivityState::RetryWaiting,
        Operation::Reconcile(Reconciliation::SafeToRetry),
    ),
];

#[derive(Debug, Clone, Copy)]
enum Operation {
    Claim,
    Finish(ActivityOutcome),
    Reconcile(Reconciliation),
    ReleaseDueRetries,
}

/// The SQL spelling of each state. An exhaustive match keeps a newly added
/// variant from silently escaping the conformance matrix.
fn activity_label(state: ActivityState) -> &'static str {
    match state {
        ActivityState::Pending => "Pending",
        ActivityState::Running => "Running",
        ActivityState::RetryWaiting => "RetryWaiting",
        ActivityState::Succeeded => "Succeeded",
        ActivityState::Failed => "Failed",
        ActivityState::Ambiguous => "Ambiguous",
    }
}

fn workflow_label(state: WorkflowState) -> &'static str {
    match state {
        WorkflowState::Created => "Created",
        WorkflowState::Running => "Running",
        WorkflowState::Waiting => "Waiting",
        WorkflowState::Completed => "Completed",
        WorkflowState::Failed => "Failed",
        WorkflowState::Cancelled => "Cancelled",
    }
}

struct Ctx {
    /// Direct connection used for fixtures, probes and assertions.
    client: Client,
    /// The typed adapter under test.
    storage: PgStorage,
}

impl Ctx {
    /// Returns None when the integration database is not configured, so that
    /// `cargo test --workspace` stays green without Docker.
    async fn connect() -> Option<Self> {
        let Ok(dsn) = env::var("AEGIS_TEST_DATABASE_URL") else {
            eprintln!("SKIP: run scripts/conformance-test.sh to execute the conformance tests");
            return None;
        };
        Some(Self {
            client: connect(&dsn).await,
            storage: PgStorage::new(connect(&dsn).await),
        })
    }

    async fn insert_activity(&self, effect_policy: &str) -> ActivityId {
        let workflow = WorkflowId::new();
        let activity = ActivityId::new();
        self.client
            .execute(
                "INSERT INTO aegis.workflows(id, state) VALUES ($1, 'Running')",
                &[&workflow.as_uuid()],
            )
            .await
            .expect("insert workflow fixture");
        self.client
            .execute(
                "INSERT INTO aegis.activities(id, workflow_id, effect_policy) \
                 VALUES ($1, $2, $3)",
                &[&activity.as_uuid(), &workflow.as_uuid(), &effect_policy],
            )
            .await
            .expect("insert activity fixture");
        activity
    }

    async fn state_of(&self, activity: ActivityId) -> ActivityState {
        let label: String = self
            .client
            .query_one(
                "SELECT state FROM aegis.activities WHERE id = $1",
                &[&activity.as_uuid()],
            )
            .await
            .expect("read activity state")
            .get("state");

        ActivityState::ALL
            .into_iter()
            .find(|state| activity_label(*state) == label)
            .unwrap_or_else(|| panic!("database returned unknown activity state: {label}"))
    }

    async fn lease_token_of(&self, activity: ActivityId) -> LeaseToken {
        let row = self
            .client
            .query_one(
                "SELECT lease_token FROM aegis.activities WHERE id = $1",
                &[&activity.as_uuid()],
            )
            .await
            .expect("read lease token");
        LeaseToken::from_uuid(row.get("lease_token"))
    }

    async fn fixture_in(&self, state: ActivityState) -> ActivityId {
        self.fixture_in_with_retry_delay(state, PARKED).await
    }

    /// Builds an activity in `state` using only real storage operations, so a
    /// fixture can never reach a state the production path cannot produce.
    async fn fixture_in_with_retry_delay(
        &self,
        state: ActivityState,
        retry_delay: Duration,
    ) -> ActivityId {
        let activity = self.insert_activity("SafeToRetry").await;
        if state == ActivityState::Pending {
            return activity;
        }

        let claim = self
            .storage
            .claim_activity("conformance-fixture", LEASE)
            .await
            .expect("claim fixture")
            .expect("a due activity must be claimable");
        assert_eq!(
            claim.activity_id, activity,
            "fixture claimed a foreign activity: the test database is not isolated"
        );

        let outcome = match state {
            ActivityState::Running => {
                assert_eq!(self.state_of(activity).await, state);
                return activity;
            }
            ActivityState::Succeeded => ActivityOutcome::Success,
            ActivityState::Failed => ActivityOutcome::PermanentFailure,
            ActivityState::Ambiguous => ActivityOutcome::Ambiguous,
            ActivityState::RetryWaiting => ActivityOutcome::RetryableFailure,
            ActivityState::Pending => unreachable!("handled above"),
        };
        let retry_delay = (outcome == ActivityOutcome::RetryableFailure).then_some(retry_delay);
        assert!(
            self.storage
                .finish_activity_after(activity, claim.lease_token, outcome, retry_delay)
                .await
                .expect("finish fixture"),
            "the fixture's own lease must be accepted"
        );
        assert_eq!(self.state_of(activity).await, state);
        activity
    }

    /// Attempts `to` with a direct UPDATE, bypassing the operation functions so
    /// that the database-side guard itself is what gets measured.
    ///
    /// Lease columns are written to match the target state because
    /// `lease_fields_match_state` would otherwise mask the guard's verdict with
    /// a CHECK violation on every `-> Running` probe.
    async fn probe(&self, activity: ActivityId, to: ActivityState) -> Result<(), String> {
        let sql = if to == ActivityState::Running {
            "UPDATE aegis.activities SET state = $2, worker_id = 'conformance-probe', \
             lease_token = gen_random_uuid(), \
             lease_until = clock_timestamp() + INTERVAL '60 seconds' WHERE id = $1"
        } else {
            "UPDATE aegis.activities SET state = $2, worker_id = NULL, \
             lease_token = NULL, lease_until = NULL WHERE id = $1"
        };
        match self
            .client
            .execute(sql, &[&activity.as_uuid(), &activity_label(to)])
            .await
        {
            Ok(rows) => {
                assert_eq!(rows, 1, "probe must address exactly one activity");
                Ok(())
            }
            Err(error) => {
                let code = error
                    .code()
                    .map(SqlState::code)
                    .unwrap_or("<no SQLSTATE>")
                    .to_owned();
                Err(code)
            }
        }
    }

    /// Walks an activity to `Failed` along legal edges only.
    ///
    /// Every fixture is retired so that no Pending or due-RetryWaiting row
    /// survives its test. `claim_activity` and `release_due_retries` are global
    /// operations, and leftovers would make a later cell claim a foreign row.
    async fn retire(&self, activity: ActivityId) {
        loop {
            let next = match self.state_of(activity).await {
                ActivityState::Pending => ActivityState::Running,
                ActivityState::Running => ActivityState::Failed,
                ActivityState::RetryWaiting => ActivityState::Pending,
                ActivityState::Ambiguous => ActivityState::Failed,
                ActivityState::Succeeded | ActivityState::Failed => return,
            };
            self.probe(activity, next)
                .await
                .unwrap_or_else(|code| panic!("retiring via {next:?} was rejected: {code}"));
        }
    }
}

async fn connect(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, NoTls)
        .await
        .expect("connect to disposable test database");
    tokio::spawn(async move {
        connection.await.expect("PostgreSQL connection failed");
    });
    client
}

/// The full off-diagonal activity matrix: 6 x 6 - 6 = 30 probed edges.
#[tokio::test]
#[serial]
async fn postgres_enforces_the_activity_transition_table() {
    let Some(ctx) = Ctx::connect().await else {
        return;
    };

    let mut checked = 0;
    for from in ActivityState::ALL {
        for to in ActivityState::ALL {
            if from == to {
                continue;
            }
            let legal = from.can_transition_to(to);
            let activity = ctx.fixture_in(from).await;
            let verdict = ctx.probe(activity, to).await;

            match (legal, &verdict) {
                (true, Ok(())) => assert_eq!(ctx.state_of(activity).await, to),
                (false, Err(code)) => assert_eq!(
                    code.as_str(),
                    ILLEGAL_TRANSITION,
                    "{from:?} -> {to:?} was rejected, but not by the transition guard"
                ),
                (true, Err(code)) => panic!(
                    "{from:?} -> {to:?} is legal in flow-domain but PostgreSQL rejected it: {code}"
                ),
                (false, Ok(())) => panic!(
                    "{from:?} -> {to:?} is illegal in flow-domain but PostgreSQL accepted it"
                ),
            }

            ctx.retire(activity).await;
            checked += 1;
        }
    }
    assert_eq!(
        checked, 30,
        "the activity matrix must be probed exhaustively"
    );
}

/// Workflows carry no lease invariants, so every cell can be probed directly.
#[tokio::test]
#[serial]
async fn postgres_enforces_the_workflow_transition_table() {
    let Some(ctx) = Ctx::connect().await else {
        return;
    };

    let mut checked = 0;
    for from in WorkflowState::ALL {
        for to in WorkflowState::ALL {
            if from == to {
                continue;
            }
            let workflow = WorkflowId::new();
            ctx.client
                .execute(
                    "INSERT INTO aegis.workflows(id, state) VALUES ($1, $2)",
                    &[&workflow.as_uuid(), &workflow_label(from)],
                )
                .await
                .expect("insert workflow fixture");

            let outcome = ctx
                .client
                .execute(
                    "UPDATE aegis.workflows SET state = $2 WHERE id = $1",
                    &[&workflow.as_uuid(), &workflow_label(to)],
                )
                .await;

            match (from.can_transition_to(to), outcome) {
                (true, Ok(rows)) => assert_eq!(rows, 1),
                (false, Err(error)) => assert_eq!(
                    error.code().map(SqlState::code),
                    Some(ILLEGAL_TRANSITION),
                    "{from:?} -> {to:?} was rejected, but not by the transition guard"
                ),
                (true, Err(error)) => panic!(
                    "{from:?} -> {to:?} is legal in flow-domain but PostgreSQL rejected it: {error}"
                ),
                (false, Ok(_)) => panic!(
                    "{from:?} -> {to:?} is illegal in flow-domain but PostgreSQL accepted it"
                ),
            }
            checked += 1;
        }
    }
    assert_eq!(
        checked, 30,
        "the workflow matrix must be probed exhaustively"
    );
}

/// A guard that only *rejects* is not enough: every legal edge must also be
/// reachable through a real operation, and none may be missing an operation.
#[tokio::test]
#[serial]
async fn every_legal_activity_edge_has_a_storage_operation() {
    let legal: Vec<(ActivityState, ActivityState)> = ActivityState::ALL
        .into_iter()
        .flat_map(|from| {
            ActivityState::ALL
                .into_iter()
                .map(move |to| (from, to))
                .filter(|(from, to)| from.can_transition_to(*to))
        })
        .collect();

    for (from, to) in &legal {
        let implementations = OPERATIONS
            .iter()
            .filter(|(f, t, _)| f == from && t == to)
            .count();
        assert_eq!(
            implementations, 1,
            "{from:?} -> {to:?} is legal but has {implementations} storage operations"
        );
    }
    for (from, to, operation) in OPERATIONS {
        assert!(
            from.can_transition_to(*to),
            "{operation:?} claims the illegal edge {from:?} -> {to:?}"
        );
    }
    assert_eq!(OPERATIONS.len(), legal.len());

    let Some(ctx) = Ctx::connect().await else {
        return;
    };

    for (from, to, operation) in OPERATIONS {
        // Only the sweep cell needs a due retry; see PARKED.
        let fixture_delay = match operation {
            Operation::ReleaseDueRetries => Duration::ZERO,
            _ => PARKED,
        };
        let activity = ctx.fixture_in_with_retry_delay(*from, fixture_delay).await;
        match operation {
            Operation::Claim => {
                let claim = ctx
                    .storage
                    .claim_activity("conformance-operation", LEASE)
                    .await
                    .expect("claim")
                    .expect("a due activity must be claimable");
                assert_eq!(claim.activity_id, activity, "claimed a foreign activity");
            }
            Operation::Finish(outcome) => {
                let claim = ctx
                    .storage
                    .claim_activity("conformance-operation", LEASE)
                    .await
                    .expect("claim before finishing");
                // The fixture is already Running and holds the only live lease,
                // so nothing in the database may be claimable right now.
                assert!(claim.is_none(), "a Running fixture must not be claimable");
                let lease = ctx.lease_token_of(activity).await;
                let retry_delay =
                    (*outcome == ActivityOutcome::RetryableFailure).then_some(Duration::ZERO);
                assert!(
                    ctx.storage
                        .finish_activity_after(activity, lease, *outcome, retry_delay)
                        .await
                        .expect("finish"),
                    "the live lease must be accepted for {outcome:?}"
                );
            }
            Operation::Reconcile(resolution) => {
                let retry_delay =
                    matches!(resolution, Reconciliation::SafeToRetry).then_some(Duration::ZERO);
                assert!(
                    ctx.storage
                        .reconcile_activity(activity, *resolution, retry_delay)
                        .await
                        .expect("reconcile"),
                    "an Ambiguous activity must accept {resolution:?}"
                );
            }
            Operation::ReleaseDueRetries => {
                let released = ctx
                    .storage
                    .release_due_retries()
                    .await
                    .expect("release due retries");
                assert_eq!(
                    released, 1,
                    "exactly the fixture must be due: the test database is not isolated"
                );
            }
        }

        assert_eq!(
            ctx.state_of(activity).await,
            *to,
            "{operation:?} did not move {from:?} to {to:?}"
        );
        ctx.retire(activity).await;
    }
}

/// The path that was unreachable before 0002: recovery parks an activity whose
/// external effect cannot be replayed, and reconciliation releases it.
#[tokio::test]
#[serial]
async fn reconciliation_resolves_an_activity_recovered_as_ambiguous() {
    let Some(ctx) = Ctx::connect().await else {
        return;
    };

    let activity = ctx.insert_activity("RequiresReconciliation").await;
    let claim = ctx
        .storage
        .claim_activity("conformance-recovery", LEASE)
        .await
        .expect("claim")
        .expect("a due activity must be claimable");
    assert_eq!(claim.activity_id, activity);

    // Simulate a dead worker. This changes no state, so the transition guard
    // does not fire; db/tests/smoke.sql uses the same technique.
    ctx.client
        .execute(
            "UPDATE aegis.activities SET lease_until = clock_timestamp() - INTERVAL '1 second' \
             WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("expire the lease");
    assert_eq!(
        ctx.storage
            .recover_expired(Duration::ZERO)
            .await
            .expect("recover"),
        1
    );
    assert_eq!(ctx.state_of(activity).await, ActivityState::Ambiguous);

    // The worker that lost the lease still cannot finish the activity.
    assert!(
        !ctx.storage
            .finish_activity_after(activity, claim.lease_token, ActivityOutcome::Success, None)
            .await
            .expect("stale finish"),
        "a recovered activity must not accept its previous lease"
    );

    // Reconciliation schedules the retry on database time.
    assert!(
        ctx.storage
            .reconcile_activity(
                activity,
                Reconciliation::SafeToRetry,
                Some(Duration::from_secs(300)),
            )
            .await
            .expect("reconcile")
    );
    let row = ctx
        .client
        .query_one(
            "SELECT state, attempt, \
                    (worker_id IS NULL AND lease_token IS NULL AND lease_until IS NULL) \
                        AS ownership_cleared, \
                    available_at > clock_timestamp() AS parked \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read reconciled activity");
    assert_eq!(row.get::<_, String>("state"), "RetryWaiting");
    assert_eq!(
        row.get::<_, i64>("attempt"),
        1,
        "reconciliation is not an attempt"
    );
    assert!(
        row.get::<_, bool>("ownership_cleared"),
        "reconciliation must leave no lease ownership behind"
    );
    assert!(
        row.get::<_, bool>("parked"),
        "the retry delay must be applied"
    );

    // A second reconciliation of the same activity changes nothing.
    assert!(
        !ctx.storage
            .reconcile_activity(activity, Reconciliation::ConfirmedSuccess, None)
            .await
            .expect("second reconcile"),
        "only the first reconciliation may win"
    );

    let audit: i64 = ctx
        .client
        .query_one(
            "SELECT count(*) FROM aegis.events \
             WHERE activity_id = $1 AND event_type = 'ActivityReconciled'",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read audit events")
        .get(0);
    assert_eq!(audit, 1, "reconciliation must be audited exactly once");

    ctx.retire(activity).await;
}

/// Reconciliation is refused for anything that is not Ambiguous, and the typed
/// API refuses retry arguments that do not match the resolution.
#[tokio::test]
#[serial]
async fn reconciliation_is_rejected_outside_the_ambiguous_state() {
    let Some(ctx) = Ctx::connect().await else {
        return;
    };

    for state in ActivityState::ALL
        .into_iter()
        .filter(|state| *state != ActivityState::Ambiguous)
    {
        let activity = ctx.fixture_in(state).await;
        assert!(
            !ctx.storage
                .reconcile_activity(activity, Reconciliation::ConfirmedSuccess, None)
                .await
                .expect("reconcile a non-ambiguous activity"),
            "{state:?} must not be reconcilable"
        );
        assert_eq!(ctx.state_of(activity).await, state);
        ctx.retire(activity).await;
    }

    assert!(
        !ctx.storage
            .reconcile_activity(ActivityId::new(), Reconciliation::ConfirmedFailure, None)
            .await
            .expect("reconcile an unknown activity"),
        "an unknown activity must not report a successful reconciliation"
    );

    // Argument rules are enforced before the statement reaches PostgreSQL.
    assert!(matches!(
        ctx.storage
            .reconcile_activity(ActivityId::new(), Reconciliation::SafeToRetry, None)
            .await,
        Err(StorageError::MissingRetryTimestamp)
    ));
    assert!(matches!(
        ctx.storage
            .reconcile_activity(
                ActivityId::new(),
                Reconciliation::ConfirmedSuccess,
                Some(Duration::from_secs(1)),
            )
            .await,
        Err(StorageError::UnexpectedRetryTimestamp)
    ));

    // The SQL contract rejects resolutions the typed API cannot express.
    let raw = ctx
        .client
        .query_one(
            "SELECT aegis.reconcile_activity($1, 'ConfirmedMaybe', NULL)",
            &[&ActivityId::new().as_uuid()],
        )
        .await;
    assert!(
        raw.is_err(),
        "PostgreSQL must reject an unknown reconciliation result"
    );
}
