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
//! State labels come from the adapter's own mapping rather than from literals
//! here, so a test cannot pass by agreeing with itself about a spelling the
//! adapter gets wrong.
//!
//! Requires AEGIS_TEST_DATABASE_URL pointing at a fresh disposable database
//! initialized from db/migrations. Run via scripts/conformance-test.sh.

use std::{
    collections::{HashMap, VecDeque},
    env,
    time::Duration,
};

use flow_domain::{
    ActivityFailure, ActivityId, ActivityOutcome, ActivityState, Attempt, ExternalEffectPolicy,
    LeaseToken, Reconciliation, RetryPolicy, WorkflowId, WorkflowState,
};
use flow_storage_pg::{
    ActivityCompletion, ActivitySpec, PgStorage, ReconciliationOutcome, activity_state_from_label,
    activity_state_label, workflow_state_label,
};
use serde_json::json;
use tokio_postgres::{Client, NoTls, error::SqlState};

/// SQLSTATE raised by the transition guards in 0002.
const ILLEGAL_TRANSITION: &str = "P2003";

const LEASE: Duration = Duration::from_secs(60);
const TIMEOUT: Duration = Duration::from_secs(300);

/// Retry delay used for fixtures that must *not* become claimable again. Only a
/// cell that deliberately wants a due retry asks for a short one.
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
    // Since 0003 a due retry is claimed directly; there is no sweeper step.
    (
        ActivityState::RetryWaiting,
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
}

/// Shortest route of legal edges from `Created` to `target`, derived from the
/// transition table itself rather than hand-written.
///
/// A workflow is born in `Created` since 0003, and not every state is one edge
/// away -- `Waiting` is reachable only through `Running`. Deriving the route
/// keeps the staging honest (only legal edges are ever used) and means a new
/// state needs no new staging code.
fn staging_route(target: WorkflowState) -> Vec<WorkflowState> {
    let mut predecessor: HashMap<WorkflowState, WorkflowState> = HashMap::new();
    let mut frontier = VecDeque::from([WorkflowState::Created]);
    while let Some(current) = frontier.pop_front() {
        if current == target {
            break;
        }
        for next in WorkflowState::ALL {
            if current.can_transition_to(next)
                && next != WorkflowState::Created
                && !predecessor.contains_key(&next)
            {
                predecessor.insert(next, current);
                frontier.push_back(next);
            }
        }
    }

    let mut route = Vec::new();
    let mut step = target;
    while step != WorkflowState::Created {
        route.push(step);
        step = *predecessor
            .get(&step)
            .unwrap_or_else(|| panic!("{target:?} is unreachable from Created"));
    }
    route.reverse();
    route
}

fn failure() -> ActivityFailure {
    ActivityFailure::new("conformance.failure", "deliberate").expect("valid failure")
}

fn completion_for(outcome: ActivityOutcome, retry_delay: Duration) -> ActivityCompletion {
    match outcome {
        ActivityOutcome::Success => ActivityCompletion::Success {
            result: Some(json!({"conformance": true})),
        },
        ActivityOutcome::RetryableFailure => ActivityCompletion::RetryableFailure {
            error: failure(),
            retry_delay: Some(retry_delay),
        },
        ActivityOutcome::PermanentFailure => {
            ActivityCompletion::PermanentFailure { error: failure() }
        }
        ActivityOutcome::Ambiguous => ActivityCompletion::Ambiguous { error: failure() },
    }
}

fn reconciliation_for(resolution: Reconciliation) -> ReconciliationOutcome {
    match resolution {
        Reconciliation::ConfirmedSuccess => ReconciliationOutcome::ConfirmedSuccess {
            result: Some(json!({"reconciled": true})),
        },
        Reconciliation::ConfirmedFailure => {
            ReconciliationOutcome::ConfirmedFailure { error: failure() }
        }
        Reconciliation::SafeToRetry => ReconciliationOutcome::SafeToRetry {
            error: Some(failure()),
            retry_delay: PARKED,
        },
    }
}

struct Ctx {
    /// Direct connection used for probes and assertions.
    client: Client,
    /// The typed adapter under test.
    storage: PgStorage,
    /// Queue owned by one test, so concurrent tests cannot claim each other's
    /// work and `serial_test` is no longer needed.
    queue: String,
}

impl Ctx {
    /// Returns None when the integration database is not configured, so that
    /// `cargo test --workspace` stays green without Docker.
    async fn connect(queue: &str) -> Option<Self> {
        let Ok(dsn) = env::var("AEGIS_TEST_DATABASE_URL") else {
            eprintln!("SKIP: run scripts/conformance-test.sh to execute the conformance tests");
            return None;
        };
        Some(Self {
            client: connect(&dsn).await,
            storage: PgStorage::new(connect(&dsn).await),
            queue: queue.to_owned(),
        })
    }

    /// Creates one activity through the write path. Nothing here inserts rows
    /// directly, so a fixture can only ever be something the engine can build.
    async fn enqueue(&self, effect_policy: ExternalEffectPolicy) -> ActivityId {
        let workflow = WorkflowId::new();
        let activity = ActivityId::new();
        assert!(
            self.storage
                .create_workflow(workflow)
                .await
                .expect("create workflow")
        );
        self.storage
            .enqueue_activity(
                workflow,
                &ActivitySpec {
                    activity_id: activity,
                    activity_type: "conformance.probe".to_owned(),
                    queue: self.queue.clone(),
                    input: json!({"probe": true}),
                    idempotency_key: format!("conformance:{activity}"),
                    effect_policy,
                    // Five attempts so a fixture can always afford one retry.
                    retry_policy: RetryPolicy::new(5, Duration::from_secs(1), PARKED)
                        .expect("valid policy"),
                    execution_timeout: TIMEOUT,
                    delay: Duration::ZERO,
                },
            )
            .await
            .expect("enqueue activity");
        assert!(
            self.storage
                .start_workflow(workflow)
                .await
                .expect("start workflow")
        );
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

        activity_state_from_label(&label)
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

    async fn claim(&self, expected: ActivityId) -> LeaseToken {
        let claim = self
            .storage
            .claim_activity("conformance-worker", &self.queue, LEASE)
            .await
            .expect("claim")
            .expect("a due activity must be claimable");
        assert_eq!(
            claim.activity_id, expected,
            "claimed a foreign activity: queue {} is not isolated",
            self.queue
        );
        claim.lease_token
    }

    async fn fixture_in(&self, state: ActivityState) -> ActivityId {
        self.fixture_in_with_retry_delay(state, PARKED).await
    }

    /// Builds an activity in `state` using only real storage operations.
    async fn fixture_in_with_retry_delay(
        &self,
        state: ActivityState,
        retry_delay: Duration,
    ) -> ActivityId {
        let activity = self.enqueue(ExternalEffectPolicy::SafeToRetry).await;
        if state == ActivityState::Pending {
            return activity;
        }

        let lease = self.claim(activity).await;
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
        assert_eq!(
            self.storage
                .finish_activity(activity, lease, &completion_for(outcome, retry_delay))
                .await
                .expect("finish fixture"),
            Some(state),
            "the fixture's own lease must be accepted"
        );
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
             lease_until = clock_timestamp() + INTERVAL '60 seconds', \
             execution_deadline = clock_timestamp() + INTERVAL '300 seconds' WHERE id = $1"
        } else {
            // `result_only_when_succeeded` would otherwise mask the guard for a
            // probe leaving Succeeded.
            "UPDATE aegis.activities SET state = $2, worker_id = NULL, \
             lease_token = NULL, lease_until = NULL, execution_deadline = NULL, \
             result = NULL WHERE id = $1"
        };
        match self
            .client
            .execute(sql, &[&activity.as_uuid(), &activity_state_label(to)])
            .await
        {
            Ok(rows) => {
                assert_eq!(rows, 1, "probe must address exactly one activity");
                Ok(())
            }
            Err(error) => Err(error
                .code()
                .map(SqlState::code)
                .unwrap_or("<no SQLSTATE>")
                .to_owned()),
        }
    }

    /// Walks an activity to `Failed` along legal edges only, so no fixture is
    /// left claimable in this test's queue after its cell finishes.
    async fn retire(&self, activity: ActivityId) {
        loop {
            let next = match self.state_of(activity).await {
                ActivityState::Pending | ActivityState::RetryWaiting => ActivityState::Running,
                ActivityState::Running | ActivityState::Ambiguous => ActivityState::Failed,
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
async fn postgres_enforces_the_activity_transition_table() {
    let Some(ctx) = Ctx::connect("conformance-activity-matrix").await else {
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
async fn postgres_enforces_the_workflow_transition_table() {
    let Some(ctx) = Ctx::connect("conformance-workflow-matrix").await else {
        return;
    };

    let mut checked = 0;
    for from in WorkflowState::ALL {
        for to in WorkflowState::ALL {
            if from == to {
                continue;
            }
            // Creation is an operation since 0003, so a workflow starts in
            // Created and is staged into `from` with a direct UPDATE.
            let workflow = WorkflowId::new();
            assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
            for step in staging_route(from) {
                ctx.client
                    .execute(
                        "UPDATE aegis.workflows SET state = $2 WHERE id = $1",
                        &[&workflow.as_uuid(), &workflow_state_label(step)],
                    )
                    .await
                    .unwrap_or_else(|error| {
                        panic!("could not stage a {from:?} workflow via {step:?}: {error}")
                    });
            }

            let outcome = ctx
                .client
                .execute(
                    "UPDATE aegis.workflows SET state = $2 WHERE id = $1",
                    &[&workflow.as_uuid(), &workflow_state_label(to)],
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

    let Some(ctx) = Ctx::connect("conformance-operations").await else {
        return;
    };

    for (from, to, operation) in OPERATIONS {
        // A claim out of RetryWaiting needs the retry to actually be due.
        let fixture_delay = match (from, operation) {
            (ActivityState::RetryWaiting, Operation::Claim) => Duration::ZERO,
            _ => PARKED,
        };
        let activity = ctx.fixture_in_with_retry_delay(*from, fixture_delay).await;

        match operation {
            Operation::Claim => {
                ctx.claim(activity).await;
            }
            Operation::Finish(outcome) => {
                let lease = ctx.lease_token_of(activity).await;
                assert_eq!(
                    ctx.storage
                        .finish_activity(activity, lease, &completion_for(*outcome, PARKED))
                        .await
                        .expect("finish"),
                    Some(*to),
                    "the live lease must be accepted for {outcome:?}"
                );
            }
            Operation::Reconcile(resolution) => {
                assert!(
                    ctx.storage
                        .reconcile_activity(activity, &reconciliation_for(*resolution))
                        .await
                        .expect("reconcile"),
                    "an Ambiguous activity must accept {resolution:?}"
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

/// The attempt budget is enforced by PostgreSQL at claim time, and that
/// boundary must be the same one `RetryPolicy::next_delay` reports in Rust.
#[tokio::test]
async fn the_attempt_budget_boundary_matches_the_domain_policy() {
    let Some(ctx) = Ctx::connect("conformance-budget").await else {
        return;
    };

    let policy = RetryPolicy::new(2, Duration::from_millis(1), Duration::from_millis(1))
        .expect("valid policy");
    let workflow = WorkflowId::new();
    let activity = ActivityId::new();
    assert!(ctx.storage.create_workflow(workflow).await.expect("create"));
    ctx.storage
        .enqueue_activity(
            workflow,
            &ActivitySpec {
                activity_id: activity,
                activity_type: "conformance.budget".to_owned(),
                queue: ctx.queue.clone(),
                input: json!({}),
                idempotency_key: format!("conformance-budget:{activity}"),
                effect_policy: ExternalEffectPolicy::SafeToRetry,
                retry_policy: policy,
                execution_timeout: TIMEOUT,
                delay: Duration::ZERO,
            },
        )
        .await
        .expect("enqueue");
    assert!(ctx.storage.start_workflow(workflow).await.expect("start"));

    // Attempt 1: the domain says a retry is allowed, so the engine must park it.
    let lease = ctx.claim(activity).await;
    let delay = policy
        .next_delay(Attempt::new(1).unwrap())
        .expect("attempt 1 of 2 may retry");
    assert_eq!(
        ctx.storage
            .finish_activity(
                activity,
                lease,
                &ActivityCompletion::RetryableFailure {
                    error: failure(),
                    retry_delay: Some(delay),
                }
            )
            .await
            .expect("finish attempt 1"),
        Some(ActivityState::RetryWaiting)
    );

    // Attempt 2: the domain says the budget is spent, and so must the engine.
    let lease = ctx.claim(activity).await;
    assert_eq!(
        policy.next_delay(Attempt::new(2).unwrap()),
        None,
        "the domain must consider a 2-attempt budget spent after attempt 2"
    );
    assert_eq!(
        ctx.storage
            .finish_activity(
                activity,
                lease,
                &ActivityCompletion::RetryableFailure {
                    error: failure(),
                    retry_delay: None,
                }
            )
            .await
            .expect("finish attempt 2"),
        Some(ActivityState::Failed),
        "an exhausted retryable failure must fail permanently"
    );

    assert!(
        ctx.storage
            .claim_activity("conformance-worker", &ctx.queue, LEASE)
            .await
            .expect("claim after exhaustion")
            .is_none(),
        "an activity with no attempts left must never be claimed again"
    );
}

/// The path that was unreachable before 0002, now carrying the data a
/// reconciler needs in order to interrogate the external system.
#[tokio::test]
async fn reconciliation_resolves_an_activity_recovered_as_ambiguous() {
    let Some(ctx) = Ctx::connect("conformance-recovery").await else {
        return;
    };

    let activity = ctx
        .enqueue(ExternalEffectPolicy::RequiresReconciliation)
        .await;
    let lease = ctx.claim(activity).await;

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
            .recover_expired(Duration::ZERO, Some(&ctx.queue))
            .await
            .expect("recover"),
        1
    );
    assert_eq!(ctx.state_of(activity).await, ActivityState::Ambiguous);

    // Everything a reconciler needs to ask "did the effect with this key
    // happen?" survives into the Ambiguous state.
    let row = ctx
        .client
        .query_one(
            "SELECT activity_type, queue, input, idempotency_key, attempt, error \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read ambiguous activity");
    assert_eq!(row.get::<_, String>("activity_type"), "conformance.probe");
    assert_eq!(row.get::<_, String>("queue"), ctx.queue);
    assert_eq!(
        row.get::<_, serde_json::Value>("input"),
        json!({"probe": true})
    );
    assert_eq!(
        row.get::<_, String>("idempotency_key"),
        format!("conformance:{activity}")
    );
    assert_eq!(row.get::<_, i64>("attempt"), 1);
    assert_eq!(
        row.get::<_, serde_json::Value>("error")["kind"],
        json!("engine.lease_expired")
    );

    // The worker that lost the lease still cannot finish the activity.
    assert_eq!(
        ctx.storage
            .finish_activity(
                activity,
                lease,
                &ActivityCompletion::Success { result: None }
            )
            .await
            .expect("stale finish"),
        None,
        "a recovered activity must not accept its previous lease"
    );

    // Reconciliation records the evidence it established.
    assert!(
        ctx.storage
            .reconcile_activity(
                activity,
                &ReconciliationOutcome::ConfirmedSuccess {
                    result: Some(json!({"txid": "abc"})),
                }
            )
            .await
            .expect("reconcile")
    );
    let row = ctx
        .client
        .query_one(
            "SELECT state, attempt, result, error, \
                    (worker_id IS NULL AND lease_token IS NULL AND lease_until IS NULL \
                     AND execution_deadline IS NULL) AS ownership_cleared \
             FROM aegis.activities WHERE id = $1",
            &[&activity.as_uuid()],
        )
        .await
        .expect("read reconciled activity");
    assert_eq!(row.get::<_, String>("state"), "Succeeded");
    assert_eq!(
        row.get::<_, i64>("attempt"),
        1,
        "reconciliation is not an attempt"
    );
    assert_eq!(
        row.get::<_, Option<serde_json::Value>>("result"),
        Some(json!({"txid": "abc"}))
    );
    assert!(
        row.get::<_, Option<serde_json::Value>>("error").is_none(),
        "a confirmed success must not keep the ambiguity error"
    );
    assert!(
        row.get::<_, bool>("ownership_cleared"),
        "reconciliation must leave no lease ownership behind"
    );

    // A second reconciliation of the same activity changes nothing.
    assert!(
        !ctx.storage
            .reconcile_activity(
                activity,
                &ReconciliationOutcome::ConfirmedFailure { error: failure() }
            )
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
}

/// Reconciliation is refused for anything that is not Ambiguous.
#[tokio::test]
async fn reconciliation_is_rejected_outside_the_ambiguous_state() {
    let Some(ctx) = Ctx::connect("conformance-reconcile-guard").await else {
        return;
    };

    for state in ActivityState::ALL
        .into_iter()
        .filter(|state| *state != ActivityState::Ambiguous)
    {
        let activity = ctx.fixture_in(state).await;
        assert!(
            !ctx.storage
                .reconcile_activity(
                    activity,
                    &ReconciliationOutcome::ConfirmedSuccess { result: None }
                )
                .await
                .expect("reconcile a non-ambiguous activity"),
            "{state:?} must not be reconcilable"
        );
        assert_eq!(ctx.state_of(activity).await, state);
        ctx.retire(activity).await;
    }

    assert!(
        !ctx.storage
            .reconcile_activity(
                ActivityId::new(),
                &ReconciliationOutcome::ConfirmedFailure { error: failure() }
            )
            .await
            .expect("reconcile an unknown activity"),
        "an unknown activity must not report a successful reconciliation"
    );

    // The SQL contract rejects resolutions the typed API cannot express.
    let raw = ctx
        .client
        .query_one(
            "SELECT aegis.reconcile_activity($1, 'ConfirmedMaybe')",
            &[&ActivityId::new().as_uuid()],
        )
        .await;
    assert!(
        raw.is_err(),
        "PostgreSQL must reject an unknown reconciliation result"
    );
}
