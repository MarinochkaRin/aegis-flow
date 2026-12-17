//! PostgreSQL adapter for the Aegis Flow storage contract.
//!
//! PostgreSQL's functions are authoritative for creation, claiming, heartbeats,
//! completion and reconciliation (ADR-0002). This adapter never decides lease
//! validity, retry eligibility or state transitions using its own clock: it
//! maps typed Rust values onto the SQL contract and maps the answers back.
//!
//! A Tokio runtime must drive the `tokio_postgres::Connection` associated with
//! the `Client` passed to [`PgStorage::new`].

use std::time::Duration;

use chrono::{DateTime, Utc};
use flow_domain::{
    ActivityFailure, ActivityId, ActivityState, Attempt, ExternalEffectPolicy, LeaseToken,
    Reconciliation, RetryPolicy, WorkflowId, WorkflowState,
};
use serde_json::Value;
use thiserror::Error;
use tokio_postgres::Client;

pub use labels::{
    activity_state_from_label, activity_state_label, effect_policy_label, outcome_label,
    resolution_label, workflow_state_from_label, workflow_state_label,
};

mod labels;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error("duration must be representable as a nonnegative number of microseconds")]
    InvalidDuration,
    #[error("database returned invalid attempt: {0}")]
    InvalidAttempt(i64),
    #[error("database returned an unusable retry policy")]
    InvalidRetryPolicy,
    #[error("database returned unknown activity state: {0}")]
    UnknownActivityState(String),
    #[error("a workflow can only be completed into a terminal state, not {0:?}")]
    NotTerminal(WorkflowState),
}

/// Everything an activity needs before it can be executed, supplied once at
/// enqueue time and immutable afterwards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivitySpec {
    pub activity_id: ActivityId,
    /// Selects the handler. Opaque to the engine; by convention
    /// `namespace.action`.
    pub activity_type: String,
    /// Routing and isolation: a worker claims from exactly one queue.
    pub queue: String,
    /// Durable input, opaque to the engine.
    pub input: Value,
    /// The caller's assertion of logical identity, globally unique and stable
    /// across every attempt. Recorded before any external effect so that a
    /// provider can deduplicate and a reconciler can ask whether the effect
    /// with this key happened. It does not make external effects exactly-once.
    pub idempotency_key: String,
    /// Whether a lost attempt may simply be retried, or must be reconciled.
    pub effect_policy: ExternalEffectPolicy,
    pub retry_policy: RetryPolicy,
    /// Start-to-close budget for a single attempt.
    pub execution_timeout: Duration,
    /// How long before the activity first becomes claimable.
    pub delay: Duration,
}

/// `created` is false when an activity with this idempotency key already
/// existed; the returned ID is that existing activity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EnqueuedActivity {
    pub activity_id: ActivityId,
    pub created: bool,
}

/// The authoritative claim result returned by PostgreSQL.
///
/// Carries everything needed to execute one attempt and nothing else: no
/// result or error, since those are outputs rather than inputs.
///
/// `lease_until` and `execution_deadline` use database time; do not reconstruct
/// either from the worker's local clock. Even with a valid token, completion
/// can fail if the lease lapsed before PostgreSQL processed the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedActivity {
    pub activity_id: ActivityId,
    pub workflow_id: WorkflowId,
    pub activity_type: String,
    pub queue: String,
    pub input: Value,
    pub idempotency_key: String,
    pub attempt: Attempt,
    /// Read from the activity, not from worker configuration.
    pub retry_policy: RetryPolicy,
    pub lease_token: LeaseToken,
    pub lease_until: DateTime<Utc>,
    /// When this attempt must stop. A heartbeat cannot push the lease past it.
    pub execution_deadline: DateTime<Utc>,
}

/// The durable outcome of one attempt, with the payload each outcome carries.
///
/// Pairing the payload with the outcome makes "succeeded but recorded no
/// result" and "failed but recorded no reason" unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivityCompletion {
    Success {
        result: Option<Value>,
    },
    RetryableFailure {
        error: ActivityFailure,
        /// `None` means the attempt budget is spent, which PostgreSQL turns
        /// into a permanent failure. Compute it with
        /// [`RetryPolicy::next_delay_jittered`] from the claim's own policy.
        retry_delay: Option<Duration>,
    },
    PermanentFailure {
        error: ActivityFailure,
    },
    /// The executor could not determine whether the external effect happened.
    Ambiguous {
        error: ActivityFailure,
    },
}

impl ActivityCompletion {
    pub fn outcome(&self) -> flow_domain::ActivityOutcome {
        use flow_domain::ActivityOutcome;
        match self {
            Self::Success { .. } => ActivityOutcome::Success,
            Self::RetryableFailure { .. } => ActivityOutcome::RetryableFailure,
            Self::PermanentFailure { .. } => ActivityOutcome::PermanentFailure,
            Self::Ambiguous { .. } => ActivityOutcome::Ambiguous,
        }
    }

    fn error(&self) -> Option<&ActivityFailure> {
        match self {
            Self::Success { .. } => None,
            Self::RetryableFailure { error, .. }
            | Self::PermanentFailure { error }
            | Self::Ambiguous { error } => Some(error),
        }
    }

    fn result(&self) -> Option<&Value> {
        match self {
            Self::Success { result } => result.as_ref(),
            _ => None,
        }
    }
}

/// A reconciliation decision together with the evidence it established.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconciliationOutcome {
    ConfirmedSuccess {
        result: Option<Value>,
    },
    ConfirmedFailure {
        error: ActivityFailure,
    },
    SafeToRetry {
        error: Option<ActivityFailure>,
        retry_delay: Duration,
    },
}

impl ReconciliationOutcome {
    pub fn resolution(&self) -> Reconciliation {
        match self {
            Self::ConfirmedSuccess { .. } => Reconciliation::ConfirmedSuccess,
            Self::ConfirmedFailure { .. } => Reconciliation::ConfirmedFailure,
            Self::SafeToRetry { .. } => Reconciliation::SafeToRetry,
        }
    }

    fn error(&self) -> Option<&ActivityFailure> {
        match self {
            Self::ConfirmedSuccess { .. } => None,
            Self::ConfirmedFailure { error } => Some(error),
            Self::SafeToRetry { error, .. } => error.as_ref(),
        }
    }

    fn result(&self) -> Option<&Value> {
        match self {
            Self::ConfirmedSuccess { result } => result.as_ref(),
            _ => None,
        }
    }

    fn retry_delay(&self) -> Option<Duration> {
        match self {
            Self::SafeToRetry { retry_delay, .. } => Some(*retry_delay),
            _ => None,
        }
    }
}

/// A single-connection adapter. Use one client per worker for now; replace
/// with an explicitly chosen connection pool in a later milestone.
pub struct PgStorage {
    client: Client,
}

impl PgStorage {
    /// The caller owns the lifetime of the separate PostgreSQL connection
    /// future and must poll/spawn it, as required by `tokio-postgres`.
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    /// Creates a workflow in `Created`. `false` means it already existed.
    ///
    /// Creation and start are separate operations: `Created` is the window in
    /// which initial activities are enqueued without being claimable, because
    /// a claim requires a `Running` parent.
    pub async fn create_workflow(&self, workflow_id: WorkflowId) -> Result<bool, StorageError> {
        let row = self
            .client
            .query_one(
                "SELECT aegis.create_workflow($1)",
                &[&workflow_id.as_uuid()],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Moves a workflow from `Created` to `Running`, making its activities
    /// claimable. `false` means it was not in `Created`.
    pub async fn start_workflow(&self, workflow_id: WorkflowId) -> Result<bool, StorageError> {
        let row = self
            .client
            .query_one("SELECT aegis.start_workflow($1)", &[&workflow_id.as_uuid()])
            .await?;
        Ok(row.get(0))
    }

    /// Moves a workflow to a terminal state.
    ///
    /// `Completed` asserts that the work *succeeded*, so it is permitted only
    /// when every activity is in `Succeeded`. One `Failed` activity means the
    /// workflow did not succeed and belongs in `Failed`; an unresolved
    /// `Ambiguous` activity must not be buried under a completed workflow at
    /// all. `Failed` and `Cancelled` are the outcomes for everything else and
    /// are always permitted -- neither may be masqueraded as `Completed`.
    ///
    /// A workflow with no activities completes: the rule is "no activity is in
    /// a state other than `Succeeded`", which holds vacuously.
    pub async fn complete_workflow(
        &self,
        workflow_id: WorkflowId,
        state: WorkflowState,
    ) -> Result<bool, StorageError> {
        if !state.is_terminal() {
            return Err(StorageError::NotTerminal(state));
        }
        let row = self
            .client
            .query_one(
                "SELECT aegis.complete_workflow($1, $2)",
                &[&workflow_id.as_uuid(), &workflow_state_label(state)],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Adds an activity to a workflow that has not yet reached a terminal state.
    ///
    /// Idempotent on the spec's idempotency key: a repeated call returns the
    /// existing activity and creates nothing, so retrying an enqueue cannot
    /// produce a second external effect.
    pub async fn enqueue_activity(
        &self,
        workflow_id: WorkflowId,
        spec: &ActivitySpec,
    ) -> Result<EnqueuedActivity, StorageError> {
        let row = self
            .client
            .query_one(
                "SELECT activity_id, created FROM aegis.enqueue_activity(\
                 $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                &[
                    &spec.activity_id.as_uuid(),
                    &workflow_id.as_uuid(),
                    &spec.activity_type,
                    &spec.queue,
                    &spec.input,
                    &spec.idempotency_key,
                    &effect_policy_label(spec.effect_policy),
                    &i32::try_from(spec.retry_policy.max_attempts())
                        .map_err(|_| StorageError::InvalidRetryPolicy)?,
                    &micros(spec.retry_policy.backoff_base())?,
                    &micros(spec.retry_policy.backoff_cap())?,
                    &micros(spec.execution_timeout)?,
                    &micros(spec.delay)?,
                ],
            )
            .await?;
        Ok(EnqueuedActivity {
            activity_id: ActivityId::from_uuid(row.get("activity_id")),
            created: row.get("created"),
        })
    }

    /// Atomically claims one due activity from `queue`, or returns None.
    ///
    /// Only this queue is considered, so unrelated work cannot be picked up and
    /// a saturated queue cannot starve another.
    pub async fn claim_activity(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> Result<Option<ClaimedActivity>, StorageError> {
        let row = self
            .client
            .query_opt(
                "SELECT * FROM aegis.claim_activity($1, $2, $3)",
                &[&worker_id, &queue, &micros(lease_duration)?],
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let raw_attempt: i64 = row.get("attempt");
        let attempt = u32::try_from(raw_attempt)
            .ok()
            .and_then(|value| Attempt::new(value).ok())
            .ok_or(StorageError::InvalidAttempt(raw_attempt))?;

        let max_attempts: i32 = row.get("max_attempts");
        let retry_policy = RetryPolicy::new(
            u32::try_from(max_attempts).map_err(|_| StorageError::InvalidRetryPolicy)?,
            duration_from_micros(row.get("backoff_base_us"))?,
            duration_from_micros(row.get("backoff_cap_us"))?,
        )
        .map_err(|_| StorageError::InvalidRetryPolicy)?;

        Ok(Some(ClaimedActivity {
            activity_id: ActivityId::from_uuid(row.get("activity_id")),
            workflow_id: WorkflowId::from_uuid(row.get("workflow_id")),
            activity_type: row.get("activity_type"),
            queue: row.get("queue"),
            input: row.get("input"),
            idempotency_key: row.get("idempotency_key"),
            attempt,
            retry_policy,
            lease_token: LeaseToken::from_uuid(row.get("lease_token")),
            lease_until: row.get("lease_until"),
            execution_deadline: row.get("execution_deadline"),
        }))
    }

    /// None means the token is stale, the activity is not running, its lease
    /// already expired, or this attempt ran past its execution deadline. It
    /// does not prove an external effect failed.
    ///
    /// A heartbeat never shortens a lease and never extends one beyond the
    /// execution deadline, so heartbeating cannot keep a hung attempt alive.
    pub async fn heartbeat_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        extension: Duration,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        let row = self
            .client
            .query_one(
                "SELECT aegis.heartbeat_activity($1, $2, $3)",
                &[
                    &activity_id.as_uuid(),
                    &lease_token.as_uuid(),
                    &micros(extension)?,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Records the outcome of one attempt together with its durable result or
    /// error, atomically with the state change.
    ///
    /// Returns the resulting state, or None when PostgreSQL rejected the
    /// completion. A rejected completion must never be read as confirmation
    /// that an external transaction did not happen.
    ///
    /// A retryable failure whose attempt budget is spent becomes `Failed`: the
    /// engine owns that boundary, not the worker.
    pub async fn finish_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        completion: &ActivityCompletion,
    ) -> Result<Option<ActivityState>, StorageError> {
        let retry_delay = match completion {
            ActivityCompletion::RetryableFailure { retry_delay, .. } => {
                retry_delay.map(micros).transpose()?
            }
            _ => None,
        };
        let row = self
            .client
            .query_one(
                "SELECT aegis.finish_activity($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &activity_id.as_uuid(),
                    &lease_token.as_uuid(),
                    &outcome_label(completion.outcome()),
                    &completion.result(),
                    &completion.error().map(ActivityFailure::kind),
                    &completion.error().map(ActivityFailure::message),
                    &retry_delay,
                ],
            )
            .await?;
        parse_state(row.get(0))
    }

    /// Resolves an `Ambiguous` activity using evidence the engine cannot gather
    /// itself, recording the result or error that evidence established.
    ///
    /// No lease token is involved because an `Ambiguous` activity has no owner;
    /// see ADR-0002. `false` means the activity was absent or no longer
    /// `Ambiguous`, and is never evidence about the external system.
    pub async fn reconcile_activity(
        &self,
        activity_id: ActivityId,
        outcome: &ReconciliationOutcome,
    ) -> Result<bool, StorageError> {
        let retry_delay = outcome.retry_delay().map(micros).transpose()?;
        let row = self
            .client
            .query_one(
                "SELECT aegis.reconcile_activity($1, $2, $3, $4, $5, $6)",
                &[
                    &activity_id.as_uuid(),
                    &resolution_label(outcome.resolution()),
                    &outcome.result(),
                    &outcome.error().map(ActivityFailure::kind),
                    &outcome.error().map(ActivityFailure::message),
                    &retry_delay,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Reclaims up to 100 activities whose lease has lapsed, optionally within
    /// one queue, moving each to RetryWaiting or Ambiguous according to its
    /// immutable effect policy.
    ///
    /// A lapsed lease covers both a dead worker and an attempt that ran past
    /// its execution deadline, because the deadline caps the lease.
    pub async fn recover_expired(
        &self,
        retry_delay: Duration,
        queue: Option<&str>,
    ) -> Result<i32, StorageError> {
        let row = self
            .client
            .query_one(
                "SELECT aegis.recover_expired($1, $2)",
                &[&micros(retry_delay)?, &queue],
            )
            .await?;
        Ok(row.get(0))
    }
}

fn parse_state(label: Option<String>) -> Result<Option<ActivityState>, StorageError> {
    let Some(label) = label else {
        return Ok(None);
    };
    activity_state_from_label(&label)
        .map(Some)
        .ok_or(StorageError::UnknownActivityState(label))
}

/// Durations cross the SQL boundary as microseconds and are turned into
/// intervals by multiplication inside PostgreSQL. No interval is ever built by
/// formatting a string.
fn micros(duration: Duration) -> Result<i64, StorageError> {
    i64::try_from(duration.as_micros()).map_err(|_| StorageError::InvalidDuration)
}

fn duration_from_micros(value: i64) -> Result<Duration, StorageError> {
    u64::try_from(value)
        .map(Duration::from_micros)
        .map_err(|_| StorageError::InvalidDuration)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flow_domain::ActivityOutcome;

    fn failure() -> ActivityFailure {
        ActivityFailure::new("http.timeout", "no response").unwrap()
    }

    #[test]
    fn durations_convert_without_string_formatting() {
        assert_eq!(micros(Duration::ZERO).unwrap(), 0);
        assert_eq!(micros(Duration::from_micros(1_500)).unwrap(), 1_500);
        assert_eq!(micros(Duration::from_secs(60)).unwrap(), 60_000_000);
        // Sub-microsecond durations truncate; the SQL contract rejects a
        // nonpositive lease, so a lease cannot silently become zero.
        assert_eq!(micros(Duration::from_nanos(999)).unwrap(), 0);
        assert!(matches!(
            micros(Duration::from_secs(u64::MAX / 1_000)),
            Err(StorageError::InvalidDuration)
        ));
    }

    #[test]
    fn microsecond_conversion_round_trips() {
        let original = Duration::from_micros(987_654_321);
        assert_eq!(
            duration_from_micros(micros(original).unwrap()).unwrap(),
            original
        );
        assert!(matches!(
            duration_from_micros(-1),
            Err(StorageError::InvalidDuration)
        ));
    }

    #[test]
    fn a_completion_carries_exactly_the_payload_its_outcome_allows() {
        let success = ActivityCompletion::Success {
            result: Some(serde_json::json!({"ok": true})),
        };
        assert_eq!(success.outcome(), ActivityOutcome::Success);
        assert!(success.error().is_none());
        assert!(success.result().is_some());

        let retry = ActivityCompletion::RetryableFailure {
            error: failure(),
            retry_delay: Some(Duration::from_secs(1)),
        };
        assert_eq!(retry.outcome(), ActivityOutcome::RetryableFailure);
        assert_eq!(retry.error(), Some(&failure()));
        assert!(retry.result().is_none());

        let ambiguous = ActivityCompletion::Ambiguous { error: failure() };
        assert_eq!(ambiguous.outcome(), ActivityOutcome::Ambiguous);
        assert_eq!(ambiguous.error(), Some(&failure()));
    }

    #[test]
    fn a_reconciliation_carries_exactly_the_payload_its_resolution_allows() {
        let confirmed = ReconciliationOutcome::ConfirmedSuccess {
            result: Some(serde_json::json!({"txid": "abc"})),
        };
        assert_eq!(confirmed.resolution(), Reconciliation::ConfirmedSuccess);
        assert!(confirmed.result().is_some());
        assert!(confirmed.retry_delay().is_none());

        let retry = ReconciliationOutcome::SafeToRetry {
            error: None,
            retry_delay: Duration::from_secs(5),
        };
        assert_eq!(retry.resolution(), Reconciliation::SafeToRetry);
        assert_eq!(retry.retry_delay(), Some(Duration::from_secs(5)));
        assert!(retry.result().is_none());
    }

    #[test]
    fn an_unknown_state_from_the_database_is_an_error_not_a_guess() {
        assert_eq!(parse_state(None).unwrap(), None);
        assert_eq!(
            parse_state(Some("Succeeded".to_owned())).unwrap(),
            Some(ActivityState::Succeeded)
        );
        assert!(matches!(
            parse_state(Some("Elsewhere".to_owned())),
            Err(StorageError::UnknownActivityState(label)) if label == "Elsewhere"
        ));
    }
}
