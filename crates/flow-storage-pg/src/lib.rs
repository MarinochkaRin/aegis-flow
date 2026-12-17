//! PostgreSQL adapter for the Aegis Flow worker-facing SQL contract.
//!
//! PostgreSQL's functions are authoritative for claiming, heartbeats, and
//! completion. This adapter never decides lease validity using its own clock.
//! A Tokio runtime must drive the `tokio_postgres::Connection` associated
//! with the `Client` passed to [`PgStorage::new`].

use std::time::Duration;

use chrono::{DateTime, Utc};
use flow_domain::{ActivityId, ActivityOutcome, Attempt, LeaseToken, Reconciliation, WorkflowId};
use thiserror::Error;
use tokio_postgres::Client;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    #[error("duration must be representable as a nonzero number of microseconds")]
    InvalidDuration,
    #[error("database returned invalid attempt: {0}")]
    InvalidAttempt(i64),
    #[error(
        "RetryableFailure and SafeToRetry reconciliation require a durable \
         next-available timestamp or retry delay"
    )]
    MissingRetryTimestamp,
    #[error(
        "only RetryableFailure and SafeToRetry reconciliation accept a \
         next-available timestamp or retry delay"
    )]
    UnexpectedRetryTimestamp,
}

/// The authoritative claim result returned by PostgreSQL.
///
/// `lease_until` uses database time; do not reconstruct this deadline from
/// the worker's local clock. Even with a valid token, completion can fail
/// if the lease expired before PostgreSQL processed the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimedActivity {
    pub activity_id: ActivityId,
    pub workflow_id: WorkflowId,
    pub attempt: Attempt,
    pub lease_token: LeaseToken,
    pub lease_until: DateTime<Utc>,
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

    /// Atomically claims one due activity, or returns None if none is available.
    pub async fn claim_activity(
        &self,
        worker_id: &str,
        lease_duration: Duration,
    ) -> Result<Option<ClaimedActivity>, StorageError> {
        let interval = interval_literal(lease_duration, false)?;
        let row = self
            .client
            .query_opt(
                "SELECT * FROM aegis.claim_activity($1, $2::text::interval)",
                &[&worker_id, &interval],
            )
            .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let raw_attempt: i64 = row.get("attempt");
        let attempt_u32 =
            u32::try_from(raw_attempt).map_err(|_| StorageError::InvalidAttempt(raw_attempt))?;
        let attempt =
            Attempt::new(attempt_u32).map_err(|_| StorageError::InvalidAttempt(raw_attempt))?;
        Ok(Some(ClaimedActivity {
            activity_id: ActivityId::from_uuid(row.get("activity_id")),
            workflow_id: WorkflowId::from_uuid(row.get("workflow_id")),
            attempt,
            lease_token: LeaseToken::from_uuid(row.get("lease_token")),
            lease_until: row.get("lease_until"),
        }))
    }

    /// None means the token is stale, the activity is not running, or its
    /// lease already expired. It does not prove an external effect failed.
    pub async fn heartbeat_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        extension: Duration,
    ) -> Result<Option<DateTime<Utc>>, StorageError> {
        let interval = interval_literal(extension, false)?;
        let row = self
            .client
            .query_one(
                "SELECT aegis.heartbeat_activity($1, $2, $3::text::interval)",
                &[&activity_id.as_uuid(), &lease_token.as_uuid(), &interval],
            )
            .await?;
        Ok(row.get(0))
    }

    /// `false` means the database rejected this completion. A rejected
    /// completion must never be interpreted as confirmation that an external
    /// transaction did not happen.
    pub async fn finish_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        outcome: ActivityOutcome,
        next_available_at: Option<DateTime<Utc>>,
    ) -> Result<bool, StorageError> {
        validate_retry_timestamp(outcome, next_available_at.is_some())?;
        let outcome_label = outcome_label(outcome);
        let row = self
            .client
            .query_one(
                "SELECT aegis.finish_activity($1, $2, $3, $4)",
                &[
                    &activity_id.as_uuid(),
                    &lease_token.as_uuid(),
                    &outcome_label,
                    &next_available_at,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Finishes an activity while deriving retry availability from PostgreSQL
    /// time rather than the worker's local clock.
    ///
    /// RetryableFailure requires `Some(delay)`. Other outcomes require None.
    pub async fn finish_activity_after(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        outcome: ActivityOutcome,
        retry_delay: Option<Duration>,
    ) -> Result<bool, StorageError> {
        validate_retry_timestamp(outcome, retry_delay.is_some())?;
        let outcome_label = outcome_label(outcome);
        let retry_interval = match retry_delay {
            Some(delay) => interval_literal(delay, true)?,
            None => "0 microseconds".to_owned(),
        };
        let row = self
            .client
            .query_one(
                "SELECT aegis.finish_activity(\
                    $1, $2, $3, \
                    CASE WHEN $3 = 'RetryableFailure' \
                         THEN clock_timestamp() + $4::text::interval \
                         ELSE NULL END\
                )",
                &[
                    &activity_id.as_uuid(),
                    &lease_token.as_uuid(),
                    &outcome_label,
                    &retry_interval,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Resolves an `Ambiguous` activity using evidence the engine cannot
    /// gather itself.
    ///
    /// The caller must have checked the external system first; this records
    /// only which resolution was established. No lease token is involved
    /// because an `Ambiguous` activity has no owner.
    ///
    /// `Reconciliation::SafeToRetry` requires `Some(delay)`, which PostgreSQL
    /// applies to its own `clock_timestamp()`. Other resolutions require None.
    ///
    /// `false` means the activity was absent or no longer `Ambiguous`. It is
    /// never evidence about the state of the external system.
    pub async fn reconcile_activity(
        &self,
        activity_id: ActivityId,
        resolution: Reconciliation,
        retry_delay: Option<Duration>,
    ) -> Result<bool, StorageError> {
        validate_retry_value(
            matches!(resolution, Reconciliation::SafeToRetry),
            retry_delay.is_some(),
        )?;
        let retry_interval = match retry_delay {
            Some(delay) => Some(interval_literal(delay, true)?),
            None => None,
        };
        let row = self
            .client
            .query_one(
                "SELECT aegis.reconcile_activity($1, $2, $3::text::interval)",
                &[
                    &activity_id.as_uuid(),
                    &resolution_label(resolution),
                    &retry_interval,
                ],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Moves up to 100 expired Running activities to RetryWaiting or Ambiguous
    /// according to their immutable effect policy. Zero delay is permitted.
    pub async fn recover_expired(&self, retry_delay: Duration) -> Result<i32, StorageError> {
        let interval = interval_literal(retry_delay, true)?;
        let row = self
            .client
            .query_one(
                "SELECT aegis.recover_expired($1::text::interval)",
                &[&interval],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Makes up to 100 due RetryWaiting activities available for claims.
    pub async fn release_due_retries(&self) -> Result<i32, StorageError> {
        let row = self
            .client
            .query_one("SELECT aegis.release_due_retries()", &[])
            .await?;
        Ok(row.get(0))
    }
}

fn outcome_label(outcome: ActivityOutcome) -> &'static str {
    match outcome {
        ActivityOutcome::Success => "Success",
        ActivityOutcome::RetryableFailure => "RetryableFailure",
        ActivityOutcome::PermanentFailure => "PermanentFailure",
        ActivityOutcome::Ambiguous => "Ambiguous",
    }
}

fn resolution_label(resolution: Reconciliation) -> &'static str {
    match resolution {
        Reconciliation::ConfirmedSuccess => "ConfirmedSuccess",
        Reconciliation::ConfirmedFailure => "ConfirmedFailure",
        Reconciliation::SafeToRetry => "SafeToRetry",
    }
}

/// A retry value is required by exactly those outcomes and resolutions that
/// schedule another attempt, and rejected for every other one.
fn validate_retry_value(
    expects_retry_value: bool,
    retry_value_present: bool,
) -> Result<(), StorageError> {
    match (expects_retry_value, retry_value_present) {
        (true, false) => Err(StorageError::MissingRetryTimestamp),
        (false, true) => Err(StorageError::UnexpectedRetryTimestamp),
        (true, true) | (false, false) => Ok(()),
    }
}

fn validate_retry_timestamp(
    outcome: ActivityOutcome,
    retry_value_present: bool,
) -> Result<(), StorageError> {
    validate_retry_value(
        matches!(outcome, ActivityOutcome::RetryableFailure),
        retry_value_present,
    )
}

/// Build a parameterized PostgreSQL INTERVAL literal without rounding a
/// sub-microsecond duration up to a nonzero lease.
fn interval_literal(duration: Duration, allow_zero: bool) -> Result<String, StorageError> {
    let micros = i64::try_from(duration.as_micros()).map_err(|_| StorageError::InvalidDuration)?;
    if micros == 0 && !allow_zero {
        return Err(StorageError::InvalidDuration);
    }
    Ok(format!("{micros} microseconds"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_zero_and_sub_microsecond_claims() {
        assert!(matches!(
            interval_literal(Duration::ZERO, false),
            Err(StorageError::InvalidDuration)
        ));
        assert!(matches!(
            interval_literal(Duration::from_nanos(999), false),
            Err(StorageError::InvalidDuration)
        ));
    }

    #[test]
    fn permits_zero_recovery_delay_and_preserves_microseconds() {
        assert_eq!(
            interval_literal(Duration::ZERO, true).unwrap(),
            "0 microseconds"
        );
        assert_eq!(
            interval_literal(Duration::from_micros(1_500), false).unwrap(),
            "1500 microseconds"
        );
    }

    #[test]
    fn retry_value_rules_match_activity_outcomes() {
        assert!(validate_retry_timestamp(ActivityOutcome::RetryableFailure, true).is_ok());
        assert!(matches!(
            validate_retry_timestamp(ActivityOutcome::RetryableFailure, false),
            Err(StorageError::MissingRetryTimestamp)
        ));
        assert!(validate_retry_timestamp(ActivityOutcome::Success, false).is_ok());
        assert!(matches!(
            validate_retry_timestamp(ActivityOutcome::Success, true),
            Err(StorageError::UnexpectedRetryTimestamp)
        ));
    }

    #[test]
    fn retry_value_rules_match_reconciliation_results() {
        for resolution in [
            Reconciliation::ConfirmedSuccess,
            Reconciliation::ConfirmedFailure,
        ] {
            let expects = matches!(resolution, Reconciliation::SafeToRetry);
            assert!(validate_retry_value(expects, false).is_ok());
            assert!(matches!(
                validate_retry_value(expects, true),
                Err(StorageError::UnexpectedRetryTimestamp)
            ));
        }
        assert!(validate_retry_value(true, true).is_ok());
        assert!(matches!(
            validate_retry_value(true, false),
            Err(StorageError::MissingRetryTimestamp)
        ));
    }

    #[test]
    fn reconciliation_labels_match_the_sql_contract() {
        assert_eq!(
            resolution_label(Reconciliation::ConfirmedSuccess),
            "ConfirmedSuccess"
        );
        assert_eq!(
            resolution_label(Reconciliation::ConfirmedFailure),
            "ConfirmedFailure"
        );
        assert_eq!(resolution_label(Reconciliation::SafeToRetry), "SafeToRetry");
    }
}
