//! Worker runtime for Aegis Flow.
//!
//! This crate coordinates one claimed activity at a time: claim -> execute ->
//! heartbeat -> finish. PostgreSQL remains authoritative for lease ownership,
//! for the attempt budget and for every state transition. A worker never treats
//! a lost lease as proof that an external side effect did not happen.
//!
//! A worker serves exactly one queue and carries no retry policy of its own:
//! the policy arrives with the claim, having been persisted on the activity.

use std::time::Duration;

use async_trait::async_trait;
use flow_domain::{
    ActivityId, ActivityOutcome, ActivityState, Attempt, JitterFraction, LeaseToken,
};
use flow_storage_pg::{ActivityCompletion, ClaimedActivity, PgStorage, StorageError};
use thiserror::Error;
use tokio::time::{self, MissedTickBehavior};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    worker_id: String,
    queue: String,
    lease_duration: Duration,
    heartbeat_interval: Duration,
}

impl WorkerConfig {
    pub fn new(
        worker_id: impl Into<String>,
        queue: impl Into<String>,
        lease_duration: Duration,
        heartbeat_interval: Duration,
    ) -> Result<Self, WorkerConfigError> {
        let worker_id = worker_id.into();
        let queue = queue.into();
        if worker_id.trim().is_empty() {
            return Err(WorkerConfigError::EmptyWorkerId);
        }
        if queue.trim().is_empty() {
            return Err(WorkerConfigError::EmptyQueue);
        }
        if lease_duration.is_zero() {
            return Err(WorkerConfigError::ZeroLeaseDuration);
        }
        if heartbeat_interval.is_zero() {
            return Err(WorkerConfigError::ZeroHeartbeatInterval);
        }
        if heartbeat_interval >= lease_duration {
            return Err(WorkerConfigError::HeartbeatNotBeforeLeaseExpiry);
        }

        Ok(Self {
            worker_id,
            queue,
            lease_duration,
            heartbeat_interval,
        })
    }

    pub fn worker_id(&self) -> &str {
        &self.worker_id
    }

    pub fn queue(&self) -> &str {
        &self.queue
    }

    pub fn lease_duration(&self) -> Duration {
        self.lease_duration
    }

    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum WorkerConfigError {
    #[error("worker ID must not be empty")]
    EmptyWorkerId,
    #[error("queue must not be empty")]
    EmptyQueue,
    #[error("lease duration must be positive")]
    ZeroLeaseDuration,
    #[error("heartbeat interval must be positive")]
    ZeroHeartbeatInterval,
    #[error("heartbeat interval must be shorter than the lease duration")]
    HeartbeatNotBeforeLeaseExpiry,
}

#[derive(Debug, Error)]
pub enum WorkerError {
    #[error(transparent)]
    Storage(#[from] StorageError),
}

/// The result of one claim/execute cycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunResult {
    /// No eligible activity was available in this worker's queue.
    Idle,
    /// The database accepted the worker's final result while the lease was
    /// valid. `state` is what the engine decided: a retryable failure whose
    /// attempt budget is spent lands in `Failed`, not `RetryWaiting`.
    Finished {
        activity_id: ActivityId,
        outcome: ActivityOutcome,
        state: ActivityState,
    },
    /// Ownership was lost before the result could be durably accepted, because
    /// the lease lapsed or this attempt passed its execution deadline.
    ///
    /// This does not mean the external operation failed or was cancelled.
    LeaseLost { activity_id: ActivityId },
}

/// Application code implements the actual activity side effect.
///
/// The claim carries `activity_type`, `input` and `idempotency_key`; a handler
/// that performs an external effect must pass the idempotency key to the
/// provider verbatim and must return `Ambiguous` whenever it cannot determine
/// whether that effect happened.
#[async_trait]
pub trait ActivityExecutor: Send + Sync {
    async fn execute(&self, activity: &ClaimedActivity) -> ActivityCompletion;
}

/// Minimal storage surface needed by the worker runtime.
///
/// Keeping this trait smaller than `PgStorage` makes the worker independently
/// testable and keeps PostgreSQL-specific details outside the execution loop.
#[async_trait]
pub trait WorkerStorage: Send + Sync {
    async fn claim_activity(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> Result<Option<ClaimedActivity>, StorageError>;

    async fn heartbeat_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        extension: Duration,
    ) -> Result<bool, StorageError>;

    async fn finish_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        completion: &ActivityCompletion,
    ) -> Result<Option<ActivityState>, StorageError>;
}

#[async_trait]
impl WorkerStorage for PgStorage {
    async fn claim_activity(
        &self,
        worker_id: &str,
        queue: &str,
        lease_duration: Duration,
    ) -> Result<Option<ClaimedActivity>, StorageError> {
        PgStorage::claim_activity(self, worker_id, queue, lease_duration).await
    }

    async fn heartbeat_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        extension: Duration,
    ) -> Result<bool, StorageError> {
        Ok(
            PgStorage::heartbeat_activity(self, activity_id, lease_token, extension)
                .await?
                .is_some(),
        )
    }

    async fn finish_activity(
        &self,
        activity_id: ActivityId,
        lease_token: LeaseToken,
        completion: &ActivityCompletion,
    ) -> Result<Option<ActivityState>, StorageError> {
        PgStorage::finish_activity(self, activity_id, lease_token, completion).await
    }
}

/// Derives a jitter fraction from the activity's identity and attempt.
///
/// Jitter exists to decorrelate activities that failed together, so deriving it
/// from the activity ID is sufficient and keeps the delay a pure function of
/// the claim -- no RNG dependency, and tests stay reproducible. The attempt is
/// mixed in so successive attempts of one activity do not all land on the same
/// offset. The lease token is deliberately not used: it is a fencing value.
fn jitter_for(activity_id: ActivityId, attempt: Attempt) -> JitterFraction {
    let bytes = activity_id.as_uuid().into_bytes();
    let seed = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    JitterFraction::from_bits(seed ^ attempt.value())
}

pub struct Worker<S, E> {
    storage: S,
    executor: E,
    config: WorkerConfig,
}

impl<S, E> Worker<S, E>
where
    S: WorkerStorage,
    E: ActivityExecutor,
{
    pub fn new(storage: S, executor: E, config: WorkerConfig) -> Self {
        Self {
            storage,
            executor,
            config,
        }
    }

    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Claims and executes at most one activity from this worker's queue.
    ///
    /// Heartbeats extend ownership while the executor is running, bounded by
    /// the attempt's execution deadline. If heartbeat renewal or final
    /// completion is rejected, the worker stops claiming ownership of the
    /// result and returns `LeaseLost`.
    pub async fn run_once(&self) -> Result<RunResult, WorkerError> {
        let Some(claim) = self
            .storage
            .claim_activity(
                self.config.worker_id(),
                self.config.queue(),
                self.config.lease_duration(),
            )
            .await?
        else {
            return Ok(RunResult::Idle);
        };

        let mut execution = Box::pin(self.executor.execute(&claim));
        let mut heartbeat = time::interval(self.config.heartbeat_interval());
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // Tokio intervals tick immediately once. Consume that first tick so the
        // first heartbeat happens after the configured interval.
        heartbeat.tick().await;

        loop {
            tokio::select! {
                // Completing the activity takes precedence over renewing a
                // lease we are about to give up anyway.
                biased;

                completion = &mut execution => {
                    // The retry delay comes from the activity's own persisted
                    // policy, never from worker configuration. `None` means the
                    // budget is spent, which the engine turns into `Failed`.
                    let completion = match completion {
                        ActivityCompletion::RetryableFailure { error, .. } => {
                            ActivityCompletion::RetryableFailure {
                                error,
                                retry_delay: claim.retry_policy.next_delay_jittered(
                                    claim.attempt,
                                    jitter_for(claim.activity_id, claim.attempt),
                                ),
                            }
                        }
                        other => other,
                    };
                    let outcome = completion.outcome();
                    let accepted = self.storage.finish_activity(
                        claim.activity_id,
                        claim.lease_token,
                        &completion,
                    ).await?;

                    return Ok(match accepted {
                        Some(state) => RunResult::Finished {
                            activity_id: claim.activity_id,
                            outcome,
                            state,
                        },
                        None => RunResult::LeaseLost {
                            activity_id: claim.activity_id,
                        },
                    });
                }
                _ = heartbeat.tick() => {
                    let still_owned = self.storage.heartbeat_activity(
                        claim.activity_id,
                        claim.lease_token,
                        self.config.lease_duration(),
                    ).await?;

                    if !still_owned {
                        return Ok(RunResult::LeaseLost {
                            activity_id: claim.activity_id,
                        });
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    use chrono::{TimeDelta, Utc};
    use flow_domain::{ActivityFailure, RetryPolicy, WorkflowId};
    use serde_json::json;
    use tokio::sync::Mutex;

    use super::*;

    type FinishRecord = (ActivityId, ActivityCompletion);

    fn policy() -> RetryPolicy {
        RetryPolicy::new(3, Duration::from_secs(1), Duration::from_secs(60)).unwrap()
    }

    fn failure() -> ActivityFailure {
        ActivityFailure::new("test.failure", "deliberate").unwrap()
    }

    fn claimed(attempt: u32) -> ClaimedActivity {
        ClaimedActivity {
            activity_id: ActivityId::new(),
            workflow_id: WorkflowId::new(),
            activity_type: "test.echo".to_owned(),
            queue: "test-queue".to_owned(),
            input: json!({"value": 1}),
            idempotency_key: "test-key".to_owned(),
            attempt: Attempt::new(attempt).unwrap(),
            retry_policy: policy(),
            lease_token: LeaseToken::new(),
            lease_until: Utc::now() + TimeDelta::seconds(60),
            execution_deadline: Utc::now() + TimeDelta::seconds(300),
        }
    }

    #[derive(Clone)]
    struct FakeStorage {
        claim: Arc<Mutex<Option<ClaimedActivity>>>,
        heartbeat_allowed: Arc<AtomicBool>,
        heartbeats: Arc<AtomicUsize>,
        finishes: Arc<Mutex<Vec<FinishRecord>>>,
    }

    impl FakeStorage {
        fn new(claim: Option<ClaimedActivity>) -> Self {
            Self {
                claim: Arc::new(Mutex::new(claim)),
                heartbeat_allowed: Arc::new(AtomicBool::new(true)),
                heartbeats: Arc::new(AtomicUsize::new(0)),
                finishes: Arc::new(Mutex::new(Vec::new())),
            }
        }
    }

    #[async_trait]
    impl WorkerStorage for FakeStorage {
        async fn claim_activity(
            &self,
            _worker_id: &str,
            queue: &str,
            _lease_duration: Duration,
        ) -> Result<Option<ClaimedActivity>, StorageError> {
            // A worker must never be handed work from another queue.
            let mut claim = self.claim.lock().await;
            match claim.as_ref() {
                Some(activity) if activity.queue == queue => Ok(claim.take()),
                _ => Ok(None),
            }
        }

        async fn heartbeat_activity(
            &self,
            _activity_id: ActivityId,
            _lease_token: LeaseToken,
            _extension: Duration,
        ) -> Result<bool, StorageError> {
            self.heartbeats.fetch_add(1, Ordering::SeqCst);
            Ok(self.heartbeat_allowed.load(Ordering::SeqCst))
        }

        async fn finish_activity(
            &self,
            activity_id: ActivityId,
            _lease_token: LeaseToken,
            completion: &ActivityCompletion,
        ) -> Result<Option<ActivityState>, StorageError> {
            self.finishes
                .lock()
                .await
                .push((activity_id, completion.clone()));
            Ok(Some(match completion {
                ActivityCompletion::Success { .. } => ActivityState::Succeeded,
                ActivityCompletion::RetryableFailure { retry_delay, .. } => {
                    if retry_delay.is_some() {
                        ActivityState::RetryWaiting
                    } else {
                        ActivityState::Failed
                    }
                }
                ActivityCompletion::PermanentFailure { .. } => ActivityState::Failed,
                ActivityCompletion::Ambiguous { .. } => ActivityState::Ambiguous,
            }))
        }
    }

    struct FakeExecutor {
        delay: Duration,
        completion: ActivityCompletion,
    }

    #[async_trait]
    impl ActivityExecutor for FakeExecutor {
        async fn execute(&self, _activity: &ClaimedActivity) -> ActivityCompletion {
            time::sleep(self.delay).await;
            self.completion.clone()
        }
    }

    fn config() -> WorkerConfig {
        WorkerConfig::new(
            "worker-test",
            "test-queue",
            Duration::from_millis(200),
            Duration::from_millis(20),
        )
        .unwrap()
    }

    #[test]
    fn config_rejects_unsafe_heartbeat_schedule() {
        assert!(matches!(
            WorkerConfig::new(
                "worker",
                "queue",
                Duration::from_secs(5),
                Duration::from_secs(5),
            ),
            Err(WorkerConfigError::HeartbeatNotBeforeLeaseExpiry)
        ));
    }

    #[test]
    fn config_requires_a_queue() {
        assert!(matches!(
            WorkerConfig::new(
                "worker",
                "   ",
                Duration::from_secs(5),
                Duration::from_secs(1),
            ),
            Err(WorkerConfigError::EmptyQueue)
        ));
    }

    #[test]
    fn jitter_varies_between_activities_and_attempts() {
        let first = ActivityId::new();
        let second = ActivityId::new();
        let attempt = Attempt::new(1).unwrap();
        assert_ne!(jitter_for(first, attempt), jitter_for(second, attempt));
        assert_ne!(
            jitter_for(first, attempt),
            jitter_for(first, attempt.next().unwrap())
        );
        // Pure: the same claim always yields the same offset.
        assert_eq!(jitter_for(first, attempt), jitter_for(first, attempt));
    }

    #[tokio::test]
    async fn idle_when_no_activity_is_available() {
        let worker = Worker::new(
            FakeStorage::new(None),
            FakeExecutor {
                delay: Duration::ZERO,
                completion: ActivityCompletion::Success { result: None },
            },
            config(),
        );

        assert_eq!(worker.run_once().await.unwrap(), RunResult::Idle);
    }

    #[tokio::test]
    async fn heartbeats_while_execution_is_running_and_finishes_once() {
        let storage = FakeStorage::new(Some(claimed(1)));
        let observations = storage.clone();
        let worker = Worker::new(
            storage,
            FakeExecutor {
                delay: Duration::from_millis(75),
                completion: ActivityCompletion::Success {
                    result: Some(json!({"ok": true})),
                },
            },
            config(),
        );

        assert!(matches!(
            worker.run_once().await.unwrap(),
            RunResult::Finished {
                outcome: ActivityOutcome::Success,
                state: ActivityState::Succeeded,
                ..
            }
        ));
        assert!(observations.heartbeats.load(Ordering::SeqCst) >= 2);
        let finishes = observations.finishes.lock().await;
        assert_eq!(finishes.len(), 1);
        assert!(matches!(
            finishes[0].1,
            ActivityCompletion::Success { result: Some(_) }
        ));
    }

    #[tokio::test]
    async fn a_retryable_failure_is_delayed_by_the_activitys_own_policy() {
        let claim = claimed(1);
        let expected = claim
            .retry_policy
            .next_delay_jittered(claim.attempt, jitter_for(claim.activity_id, claim.attempt))
            .expect("attempt 1 of 3 may retry");
        let storage = FakeStorage::new(Some(claim));
        let observations = storage.clone();
        let worker = Worker::new(
            storage,
            FakeExecutor {
                delay: Duration::ZERO,
                completion: ActivityCompletion::RetryableFailure {
                    error: failure(),
                    // Whatever the executor puts here is replaced by the policy.
                    retry_delay: Some(Duration::from_secs(9_999)),
                },
            },
            config(),
        );

        assert!(matches!(
            worker.run_once().await.unwrap(),
            RunResult::Finished {
                state: ActivityState::RetryWaiting,
                ..
            }
        ));
        let finishes = observations.finishes.lock().await;
        match &finishes[0].1 {
            ActivityCompletion::RetryableFailure { retry_delay, .. } => {
                assert_eq!(*retry_delay, Some(expected));
                assert!(*retry_delay != Some(Duration::from_secs(9_999)));
            }
            other => panic!("expected a retryable failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_exhausted_budget_sends_no_retry_delay() {
        // Attempt 3 of a 3-attempt policy: there is no fourth attempt.
        let storage = FakeStorage::new(Some(claimed(3)));
        let observations = storage.clone();
        let worker = Worker::new(
            storage,
            FakeExecutor {
                delay: Duration::ZERO,
                completion: ActivityCompletion::RetryableFailure {
                    error: failure(),
                    retry_delay: Some(Duration::from_secs(1)),
                },
            },
            config(),
        );

        assert!(matches!(
            worker.run_once().await.unwrap(),
            RunResult::Finished {
                outcome: ActivityOutcome::RetryableFailure,
                state: ActivityState::Failed,
                ..
            }
        ));
        let finishes = observations.finishes.lock().await;
        match &finishes[0].1 {
            ActivityCompletion::RetryableFailure { retry_delay, .. } => {
                assert_eq!(*retry_delay, None)
            }
            other => panic!("expected a retryable failure, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn rejected_heartbeat_prevents_stale_finish() {
        let storage = FakeStorage::new(Some(claimed(1)));
        storage.heartbeat_allowed.store(false, Ordering::SeqCst);
        let observations = storage.clone();
        let worker = Worker::new(
            storage,
            FakeExecutor {
                delay: Duration::from_millis(100),
                completion: ActivityCompletion::Success { result: None },
            },
            config(),
        );

        assert!(matches!(
            worker.run_once().await.unwrap(),
            RunResult::LeaseLost { .. }
        ));
        assert!(observations.finishes.lock().await.is_empty());
    }

    #[tokio::test]
    async fn a_worker_is_not_handed_work_from_another_queue() {
        let mut foreign = claimed(1);
        foreign.queue = "other-queue".to_owned();
        let worker = Worker::new(
            FakeStorage::new(Some(foreign)),
            FakeExecutor {
                delay: Duration::ZERO,
                completion: ActivityCompletion::Success { result: None },
            },
            config(),
        );

        assert_eq!(worker.run_once().await.unwrap(), RunResult::Idle);
    }
}
