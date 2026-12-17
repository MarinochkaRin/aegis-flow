//! Retry policy. A pure calculation over a persisted policy and the attempt
//! that just finished: no clock, no storage, no worker configuration.
//!
//! The policy belongs to the activity, not to the worker that happens to run
//! it. A worker reads the policy out of its claim and computes the next delay;
//! it never decides the policy itself, and PostgreSQL -- not this module --
//! enforces the attempt budget when an activity is claimed.

use std::{num::NonZeroU32, time::Duration};

use crate::Attempt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryPolicyError {
    ZeroMaxAttempts,
    ZeroBackoffBase,
    CapBelowBase,
}

/// Exponential backoff with a ceiling and a bounded number of attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    max_attempts: NonZeroU32,
    backoff_base: Duration,
    backoff_cap: Duration,
}

impl RetryPolicy {
    pub fn new(
        max_attempts: u32,
        backoff_base: Duration,
        backoff_cap: Duration,
    ) -> Result<Self, RetryPolicyError> {
        let max_attempts =
            NonZeroU32::new(max_attempts).ok_or(RetryPolicyError::ZeroMaxAttempts)?;
        if backoff_base.is_zero() {
            return Err(RetryPolicyError::ZeroBackoffBase);
        }
        if backoff_cap < backoff_base {
            return Err(RetryPolicyError::CapBelowBase);
        }
        Ok(Self {
            max_attempts,
            backoff_base,
            backoff_cap,
        })
    }

    pub fn max_attempts(self) -> u32 {
        self.max_attempts.get()
    }

    pub fn backoff_base(self) -> Duration {
        self.backoff_base
    }

    pub fn backoff_cap(self) -> Duration {
        self.backoff_cap
    }

    /// How long to wait before the attempt after `completed`, or `None` when
    /// the budget is spent and the activity must fail permanently.
    ///
    /// The delay doubles per attempt and is clamped to the cap. A base and
    /// exponent large enough to overflow saturate at the cap rather than
    /// wrapping into a short delay.
    pub fn next_delay(self, completed: Attempt) -> Option<Duration> {
        if completed.value() >= self.max_attempts.get() {
            return None;
        }
        let exponent = completed.value() - 1;
        let delay = if exponent >= u32::BITS {
            self.backoff_cap
        } else {
            self.backoff_base
                .checked_mul(1u32 << exponent)
                .unwrap_or(self.backoff_cap)
        };
        Some(delay.min(self.backoff_cap))
    }

    /// `next_delay` with equal jitter: the first half of the delay is always
    /// waited, the second half is scaled by `jitter`.
    ///
    /// Jitter decorrelates activities that failed together; it is never allowed
    /// to collapse a delay to zero, which would turn a provider outage into a
    /// retry storm. The caller supplies the fraction, so this stays a pure
    /// function and tests stay deterministic.
    pub fn next_delay_jittered(
        self,
        completed: Attempt,
        jitter: JitterFraction,
    ) -> Option<Duration> {
        let delay = self.next_delay(completed)?;
        let half = delay / 2;
        Some(half + jitter.scale(delay - half))
    }
}

/// A fraction in `[0, 1]` carried as a `u32` numerator over `u32::MAX`.
///
/// Integer-only so that jitter never depends on floating point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct JitterFraction(u32);

impl JitterFraction {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self(u32::MAX);

    /// Any `u32` is a valid fraction. Callers derive the bits from a value that
    /// already differs between activities, such as an activity ID.
    pub fn from_bits(bits: u32) -> Self {
        Self(bits)
    }

    fn scale(self, span: Duration) -> Duration {
        let micros = span.as_micros() * u128::from(self.0) / u128::from(u32::MAX);
        Duration::from_micros(u64::try_from(micros).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(max_attempts: u32, base_ms: u64, cap_ms: u64) -> RetryPolicy {
        RetryPolicy::new(
            max_attempts,
            Duration::from_millis(base_ms),
            Duration::from_millis(cap_ms),
        )
        .expect("valid policy")
    }

    fn attempt(value: u32) -> Attempt {
        Attempt::new(value).expect("nonzero attempt")
    }

    #[test]
    fn policy_rejects_unusable_parameters() {
        assert_eq!(
            RetryPolicy::new(0, Duration::from_secs(1), Duration::from_secs(1)),
            Err(RetryPolicyError::ZeroMaxAttempts)
        );
        assert_eq!(
            RetryPolicy::new(3, Duration::ZERO, Duration::from_secs(1)),
            Err(RetryPolicyError::ZeroBackoffBase)
        );
        assert_eq!(
            RetryPolicy::new(3, Duration::from_secs(10), Duration::from_secs(1)),
            Err(RetryPolicyError::CapBelowBase)
        );
    }

    #[test]
    fn delay_doubles_until_the_cap() {
        let policy = policy(10, 100, 800);
        assert_eq!(
            policy.next_delay(attempt(1)),
            Some(Duration::from_millis(100))
        );
        assert_eq!(
            policy.next_delay(attempt(2)),
            Some(Duration::from_millis(200))
        );
        assert_eq!(
            policy.next_delay(attempt(3)),
            Some(Duration::from_millis(400))
        );
        assert_eq!(
            policy.next_delay(attempt(4)),
            Some(Duration::from_millis(800))
        );
        assert_eq!(
            policy.next_delay(attempt(5)),
            Some(Duration::from_millis(800))
        );
    }

    #[test]
    fn budget_is_exhausted_at_max_attempts() {
        let policy = policy(3, 100, 10_000);
        assert!(policy.next_delay(attempt(1)).is_some());
        assert!(policy.next_delay(attempt(2)).is_some());
        // The third attempt has run; there is no fourth.
        assert_eq!(policy.next_delay(attempt(3)), None);
        assert_eq!(policy.next_delay(attempt(4)), None);
    }

    #[test]
    fn a_single_attempt_policy_never_retries() {
        assert_eq!(policy(1, 100, 100).next_delay(attempt(1)), None);
    }

    #[test]
    fn an_enormous_exponent_saturates_at_the_cap() {
        let policy = policy(u32::MAX, 1_000, 60_000);
        for completed in [32u32, 64, 1_000, u32::MAX - 1] {
            assert_eq!(
                policy.next_delay(attempt(completed)),
                Some(Duration::from_millis(60_000)),
                "attempt {completed} must saturate instead of wrapping"
            );
        }
    }

    #[test]
    fn jitter_stays_within_the_second_half_of_the_delay() {
        let policy = policy(10, 1_000, 60_000);
        let base = policy.next_delay(attempt(1)).unwrap();
        assert_eq!(
            policy.next_delay_jittered(attempt(1), JitterFraction::ZERO),
            Some(base / 2)
        );
        assert_eq!(
            policy.next_delay_jittered(attempt(1), JitterFraction::MAX),
            Some(base)
        );
    }

    #[test]
    fn jitter_does_not_change_when_retries_are_exhausted() {
        let policy = policy(2, 1_000, 60_000);
        assert_eq!(
            policy.next_delay_jittered(attempt(2), JitterFraction::MAX),
            None
        );
    }
}
