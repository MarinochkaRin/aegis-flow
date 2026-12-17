//! Properties the retry calculation must hold for every policy and attempt,
//! including the attempts that would overflow a naive doubling.

use std::time::Duration;

use flow_domain::{Attempt, JitterFraction, RetryPolicy};
use proptest::prelude::*;

prop_compose! {
    fn any_policy()(
        max_attempts in 1u32..=10_000,
        base_us in 1u64..=86_400_000_000u64,
        extra_us in 0u64..=86_400_000_000u64,
    ) -> RetryPolicy {
        RetryPolicy::new(
            max_attempts,
            Duration::from_micros(base_us),
            Duration::from_micros(base_us.saturating_add(extra_us)),
        )
        .expect("cap is never below base by construction")
    }
}

proptest! {
    /// The budget is the only reason a retry is refused, and it is decided
    /// purely by the attempt count.
    #[test]
    fn a_delay_exists_exactly_while_the_budget_allows(
        policy in any_policy(),
        attempt in 1u32..=u32::MAX,
    ) {
        let attempt = Attempt::new(attempt).unwrap();
        let expected = attempt.value() < policy.max_attempts();
        prop_assert_eq!(policy.next_delay(attempt).is_some(), expected);
    }

    /// Doubling must saturate, never wrap: a wrapped delay would turn a long
    /// backoff into an immediate retry.
    #[test]
    fn a_delay_never_exceeds_the_cap(
        policy in any_policy(),
        attempt in 1u32..=u32::MAX,
    ) {
        if let Some(delay) = policy.next_delay(Attempt::new(attempt).unwrap()) {
            prop_assert!(delay <= policy.backoff_cap());
            prop_assert!(delay >= policy.backoff_base().min(policy.backoff_cap()));
        }
    }

    /// Backing off must never get faster as attempts accumulate.
    #[test]
    fn delays_never_shrink_as_attempts_accumulate(
        policy in any_policy(),
        attempt in 1u32..=u32::MAX - 1,
    ) {
        let current = Attempt::new(attempt).unwrap();
        let next = current.next().unwrap();
        if let (Some(earlier), Some(later)) = (policy.next_delay(current), policy.next_delay(next)) {
            prop_assert!(later >= earlier);
        }
    }

    /// Equal jitter spreads retries without ever collapsing one to zero.
    #[test]
    fn jitter_stays_inside_the_upper_half_of_the_delay(
        policy in any_policy(),
        attempt in 1u32..=u32::MAX,
        bits in any::<u32>(),
    ) {
        let attempt = Attempt::new(attempt).unwrap();
        let jitter = JitterFraction::from_bits(bits);
        match (policy.next_delay(attempt), policy.next_delay_jittered(attempt, jitter)) {
            (Some(plain), Some(jittered)) => {
                prop_assert!(jittered >= plain / 2);
                prop_assert!(jittered <= plain);
                prop_assert!(jittered <= policy.backoff_cap());
            }
            (None, None) => {}
            (plain, jittered) => prop_assert!(
                false,
                "jitter changed whether a retry is allowed: {plain:?} vs {jittered:?}"
            ),
        }
    }
}
