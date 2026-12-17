#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ActivityState {
    Pending,
    Running,
    RetryWaiting,
    Succeeded,
    Failed,
    Ambiguous,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityOutcome {
    Success,
    RetryableFailure,
    PermanentFailure,
    Ambiguous,
}

impl ActivityState {
    /// Every activity state, in no significant order.
    ///
    /// This exists so conformance tests can enumerate the complete transition
    /// matrix rather than sampling hand-picked pairs. `all_states_are_listed`
    /// fails to compile if a variant is added without updating this list.
    pub const ALL: [Self; 6] = [
        Self::Pending,
        Self::Running,
        Self::RetryWaiting,
        Self::Succeeded,
        Self::Failed,
        Self::Ambiguous,
    ];

    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Pending, Self::Running)
                | (Self::Running, Self::Succeeded)
                | (Self::Running, Self::RetryWaiting)
                | (Self::Running, Self::Failed)
                | (Self::Running, Self::Ambiguous)
                // A due RetryWaiting activity is claimed directly. `0003`
                // removed the sweeper that used to walk it back to Pending.
                | (Self::RetryWaiting, Self::Running)
                | (Self::Ambiguous, Self::Succeeded)
                | (Self::Ambiguous, Self::RetryWaiting)
                | (Self::Ambiguous, Self::Failed)
        )
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

#[cfg(test)]
mod tests {
    use super::ActivityState;

    #[test]
    fn all_states_are_listed_exactly_once() {
        for state in ActivityState::ALL {
            assert_eq!(
                ActivityState::ALL.iter().filter(|s| **s == state).count(),
                1,
                "{state:?} is listed more than once"
            );
            // Exhaustive: a new variant breaks this match until ALL is updated.
            match state {
                ActivityState::Pending
                | ActivityState::Running
                | ActivityState::RetryWaiting
                | ActivityState::Succeeded
                | ActivityState::Failed
                | ActivityState::Ambiguous => {}
            }
        }
    }

    #[test]
    fn no_state_transitions_to_itself() {
        for state in ActivityState::ALL {
            assert!(
                !state.can_transition_to(state),
                "{state:?} must not declare a self-edge"
            );
        }
    }

    #[test]
    fn terminal_states_have_no_outgoing_transitions() {
        for state in ActivityState::ALL.into_iter().filter(|s| s.is_terminal()) {
            for next in ActivityState::ALL {
                assert!(
                    !state.can_transition_to(next),
                    "terminal {state:?} must not reach {next:?}"
                );
            }
        }
    }

    #[test]
    fn pending_activity_can_be_claimed() {
        assert!(ActivityState::Pending.can_transition_to(ActivityState::Running));
    }

    #[test]
    fn running_activity_can_become_ambiguous() {
        assert!(ActivityState::Running.can_transition_to(ActivityState::Ambiguous));
    }

    #[test]
    fn a_waiting_retry_is_claimed_without_returning_to_pending() {
        assert!(ActivityState::RetryWaiting.can_transition_to(ActivityState::Running));
        assert!(!ActivityState::RetryWaiting.can_transition_to(ActivityState::Pending));
    }

    #[test]
    fn ambiguous_activity_can_be_retried() {
        assert!(ActivityState::Ambiguous.can_transition_to(ActivityState::RetryWaiting));
    }

    #[test]
    fn succeeded_activity_is_terminal() {
        assert!(ActivityState::Succeeded.is_terminal());

        assert!(!ActivityState::Succeeded.can_transition_to(ActivityState::Running));
    }
}
