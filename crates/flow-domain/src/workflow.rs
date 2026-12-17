#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WorkflowState {
    Created,
    Running,
    Waiting,
    Completed,
    Failed,
    Cancelled,
}

impl WorkflowState {
    /// Every workflow state, in no significant order. See [`ActivityState::ALL`].
    ///
    /// [`ActivityState::ALL`]: crate::ActivityState::ALL
    pub const ALL: [Self; 6] = [
        Self::Created,
        Self::Running,
        Self::Waiting,
        Self::Completed,
        Self::Failed,
        Self::Cancelled,
    ];

    pub fn can_transition_to(self, next: Self) -> bool {
        matches!(
            (self, next),
            (Self::Created, Self::Running)
                | (Self::Created, Self::Cancelled)
                | (Self::Running, Self::Waiting)
                | (Self::Running, Self::Completed)
                | (Self::Running, Self::Failed)
                | (Self::Running, Self::Cancelled)
                | (Self::Waiting, Self::Running)
                | (Self::Waiting, Self::Failed)
                | (Self::Waiting, Self::Cancelled)
        )
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

#[cfg(test)]
mod tests {
    use super::WorkflowState;

    #[test]
    fn all_states_are_listed_exactly_once() {
        for state in WorkflowState::ALL {
            assert_eq!(
                WorkflowState::ALL.iter().filter(|s| **s == state).count(),
                1,
                "{state:?} is listed more than once"
            );
            // Exhaustive: a new variant breaks this match until ALL is updated.
            match state {
                WorkflowState::Created
                | WorkflowState::Running
                | WorkflowState::Waiting
                | WorkflowState::Completed
                | WorkflowState::Failed
                | WorkflowState::Cancelled => {}
            }
        }
    }

    #[test]
    fn no_state_transitions_to_itself() {
        for state in WorkflowState::ALL {
            assert!(
                !state.can_transition_to(state),
                "{state:?} must not declare a self-edge"
            );
        }
    }

    #[test]
    fn terminal_states_have_no_outgoing_transitions() {
        for state in WorkflowState::ALL.into_iter().filter(|s| s.is_terminal()) {
            for next in WorkflowState::ALL {
                assert!(
                    !state.can_transition_to(next),
                    "terminal {state:?} must not reach {next:?}"
                );
            }
        }
    }

    #[test]
    fn created_workflow_can_start() {
        assert!(WorkflowState::Created.can_transition_to(WorkflowState::Running));
    }

    #[test]
    fn running_workflow_can_wait() {
        assert!(WorkflowState::Running.can_transition_to(WorkflowState::Waiting));
    }

    #[test]
    fn waiting_workflow_can_resume() {
        assert!(WorkflowState::Waiting.can_transition_to(WorkflowState::Running));
    }

    #[test]
    fn completed_workflow_is_terminal() {
        assert!(WorkflowState::Completed.is_terminal());

        assert!(!WorkflowState::Completed.can_transition_to(WorkflowState::Running));
    }
}
