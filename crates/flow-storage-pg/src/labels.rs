//! The single mapping between Rust domain vocabularies and the text labels the
//! SQL contract uses.
//!
//! Every match here is exhaustive, so a new domain variant fails to compile
//! until its SQL spelling is decided. The conformance suite reads these
//! functions rather than repeating the strings, which keeps the Rust side of
//! the ADR-0002 conformance check honest: a test cannot pass by agreeing with
//! itself about a label the adapter spells differently.

use flow_domain::{
    ActivityOutcome, ActivityState, ExternalEffectPolicy, Reconciliation, WorkflowState,
};

pub fn activity_state_label(state: ActivityState) -> &'static str {
    match state {
        ActivityState::Pending => "Pending",
        ActivityState::Running => "Running",
        ActivityState::RetryWaiting => "RetryWaiting",
        ActivityState::Succeeded => "Succeeded",
        ActivityState::Failed => "Failed",
        ActivityState::Ambiguous => "Ambiguous",
    }
}

pub fn activity_state_from_label(label: &str) -> Option<ActivityState> {
    ActivityState::ALL
        .into_iter()
        .find(|state| activity_state_label(*state) == label)
}

pub fn workflow_state_label(state: WorkflowState) -> &'static str {
    match state {
        WorkflowState::Created => "Created",
        WorkflowState::Running => "Running",
        WorkflowState::Waiting => "Waiting",
        WorkflowState::Completed => "Completed",
        WorkflowState::Failed => "Failed",
        WorkflowState::Cancelled => "Cancelled",
    }
}

pub fn workflow_state_from_label(label: &str) -> Option<WorkflowState> {
    WorkflowState::ALL
        .into_iter()
        .find(|state| workflow_state_label(*state) == label)
}

pub fn outcome_label(outcome: ActivityOutcome) -> &'static str {
    match outcome {
        ActivityOutcome::Success => "Success",
        ActivityOutcome::RetryableFailure => "RetryableFailure",
        ActivityOutcome::PermanentFailure => "PermanentFailure",
        ActivityOutcome::Ambiguous => "Ambiguous",
    }
}

pub fn resolution_label(resolution: Reconciliation) -> &'static str {
    match resolution {
        Reconciliation::ConfirmedSuccess => "ConfirmedSuccess",
        Reconciliation::ConfirmedFailure => "ConfirmedFailure",
        Reconciliation::SafeToRetry => "SafeToRetry",
    }
}

pub fn effect_policy_label(policy: ExternalEffectPolicy) -> &'static str {
    match policy {
        ExternalEffectPolicy::SafeToRetry => "SafeToRetry",
        ExternalEffectPolicy::RequiresReconciliation => "RequiresReconciliation",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_state_label_round_trips() {
        for state in ActivityState::ALL {
            assert_eq!(
                activity_state_from_label(activity_state_label(state)),
                Some(state)
            );
        }
        for state in WorkflowState::ALL {
            assert_eq!(
                workflow_state_from_label(workflow_state_label(state)),
                Some(state)
            );
        }
        assert_eq!(activity_state_from_label("Pendingg"), None);
        assert_eq!(workflow_state_from_label(""), None);
    }

    #[test]
    fn labels_match_the_sql_contract() {
        assert_eq!(
            outcome_label(ActivityOutcome::RetryableFailure),
            "RetryableFailure"
        );
        assert_eq!(resolution_label(Reconciliation::SafeToRetry), "SafeToRetry");
        assert_eq!(
            effect_policy_label(ExternalEffectPolicy::RequiresReconciliation),
            "RequiresReconciliation"
        );
    }
}
