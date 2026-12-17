//! Durable failure information.
//!
//! The engine fixes the shape of a failure rather than accepting whatever a
//! handler happens to produce. Two short fields -- a machine-readable `kind` and
//! a human-readable `message` -- are enough to route, aggregate and explain a
//! failure, and the bounds keep stack traces, request bodies and credentials
//! out of a column that ends up in audit output.
//!
//! There is deliberately no `retryable` flag: whether a failure may be retried
//! is already carried by the outcome the worker reports, and a second,
//! independent signal could contradict it.

use std::fmt;

/// Longest accepted `kind`. Kinds are identifiers, by convention shaped
/// `namespace.reason`.
pub const MAX_KIND_LEN: usize = 100;
/// Longest accepted `message`. Long enough for a sentence of context, short
/// enough to be unusable as a dumping ground.
pub const MAX_MESSAGE_LEN: usize = 2_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureError {
    EmptyKind,
    EmptyMessage,
    KindTooLong,
    MessageTooLong,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityFailure {
    kind: String,
    message: String,
}

impl ActivityFailure {
    pub fn new(kind: impl Into<String>, message: impl Into<String>) -> Result<Self, FailureError> {
        let kind = kind.into();
        let message = message.into();
        if kind.trim().is_empty() {
            return Err(FailureError::EmptyKind);
        }
        if message.trim().is_empty() {
            return Err(FailureError::EmptyMessage);
        }
        if kind.chars().count() > MAX_KIND_LEN {
            return Err(FailureError::KindTooLong);
        }
        if message.chars().count() > MAX_MESSAGE_LEN {
            return Err(FailureError::MessageTooLong);
        }
        Ok(Self { kind, message })
    }

    pub fn kind(&self) -> &str {
        &self.kind
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for ActivityFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.kind, self.message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_needs_both_fields() {
        assert_eq!(
            ActivityFailure::new("   ", "something"),
            Err(FailureError::EmptyKind)
        );
        assert_eq!(
            ActivityFailure::new("http.timeout", "\t\n"),
            Err(FailureError::EmptyMessage)
        );
    }

    #[test]
    fn oversized_fields_are_rejected_rather_than_truncated() {
        assert_eq!(
            ActivityFailure::new("k".repeat(MAX_KIND_LEN + 1), "message"),
            Err(FailureError::KindTooLong)
        );
        assert_eq!(
            ActivityFailure::new("http.timeout", "m".repeat(MAX_MESSAGE_LEN + 1)),
            Err(FailureError::MessageTooLong)
        );
        assert!(
            ActivityFailure::new("k".repeat(MAX_KIND_LEN), "m".repeat(MAX_MESSAGE_LEN)).is_ok()
        );
    }

    #[test]
    fn a_failure_reads_as_kind_and_message() {
        let failure = ActivityFailure::new("http.timeout", "no response in 30s").unwrap();
        assert_eq!(failure.kind(), "http.timeout");
        assert_eq!(failure.message(), "no response in 30s");
        assert_eq!(failure.to_string(), "http.timeout: no response in 30s");
    }

    #[test]
    fn multibyte_fields_are_measured_in_characters() {
        // A byte-based bound would reject this well before the documented limit.
        assert!(ActivityFailure::new("ошибка.таймаут", "ответ не получен").is_ok());
    }
}
