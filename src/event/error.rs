use serde::{Deserialize, Serialize};

/// Error information in the event flow
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowError {
    /// Error code
    pub code: String,
    /// Descriptive error message
    pub message: String,
    /// Indicates if the error is recoverable via retry
    pub retryable: bool,
}

impl FlowError {
    /// Creates a new FlowError
    pub fn new(code: impl Into<String>, message: impl Into<String>, retryable: bool) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            retryable,
        }
    }
}
