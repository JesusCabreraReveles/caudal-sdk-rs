use std::fmt;

/// Caudal SDK Errors
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CaudalError {
    /// Invalid Node ID (empty or incorrect format)
    InvalidNodeId(String),
    /// Emission buffer full
    BufferFull,
    /// Transport error
    TransportError(String),
    /// Serialization error
    SerializationError(String),
    /// Validation error
    ValidationError(String),
}

impl fmt::Display for CaudalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CaudalError::InvalidNodeId(msg) => write!(f, "Invalid node ID: {}", msg),
            CaudalError::BufferFull => write!(f, "Event buffer is full"),
            CaudalError::TransportError(msg) => write!(f, "Transport error: {}", msg),
            CaudalError::SerializationError(msg) => write!(f, "Serialization error: {}", msg),
            CaudalError::ValidationError(msg) => write!(f, "Validation error: {}", msg),
        }
    }
}

impl std::error::Error for CaudalError {}

/// Result type for the Caudal SDK
pub type Result<T> = std::result::Result<T, CaudalError>;
