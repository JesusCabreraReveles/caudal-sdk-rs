use serde::{Deserialize, Serialize};

/// Node type in the distributed system
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeType {
    /// Event producer node
    Producer,
    /// Bridge node between systems
    Bridge,
    /// Event consumer node
    Consumer,
    /// Storage node
    Storage,
    /// External system
    External,
}

/// Stage of the event flow
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowStage {
    /// System ingress
    Ingress,
    /// Event emission
    Emit,
    /// Bridge between systems
    Bridge,
    /// Event consumption
    Consume,
    /// Event processing
    Process,
    /// Data persistence
    Persist,
    /// System egress
    Egress,
    /// Error handling
    Error,
}

/// Status of the event flow
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlowStatus {
    /// Event sent
    Sent,
    /// Event received
    Received,
    /// Positive acknowledgment
    Ack,
    /// Negative acknowledgment
    Nack,
    /// Operation timeout
    Timeout,
    /// Event skipped
    Skipped,
}

/// Acknowledgment type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckType {
    /// No acknowledgment
    None,
    /// Implicit acknowledgment
    Implicit,
    /// Explicit acknowledgment
    Explicit,
    /// Bridge acknowledgment
    Bridge,
}
