/// Enums for the event system
pub mod enums;
/// Error types
pub mod error;
/// Flow event definition
pub mod flow_event;

#[cfg(feature = "serde_json")]
pub mod serialization;

// Re-export main types
pub use enums::{AckType, FlowStage, FlowStatus, NodeType};
pub use error::FlowError;
pub use flow_event::{AckInfo, EventMetadata, FlowEvent};
