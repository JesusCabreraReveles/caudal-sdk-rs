use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::enums::{AckType, FlowStage, FlowStatus, NodeType};
use super::error::FlowError;

/// Acknowledgment information
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckInfo {
    /// Acknowledgment type
    pub ack_type: AckType,
    /// Reference ID for explicit acknowledgments
    pub reference_id: Option<Uuid>,
}

impl AckInfo {
    /// Creates an AckInfo without reference
    pub fn new(ack_type: AckType) -> Self {
        Self {
            ack_type,
            reference_id: None,
        }
    }

    /// Creates an AckInfo with reference
    pub fn with_reference(ack_type: AckType, reference_id: Uuid) -> Self {
        Self {
            ack_type,
            reference_id: Some(reference_id),
        }
    }
}

/// Event metadata with explicit fields for bytes
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub struct EventMetadata {
    /// Event ID (redundant with top-level for compatibility)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<Uuid>,
    /// Size in bytes (legacy, as string)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<String>,
    /// Logical message size (original payload)
    pub payload_bytes: Option<u64>,
    /// Number of bytes entering the node
    pub input_bytes: Option<u64>,
    /// Number of bytes leaving the node
    pub output_bytes: Option<u64>,
    /// Additional metadata (flattened)
    #[serde(flatten)]
    pub extra: HashMap<String, String>,
}

impl EventMetadata {
    /// Creates a new empty EventMetadata instance
    pub fn new() -> Self {
        Self::default()
    }
}

/// Flow event in the Caudal system
///
/// Represents an observability event describing how a message
/// flows through a distributed system.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlowEvent {
    /// Specification version (fixed value: "caudal.v1")
    pub spec_version: String,
    /// Unique event ID (automatically generated if not provided)
    pub event_id: Uuid,
    /// ID of the flow the event belongs to (logical software unit)
    pub flow_id: String,
    /// Logical grouping of flows for realtime / UI (optional)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_flow: Option<String>,
    /// ID of the node emitting the event
    pub node_id: String,
    /// Node type
    pub node_type: NodeType,
    /// Event timestamp
    pub timestamp: DateTime<Utc>,
    /// Flow stage
    pub stage: FlowStage,
    /// Flow status
    pub status: FlowStatus,
    /// Acknowledgment information
    pub ack: AckInfo,
    /// Additional metadata
    pub metadata: EventMetadata,
    /// Error information (optional)
    pub error: Option<FlowError>,
}

impl FlowEvent {
    /// Caudal specification version
    pub const SPEC_VERSION: &'static str = "caudal.v1";
}
