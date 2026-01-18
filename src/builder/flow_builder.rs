use std::collections::HashMap;

use chrono::Utc;
use uuid::Uuid;

use crate::error::{CaudalError, Result};
use crate::event::{AckInfo, AckType, EventMetadata, FlowError, FlowEvent, FlowStage, FlowStatus, NodeType};

/// Ergonomic builder for creating FlowEvents
///
/// Allows building flow events in a fluent and safe manner,
/// automatically initializing required fields such as spec_version and timestamp.
///
/// # Example
///
/// ```rust
/// use caudal_sdk::{FlowEventBuilder, NodeType, FlowStage, FlowStatus};
/// # use uuid::Uuid;
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
///
/// let event = FlowEventBuilder::new(Uuid::new_v4())
///     .node("api-gateway", NodeType::Producer)
///     .stage(FlowStage::Emit)
///     .status(FlowStatus::Sent)
///     .meta("endpoint", "/api/users")
///     .build()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct FlowEventBuilder {
    event_id: Option<Uuid>,
    flow_id: String,
    group_flow: Option<String>,
    node_id: Option<String>,
    node_type: Option<NodeType>,
    stage: Option<FlowStage>,
    status: Option<FlowStatus>,
    ack: Option<AckInfo>,
    metadata: EventMetadata,
    error: Option<FlowError>,
}

impl FlowEventBuilder {
    /// Creates a new builder with the specified flow_id
    ///
    /// The `flow_id` represents the logical software unit (e.g., "siscom-consumer").
    pub fn new(flow_id: impl Into<String>) -> Self {
        Self {
            event_id: None,
            flow_id: flow_id.into(),
            group_flow: None,
            node_id: None,
            node_type: None,
            stage: None,
            status: None,
            ack: None,
            metadata: EventMetadata::new(),
            error: None,
        }
    }

    /// Sets the unique event ID.
    /// If not set, one will be automatically generated (UUID v4) upon building.
    pub fn event_id(mut self, event_id: Uuid) -> Self {
        self.event_id = Some(event_id);
        self
    }

    /// Sets the logical flow grouping (e.g., "siscom").
    /// Used for realtime visualization and UI.
    pub fn group_flow(mut self, group_flow: impl Into<String>) -> Self {
        self.group_flow = Some(group_flow.into());
        self
    }

    /// Sets the emitting node of the event
    pub fn node(mut self, id: impl Into<String>, node_type: NodeType) -> Self {
        self.node_id = Some(id.into());
        self.node_type = Some(node_type);
        self
    }

    /// Sets the flow stage
    pub fn stage(mut self, stage: FlowStage) -> Self {
        self.stage = Some(stage);
        self
    }

    /// Sets the flow status
    pub fn status(mut self, status: FlowStatus) -> Self {
        self.status = Some(status);
        self
    }

    /// Sets the acknowledgment type without reference
    pub fn ack(mut self, ack_type: AckType) -> Self {
        self.ack = Some(AckInfo::new(ack_type));
        self
    }

    /// Sets the acknowledgment type with reference
    pub fn ack_with_reference(mut self, ack_type: AckType, reference_id: Uuid) -> Self {
        self.ack = Some(AckInfo::with_reference(ack_type, reference_id));
        self
    }

    /// Adds a key-value pair to additional metadata
    pub fn meta(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.metadata.extra.insert(key.into(), value.into());
        self
    }
    
    /// Sets the logical message size (original payload)
    pub fn payload_bytes(mut self, bytes: u64) -> Self {
        self.metadata.payload_bytes = Some(bytes);
        self
    }

    /// Sets the number of bytes entering the node
    pub fn input_bytes(mut self, bytes: u64) -> Self {
        self.metadata.input_bytes = Some(bytes);
        self
    }

    /// Sets the number of bytes leaving the node
    pub fn output_bytes(mut self, bytes: u64) -> Self {
        self.metadata.output_bytes = Some(bytes);
        self
    }

    /// Sets the legacy bytes field (string)
    pub fn bytes(mut self, bytes: impl Into<String>) -> Self {
        self.metadata.bytes = Some(bytes.into());
        self
    }

    /// Adds multiple key-value pairs to additional metadata
    pub fn metas(mut self, metadata: HashMap<String, String>) -> Self {
        self.metadata.extra.extend(metadata);
        self
    }

    /// Sets error information
    pub fn error(
        mut self,
        code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
    ) -> Self {
        self.error = Some(FlowError::new(code, message, retryable));
        self
    }

    /// Builds the FlowEvent with validation
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - node_id is empty or contains only whitespace
    ///
    /// # Default Values
    ///
    /// If not specified, these values are used:
    /// - event_id: Automatically generated (UUID v4)
    /// - node_id: "unknown"
    /// - node_type: NodeType::External
    /// - stage: FlowStage::Process
    /// - status: FlowStatus::Received
    /// - ack: AckInfo with AckType::None
    pub fn build(self) -> Result<FlowEvent> {
        // Validate node_id if specified
        if let Some(ref node_id) = self.node_id {
            if node_id.trim().is_empty() {
                return Err(CaudalError::InvalidNodeId(
                    "node_id cannot be empty or whitespace".to_string(),
                ));
            }
        }

        let event_id = self.event_id.unwrap_or_else(Uuid::new_v4);

        Ok(FlowEvent {
            spec_version: FlowEvent::SPEC_VERSION.to_string(),
            event_id,
            flow_id: self.flow_id,
            group_flow: self.group_flow,
            node_id: self.node_id.unwrap_or_else(|| "unknown".to_string()),
            node_type: self.node_type.unwrap_or(NodeType::External),
            timestamp: Utc::now(),
            stage: self.stage.unwrap_or(FlowStage::Process),
            status: self.status.unwrap_or(FlowStatus::Received),
            ack: self.ack.unwrap_or_else(|| AckInfo::new(AckType::None)),
            metadata: {
                let mut meta = self.metadata;
                meta.event_id = Some(event_id);
                meta
            },
            error: self.error,
        })
    }

    /// Builds the FlowEvent without validation (legacy)
    ///
    /// This method never fails and uses default values for optional fields.
    /// Useful for cases where validation is not necessary.
    #[deprecated(since = "0.1.0", note = "Use build() instead")]
    pub fn build_unchecked(self) -> FlowEvent {
        let event_id = self.event_id.unwrap_or_else(Uuid::new_v4);
        FlowEvent {
            spec_version: FlowEvent::SPEC_VERSION.to_string(),
            event_id,
            flow_id: self.flow_id,
            group_flow: self.group_flow,
            node_id: self.node_id.unwrap_or_else(|| "unknown".to_string()),
            node_type: self.node_type.unwrap_or(NodeType::External),
            timestamp: Utc::now(),
            stage: self.stage.unwrap_or(FlowStage::Process),
            status: self.status.unwrap_or(FlowStatus::Received),
            ack: self.ack.unwrap_or_else(|| AckInfo::new(AckType::None)),
            metadata: {
                let mut meta = self.metadata;
                meta.event_id = Some(event_id);
                meta
            },
            error: self.error,
        }
    }
}

