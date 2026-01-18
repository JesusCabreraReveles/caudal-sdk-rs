
use uuid::Uuid;

use caudal_sdk::{FlowEventBuilder, NodeType, FlowStage, FlowStatus, AckType};

#[test]
fn test_builder_creates_event_with_defaults() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .build()
        .expect("Failed to build event");

    assert_eq!(event.flow_id, flow_id);
    assert_eq!(event.spec_version, "caudal.v1");
    assert_eq!(event.node_id, "unknown");
    assert_eq!(event.node_type, NodeType::External);
    assert_eq!(event.stage, FlowStage::Process);
    assert_eq!(event.status, FlowStatus::Received);
    assert_eq!(event.ack.ack_type, AckType::None);
    assert!(event.metadata.extra.is_empty());
    assert!(event.error.is_none());
    assert!(event.group_flow.is_none());
    // event_id should be generated automatically
    assert!(!event.event_id.is_nil());
}

#[test]
fn test_builder_sets_all_fields() {
    let event_id = Uuid::new_v4();
    let flow_id = "test-flow";
    let group_flow = "test-group";
    let ref_id = Uuid::new_v4();
    
    let event = FlowEventBuilder::new(flow_id)
        .event_id(event_id)
        .group_flow(group_flow)
        .node("api-gateway", NodeType::Producer)
        .stage(FlowStage::Emit)
        .status(FlowStatus::Sent)
        .ack_with_reference(AckType::Explicit, ref_id)
        .meta("endpoint", "/api/users")
        .meta("method", "POST")
        .build()
        .expect("Failed to build event");

    assert_eq!(event.event_id, event_id);
    assert_eq!(event.flow_id, flow_id);
    assert_eq!(event.group_flow, Some(group_flow.to_string()));
    assert_eq!(event.node_id, "api-gateway");
    assert_eq!(event.node_type, NodeType::Producer);
    assert_eq!(event.stage, FlowStage::Emit);
    assert_eq!(event.status, FlowStatus::Sent);
    assert_eq!(event.ack.ack_type, AckType::Explicit);
    assert_eq!(event.ack.reference_id, Some(ref_id));
    assert_eq!(event.metadata.extra.get("endpoint"), Some(&"/api/users".to_string()));
    assert_eq!(event.metadata.extra.get("method"), Some(&"POST".to_string()));
}

#[test]
fn test_builder_validates_empty_node_id() {
    let flow_id = "test-flow";
    
    let result = FlowEventBuilder::new(flow_id)
        .node("   ", NodeType::Producer)
        .build();

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, caudal_sdk::CaudalError::InvalidNodeId(_)));
}

#[test]
fn test_builder_metas_batch() {
    use std::collections::HashMap;
    
    let flow_id = "test-flow";
    let mut metadata = HashMap::new();
    metadata.insert("key1".to_string(), "value1".to_string());
    metadata.insert("key2".to_string(), "value2".to_string());
    
    let event = FlowEventBuilder::new(flow_id)
        .metas(metadata.clone())
        .meta("key3", "value3")
        .build()
        .expect("Failed to build event");

    assert_eq!(event.metadata.extra.len(), 3);
    assert_eq!(event.metadata.extra.get("key1"), Some(&"value1".to_string()));
    assert_eq!(event.metadata.extra.get("key2"), Some(&"value2".to_string()));
    assert_eq!(event.metadata.extra.get("key3"), Some(&"value3".to_string()));
}

#[test]
fn test_builder_with_error() {
    let flow_id = "test-flow";
    
    let event = FlowEventBuilder::new(flow_id)
        .error("ERR_001", "Something went wrong", true)
        .build()
        .expect("Failed to build event");

    assert!(event.error.is_some());
    let error = event.error.unwrap();
    assert_eq!(error.code, "ERR_001");
    assert_eq!(error.message, "Something went wrong");
    assert!(error.retryable);
}

#[test]
fn test_builder_with_explicit_bytes() {
    let flow_id = "test-flow";
    
    let event = FlowEventBuilder::new(flow_id)
        .payload_bytes(100)
        .input_bytes(110)
        .output_bytes(120)
        .bytes("100")
        .meta("custom", "val")
        .build()
        .expect("Failed to build event");

    assert_eq!(event.metadata.payload_bytes, Some(100));
    assert_eq!(event.metadata.input_bytes, Some(110));
    assert_eq!(event.metadata.output_bytes, Some(120));
    assert_eq!(event.metadata.bytes, Some("100".to_string()));
    assert_eq!(event.metadata.extra.get("custom"), Some(&"val".to_string()));
}

#[test]
fn test_builder_metadata_event_id() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .build()
        .expect("Failed to build event");

    assert_eq!(Some(event.event_id), event.metadata.event_id);
}
