#[cfg(feature = "serde_json")]
use caudal_sdk::{FlowEventBuilder, NodeType, FlowStage, FlowStatus, AckType};

#[test]
#[cfg(feature = "serde_json")]
fn test_event_serializes_to_json() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .node("test-node", NodeType::Producer)
        .stage(FlowStage::Emit)
        .status(FlowStatus::Sent)
        .group_flow("test-group")
        .build()
        .expect("Failed to build event");

    let json = event.to_json().expect("Failed to serialize");
    assert!(json.contains("\"spec_version\":\"caudal.v1\""));
    assert!(json.contains("\"event_id\":\""));
    assert!(json.contains("\"flow_id\":\"test-flow\""));
    assert!(json.contains("\"group_flow\":\"test-group\""));
    assert!(json.contains("\"node_type\":\"producer\""));
    assert!(json.contains("\"stage\":\"emit\""));
    assert!(json.contains("\"status\":\"sent\""));
}

#[test]
#[cfg(feature = "serde_json")]
fn test_group_flow_is_optional_in_json() {
    let event = FlowEventBuilder::new("test-flow")
        .build()
        .expect("Failed to build event");

    let json = event.to_json().expect("Failed to serialize");
    assert!(!json.contains("\"group_flow\""));
}

#[test]
#[cfg(feature = "serde_json")]
fn test_enums_serialize_as_snake_case() {
    
    // Test NodeType
    let json = serde_json::to_string(&NodeType::Producer).unwrap();
    assert_eq!(json, "\"producer\"");
    
    let json = serde_json::to_string(&NodeType::External).unwrap();
    assert_eq!(json, "\"external\"");
    
    // Test FlowStage
    let json = serde_json::to_string(&FlowStage::Emit).unwrap();
    assert_eq!(json, "\"emit\"");
    
    let json = serde_json::to_string(&FlowStage::Process).unwrap();
    assert_eq!(json, "\"process\"");
    
    // Test FlowStatus
    let json = serde_json::to_string(&FlowStatus::Sent).unwrap();
    assert_eq!(json, "\"sent\"");
    
    let json = serde_json::to_string(&FlowStatus::Ack).unwrap();
    assert_eq!(json, "\"ack\"");
    
    // Test AckType
    let json = serde_json::to_string(&AckType::None).unwrap();
    assert_eq!(json, "\"none\"");
    
    let json = serde_json::to_string(&AckType::Explicit).unwrap();
    assert_eq!(json, "\"explicit\"");
}

#[test]
#[cfg(feature = "serde_json")]
fn test_round_trip_serialization() {
    let flow_id = "test-flow".to_string();
    let original = FlowEventBuilder::new(&flow_id)
        .node("test-node", NodeType::Consumer)
        .stage(FlowStage::Consume)
        .status(FlowStatus::Received)
        .group_flow("siscom")
        .meta("key", "value")
        .build()
        .expect("Failed to build event");

    let json = original.to_json().expect("Failed to serialize");
    let deserialized = caudal_sdk::FlowEvent::from_json(&json)
        .expect("Failed to deserialize");

    assert_eq!(original.spec_version, deserialized.spec_version);
    assert_eq!(original.event_id, deserialized.event_id);
    assert_eq!(original.flow_id, deserialized.flow_id);
    assert_eq!(original.group_flow, deserialized.group_flow);
    assert_eq!(original.node_id, deserialized.node_id);
    assert_eq!(original.node_type, deserialized.node_type);
    assert_eq!(original.stage, deserialized.stage);
    assert_eq!(original.status, deserialized.status);
    assert_eq!(original.metadata, deserialized.metadata);
}

#[test]
#[cfg(feature = "serde_json")]
fn test_timestamp_format() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .build()
        .expect("Failed to build event");

    let json = event.to_json().expect("Failed to serialize");
    
    // Timestamp should be in ISO-8601 format
    // Example: "2024-01-15T12:34:56.789Z"
    assert!(json.contains("\"timestamp\":\""));
    assert!(json.contains("T"));
    assert!(json.contains("Z"));
}

#[test]
#[cfg(feature = "serde_json")]
fn test_explicit_bytes_serialization() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .payload_bytes(100)
        .input_bytes(110)
        .output_bytes(120)
        .bytes("100")
        .build()
        .expect("Failed to build event");

    let json = event.to_json().expect("Failed to serialize");
    
    // Check that they are serialized as numbers where appropriate
    assert!(json.contains("\"payload_bytes\":100"));
    assert!(json.contains("\"input_bytes\":110"));
    assert!(json.contains("\"output_bytes\":120"));
    // Check legacy bytes as string
    assert!(json.contains("\"bytes\":\"100\""));
    // Check event_id in metadata
    assert!(json.contains(&format!("\"event_id\":\"{}\"", event.event_id)));
}

#[test]
#[cfg(feature = "serde_json")]
fn test_null_bytes_serialization() {
    let flow_id = "test-flow";
    let event = FlowEventBuilder::new(flow_id)
        .build()
        .expect("Failed to build event");

    let json = event.to_json().expect("Failed to serialize");
    
    // New fields should be null if not set
    assert!(json.contains("\"payload_bytes\":null"));
    assert!(json.contains("\"input_bytes\":null"));
    assert!(json.contains("\"output_bytes\":null"));
    
    // event_id should NOT be null, it should be the ID
    assert!(json.contains(&format!("\"event_id\":\"{}\"", event.event_id)));
    
    // Legacy bytes should be omitted if None (due to skip_serializing_if)
    assert!(!json.contains("\"bytes\""));
}
