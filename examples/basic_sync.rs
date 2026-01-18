//! Basic Caudal SDK Usage Example
//!
//! Demonstrates how to create events and emit them using a mock transport.
//!
//! # IMPORTANT NOTE FOR PRODUCTION
//!
//! This example is for educational purposes and uses `emit_strict()` for clarity.
//!
//! **In production systems, you should use:**
//! - `BufferedEmitter` with `emit_best_effort()` to avoid blocking critical paths
//! - This ensures observability never impacts your production flows
//!
//! See `examples/buffered.rs` for the recommended production approach.


use caudal_sdk::{
    CaudalEmitter, FlowEventBuilder, NodeType, FlowStage, FlowStatus, AckType,
};

mod mock_transport {
    use std::sync::{Arc, Mutex};
    use anyhow::Result;
    use caudal_sdk::event::FlowEvent;
    use caudal_sdk::transport::CaudalTransport;


    #[derive(Debug, Clone)]
    pub struct MockTransport {
        events: Arc<Mutex<Vec<FlowEvent>>>,
    }

    impl MockTransport {
        pub fn new() -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
            }
        }

        pub fn events(&self) -> Vec<FlowEvent> {
            self.events.lock().unwrap().clone()
        }
    }

    impl CaudalTransport for MockTransport {
        fn emit(&self, event: FlowEvent) -> Result<()> {
            log::info!(
                "Emitting event: flow_id={}, node={}, stage={:?}",
                event.flow_id, event.node_id, event.stage
            );
            self.events.lock().unwrap().push(event);
            Ok(())
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logger
    env_logger::init();

    log::info!("Caudal SDK - Basic Example");

    // Create mock transport
    let transport = mock_transport::MockTransport::new();
    let emitter = CaudalEmitter::new(transport.clone());

    // Example 1: Producer event
    log::info!("Creating producer event...");
    let flow_id = "user-creation-flow";
    let group_flow = "siscom";
    
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("api-gateway", NodeType::Producer)
        .stage(FlowStage::Emit)
        .status(FlowStatus::Sent)
        .ack(AckType::Implicit)
        .payload_bytes(190)
        .input_bytes(190)
        .output_bytes(210)
        .meta("endpoint", "/api/users")
        .meta("method", "POST")
        .meta("status_code", "200")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Producer event emitted");

    // Example 2: Consumer event
    log::info!("Creating consumer event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("user-service", NodeType::Consumer)
        .stage(FlowStage::Consume)
        .status(FlowStatus::Received)
        .ack(AckType::Explicit)
        .meta("queue", "user-events")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Consumer event emitted");

    // Example 3: Error event
    log::info!("Creating error event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("payment-service", NodeType::Consumer)
        .stage(FlowStage::Error)
        .status(FlowStatus::Nack)
        .error("ERR_PAYMENT_FAILED", "Insufficient funds", true)
        .meta("user_id", "12345")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Error event emitted");

    // Example 4: Best-effort mode (never fails)
    log::info!("Using best-effort mode...");
    let event = FlowEventBuilder::new("external-integration")
        .node("notification-service", NodeType::External)
        .stage(FlowStage::Egress)
        .status(FlowStatus::Sent)
        .build()?;

    emitter.emit_best_effort(event);
    log::info!("Best-effort event emitted");

    // Show summary
    let events = transport.events();
    log::info!("Summary: Total events emitted: {}", events.len());
    
    #[cfg(feature = "serde_json")]
    {
        log::info!("Events in JSON format:");
        for (i, event) in events.iter().enumerate() {
            log::info!("Event {}:\n{}", i + 1, event.to_json_pretty()?);
        }
    }

    Ok(())
}

