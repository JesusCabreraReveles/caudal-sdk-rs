//! Kafka Producer Example
//!
//! Demonstrates how to use the Kafka transport to send events to Kafka/Redpanda.
//!
//! # IMPORTANT: Understanding Kafka ACKs
//!
//! **Kafka ACK does NOT mean the flow is complete!**
//!
//! When Kafka acknowledges an event, it only means:
//! - The observability event was accepted by the broker
//! - The event is stored according to your `acks` configuration
//!
//! It does NOT mean:
//! - The business flow completed successfully
//! - All downstream systems processed the message
//! - The end-to-end transaction succeeded
//!
//! Caudal is for **observability**, not **delivery guarantees**.
//! Use it to track and correlate events, not to ensure business logic completion.
//!
//! # Requirements
//!
//! This example requires a Kafka/Redpanda server running on localhost:9092
//!
//! To run:
//! ```bash
//! cargo run --example kafka_producer --features kafka
//! ```

#[cfg(feature = "kafka")]
use uuid::Uuid;

#[cfg(feature = "kafka")]
use caudal_sdk::{
    CaudalEmitter, FlowEventBuilder, NodeType, FlowStage, FlowStatus, AckType,
};

#[cfg(feature = "kafka")]
use caudal_sdk::transport::kafka::{KafkaTransport, KafkaConfig};

#[cfg(feature = "kafka")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    log::info!("Caudal SDK - Kafka Producer Example");

    // Kafka configuration
    let config = KafkaConfig {
        bootstrap_servers: "localhost:9092".to_string(),
        topic: "caudal-events".to_string(),
        acks: "all".to_string(),  // Maximum durability
        linger_ms: Some(10),
        batch_size: Some(16384),
        timeout_ms: 5000,
    };

    log::info!("Kafka Configuration:");
    log::info!("  Bootstrap servers: {}", config.bootstrap_servers);
    log::info!("  Topic: {}", config.topic);
    log::info!("  Acks: {}", config.acks);
    log::info!("  Timeout: {}ms", config.timeout_ms);

    // Create Kafka transport
    log::info!("Connecting to Kafka...");
    let transport = KafkaTransport::new(config)?;
    let emitter = CaudalEmitter::new(transport);
    log::info!("Connected successfully");

    // Create a flow_id to correlate events (logical unit)
    let flow_id = "order-processing-pipeline";
    let group_flow = "siscom";
    log::info!("Flow ID: {}", flow_id);
    log::info!("Group Flow: {}", group_flow);

    // Event 1: Producer
    log::info!("Sending producer event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("api-gateway", NodeType::Producer)
        .stage(FlowStage::Emit)
        .status(FlowStatus::Sent)
        .ack(AckType::Implicit)
        .meta("endpoint", "/api/orders")
        .meta("method", "POST")
        .meta("status_code", "201")
        .meta("request_id", Uuid::new_v4().to_string())
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Producer event sent");

    // Event 2: Bridge
    log::info!("Sending bridge event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("kafka-bridge", NodeType::Bridge)
        .stage(FlowStage::Bridge)
        .status(FlowStatus::Sent)
        .ack(AckType::Bridge)
        .meta("source_topic", "orders")
        .meta("target_topic", "order-processing")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Bridge event sent");

    // Event 3: Consumer
    log::info!("Sending consumer event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("order-processor", NodeType::Consumer)
        .stage(FlowStage::Process)
        .status(FlowStatus::Received)
        .ack(AckType::Explicit)
        .meta("partition", "0")
        .meta("offset", "12345")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Consumer event sent");

    // Event 4: Storage
    log::info!("Sending persistence event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("postgres-db", NodeType::Storage)
        .stage(FlowStage::Persist)
        .status(FlowStatus::Ack)
        .meta("table", "orders")
        .meta("operation", "INSERT")
        .meta("duration_ms", "45")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Persistence event sent");

    // Event 5: Egress
    log::info!("Sending egress event...");
    let event = FlowEventBuilder::new(flow_id)
        .group_flow(group_flow)
        .node("email-service", NodeType::External)
        .stage(FlowStage::Egress)
        .status(FlowStatus::Sent)
        .meta("recipient", "customer@example.com")
        .meta("template", "order-confirmation")
        .build()?;

    emitter.emit_strict(event)?;
    log::info!("Egress event sent");

    log::info!("All events successfully sent to Kafka!");
    log::info!("");
    log::info!("Tip: You can consume these events with:");
    log::info!("  kafka-console-consumer --bootstrap-server localhost:9092 \\");
    log::info!("                         --topic caudal-events \\");
    log::info!("                         --from-beginning");

    Ok(())
}

#[cfg(not(feature = "kafka"))]
fn main() {
    eprintln!("ERROR: This example requires the 'kafka' feature");
    eprintln!("  Run: cargo run --example kafka_producer --features kafka");
    std::process::exit(1);
}

