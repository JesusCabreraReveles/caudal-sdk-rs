//! BufferedEmitter Example
//!
//! Demonstrates the use of non-blocking buffered emitter,
//! drop policies, and metrics.
//!
//! # RECOMMENDED FOR PRODUCTION
//!
//! This example shows the **recommended approach** for production systems:
//! - Non-blocking emission
//! - Automatic drop handling when buffer is full
//! - Built-in metrics for monitoring
//! - Never impacts critical paths

use std::thread;
use std::time::Duration;

use caudal_sdk::{
    BufferedEmitter, FlowEventBuilder, NodeType, FlowStage, FlowStatus,
};
use caudal_sdk::emitter::buffered::{BufferedConfig, DropPolicy};

mod mock_transport {
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;
    use caudal_sdk::event::FlowEvent;
    use caudal_sdk::transport::CaudalTransport;
    use anyhow::Result;


    #[derive(Debug, Clone)]
    pub struct SlowMockTransport {
        events: Arc<Mutex<Vec<FlowEvent>>>,
        delay_ms: u64,
    }

    impl SlowMockTransport {
        pub fn new(delay_ms: u64) -> Self {
            Self {
                events: Arc::new(Mutex::new(Vec::new())),
                delay_ms,
            }
        }

        pub fn event_count(&self) -> usize {
            self.events.lock().unwrap().len()
        }
    }

    impl CaudalTransport for SlowMockTransport {
        fn emit(&self, event: FlowEvent) -> Result<()> {
            // Simulate network latency
            thread::sleep(Duration::from_millis(self.delay_ms));
            self.events.lock().unwrap().push(event);
            Ok(())
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();

    log::info!("Caudal SDK - BufferedEmitter Example");

    // Buffer configuration
    let config = BufferedConfig {
        buffer_size: 10,
        drop_policy: DropPolicy::DropNewest,
        flush_interval: None,
    };

    // Create slow transport (simulates network latency)
    let transport = mock_transport::SlowMockTransport::new(50);
    let emitter = BufferedEmitter::new(transport.clone(), config);

    log::info!("Configuration:");
    log::info!("  Buffer size: {}", emitter.config().buffer_size);
    log::info!("  Drop policy: {:?}", emitter.config().drop_policy);

    // Scenario 1: Normal emission
    log::info!("Scenario 1: Normal emission (5 events)");
    for i in 0..5 {
        let event = FlowEventBuilder::new("batch-1")
            .node(format!("producer-{}", i), NodeType::Producer)
            .stage(FlowStage::Emit)
            .status(FlowStatus::Sent)
            .meta("batch", "1")
            .build()?;
        
        emitter.emit_best_effort(event);
    }

    thread::sleep(Duration::from_millis(300));
    
    let metrics = emitter.metrics();
    log::info!(
        "  Result: Sent: {}, Dropped: {}, Failed: {}",
        metrics.events_sent, metrics.events_dropped, metrics.events_failed
    );

    // Scenario 2: Buffer saturation
    log::info!("Scenario 2: Buffer saturation (50 rapid events)");
    for i in 0..50 {
        let event = FlowEventBuilder::new("batch-2")
            .node(format!("producer-{}", i), NodeType::Producer)
            .stage(FlowStage::Emit)
            .status(FlowStatus::Sent)
            .meta("batch", "2")
            .build()?;
        
        emitter.emit_best_effort(event);
    }

    thread::sleep(Duration::from_millis(500));
    
    let metrics = emitter.metrics();
    log::info!(
        "  Result: Sent: {}, Dropped: {}, Failed: {}",
        metrics.events_sent, metrics.events_dropped, metrics.events_failed
    );
    
    if metrics.events_dropped > 0 {
        log::warn!("  {} events were dropped due to full buffer", metrics.events_dropped);
    }

    // Scenario 3: Strict mode
    log::info!("Scenario 3: Strict mode (with error handling)");
    let mut success_count = 0;
    let mut error_count = 0;

    for i in 0..20 {
        let event = FlowEventBuilder::new("batch-3")
            .node(format!("producer-{}", i), NodeType::Producer)
            .build()?;
        
        match emitter.emit_strict(event) {
            Ok(()) => success_count += 1,
            Err(_) => error_count += 1,
        }
    }

    log::info!("  Accepted: {}", success_count);
    log::info!("  Rejected: {}", error_count);

    // Wait for all events to be processed
    thread::sleep(Duration::from_secs(2));

    // Final metrics
    let final_metrics = emitter.metrics();
    log::info!("Final Metrics:");
    log::info!("  Total sent: {}", final_metrics.events_sent);
    log::info!("  Total dropped: {}", final_metrics.events_dropped);
    log::info!("  Total failed: {}", final_metrics.events_failed);
    log::info!("  Events in transport: {}", transport.event_count());

    log::info!("Example completed successfully");

    Ok(())
}

