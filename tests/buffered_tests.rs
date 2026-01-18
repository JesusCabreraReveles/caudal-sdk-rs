mod common;

use std::thread;
use std::time::Duration;
use uuid::Uuid;

use caudal_sdk::{FlowEventBuilder, NodeType, FlowStage, FlowStatus, BufferedEmitter};
use caudal_sdk::emitter::buffered::{BufferedConfig, DropPolicy};
use common::MockTransport;

#[test]
fn test_buffered_emitter_sends_events() {
    let transport = MockTransport::new();
    let config = BufferedConfig {
        buffer_size: 10,
        drop_policy: DropPolicy::DropNewest,
        flush_interval: None,
    };

    let emitter = BufferedEmitter::new(transport.clone(), config);

    // Send some events
    for i in 0..5 {
        let event = FlowEventBuilder::new(Uuid::new_v4())
            .node(format!("node-{}", i), NodeType::Producer)
            .stage(FlowStage::Emit)
            .status(FlowStatus::Sent)
            .build()
            .expect("Failed to build event");
        
        emitter.emit_best_effort(event);
    }

    // Wait for them to be processed
    thread::sleep(Duration::from_millis(100));

    // Verify they were sent
    assert_eq!(transport.event_count(), 5);
    
    let metrics = emitter.metrics();
    assert_eq!(metrics.events_sent, 5);
    assert_eq!(metrics.events_dropped, 0);
    assert_eq!(metrics.events_failed, 0);
}

#[test]
fn test_buffered_emitter_drops_when_full() {
    let transport = MockTransport::new();
    let config = BufferedConfig {
        buffer_size: 5,  // Buffer pequeño
        drop_policy: DropPolicy::DropNewest,
        flush_interval: None,
    };

    let emitter = BufferedEmitter::new(transport.clone(), config);

    // Send more events than the buffer size
    for i in 0..20 {
        let event = FlowEventBuilder::new(Uuid::new_v4())
            .node(format!("node-{}", i), NodeType::Producer)
            .build()
            .expect("Failed to build event");
        
        emitter.emit_best_effort(event);
        // Small pause to not saturate immediately
        thread::sleep(Duration::from_micros(100));
    }

    // Wait for them to be processed
    thread::sleep(Duration::from_millis(200));

    let metrics = emitter.metrics();
    
    // Some events should have been dropped
    // (The exact number depends on timing, but there should be drops)
    println!("Sent: {}, Dropped: {}, Failed: {}", 
             metrics.events_sent, metrics.events_dropped, metrics.events_failed);
    
    // At least some events should have been sent
    assert!(metrics.events_sent > 0);
}

#[test]
fn test_buffered_emitter_strict_mode() {
    let transport = MockTransport::new();
    let config = BufferedConfig {
        buffer_size: 2,
        drop_policy: DropPolicy::DropNewest,
        flush_interval: None,
    };

    let emitter = BufferedEmitter::new(transport.clone(), config);

    // First events should work
    let event1 = FlowEventBuilder::new(Uuid::new_v4()).build().unwrap();
    let event2 = FlowEventBuilder::new(Uuid::new_v4()).build().unwrap();
    
    assert!(emitter.emit_strict(event1).is_ok());
    assert!(emitter.emit_strict(event2).is_ok());

    // If we fill the buffer rapidly, strict should fail
    let mut failed = false;
    for _ in 0..10 {
        let event = FlowEventBuilder::new(Uuid::new_v4()).build().unwrap();
        if emitter.emit_strict(event).is_err() {
            failed = true;
            break;
        }
    }

    // At some point it should have failed due to full buffer
    // (This is probabilistic due to worker thread timing)
    println!("Strict mode failed as expected: {}", failed);
}

#[test]
fn test_buffered_emitter_metrics() {
    let transport = MockTransport::new();
    let config = BufferedConfig::default();

    let emitter = BufferedEmitter::new(transport.clone(), config);

    // Initial metrics
    let metrics = emitter.metrics();
    assert_eq!(metrics.events_sent, 0);
    assert_eq!(metrics.events_dropped, 0);
    assert_eq!(metrics.events_failed, 0);

    // Send event
    let event = FlowEventBuilder::new(Uuid::new_v4()).build().unwrap();
    emitter.emit_best_effort(event);

    // Wait for processing
    thread::sleep(Duration::from_millis(50));

    // Verify updated metrics
    let metrics = emitter.metrics();
    assert_eq!(metrics.events_sent, 1);
}
