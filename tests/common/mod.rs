use std::sync::{Arc, Mutex};

use anyhow::Result;

use caudal_sdk::event::FlowEvent;
use caudal_sdk::transport::CaudalTransport;

/// Mock transport that captures events in memory for testing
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

    #[allow(dead_code)]
    pub fn events(&self) -> Vec<FlowEvent> {
        self.events.lock().unwrap().clone()
    }

    pub fn event_count(&self) -> usize {
        self.events.lock().unwrap().len()
    }

    #[allow(dead_code)]
    pub fn clear(&self) {
        self.events.lock().unwrap().clear();
    }
}

impl Default for MockTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl CaudalTransport for MockTransport {
    fn emit(&self, event: FlowEvent) -> Result<()> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}
