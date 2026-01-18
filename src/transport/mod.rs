use anyhow::Result;

use crate::event::FlowEvent;

/// Transport trait for Caudal events
///
/// Defines the interface for sending flow events to different backends
/// (Kafka, Redpanda, etc.) without coupling the SDK to a specific implementation.
///
/// # Implementation
///
/// Implementations must be thread-safe (Send + Sync) and handle
/// errors in a way that never compromises the production system.
///
/// # Example
///
/// ```rust,no_run
/// # use caudal_sdk::transport::CaudalTransport;
/// # use caudal_sdk::event::FlowEvent;
/// # use anyhow::Result;
/// struct KafkaTransport {
///     // Kafka configuration
/// }
///
/// impl CaudalTransport for KafkaTransport {
///     fn emit(&self, event: FlowEvent) -> Result<()> {
///         // send event to Kafka
///         Ok(())
///     }
/// }
/// ```
pub trait CaudalTransport: Send + Sync {
    /// Emits a flow event to the transport backend
    ///
    /// # Errors
    ///
    /// Returns an error if the event cannot be sent.
    /// Implementations should handle errors defensively
    /// so as not to affect the production system.
    fn emit(&self, event: FlowEvent) -> Result<()>;
}

#[cfg(feature = "async-runtime")]
pub mod async_transport;

#[cfg(feature = "kafka")]
pub mod kafka;
