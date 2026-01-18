use async_trait::async_trait;

use crate::event::FlowEvent;

/// Asynchronous transport trait for Caudal events
///
/// Defines the interface for sending flow events asynchronously
/// to different backends (Kafka, Redpanda, etc.).
///
/// # Implementation
///
/// Implementations must be thread-safe (Send + Sync) and handle
/// errors in a way that never compromises the production system.
///
/// # Example
///
/// ```rust,no_run
/// # use caudal_sdk::event::FlowEvent;
/// # use caudal_sdk::transport::async_transport::CaudalTransportAsync;
/// use async_trait::async_trait;
///
/// struct AsyncKafkaTransport {
///     // configuration
/// }
///
/// #[async_trait]
/// impl CaudalTransportAsync for AsyncKafkaTransport {
///     async fn emit(&self, event: FlowEvent) -> anyhow::Result<()> {
///         // send event to Kafka asynchronously
///         Ok(())
///     }
/// }
/// ```
#[async_trait]
pub trait CaudalTransportAsync: Send + Sync {
    /// Emits a flow event asynchronously
    ///
    /// # Errors
    ///
    /// Returns an error if the event cannot be sent.
    /// Implementations should handle errors defensively
    /// so as not to affect the production system.
    async fn emit(&self, event: FlowEvent) -> anyhow::Result<()>;
}
