use anyhow::Result;

use crate::event::FlowEvent;
use crate::transport::CaudalTransport;

/// Caudal event emitter
///
/// Main component for emitting flow events through an abstract transport.
/// Designed to be production-safe: it never propagates critical errors that could
/// affect the system using it.
///
/// # Example
///
/// ```rust,no_run
/// # use caudal_sdk::{CaudalEmitter, FlowEventBuilder, NodeType, FlowStage, FlowStatus};
/// # use caudal_sdk::event::FlowEvent;
/// # use caudal_sdk::transport::CaudalTransport;
/// # struct MyTransport;
/// # impl MyTransport { fn new() -> Self { Self } }
/// # impl CaudalTransport for MyTransport {
/// #     fn emit(&self, _: FlowEvent) -> anyhow::Result<()> { Ok(()) }
/// # }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let flow_id = "test";
/// let transport = MyTransport::new();
/// let emitter = CaudalEmitter::new(transport);
///
/// let event = FlowEventBuilder::new(flow_id)
///     .node("api-gateway", NodeType::Producer)
///     .stage(FlowStage::Emit)
///     .status(FlowStatus::Sent)
///     .build()?;
///
/// if let Err(e) = emitter.emit(event) {
///     // Log error but don't affect production flow
///     eprintln!("Failed to emit Caudal event: {}", e);
/// }
/// # Ok(())
/// # }
/// ```
pub struct CaudalEmitter<T: CaudalTransport> {
    transport: T,
}

impl<T: CaudalTransport> CaudalEmitter<T> {
    /// Creates a new emitter with the specified transport
    pub fn new(transport: T) -> Self {
        Self { transport }
    }

    /// Emits a flow event (strict mode)
    ///
    /// # Errors
    ///
    /// Returns an error if the transport fails to send the event.
    /// The caller must decide how to handle the error (log, ignore, retry, etc.)
    /// but must NEVER propagate it in a way that affects the production flow.
    ///
    /// # Safety Guarantees
    ///
    /// - This method never panics.
    /// - Errors are always manageable.
    /// - It does not block the current thread (unless the transport does).
    pub fn emit_strict(&self, event: FlowEvent) -> Result<()> {
        self.transport.emit(event)
    }

    /// Emits a flow event (best-effort mode)
    ///
    /// This method never returns an error. If sending fails, the error is logged
    /// but not propagated. Useful for cases where observability should not
    /// affect the production flow under any circumstances.
    pub fn emit_best_effort(&self, event: FlowEvent) {
        if let Err(e) = self.transport.emit(event) {
            log::error!("Failed to emit Caudal event (best-effort): {}", e);
        }
    }

    /// Alias for emit_strict (compatibility)
    pub fn emit(&self, event: FlowEvent) -> Result<()> {
        self.emit_strict(event)
    }
}

pub mod buffered;
