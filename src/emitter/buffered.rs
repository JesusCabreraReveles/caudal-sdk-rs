use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use crossbeam_channel::{bounded, Sender, TrySendError};

use crate::error::{CaudalError, Result};
use crate::event::FlowEvent;
use crate::transport::CaudalTransport;

/// Drop policy when the buffer is full
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropPolicy {
    /// Drops the newest event (the one being sent)
    DropNewest,
    /// Drops the oldest event (the first one in the buffer)
    DropOldest,
}

/// Internal metrics for BufferedEmitter
#[derive(Debug, Clone)]
pub struct BufferedMetrics {
    /// Events sent successfully
    pub events_sent: u64,
    /// Events dropped due to full buffer
    pub events_dropped: u64,
    /// Events that failed to be sent
    pub events_failed: u64,
}

/// Configuration for BufferedEmitter
#[derive(Debug, Clone)]
pub struct BufferedConfig {
    /// Buffer size (number of events)
    pub buffer_size: usize,
    /// Drop policy when the buffer is full
    pub drop_policy: DropPolicy,
    /// Flush interval (optional, for batching)
    pub flush_interval: Option<Duration>,
}

impl Default for BufferedConfig {
    fn default() -> Self {
        Self {
            buffer_size: 1000,
            drop_policy: DropPolicy::DropNewest,
            flush_interval: None,
        }
    }
}

struct BufferedMetricsInner {
    sent: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
}

impl BufferedMetricsInner {
    fn new() -> Self {
        Self {
            sent: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            failed: AtomicU64::new(0),
        }
    }

    fn increment_sent(&self) {
        self.sent.fetch_add(1, Ordering::Relaxed);
    }

    fn increment_dropped(&self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    fn increment_failed(&self) {
        self.failed.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> BufferedMetrics {
        BufferedMetrics {
            events_sent: self.sent.load(Ordering::Relaxed),
            events_dropped: self.dropped.load(Ordering::Relaxed),
            events_failed: self.failed.load(Ordering::Relaxed),
        }
    }
}

/// Event emitter with non-blocking buffer
///
/// Allows sending events without blocking the production thread.
/// Events are sent in a separate worker thread.
///
/// # Example
///
/// ```rust,no_run
/// use caudal_sdk::emitter::buffered::{BufferedEmitter, BufferedConfig, DropPolicy};
/// # use caudal_sdk::event::FlowEvent;
/// # use caudal_sdk::transport::CaudalTransport;
/// # struct MyTransport;
/// # impl CaudalTransport for MyTransport {
/// #     fn emit(&self, _: FlowEvent) -> anyhow::Result<()> { Ok(()) }
/// # }
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let transport = MyTransport;
/// # let event = caudal_sdk::FlowEventBuilder::new("test").build()?;
///
/// let config = BufferedConfig {
///     buffer_size: 1000,
///     drop_policy: DropPolicy::DropNewest,
///     flush_interval: None,
/// };
///
/// let emitter = BufferedEmitter::new(transport, config);
///
/// // Emit without blocking
/// emitter.emit_best_effort(event);
///
/// // Get metrics
/// let metrics = emitter.metrics();
/// println!("Sent: {}, Dropped: {}", metrics.events_sent, metrics.events_dropped);
/// # Ok(())
/// # }
/// ```
pub struct BufferedEmitter {
    sender: Sender<FlowEvent>,
    metrics: Arc<BufferedMetricsInner>,
    config: BufferedConfig,
    _worker_handle: Option<thread::JoinHandle<()>>,
}

impl BufferedEmitter {
    /// Creates a new BufferedEmitter
    pub fn new<T: CaudalTransport + 'static>(transport: T, config: BufferedConfig) -> Self {
        let (sender, receiver) = bounded(config.buffer_size);
        let metrics = Arc::new(BufferedMetricsInner::new());
        let metrics_clone = Arc::clone(&metrics);

        // Worker thread that drains the buffer
        let worker_handle = thread::spawn(move || {
            loop {
                match receiver.recv() {
                    Ok(event) => {
                        match transport.emit(event) {
                            Ok(()) => {
                                metrics_clone.increment_sent();
                            }
                            Err(e) => {
                                log::error!("Failed to emit event from buffer: {}", e);
                                metrics_clone.increment_failed();
                            }
                        }
                    }
                    Err(_) => {
                        // Channel closed, terminate worker
                        log::info!("BufferedEmitter worker shutting down");
                        break;
                    }
                }
            }
        });

        Self {
            sender,
            metrics,
            config,
            _worker_handle: Some(worker_handle),
        }
    }

    /// Emits an event (best-effort mode, never blocks)
    ///
    /// If the buffer is full, the event is dropped according to the configured policy.
    /// This method NEVER blocks the current thread.
    pub fn emit_best_effort(&self, event: FlowEvent) {
        match self.sender.try_send(event) {
            Ok(()) => {
                // Event successfully sent to buffer
            }
            Err(TrySendError::Full(_)) => {
                // Buffer full, drop according to policy
                log::warn!(
                    "Buffer full, dropping event according to {:?} policy",
                    self.config.drop_policy
                );
                self.metrics.increment_dropped();

                // TODO: Implement DropOldest if necessary
                // For now, we only support DropNewest (default behavior)
            }
            Err(TrySendError::Disconnected(_)) => {
                log::error!("BufferedEmitter channel disconnected");
                self.metrics.increment_failed();
            }
        }
    }

    /// Emits an event (strict mode)
    ///
    /// Returns an error if the buffer is full.
    /// This method DOES NOT block but returns a Result.
    pub fn emit_strict(&self, event: FlowEvent) -> Result<()> {
        self.sender
            .try_send(event)
            .map_err(|e| match e {
                TrySendError::Full(_) => CaudalError::BufferFull,
                TrySendError::Disconnected(_) => {
                    CaudalError::TransportError("Channel disconnected".to_string())
                }
            })
    }

    /// Gets a snapshot of current metrics
    pub fn metrics(&self) -> BufferedMetrics {
        self.metrics.snapshot()
    }

    /// Returns the emitter configuration
    pub fn config(&self) -> &BufferedConfig {
        &self.config
    }
}

impl Drop for BufferedEmitter {
    fn drop(&mut self) {
        // By closing the sender, the worker thread will terminate automatically
        log::debug!("BufferedEmitter dropping, worker will shutdown");
    }
}
