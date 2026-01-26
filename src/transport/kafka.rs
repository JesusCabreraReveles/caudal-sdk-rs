use std::time::Duration;

use anyhow::{Context, Result};
use rdkafka::config::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};

use crate::event::FlowEvent;
use crate::transport::CaudalTransport;

/// Configuration for Kafka transport
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    /// Kafka bootstrap servers (e.g., "localhost:9092")
    pub bootstrap_servers: String,
    /// Topic where events will be sent
    pub topic: String,
    /// Acknowledgment level: "all", "1", "0"
    pub acks: String,
    /// Wait time before sending a batch (ms)
    pub linger_ms: Option<u64>,
    /// Maximum batch size (bytes)
    pub batch_size: Option<u64>,
    /// Timeout for delivery report (ms)
    pub timeout_ms: u64,
    /// SASL authentication protocol (e.g., "SASL_PLAINTEXT")
    /// If None, PLAINTEXT is used (default)
    pub security_protocol: Option<String>,
    /// SASL mechanism (e.g., "SCRAM-SHA-256")
    pub sasl_mechanism: Option<String>,
    /// SASL username
    pub sasl_username: Option<String>,
    /// SASL password
    pub sasl_password: Option<String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            bootstrap_servers: "localhost:9092".to_string(),
            topic: "caudal-events".to_string(),
            acks: "1".to_string(),
            linger_ms: Some(10),
            batch_size: Some(16384),
            timeout_ms: 250,
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
        }
    }
}

/// Kafka transport for Caudal events
///
/// Sends events to Kafka/Redpanda serialized as JSON.
/// Uses the flow_id as the key for partitioning.
///
/// # Example
///
/// ```rust,no_run
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # use caudal_sdk::transport::kafka::{KafkaTransport, KafkaConfig};
///
/// let config = KafkaConfig {
///     bootstrap_servers: "localhost:9092".to_string(),
///     topic: "caudal-events".to_string(),
///     acks: "all".to_string(),
///     ..Default::default()
/// };
///
/// let transport = KafkaTransport::new(config)?;
/// # Ok(())
/// # }
/// ```
pub struct KafkaTransport {
    producer: FutureProducer,
    topic: String,
    timeout: Duration,
}

impl KafkaTransport {
    /// Creates a new Kafka transport
    ///
    /// # Errors
    ///
    /// Returns an error if the Kafka producer cannot be created.
    pub fn new(config: KafkaConfig) -> Result<Self> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &config.bootstrap_servers)
            .set("acks", &config.acks)
            .set("message.timeout.ms", config.timeout_ms.to_string());

        if let Some(linger) = config.linger_ms {
            client_config.set("linger.ms", linger.to_string());
        }

        if let Some(batch_size) = config.batch_size {
            client_config.set("batch.size", batch_size.to_string());
        }

        // SASL Configuration (optional)
        if let Some(protocol) = &config.security_protocol {
            client_config.set("security.protocol", protocol);
        }
        if let Some(mechanism) = &config.sasl_mechanism {
            client_config.set("sasl.mechanism", mechanism);
        }
        if let Some(username) = &config.sasl_username {
            client_config.set("sasl.username", username);
        }
        if let Some(password) = &config.sasl_password {
            client_config.set("sasl.password", password);
        }

        let producer: FutureProducer = client_config
            .create()
            .context("Failed to create Kafka producer")?;

        Ok(Self {
            producer,
            topic: config.topic,
            timeout: Duration::from_millis(config.timeout_ms),
        })
    }

    /// Creates a Kafka transport with default configuration
    pub fn with_defaults(bootstrap_servers: impl Into<String>, topic: impl Into<String>) -> Result<Self> {
        let config = KafkaConfig {
            bootstrap_servers: bootstrap_servers.into(),
            topic: topic.into(),
            ..Default::default()
        };
        Self::new(config)
    }
}

impl CaudalTransport for KafkaTransport {
    fn emit(&self, event: FlowEvent) -> Result<()> {
        // Serializar evento a JSON
        #[cfg(feature = "serde_json")]
        let payload = event.to_json_bytes()
            .map_err(|e| anyhow::anyhow!("Failed to serialize event: {}", e))?;

        #[cfg(not(feature = "serde_json"))]
        compile_error!("Kafka transport requires serde_json feature");

        // Use flow_id as key for partitioning
        let key = event.flow_id.to_string();

        // Create record
        let record = FutureRecord::to(&self.topic)
            .key(&key)
            .payload(&payload);

        // Send and wait for delivery report (blocking)
        // Try to use existing runtime or create a temporary one
        let result = if let Ok(handle) = tokio::runtime::Handle::try_current() {
            // We are already in a tokio runtime
            handle.block_on(async {
                self.producer
                    .send(record, self.timeout)
                    .await
                    .map_err(|(err, _)| anyhow::anyhow!("Failed to send event to Kafka: {}", err))?;
                Ok::<(), anyhow::Error>(())
            })
        } else {
            // No runtime, create a temporary one
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .context("Failed to create tokio runtime")?;
            
            rt.block_on(async {
                self.producer
                    .send(record, self.timeout)
                    .await
                    .map_err(|(err, _)| anyhow::anyhow!("Failed to send event to Kafka: {}", err))?;
                Ok::<(), anyhow::Error>(())
            })
        };

        result
    }
}

#[cfg(feature = "async-runtime")]
mod async_impl {
    use super::*;
    use async_trait::async_trait;
    use crate::transport::async_transport::CaudalTransportAsync;

    #[async_trait]
    impl CaudalTransportAsync for KafkaTransport {
        async fn emit(&self, event: FlowEvent) -> Result<()> {
            // Serialize event to JSON
            let payload = event.to_json_bytes()
                .map_err(|e| anyhow::anyhow!("Failed to serialize event: {}", e))?;

            // Use flow_id as key
            let key = event.flow_id.to_string();

            // Create record
            let record = FutureRecord::to(&self.topic)
                .key(&key)
                .payload(&payload);

            // Send asynchronously
            self.producer
                .send(record, self.timeout)
                .await
                .map_err(|(err, _)| anyhow::anyhow!("Failed to send event to Kafka: {}", err))?;

            Ok(())
        }
    }
}
