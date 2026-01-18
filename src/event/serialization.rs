use crate::event::FlowEvent;

#[cfg(feature = "serde_json")]
use crate::error::{CaudalError, Result};

#[cfg(feature = "serde_json")]
impl FlowEvent {
    /// Serializes the event to JSON
    ///
    /// # Errors
    ///
    /// Returns an error if serialization fails.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use caudal_sdk::FlowEventBuilder;
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let event = FlowEventBuilder::new("test").build()?;
    /// let json = event.to_json()?;
    /// println!("{}", json);
    /// # Ok(())
    /// # }
    /// ```
    pub fn to_json(&self) -> Result<String> {
        serde_json::to_string(self)
            .map_err(|e| CaudalError::SerializationError(e.to_string()))
    }

    /// Serializes the event to JSON with pretty format
    pub fn to_json_pretty(&self) -> Result<String> {
        serde_json::to_string_pretty(self)
            .map_err(|e| CaudalError::SerializationError(e.to_string()))
    }

    /// Deserializes an event from JSON
    ///
    /// # Errors
    ///
    /// Returns an error if deserialization fails.
    pub fn from_json(json: &str) -> Result<Self> {
        serde_json::from_str(json)
            .map_err(|e| CaudalError::SerializationError(e.to_string()))
    }

    /// Serializes the event to JSON bytes
    pub fn to_json_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self)
            .map_err(|e| CaudalError::SerializationError(e.to_string()))
    }
}
