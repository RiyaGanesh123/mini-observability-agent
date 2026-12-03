
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
pub struct Batch {
    pub batch_id: Uuid,
    pub agent_id: String,
    pub hostname: String,
    pub events: Vec<Event>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct LogPosition {
    pub file_id: String,
    pub end_offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum Event {
    Log {
        file_path: String,
        message: String,
        timestamp: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        position: Option<LogPosition>,
    },

    Metric {
        name: String,
        value: f64,
        timestamp: String,

        #[serde(default)]
        dimensions: BTreeMap<String, String>,
    },
}
