
use serde::Deserialize;
use std::error::Error;
use std::fs;

#[derive(Debug, Deserialize)]
pub struct Config {
    pub agent: AgentConfig,
    pub receiver: ReceiverConfig,
    pub logs: LogConfig,
    pub metrics: MetricsConfig,
    pub batch: BatchConfig,
    pub retry: RetryConfig,
    pub storage: StorageConfig,
}

#[derive(Debug, Deserialize)]
pub struct AgentConfig {
    pub id: String,
}

#[derive(Debug, Deserialize)]
pub struct ReceiverConfig {
    pub url: String,
}

#[derive(Debug, Deserialize)]
pub struct LogConfig {
    pub paths: Vec<String>,
    pub poll_interval_ms: u64,
}

#[derive(Debug, Deserialize)]
pub struct MetricsConfig {
    pub interval_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct BatchConfig {
    pub max_events: usize,
    pub flush_interval_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct RetryConfig {
    pub initial_delay_ms: u64,
    pub max_delay_secs: u64,
}

#[derive(Debug, Deserialize)]
pub struct StorageConfig {
    pub directory: String,
    pub max_buffer_mb: u64,
}

impl Config {
    pub fn load(path: &str) -> Result<Self, Box<dyn Error>> {
        let contents = fs::read_to_string(path)?;

        let config: Self = toml::from_str(&contents)?;

        config.validate()?;

        Ok(config)
    }

    fn validate(&self) -> Result<(), Box<dyn Error>> {
        if self.agent.id.trim().is_empty() {
            return Err("Agent ID cannot be empty".into());
        }

        if self.receiver.url.trim().is_empty() {
            return Err("Receiver URL cannot be empty".into());
        }

        if self.logs.paths.is_empty()
            || self.logs.paths.iter().any(|p| p.trim().is_empty())
        {
            return Err("Valid log paths must be configured".into());
        }

        if self.logs.poll_interval_ms == 0 {
            return Err("Log polling interval must be positive".into());
        }

        if self.metrics.interval_secs == 0 {
            return Err("Metrics interval must be positive".into());
        }

        if self.batch.max_events == 0
            || self.batch.max_events > 1000
        {
            return Err("Batch size must be between 1 and 1000".into());
        }

        if self.batch.flush_interval_secs == 0 {
            return Err("Flush interval must be positive".into());
        }

        if self.retry.initial_delay_ms == 0
            || self.retry.max_delay_secs == 0
            || self.retry.initial_delay_ms
                > self.retry.max_delay_secs.saturating_mul(1000)
        {
            return Err("Invalid retry configuration".into());
        }

        if self.storage.directory.trim().is_empty()
            || self.storage.max_buffer_mb == 0
        {
            return Err("Invalid storage configuration".into());
        }

        Ok(())
    }
}
