
use common::Batch;
use rand::Rng;
use reqwest::Client;

use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::sleep;

use crate::buffer::DiskBuffer;
use crate::checkpoint::CheckpointManager;

pub struct Sender {
    client: Client,
    url: String,
    token: String,
    initial_delay: Duration,
    max_delay: Duration,
}

impl Sender {
    // Initialize secure HTTP client
    pub fn new(
        url: String,
        token: String,
        initial_delay_ms: u64,
        max_delay_secs: u64,
    ) -> Result<Self, Box<dyn Error>> {

        let parsed_url = reqwest::Url::parse(&url)?;

        if parsed_url.scheme() != "https" {
            return Err(
                "Receiver URL must use HTTPS".into()
            );
        }

        // Load trusted CA certificate
        let ca_bytes = std::fs::read(
            "certs/ca.crt"
        )?;

        let ca_certificate =
            reqwest::Certificate::from_pem(
                &ca_bytes
            )?;

        // Configure secure HTTP client
        let client = Client::builder()
            .use_rustls_tls()
            .https_only(true)
            .tls_built_in_root_certs(false)
            .add_root_certificate(ca_certificate)
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;

        Ok(Self {
            client,
            url,
            token,

            initial_delay: Duration::from_millis(
                initial_delay_ms
            ),

            max_delay: Duration::from_secs(
                max_delay_secs
            ),
        })
    }

    // Send batch with exponential backoff and jitter
    pub async fn send(
        &self,
        batch: &Batch,
    ) -> Result<(), String> {

        let mut delay = self.initial_delay;
        let mut attempt = 0u64;

        loop {
            attempt = attempt.saturating_add(1);

            let response = self.client
                .post(&self.url)
                .bearer_auth(&self.token)
                .json(batch)
                .send()
                .await;

            match response {
                Ok(response) => {
                    let status = response.status();

                    if status.as_u16() == 200 {
                        println!(
                            "ACK received: batch {} ({} events)",
                            batch.batch_id,
                            batch.events.len()
                        );

                        return Ok(());
                    }

                    if status.is_server_error()
                        || status.as_u16() == 429
                        || status.as_u16() == 408
                    {
                        eprintln!(
                            "Receiver returned {}. Attempt {}",
                            status,
                            attempt
                        );
                    } else {
                        return Err(format!(
                            "Batch {} rejected: HTTP {}",
                            batch.batch_id,
                            status
                        ));
                    }
                }

                Err(error) => {
                    if error.is_builder() {
                        return Err(
                            "Failed to construct HTTP request"
                                .to_owned()
                        );
                    }

                    eprintln!(
                        "Delivery failed: {}. Attempt {}",
                        error.without_url(),
                        attempt
                    );
                }
            }

            // Random jitter
            let jitter_ms =
                rand::thread_rng().gen_range(0..=250);

            let wait = delay
                .saturating_add(
                    Duration::from_millis(jitter_ms)
                )
                .min(self.max_delay);

            println!("Retrying in {:?}", wait);

            sleep(wait).await;

            // Exponential backoff
            delay = delay
                .saturating_mul(2)
                .min(self.max_delay);
        }
    }
}

// Deliver persisted batches and update checkpoints
pub async fn run_delivery(
    sender: Sender,
    buffer: Arc<DiskBuffer>,
    finished: watch::Receiver<bool>,
    mut checkpoints: CheckpointManager,
) -> Result<(), String> {

    loop {
        let producer_finished = *finished.borrow();

        let pending = buffer.pending_files().await?;

        if pending.is_empty() {
            if producer_finished {
                return Ok(());
            }

            sleep(Duration::from_millis(250)).await;
            continue;
        }

        for path in pending {
            let batch = buffer.load(&path).await?;

            // 1. Send batch and receive ACK
            sender.send(&batch).await?;

            // 2. Persist acknowledged checkpoints
            checkpoints.acknowledge(&batch)?;

            // 3. Remove acknowledged batch from disk
            buffer.acknowledge(&path).await?;

            println!(
                "Removed acknowledged batch {}",
                batch.batch_id
            );
        }
    }
}
