
use common::{Batch, Event};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{self, MissedTickBehavior};
use uuid::Uuid;

// Keep requests safely below receiver's 2 MiB limit.
const MAX_EVENT_BYTES: usize = 1024 * 1024;

pub async fn run(
    mut event_rx: mpsc::Receiver<Event>,
    batch_tx: mpsc::Sender<Batch>,
    agent_id: String,
    hostname: String,
    max_events: usize,
    flush_interval_secs: u64,
) -> Result<(), String> {
    let mut pending = Vec::new();
    let mut pending_bytes = 0usize;

    let mut interval = time::interval(
        Duration::from_secs(flush_interval_secs)
    );

    interval.set_missed_tick_behavior(
        MissedTickBehavior::Skip
    );

    // Consume the immediate first tick.
    interval.tick().await;

    loop {
        tokio::select! {
            event = event_rx.recv() => {
                match event {
                    Some(event) => {
                        let event_bytes =
                            serde_json::to_vec(&event)
                                .map_err(|e| e.to_string())?
                                .len() + 1;

                        if event_bytes > MAX_EVENT_BYTES {
                            return Err(
                                "Event exceeds batch byte limit"
                                    .to_owned()
                            );
                        }

                        if !pending.is_empty()
                            && pending_bytes + event_bytes
                                > MAX_EVENT_BYTES
                        {
                            flush(
                                &mut pending,
                                &batch_tx,
                                &agent_id,
                                &hostname,
                            ).await?;

                            pending_bytes = 0;
                        }

                        pending.push(event);
                        pending_bytes += event_bytes;

                        if pending.len() >= max_events {
                            flush(
                                &mut pending,
                                &batch_tx,
                                &agent_id,
                                &hostname,
                            ).await?;

                            pending_bytes = 0;
                        }
                    }

                    None => {
                        flush(
                            &mut pending,
                            &batch_tx,
                            &agent_id,
                            &hostname,
                        ).await?;

                        break;
                    }
                }
            }

            _ = interval.tick() => {
                flush(
                    &mut pending,
                    &batch_tx,
                    &agent_id,
                    &hostname,
                ).await?;

                pending_bytes = 0;
            }
        }
    }

    Ok(())
}

async fn flush(
    pending: &mut Vec<Event>,
    batch_tx: &mpsc::Sender<Batch>,
    agent_id: &str,
    hostname: &str,
) -> Result<(), String> {
    if pending.is_empty() {
        return Ok(());
    }

    let batch = Batch {
        batch_id: Uuid::new_v4(),
        agent_id: agent_id.to_owned(),
        hostname: hostname.to_owned(),
        events: std::mem::take(pending),
    };

    println!(
        "Created batch {} with {} events",
        batch.batch_id,
        batch.events.len()
    );

    batch_tx
        .send(batch)
        .await
        .map_err(|_| {
            "Delivery channel closed".to_owned()
        })
}
