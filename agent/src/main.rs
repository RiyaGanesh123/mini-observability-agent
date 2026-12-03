
mod config;
mod identity;
mod metrics;
mod tailer;
mod batcher;
mod sender;
mod buffer;
mod checkpoint;

use config::Config;
use identity::Identity;
use metrics::MetricsCollector;
use tailer::LogTailer;
use sender::Sender;
use buffer::DiskBuffer;
use checkpoint::CheckpointManager;

use common::{Batch, Event};

use std::env;
use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, watch};
use tokio::time::{self, MissedTickBehavior};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();

    let config_path = env::args()
        .nth(1)
        .unwrap_or_else(|| {
            "config/agent.toml".to_owned()
        });

    let config = Config::load(&config_path)?;

    let identity = Identity::new(&config.agent.id)?;

    let token = env::var("AGENT_TOKEN")?;

    if token.trim().is_empty() {
        return Err(
            "AGENT_TOKEN cannot be empty".into()
        );
    }

    println!("==============================");
    println!("Mini Observability Agent");
    println!("==============================");

    println!("Agent ID: {}", identity.agent_id);
    println!("Hostname: {}", identity.hostname);
    println!("Receiver: {}", config.receiver.url);

    // Initialize persistent spool and lock
    let disk_buffer = Arc::new(
        DiskBuffer::new(
            &config.storage.directory,
            config.storage.max_buffer_mb,
        ).await?
    );

    // Load acknowledged checkpoints
    let checkpoints = CheckpointManager::load(
        &config.storage.directory
    )?;

    let mut resume_offsets = checkpoints.offsets();

    println!(
        "Loaded {} committed checkpoints",
        resume_offsets.len()
    );

    // Recover offsets from unsent persisted batches
    let pending = disk_buffer.pending_files().await?;

    println!(
        "Recovered {} pending batches",
        pending.len()
    );

    for path in &pending {
        let batch = disk_buffer.load(path).await?;

        CheckpointManager::merge_batch(
            &mut resume_offsets,
            &batch,
        );
    }

    // Bounded channels
    let (event_tx, event_rx) =
        mpsc::channel::<Event>(1024);

    let (batch_tx, batch_rx) =
        mpsc::channel::<Batch>(8);

    let (finished_tx, finished_rx) =
        watch::channel(false);

    // HTTP sender
    let sender = Sender::new(
        config.receiver.url.clone(),
        token,
        config.retry.initial_delay_ms,
        config.retry.max_delay_secs,
    )?;

    // Delivery worker
    let mut delivery_task = tokio::spawn(
        sender::run_delivery(
            sender,
            Arc::clone(&disk_buffer),
            finished_rx,
            checkpoints,
        )
    );

    // Disk persistence worker
    let mut buffer_task = tokio::spawn(
        buffer::run(
            Arc::clone(&disk_buffer),
            batch_rx,
            finished_tx,
        )
    );

    // Batching worker
    let mut batching_task = tokio::spawn(
        batcher::run(
            event_rx,
            batch_tx,
            identity.agent_id.clone(),
            identity.hostname.clone(),
            config.batch.max_events,
            config.batch.flush_interval_secs,
        )
    );

    // Metrics collector
    let metrics_tx = event_tx.clone();

    let metrics_period =
        config.metrics.interval_secs;

    let mut metrics_task = tokio::spawn(
        async move {
            let mut collector =
                MetricsCollector::new();

            time::sleep(
                sysinfo::MINIMUM_CPU_UPDATE_INTERVAL
            ).await;

            let mut interval = time::interval(
                Duration::from_secs(metrics_period)
            );

            interval.set_missed_tick_behavior(
                MissedTickBehavior::Skip
            );

            loop {
                interval.tick().await;

                let events = collector.collect();

                println!(
                    "Collected {} metrics",
                    events.len()
                );

                for event in events {
                    if metrics_tx.send(event).await.is_err() {
                        return;
                    }
                }
            }
        }
    );

    // Log collector with recovered offsets
    let log_tx = event_tx.clone();

    let patterns = config.logs.paths.clone();

    let log_period =
        config.logs.poll_interval_ms;

    let mut log_task = tokio::spawn(
        async move {
            let mut tailer = LogTailer::new(
                patterns,
                resume_offsets,
            );

            let mut interval = time::interval(
                Duration::from_millis(log_period)
            );

            interval.set_missed_tick_behavior(
                MissedTickBehavior::Skip
            );

            loop {
                interval.tick().await;

                let events = tailer.collect();

                if !events.is_empty() {
                    println!(
                        "Collected {} logs",
                        events.len()
                    );
                }

                for event in events {
                    if log_tx.send(event).await.is_err() {
                        return;
                    }
                }
            }
        }
    );

    drop(event_tx);

    println!("Checkpoint-aware pipeline started");

    tokio::select! {
        _ = shutdown_signal() => {
    println!("Shutdown requested");
    }

        result = &mut delivery_task => {
            result??;
            return Err(
                "Delivery worker stopped unexpectedly"
                    .into()
            );
        }

        result = &mut buffer_task => {
            result??;
            return Err(
                "Buffer worker stopped unexpectedly"
                    .into()
            );
        }

        result = &mut batching_task => {
            result??;
            return Err(
                "Batching worker stopped unexpectedly"
                    .into()
            );
        }

        result = &mut metrics_task => {
            result?;
            return Err(
                "Metrics worker stopped unexpectedly"
                    .into()
            );
        }

        result = &mut log_task => {
            result?;
            return Err(
                "Log worker stopped unexpectedly"
                    .into()
            );
        }
    }

    // Stop producers
    metrics_task.abort();
    log_task.abort();

    let _ = metrics_task.await;
    let _ = log_task.await;

    // Flush pending events to disk
    let persistence_result = time::timeout(
        Duration::from_secs(20),
        async {
            (&mut batching_task).await??;
            (&mut buffer_task).await??;

            Ok::<(), Box<dyn Error>>(())
        }
    ).await;

    match persistence_result {
        Ok(result) => {
            result?;
            println!("Pending batches persisted");
        }

        Err(_) => {
            batching_task.abort();
            buffer_task.abort();
            delivery_task.abort();

            return Err(
                "Persistence timed out; \
                 unpersisted events may be lost"
                    .into()
            );
        }
    }

    // Attempt final delivery
    match time::timeout(
        Duration::from_secs(10),
        &mut delivery_task,
    ).await {
        Ok(result) => {
            result??;
            println!("All pending batches delivered");
        }

        Err(_) => {
            delivery_task.abort();

            println!(
                "Persisted batches retained \
                 for next startup"
            );
        }
    }

    println!("Agent shutdown complete");

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("Ctrl+C handler failed");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate()
        )
        .expect("SIGTERM handler failed")
        .recv()
        .await;
    };

    #[cfg(not(unix))]
    let terminate =
        std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
