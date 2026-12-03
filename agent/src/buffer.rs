
use common::Batch;
use fs2::FileExt;

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, watch};
use tokio::time::sleep;

pub struct DiskBuffer {
    directory: PathBuf,
    max_bytes: u64,
    _lock: File,
}

impl DiskBuffer {
    pub async fn new(
        directory: &str,
        max_buffer_mb: u64,
    ) -> Result<Self, String> {

        let directory =
            PathBuf::from(directory).join("spool");

        let max_bytes = max_buffer_mb
            .checked_mul(1024 * 1024)
            .ok_or("Invalid buffer capacity")?;

        fs::create_dir_all(&directory)
            .await
            .map_err(|e| e.to_string())?;

        // Prevent simultaneous agent instances
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(directory.join("spool.lock"))
            .map_err(|e| e.to_string())?;

        lock.try_lock_exclusive()
            .map_err(|_| {
                "Spool is already in use".to_owned()
            })?;

        let buffer = Self {
            directory,
            max_bytes,
            _lock: lock,
        };

        buffer.cleanup_temporary_files().await?;

        Ok(buffer)
    }

    // Remove unpublished files from interrupted writes
    async fn cleanup_temporary_files(
        &self,
    ) -> Result<(), String> {

        let mut entries =
            fs::read_dir(&self.directory)
                .await
                .map_err(|e| e.to_string())?;

        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| e.to_string())?
        {
            let path = entry.path();

            if path.extension()
                .and_then(|e| e.to_str()) == Some("tmp")
            {
                eprintln!(
                    "Removing incomplete spool write: {}",
                    path.display()
                );

                fs::remove_file(path)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }

        Ok(())
    }

    // Calculate current ready-batch storage usage
    pub async fn used_bytes(
        &self,
    ) -> Result<u64, String> {

        let mut total = 0u64;

        for path in self.pending_files().await? {
            match fs::metadata(path).await {
                Ok(metadata) => {
                    total = total.saturating_add(
                        metadata.len()
                    );
                }

                Err(e) if e.kind()
                    == std::io::ErrorKind::NotFound =>
                {
                    // Sender may have acknowledged
                    // and deleted this batch.
                }

                Err(e) => return Err(e.to_string()),
            }
        }

        Ok(total)
    }

    // Persist a batch before transmission
    pub async fn persist(
        &self,
        batch: &Batch,
    ) -> Result<(), String> {

        let bytes = serde_json::to_vec(batch)
            .map_err(|e| e.to_string())?;

        let size = bytes.len() as u64;

        if size > self.max_bytes {
            return Err(
                "Batch exceeds disk buffer capacity"
                    .to_owned()
            );
        }

        // Backpressure when the disk buffer is full
        loop {
            let used = self.used_bytes().await?;

            if used.saturating_add(size)
                <= self.max_bytes
            {
                break;
            }

            eprintln!(
                "Disk buffer full. Waiting for delivery..."
            );

            sleep(Duration::from_secs(1)).await;
        }

        let filename = format!(
            "{:020}-{}",
            chrono::Utc::now().timestamp_millis(),
            batch.batch_id
        );

        let temporary = self.directory.join(
            format!("{}.tmp", filename)
        );

        let ready = self.directory.join(
            format!("{}.json", filename)
        );

        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)
            .await
            .map_err(|e| e.to_string())?;

        file.write_all(&bytes)
            .await
            .map_err(|e| e.to_string())?;

        // Synchronize file contents to disk
        file.sync_all()
            .await
            .map_err(|e| e.to_string())?;

        // Close before rename, especially on Windows
        drop(file);

        // Publish completed batch
        fs::rename(&temporary, &ready)
            .await
            .map_err(|e| e.to_string())?;

        self.sync_directory().await?;

        println!(
            "Persisted batch {} ({} bytes)",
            batch.batch_id,
            size
        );

        Ok(())
    }

    // Discover all ready-to-send batches
    pub async fn pending_files(
        &self,
    ) -> Result<Vec<PathBuf>, String> {

        let mut paths = Vec::new();

        let mut entries =
            fs::read_dir(&self.directory)
                .await
                .map_err(|e| e.to_string())?;

        while let Some(entry) = entries
            .next_entry()
            .await
            .map_err(|e| e.to_string())?
        {
            let path = entry.path();

            if path.extension()
                .and_then(|e| e.to_str()) == Some("json")
            {
                paths.push(path);
            }
        }

        paths.sort();

        Ok(paths)
    }

    pub async fn load(
        &self,
        path: &Path,
    ) -> Result<Batch, String> {

        let bytes = fs::read(path)
            .await
            .map_err(|e| e.to_string())?;

        serde_json::from_slice(&bytes)
            .map_err(|e| {
                format!(
                    "Invalid buffered batch {}: {}",
                    path.display(),
                    e
                )
            })
    }

    // Remove only after receiver acknowledgement
    pub async fn acknowledge(
        &self,
        path: &Path,
    ) -> Result<(), String> {

        fs::remove_file(path)
            .await
            .map_err(|e| e.to_string())?;

        self.sync_directory().await?;

        Ok(())
    }

    async fn sync_directory(
        &self,
    ) -> Result<(), String> {

        #[cfg(unix)]
        {
            let directory =
                self.directory.clone();

            tokio::task::spawn_blocking(move || {
                File::open(directory)?.sync_all()
            })
            .await
            .map_err(|e| e.to_string())?
            .map_err(|e| e.to_string())?;
        }

        Ok(())
    }
}

// Separate worker responsible for disk persistence
pub async fn run(
    buffer: Arc<DiskBuffer>,
    mut batch_rx: mpsc::Receiver<Batch>,
    finished: watch::Sender<bool>,
) -> Result<(), String> {

    while let Some(batch) = batch_rx.recv().await {
        buffer.persist(&batch).await?;
    }

    let _ = finished.send(true);

    Ok(())
}
