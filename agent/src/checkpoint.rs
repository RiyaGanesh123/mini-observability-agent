
use common::{Batch, Event};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use tempfile::NamedTempFile;

pub type Offsets = BTreeMap<String, u64>;

pub struct CheckpointManager {
    path: PathBuf,
    committed: Offsets,
}

impl CheckpointManager {
    pub fn load(directory: &str) -> Result<Self, String> {
        let directory = PathBuf::from(directory);

        fs::create_dir_all(&directory)
            .map_err(|e| e.to_string())?;

        let path = directory.join("checkpoints.json");

        let committed = match fs::read(&path) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes)
                    .map_err(|e| {
                        format!("Invalid checkpoint file: {}", e)
                    })?
            }

            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                BTreeMap::new()
            }

            Err(e) => return Err(e.to_string()),
        };

        Ok(Self {
            path,
            committed,
        })
    }

    pub fn offsets(&self) -> Offsets {
        self.committed.clone()
    }

    pub fn merge_batch(
        offsets: &mut Offsets,
        batch: &Batch,
    ) {
        for event in &batch.events {
            if let Event::Log {
                position: Some(position),
                ..
            } = event
            {
                let offset = offsets
                    .entry(position.file_id.clone())
                    .or_insert(0);

                *offset = (*offset)
                    .max(position.end_offset);
            }
        }
    }

    pub fn acknowledge(
        &mut self,
        batch: &Batch,
    ) -> Result<(), String> {
        let mut updated = self.committed.clone();

        Self::merge_batch(&mut updated, batch);

        if updated == self.committed {
            return Ok(());
        }

        self.save(&updated)?;

        self.committed = updated;

        println!("Acknowledged checkpoints saved");

        Ok(())
    }

    fn save(&self, offsets: &Offsets)
        -> Result<(), String>
    {
        let directory = self.path.parent()
            .unwrap_or(Path::new("."));

        let bytes = serde_json::to_vec_pretty(offsets)
            .map_err(|e| e.to_string())?;

        let mut temporary =
            NamedTempFile::new_in(directory)
                .map_err(|e| e.to_string())?;

        temporary.write_all(&bytes)
            .map_err(|e| e.to_string())?;

        temporary.as_file().sync_all()
            .map_err(|e| e.to_string())?;

        temporary.persist(&self.path)
            .map_err(|e| e.to_string())?;

        #[cfg(unix)]
        {
            fs::File::open(directory)
                .and_then(|file| file.sync_all())
                .map_err(|e| e.to_string())?;
        }

        Ok(())
    }
}
