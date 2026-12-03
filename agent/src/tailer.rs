
use chrono::Utc;
use common::{Event, LogPosition};

use crate::checkpoint::Offsets;

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{
    BufRead, BufReader, Seek, SeekFrom,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use glob::glob;
use file_id::{get_file_id, FileId};

const MAX_LINE_BYTES: usize = 64 * 1024;
const MAX_READ_BYTES: usize = 256 * 1024;

const ROTATION_GRACE_SECS: u64 = 30;
const MAX_OPEN_FILES: usize = 128;

struct FileState {
    file: File,
    path: PathBuf,
    generation: u64,
    offset: u64,
    partial: Vec<u8>,
    discarding: bool,
    last_activity: Instant,
    missing_since: Option<Instant>,
}

pub struct LogTailer {
    patterns: Vec<String>,
    files: HashMap<String, FileState>,
    recovered: Offsets,
}

impl LogTailer {
    pub fn new(
        patterns: Vec<String>,
        recovered: Offsets,
    ) -> Self {
        Self {
            patterns,
            files: HashMap::new(),
            recovered,
        }
    }

    pub fn collect(&mut self) -> Vec<Event> {
        let mut events = Vec::new();
        let mut discovered = HashSet::new();
        let mut seen_ids = HashSet::new();

        // Discover matching files
        for pattern in &self.patterns {
            match glob(pattern) {
                Ok(paths) => {
                    for entry in paths {
                        match entry {
                            Ok(path) if path.is_file() => {
                                discovered.insert(path);
                            }

                            Ok(_) => {}

                            Err(error) => {
                                eprintln!(
                                    "Discovery error: {}",
                                    error
                                );
                            }
                        }
                    }
                }

                Err(error) => {
                    eprintln!(
                        "Invalid glob {}: {}",
                        pattern, error
                    );
                }
            }
        }

        // Discover new identities
        for path in discovered {
            let id = match Self::file_identity(&path) {
                Ok(id) => id,

                Err(error) => {
                    eprintln!(
                        "File identity error: {}",
                        error
                    );
                    continue;
                }
            };

            if !seen_ids.insert(id.clone()) {
                continue;
            }

            // Existing file: update its known path
            if let Some(state) =
                self.files.get_mut(&id)
            {
                state.path = path;
                state.missing_since = None;
                continue;
            }

            // Bound the number of open handles
            if self.files.len() >= MAX_OPEN_FILES {
                eprintln!(
                    "Open file limit reached: {}",
                    path.display()
                );

                continue;
            }

            // Recover latest file generation
            let (generation, offset) =
                Self::recover_position(
                    &self.recovered,
                    &id,
                );

            let file = match File::open(&path) {
                Ok(file) => file,

                Err(error) => {
                    eprintln!(
                        "Cannot open {}: {}",
                        path.display(),
                        error
                    );
                    continue;
                }
            };

            // Reduce the chance of a rotation race
            if Self::file_identity(&path).ok()
                .as_deref() != Some(id.as_str())
            {
                continue;
            }

            println!(
                "Tracking {}: generation {}, offset {}",
                path.display(),
                generation,
                offset
            );

            self.files.insert(
                id,
                FileState {
                    file,
                    path,
                    generation,
                    offset,
                    partial: Vec::new(),
                    discarding: false,
                    last_activity: Instant::now(),
                    missing_since: None,
                },
            );
        }

        // Read all open files, including renamed files
        for (id, state) in &mut self.files {
            if !seen_ids.contains(id) {
                state.missing_since
                    .get_or_insert_with(Instant::now);
            }

            match Self::read_file(id, state) {
                Ok(mut collected) => {
                    events.append(&mut collected);
                }

                Err(error) => {
                    eprintln!(
                        "Read error for {}: {}",
                        state.path.display(),
                        error
                    );
                }
            }
        }

        // Retire inactive rotated files
        let mut retired = Vec::new();

        for (id, state) in &self.files {
            let grace =
                Duration::from_secs(
                    ROTATION_GRACE_SECS
                );

            let at_eof = state.file.metadata()
                .map(|m| m.len() == state.offset)
                .unwrap_or(false);

            if let Some(missing_since) =
                state.missing_since
            {
                if missing_since.elapsed() >= grace
                    && state.last_activity.elapsed() >= grace
                    && at_eof
                {
                    retired.push(id.clone());
                }
            }
        }

        for id in retired {
            if let Some(state) = self.files.remove(&id) {
                if !state.partial.is_empty() {
                    eprintln!(
                        "Discarding incomplete rotated line: {}",
                        state.path.display()
                    );
                }

                // Remember read position during this run
                let key = Self::checkpoint_key(
                    &id,
                    state.generation,
                );

                self.recovered.insert(
                    key,
                    state.offset,
                );

                println!(
                    "Retired rotated file: {}",
                    state.path.display()
                );
            }
        }

        events
    }

    fn checkpoint_key(
        id: &str,
        generation: u64,
    ) -> String {
        if generation == 0 {
            id.to_owned()
        } else {
            format!("{}#{}", id, generation)
        }
    }

    fn recover_position(
        offsets: &Offsets,
        id: &str,
    ) -> (u64, u64) {
        let mut generation = 0;
        let mut offset =
            offsets.get(id).copied().unwrap_or(0);

        let prefix = format!("{}#", id);

        for (key, value) in offsets {
            if let Some(suffix) =
                key.strip_prefix(&prefix)
            {
                if let Ok(candidate) =
                    suffix.parse::<u64>()
                {
                    if candidate > generation {
                        generation = candidate;
                        offset = *value;
                    }
                }
            }
        }

        (generation, offset)
    }

    fn file_identity(
        path: &Path,
    ) -> std::io::Result<String> {
        let id = get_file_id(path)?;

        Ok(match id {
            FileId::Inode {
                device_id,
                inode_number,
            } => format!(
                "unix:{}:{}",
                device_id,
                inode_number
            ),

            FileId::LowRes {
                volume_serial_number,
                file_index,
            } => format!(
                "windows-low:{}:{}",
                volume_serial_number,
                file_index
            ),

            FileId::HighRes {
                volume_serial_number,
                file_id,
            } => format!(
                "windows:{}:{}",
                volume_serial_number,
                file_id
            ),
        })
    }

    fn read_file(
        id: &str,
        state: &mut FileState,
    ) -> std::io::Result<Vec<Event>> {
        let size = state.file.metadata()?.len();

        // Copytruncate detection
        if size < state.offset {
            state.generation += 1;
            state.offset = 0;
            state.partial.clear();
            state.discarding = false;
            state.last_activity = Instant::now();

            println!(
                "Truncation detected: {}. Generation {}",
                state.path.display(),
                state.generation
            );
        }

        let checkpoint_id = Self::checkpoint_key(
            id,
            state.generation,
        );

        state.file.seek(
            SeekFrom::Start(state.offset)
        )?;

        let mut reader =
            BufReader::new(&mut state.file);

        let mut events = Vec::new();
        let mut remaining = MAX_READ_BYTES;

        while remaining > 0 {
            let buffer = match reader.fill_buf() {
                Ok(buffer) => buffer,

                Err(error) => {
                    eprintln!("Log read error: {}", error);
                    break;
                }
            };

            if buffer.is_empty() {
                break;
            }

            let count = buffer.len().min(remaining);

            for (index, &byte) in
                buffer[..count].iter().enumerate()
            {
                if byte == b'\n' {
                    if !state.discarding {
                        if state.partial.last()
                            == Some(&b'\r')
                        {
                            state.partial.pop();
                        }

                        let message =
                            String::from_utf8_lossy(
                                &state.partial
                            )
                            .replace('\0', "\u{FFFD}");

                        let end_offset =
                            state.offset
                            + index as u64
                            + 1;

                        events.push(Event::Log {
                            file_path: state.path
                                .to_string_lossy()
                                .into_owned(),

                            message,

                            timestamp: Utc::now()
                                .to_rfc3339(),

                            position: Some(LogPosition {
                                file_id:
                                    checkpoint_id.clone(),

                                end_offset,
                            }),
                        });
                    }

                    state.partial.clear();
                    state.discarding = false;

                } else if !state.discarding {
                    if state.partial.len() < MAX_LINE_BYTES {
                        state.partial.push(byte);
                    } else {
                        state.partial.clear();
                        state.discarding = true;

                        eprintln!(
                            "Oversized log skipped: {}",
                            state.path.display()
                        );
                    }
                }
            }

            reader.consume(count);

            state.offset += count as u64;
            remaining -= count;
            state.last_activity = Instant::now();
        }

        Ok(events)
    }
}
