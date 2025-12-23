//! Compaction - Merging SSTables to reclaim space and improve read performance.
//!
//! Compaction is essential for LSM-Trees to:
//! - Remove deleted entries (tombstones)
//! - Merge overlapping key ranges
//! - Reclaim Flash space from old versions

use crate::error::{Error, Result};
use crate::hal::Flash;
use crate::types::Timestamp;
use super::{StateEntry, SSTableHeader};

/// Compaction strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionStrategy {
    /// Compact when number of SSTables exceeds threshold.
    SizeTriggered {
        /// Maximum number of SSTables before compaction.
        max_sstables: usize,
    },
    /// Compact based on time (e.g., during idle periods).
    TimeBased {
        /// Minimum interval between compactions (ms).
        interval_ms: u64,
    },
    /// Manual compaction only.
    Manual,
}

impl Default for CompactionStrategy {
    fn default() -> Self {
        Self::SizeTriggered { max_sstables: 4 }
    }
}

/// Compaction statistics.
#[derive(Debug, Clone, Copy, Default)]
pub struct CompactionStats {
    /// Number of entries before compaction.
    pub entries_before: usize,
    /// Number of entries after compaction.
    pub entries_after: usize,
    /// Number of tombstones removed.
    pub tombstones_removed: usize,
    /// Number of expired entries removed.
    pub expired_removed: usize,
    /// Bytes freed.
    pub bytes_freed: usize,
    /// Time taken (ms).
    pub duration_ms: u64,
}

/// Compactor for merging SSTables.
pub struct Compactor {
    /// Compaction strategy.
    strategy: CompactionStrategy,
    /// Current time for TTL checks.
    current_time: Timestamp,
    /// Last compaction time.
    last_compaction: Timestamp,
}

impl Compactor {
    /// Create a new compactor with the given strategy.
    pub fn new(strategy: CompactionStrategy) -> Self {
        Self {
            strategy,
            current_time: Timestamp::ZERO,
            last_compaction: Timestamp::ZERO,
        }
    }

    /// Set the current time for TTL checks.
    pub fn set_time(&mut self, time: Timestamp) {
        self.current_time = time;
    }

    /// Check if compaction should be triggered.
    pub fn should_compact(&self, sstable_count: usize) -> bool {
        match self.strategy {
            CompactionStrategy::SizeTriggered { max_sstables } => {
                sstable_count >= max_sstables
            }
            CompactionStrategy::TimeBased { interval_ms } => {
                self.current_time.0.saturating_sub(self.last_compaction.0) >= interval_ms
            }
            CompactionStrategy::Manual => false,
        }
    }

    /// Perform compaction on a range of SSTables.
    ///
    /// This is a simplified two-way merge. Production implementations would
    /// use more sophisticated strategies like leveled compaction.
    pub fn compact<F: Flash>(
        &mut self,
        flash: &mut F,
        sstable_offsets: &[usize],
        output_offset: usize,
    ) -> Result<CompactionStats> {
        let mut stats = CompactionStats::default();

        // Collect all entries from all SSTables
        let mut all_entries: heapless::Vec<StateEntry, 512> = heapless::Vec::new();

        for &offset in sstable_offsets {
            // Read SSTable header
            let mut header_buf = [0u8; SSTableHeader::SIZE];
            flash.read(offset, &mut header_buf)?;

            let header = match SSTableHeader::from_bytes(&header_buf) {
                Some(h) => h,
                None => continue,
            };

            stats.entries_before += header.entry_count as usize;

            // Read entries
            let data_start = offset + SSTableHeader::SIZE;
            let mut entry_offset = data_start;
            let end_offset = offset + header.total_size as usize;
            let mut buf = [0u8; 512];

            while entry_offset < end_offset {
                let read_len = (end_offset - entry_offset).min(512);
                flash.read(entry_offset, &mut buf[..read_len])?;

                if buf[..read_len].iter().all(|&b| b == 0xFF) {
                    break;
                }

                if let Ok(entry) = StateEntry::from_bytes(&buf[..read_len]) {
                    let entry_size = entry.to_bytes().len();

                    // Skip expired entries
                    if entry.is_expired(self.current_time) {
                        stats.expired_removed += 1;
                    } else {
                        // Add to merge list
                        let _ = all_entries.push(entry);
                    }

                    entry_offset += entry_size;
                } else {
                    break;
                }
            }
        }

        // Sort by key and merge (keep latest version of each key)
        self.sort_and_deduplicate(&mut all_entries);

        // Remove tombstones that have no corresponding live data
        let entries_before_tombstone_removal = all_entries.len();
        self.remove_tombstones(&mut all_entries);
        stats.tombstones_removed = entries_before_tombstone_removal - all_entries.len();

        stats.entries_after = all_entries.len();

        // Write merged SSTable
        self.write_merged_sstable(flash, output_offset, &all_entries)?;

        // Erase old SSTables
        let sector_size = flash.config().sector_size;
        for &offset in sstable_offsets {
            let sector = offset / sector_size;
            flash.erase_sector(sector)?;
        }

        self.last_compaction = self.current_time;

        Ok(stats)
    }

    /// Sort entries by key and keep only the latest version of each key.
    fn sort_and_deduplicate(&self, entries: &mut heapless::Vec<StateEntry, 512>) {
        // Simple bubble sort for no_std (would use more efficient sort in production)
        let len = entries.len();
        for i in 0..len {
            for j in 0..len - i - 1 {
                if entries[j].key > entries[j + 1].key {
                    entries.swap(j, j + 1);
                } else if entries[j].key == entries[j + 1].key {
                    // Keep the one with higher timestamp
                    if entries[j].timestamp < entries[j + 1].timestamp {
                        entries.swap(j, j + 1);
                    }
                }
            }
        }

        // Remove duplicates (keep first, which has highest timestamp due to sort)
        let mut write_idx = 0;
        for read_idx in 0..entries.len() {
            if read_idx == 0 || entries[read_idx].key != entries[read_idx - 1].key {
                if write_idx != read_idx {
                    entries.swap(write_idx, read_idx);
                }
                write_idx += 1;
            }
        }

        // Truncate to remove duplicates
        entries.truncate(write_idx);
    }

    /// Remove tombstones (entries with no value).
    fn remove_tombstones(&self, entries: &mut heapless::Vec<StateEntry, 512>) {
        let mut write_idx = 0;
        for read_idx in 0..entries.len() {
            if !entries[read_idx].is_tombstone() {
                if write_idx != read_idx {
                    entries.swap(write_idx, read_idx);
                }
                write_idx += 1;
            }
        }
        entries.truncate(write_idx);
    }

    /// Write merged entries to a new SSTable.
    fn write_merged_sstable<F: Flash>(
        &self,
        flash: &mut F,
        offset: usize,
        entries: &[StateEntry],
    ) -> Result<usize> {
        // Calculate total size
        let mut total_size = SSTableHeader::SIZE;
        for entry in entries {
            total_size += entry.to_bytes().len();
        }

        // Create header
        let mut header = SSTableHeader::new(entries.len() as u16, total_size as u32);
        for entry in entries {
            header.update_key_range(&entry.key);
        }
        header.created_at = self.current_time.0;

        // Erase destination sector(s)
        let sector_size = flash.config().sector_size;
        let start_sector = offset / sector_size;
        let end_sector = (offset + total_size + sector_size - 1) / sector_size;

        for sector in start_sector..end_sector {
            flash.erase_sector(sector)?;
        }

        // Write header
        flash.write(offset, &header.to_bytes())?;

        // Write entries
        let mut write_offset = offset + SSTableHeader::SIZE;
        for entry in entries {
            let bytes = entry.to_bytes();
            flash.write(write_offset, &bytes)?;
            write_offset += bytes.len();
        }

        Ok(total_size)
    }
}

impl Default for Compactor {
    fn default() -> Self {
        Self::new(CompactionStrategy::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hal::MockFlash;

    #[test]
    fn test_compaction_strategy_size_triggered() {
        let compactor = Compactor::new(CompactionStrategy::SizeTriggered { max_sstables: 4 });

        assert!(!compactor.should_compact(3));
        assert!(compactor.should_compact(4));
        assert!(compactor.should_compact(5));
    }

    #[test]
    fn test_compaction_strategy_time_based() {
        let mut compactor = Compactor::new(CompactionStrategy::TimeBased { interval_ms: 1000 });

        compactor.set_time(Timestamp::from_millis(500));
        assert!(!compactor.should_compact(0));

        compactor.set_time(Timestamp::from_millis(1500));
        assert!(compactor.should_compact(0));
    }

    #[test]
    fn test_deduplication() {
        let compactor = Compactor::default();

        let mut entries: heapless::Vec<StateEntry, 512> = heapless::Vec::new();
        entries.push(StateEntry::new(b"key1", b"old", Timestamp::from_secs(1)).unwrap()).unwrap();
        entries.push(StateEntry::new(b"key1", b"new", Timestamp::from_secs(2)).unwrap()).unwrap();
        entries.push(StateEntry::new(b"key2", b"val", Timestamp::from_secs(1)).unwrap()).unwrap();

        compactor.sort_and_deduplicate(&mut entries);

        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].value.as_ref().unwrap().as_slice(), b"new");
    }
}
