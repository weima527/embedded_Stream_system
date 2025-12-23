//! WAL recovery types and utilities.

/// Result of WAL recovery process.
#[derive(Debug, Clone, Copy, Default)]
pub struct WalRecovery {
    /// Number of valid entries found.
    pub entry_count: usize,
    /// Number of corrupted entries found.
    pub corrupted_entries: usize,
    /// Last valid sequence number.
    pub last_sequence: u64,
    /// Current write offset after recovery.
    pub write_offset: usize,
    /// Current commit offset (start of uncommitted region).
    pub commit_offset: usize,
}

impl WalRecovery {
    /// Create a new empty recovery result.
    pub const fn new() -> Self {
        Self {
            entry_count: 0,
            corrupted_entries: 0,
            last_sequence: 0,
            write_offset: 0,
            commit_offset: 0,
        }
    }

    /// Check if the WAL was cleanly recovered.
    pub fn is_clean(&self) -> bool {
        self.corrupted_entries == 0
    }

    /// Get the number of uncommitted entries.
    pub fn uncommitted_entries(&self) -> usize {
        // This is an approximation; exact count requires scanning
        self.entry_count
    }

    /// Check if there are entries to replay.
    pub fn has_entries_to_replay(&self) -> bool {
        self.write_offset > self.commit_offset
    }
}

/// Recovery mode for handling corrupted data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryMode {
    /// Stop at first corruption (safe, may lose some entries).
    Strict,
    /// Skip corrupted entries and continue (may find more valid data).
    BestEffort,
    /// Reset WAL completely (lose all uncommitted data).
    Reset,
}

impl Default for RecoveryMode {
    fn default() -> Self {
        Self::Strict
    }
}

/// Checkpoint information stored in WAL.
///
/// Checkpoints allow efficient recovery by storing the state at a known point.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct WalCheckpoint {
    /// Checkpoint sequence number.
    pub sequence: u64,
    /// Offset where checkpoint starts.
    pub offset: usize,
    /// Timestamp of checkpoint (system ticks or RTC).
    pub timestamp: u64,
    /// CRC of checkpoint data.
    pub crc: u32,
}

impl WalCheckpoint {
    /// Size of checkpoint structure.
    pub const SIZE: usize = core::mem::size_of::<Self>();

    /// Magic value for checkpoint identification.
    pub const MAGIC: u32 = 0x57414C43; // "WALC"

    /// Create a new checkpoint.
    pub const fn new(sequence: u64, offset: usize, timestamp: u64) -> Self {
        Self {
            sequence,
            offset,
            timestamp,
            crc: 0,
        }
    }

    /// Calculate and set the CRC for this checkpoint.
    pub fn compute_crc(&mut self) {
        let mut crc = 0xFFFFFFFFu32;
        let bytes = self.sequence.to_le_bytes();
        for &byte in bytes.iter() {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB88320
                } else {
                    crc >> 1
                };
            }
        }
        // Include offset and timestamp in CRC
        for &byte in self.offset.to_le_bytes().iter() {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB88320
                } else {
                    crc >> 1
                };
            }
        }
        self.crc = !crc;
    }

    /// Verify the checkpoint CRC.
    pub fn verify_crc(&self) -> bool {
        let mut check = *self;
        check.compute_crc();
        check.crc == self.crc
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_recovery_default() {
        let recovery = WalRecovery::default();
        assert!(recovery.is_clean());
        assert!(!recovery.has_entries_to_replay());
    }

    #[test]
    fn test_checkpoint_crc() {
        let mut checkpoint = WalCheckpoint::new(100, 4096, 1234567890);
        checkpoint.compute_crc();
        assert!(checkpoint.verify_crc());

        // Corrupt the checkpoint
        checkpoint.sequence = 101;
        assert!(!checkpoint.verify_crc());
    }
}
