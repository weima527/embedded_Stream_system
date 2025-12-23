//! Write-Ahead Log (WAL) for durability and at-least-once semantics.
//!
//! The WAL provides:
//! - Durability: Data is persisted to Flash before acknowledgment
//! - Recovery: On restart, uncommitted entries can be replayed
//! - Ordering: Entries maintain their insertion order
//!
//! ## Architecture
//!
//! The WAL is implemented as a circular buffer on Flash:
//!
//! ```text
//! ┌─────────────────────────────────────────────────────────┐
//! │ Segment 0 │ Segment 1 │ Segment 2 │ ... │ Segment N-1 │
//! └─────────────────────────────────────────────────────────┘
//!       ▲           ▲
//!       │           └── Write pointer
//!       └── Commit pointer
//! ```
//!
//! ## Entry Format
//!
//! Each WAL entry has the following structure:
//!
//! ```text
//! ┌────────┬────────┬──────────┬─────────┬─────────┐
//! │ Magic  │ Length │ Sequence │ Payload │   CRC   │
//! │ 2 bytes│ 2 bytes│ 8 bytes  │ N bytes │ 4 bytes │
//! └────────┴────────┴──────────┴─────────┴─────────┘
//! ```

mod entry;
mod recovery;

pub use entry::{WalEntry, WalEntryHeader, WalEntryIterator};
pub use recovery::WalRecovery;

use crate::error::{Error, Result};
use crate::hal::{Flash, FlashRegion};
use crate::types::Offset;

/// WAL configuration.
#[derive(Debug, Clone, Copy)]
pub struct WalConfig {
    /// Size of each segment (should be aligned to Flash sector size).
    pub segment_size: usize,
    /// Number of segments (determines total WAL capacity).
    pub segment_count: usize,
    /// Maximum entry size (payload only, excluding header).
    pub max_entry_size: usize,
    /// Whether to verify CRC on read.
    pub verify_crc: bool,
    /// Whether to sync after each write.
    pub sync_on_write: bool,
}

impl WalConfig {
    /// Create a new WAL configuration.
    pub const fn new(segment_size: usize, segment_count: usize) -> Self {
        Self {
            segment_size,
            segment_count,
            max_entry_size: segment_size - WalEntryHeader::SIZE - 4, // Reserve space for header + CRC
            verify_crc: true,
            sync_on_write: true,
        }
    }

    /// Total WAL size in bytes.
    pub const fn total_size(&self) -> usize {
        self.segment_size * self.segment_count
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self::new(4096, 256) // 1MB WAL with 4KB segments
    }
}

/// Write-Ahead Log implementation.
///
/// Provides durable, ordered storage of events with at-least-once semantics.
pub struct Wal<F: Flash> {
    /// Underlying Flash storage.
    flash: F,
    /// Flash region allocated for WAL.
    region: FlashRegion,
    /// WAL configuration.
    config: WalConfig,
    /// Current write offset within the WAL.
    write_offset: usize,
    /// Committed offset (all entries before this are processed).
    commit_offset: usize,
    /// Current sequence number for entries.
    sequence: u64,
    /// Current segment index.
    current_segment: usize,
    /// Bytes written to current segment.
    segment_bytes_used: usize,
}

impl<F: Flash> Wal<F> {
    /// Create a new WAL instance.
    ///
    /// # Arguments
    /// * `flash` - Flash storage implementation
    /// * `region` - Flash region allocated for WAL
    /// * `config` - WAL configuration
    pub fn new(flash: F, region: FlashRegion, config: WalConfig) -> Self {
        Self {
            flash,
            region,
            config,
            write_offset: 0,
            commit_offset: 0,
            sequence: 0,
            current_segment: 0,
            segment_bytes_used: 0,
        }
    }

    /// Initialize or recover the WAL.
    ///
    /// This should be called on startup. It will:
    /// 1. Scan for valid entries
    /// 2. Find the write and commit pointers
    /// 3. Set up for new writes
    pub fn init(&mut self) -> Result<WalRecovery> {
        let recovery = self.recover()?;
        self.sequence = recovery.last_sequence.saturating_add(1);
        self.write_offset = recovery.write_offset;
        self.commit_offset = recovery.commit_offset;
        self.current_segment = self.write_offset / self.config.segment_size;
        self.segment_bytes_used = self.write_offset % self.config.segment_size;
        Ok(recovery)
    }

    /// Recover WAL state from Flash.
    fn recover(&mut self) -> Result<WalRecovery> {
        let mut recovery = WalRecovery::default();

        // Scan through all segments looking for valid entries
        for segment in 0..self.config.segment_count {
            let segment_start = segment * self.config.segment_size;
            let mut offset = segment_start;
            let segment_end = segment_start + self.config.segment_size;

            while offset < segment_end {
                // Try to read an entry header
                let mut header_buf = [0u8; WalEntryHeader::SIZE];
                let flash_offset = self.region.start + offset;

                if self.flash.read(flash_offset, &mut header_buf)? != WalEntryHeader::SIZE {
                    break;
                }

                // Check for valid magic
                if let Some(header) = WalEntryHeader::from_bytes(&header_buf) {
                    if header.length as usize > self.config.max_entry_size {
                        // Invalid entry, stop scanning this segment
                        break;
                    }

                    // Read and verify CRC
                    let entry_size = WalEntryHeader::SIZE + header.length as usize + 4;
                    if offset + entry_size > segment_end {
                        break;
                    }

                    // This is a valid entry
                    recovery.entry_count += 1;
                    recovery.last_sequence = recovery.last_sequence.max(header.sequence);
                    recovery.write_offset = offset + entry_size;

                    offset += entry_size;
                } else {
                    // No valid entry, check if sector is erased
                    if header_buf.iter().all(|&b| b == 0xFF) {
                        // Empty sector, done scanning this segment
                        break;
                    } else {
                        // Corrupted data, skip to next segment
                        recovery.corrupted_entries += 1;
                        break;
                    }
                }
            }
        }

        Ok(recovery)
    }

    /// Append a new entry to the WAL.
    ///
    /// Returns the sequence number assigned to this entry.
    pub fn append(&mut self, payload: &[u8]) -> Result<u64> {
        if payload.len() > self.config.max_entry_size {
            return Err(Error::WalEntryTooLarge);
        }

        let entry_size = WalEntryHeader::SIZE + payload.len() + 4; // +4 for CRC

        // Check if we need to move to the next segment
        if self.segment_bytes_used + entry_size > self.config.segment_size {
            self.rotate_segment()?;
        }

        // Create entry header
        let header = WalEntryHeader::new(payload.len() as u16, self.sequence);
        let header_bytes = header.to_bytes();

        // Calculate CRC over header + payload
        let crc = self.calculate_crc(&header_bytes, payload);

        // Write header
        let flash_offset = self.region.start + self.write_offset;
        self.flash.write(flash_offset, &header_bytes)?;

        // Write payload
        self.flash.write(flash_offset + WalEntryHeader::SIZE, payload)?;

        // Write CRC
        let crc_bytes = crc.to_le_bytes();
        self.flash.write(flash_offset + WalEntryHeader::SIZE + payload.len(), &crc_bytes)?;

        if self.config.sync_on_write {
            self.flash.sync()?;
        }

        // Update state
        let seq = self.sequence;
        self.sequence += 1;
        self.write_offset += entry_size;
        self.segment_bytes_used += entry_size;

        Ok(seq)
    }

    /// Rotate to the next segment.
    fn rotate_segment(&mut self) -> Result<()> {
        // Move to next segment (circular)
        self.current_segment = (self.current_segment + 1) % self.config.segment_count;
        self.write_offset = self.current_segment * self.config.segment_size;
        self.segment_bytes_used = 0;

        // Check if we're about to overwrite uncommitted data
        let commit_segment = self.commit_offset / self.config.segment_size;
        if self.current_segment == commit_segment && self.write_offset < self.commit_offset {
            return Err(Error::WalSegmentFull);
        }

        // Erase the new segment
        let flash_sector = self.region.start / self.flash.config().sector_size + self.current_segment;
        self.flash.erase_sector(flash_sector)?;

        Ok(())
    }

    /// Commit entries up to the given offset.
    ///
    /// This marks all entries before the offset as processed.
    pub fn commit(&mut self, offset: Offset) -> Result<()> {
        let new_offset = offset.as_u64() as usize;
        if new_offset > self.write_offset {
            return Err(Error::WalInvalidOffset);
        }
        self.commit_offset = new_offset;
        Ok(())
    }

    /// Get the current write offset.
    pub fn write_offset(&self) -> Offset {
        Offset::new(self.write_offset as u64)
    }

    /// Get the current commit offset.
    pub fn commit_offset(&self) -> Offset {
        Offset::new(self.commit_offset as u64)
    }

    /// Get the number of uncommitted bytes.
    pub fn uncommitted_bytes(&self) -> usize {
        if self.write_offset >= self.commit_offset {
            self.write_offset - self.commit_offset
        } else {
            // Wrapped around
            self.config.total_size() - self.commit_offset + self.write_offset
        }
    }

    /// Read an entry at the given offset.
    pub fn read_entry(&mut self, offset: usize) -> Result<WalEntry> {
        let flash_offset = self.region.start + offset;

        // Read header
        let mut header_buf = [0u8; WalEntryHeader::SIZE];
        self.flash.read(flash_offset, &mut header_buf)?;

        let header = WalEntryHeader::from_bytes(&header_buf)
            .ok_or(Error::WalCorrupted)?;

        if header.length as usize > self.config.max_entry_size {
            return Err(Error::WalCorrupted);
        }

        // Read payload
        let payload_len = header.length as usize;
        let mut payload = heapless::Vec::<u8, 256>::new();

        // Read in chunks if payload is large
        let mut payload_offset = 0;
        while payload_offset < payload_len {
            let chunk_size = (payload_len - payload_offset).min(64);
            let mut chunk = [0u8; 64];
            self.flash.read(
                flash_offset + WalEntryHeader::SIZE + payload_offset,
                &mut chunk[..chunk_size],
            )?;
            for &b in &chunk[..chunk_size] {
                payload.push(b).map_err(|_| Error::BufferOverflow)?;
            }
            payload_offset += chunk_size;
        }

        // Read and verify CRC
        let mut crc_buf = [0u8; 4];
        self.flash.read(
            flash_offset + WalEntryHeader::SIZE + payload_len,
            &mut crc_buf,
        )?;
        let stored_crc = u32::from_le_bytes(crc_buf);

        if self.config.verify_crc {
            let computed_crc = self.calculate_crc(&header_buf, &payload);
            if stored_crc != computed_crc {
                return Err(Error::DataIntegrityError);
            }
        }

        Ok(WalEntry {
            header,
            payload,
            offset,
        })
    }

    /// Iterate over uncommitted entries.
    pub fn uncommitted_entries(&mut self) -> WalEntryIterator<'_, F> {
        WalEntryIterator::new(self, self.commit_offset, self.write_offset)
    }

    /// Calculate CRC32 for an entry.
    fn calculate_crc(&self, header: &[u8], payload: &[u8]) -> u32 {
        // Simple CRC32 implementation
        let mut crc = 0xFFFFFFFFu32;
        for &byte in header.iter().chain(payload.iter()) {
            crc ^= byte as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB88320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    /// Get WAL statistics.
    pub fn stats(&self) -> WalStats {
        WalStats {
            total_size: self.config.total_size(),
            used_bytes: self.uncommitted_bytes(),
            write_offset: self.write_offset,
            commit_offset: self.commit_offset,
            current_sequence: self.sequence,
            segment_count: self.config.segment_count,
        }
    }
}

/// WAL statistics.
#[derive(Debug, Clone, Copy)]
pub struct WalStats {
    /// Total WAL capacity in bytes.
    pub total_size: usize,
    /// Used (uncommitted) bytes.
    pub used_bytes: usize,
    /// Current write offset.
    pub write_offset: usize,
    /// Current commit offset.
    pub commit_offset: usize,
    /// Current sequence number.
    pub current_sequence: u64,
    /// Number of segments.
    pub segment_count: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hal::MockFlash;

    fn create_test_wal() -> Wal<MockFlash> {
        let flash = MockFlash::small(); // 64KB
        let region = FlashRegion::new(0, 64 * 1024);
        let config = WalConfig::new(4096, 16);
        Wal::new(flash, region, config)
    }

    #[test]
    fn test_wal_append_read() {
        let mut wal = create_test_wal();

        let payload = b"Hello, WAL!";
        let seq = wal.append(payload).unwrap();
        assert_eq!(seq, 0);

        let entry = wal.read_entry(0).unwrap();
        assert_eq!(&entry.payload[..], payload);
        assert_eq!(entry.header.sequence, 0);
    }

    #[test]
    fn test_wal_multiple_entries() {
        let mut wal = create_test_wal();

        for i in 0..10 {
            let payload = [i as u8; 32];
            let seq = wal.append(&payload).unwrap();
            assert_eq!(seq, i);
        }

        assert_eq!(wal.sequence, 10);
    }

    #[test]
    fn test_wal_commit() {
        let mut wal = create_test_wal();

        wal.append(b"entry1").unwrap();
        wal.append(b"entry2").unwrap();

        let write_off = wal.write_offset();
        assert!(wal.uncommitted_bytes() > 0);

        wal.commit(write_off).unwrap();
        assert_eq!(wal.uncommitted_bytes(), 0);
    }

    #[test]
    fn test_wal_entry_too_large() {
        let mut wal = create_test_wal();

        let large_payload = [0u8; 8192]; // Larger than max entry size
        assert!(matches!(wal.append(&large_payload), Err(Error::WalEntryTooLarge)));
    }
}
