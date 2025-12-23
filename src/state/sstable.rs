//! SSTable - Sorted String Table on Flash.
//!
//! SSTables are immutable, sorted files stored on Flash. They support
//! efficient key lookup via binary search and are the persistent storage
//! layer for the state store.

use crate::error::{Error, Result};
use crate::hal::Flash;
use crate::types::Timestamp;
use super::StateEntry;

/// SSTable metadata header stored at the beginning of each SSTable.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct SSTableHeader {
    /// Magic number for identification.
    pub magic: u32,
    /// Version of SSTable format.
    pub version: u16,
    /// Number of entries in the table.
    pub entry_count: u16,
    /// Total size in bytes (including header).
    pub total_size: u32,
    /// Minimum key (first 8 bytes, for bloom filter optimization).
    pub min_key_prefix: [u8; 8],
    /// Maximum key (first 8 bytes).
    pub max_key_prefix: [u8; 8],
    /// Creation timestamp.
    pub created_at: u64,
    /// CRC32 of the data section.
    pub data_crc: u32,
    /// Reserved for future use.
    pub _reserved: [u8; 4],
}

impl SSTableHeader {
    /// Magic number for SSTable identification.
    pub const MAGIC: u32 = 0x53535442; // "SSTB"

    /// Current format version.
    pub const VERSION: u16 = 1;

    /// Header size in bytes.
    pub const SIZE: usize = 48;

    /// Create a new SSTable header.
    pub fn new(entry_count: u16, total_size: u32) -> Self {
        Self {
            magic: Self::MAGIC,
            version: Self::VERSION,
            entry_count,
            total_size,
            min_key_prefix: [0xFF; 8],
            max_key_prefix: [0; 8],
            created_at: 0,
            data_crc: 0,
            _reserved: [0; 4],
        }
    }

    /// Serialize header to bytes.
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut bytes = [0u8; Self::SIZE];
        bytes[0..4].copy_from_slice(&self.magic.to_le_bytes());
        bytes[4..6].copy_from_slice(&self.version.to_le_bytes());
        bytes[6..8].copy_from_slice(&self.entry_count.to_le_bytes());
        bytes[8..12].copy_from_slice(&self.total_size.to_le_bytes());
        bytes[12..20].copy_from_slice(&self.min_key_prefix);
        bytes[20..28].copy_from_slice(&self.max_key_prefix);
        bytes[28..36].copy_from_slice(&self.created_at.to_le_bytes());
        bytes[36..40].copy_from_slice(&self.data_crc.to_le_bytes());
        bytes[40..44].copy_from_slice(&self._reserved);
        bytes
    }

    /// Deserialize header from bytes.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < Self::SIZE {
            return None;
        }

        let magic = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        if magic != Self::MAGIC {
            return None;
        }

        let version = u16::from_le_bytes([bytes[4], bytes[5]]);
        let entry_count = u16::from_le_bytes([bytes[6], bytes[7]]);
        let total_size = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);

        let mut min_key_prefix = [0u8; 8];
        min_key_prefix.copy_from_slice(&bytes[12..20]);

        let mut max_key_prefix = [0u8; 8];
        max_key_prefix.copy_from_slice(&bytes[20..28]);

        let created_at = u64::from_le_bytes([
            bytes[28], bytes[29], bytes[30], bytes[31],
            bytes[32], bytes[33], bytes[34], bytes[35],
        ]);

        let data_crc = u32::from_le_bytes([bytes[36], bytes[37], bytes[38], bytes[39]]);

        let mut _reserved = [0u8; 4];
        _reserved.copy_from_slice(&bytes[40..44]);

        Some(Self {
            magic,
            version,
            entry_count,
            total_size,
            min_key_prefix,
            max_key_prefix,
            created_at,
            data_crc,
            _reserved,
        })
    }

    /// Update key range based on a new key.
    pub fn update_key_range(&mut self, key: &[u8]) {
        // Update min key prefix
        let key_prefix: [u8; 8] = {
            let mut buf = [0u8; 8];
            let len = key.len().min(8);
            buf[..len].copy_from_slice(&key[..len]);
            buf
        };

        if key_prefix < self.min_key_prefix {
            self.min_key_prefix = key_prefix;
        }
        if key_prefix > self.max_key_prefix {
            self.max_key_prefix = key_prefix;
        }
    }

    /// Check if a key might be in this SSTable based on key range.
    pub fn might_contain(&self, key: &[u8]) -> bool {
        let key_prefix: [u8; 8] = {
            let mut buf = [0u8; 8];
            let len = key.len().min(8);
            buf[..len].copy_from_slice(&key[..len]);
            buf
        };

        key_prefix >= self.min_key_prefix && key_prefix <= self.max_key_prefix
    }
}

/// SSTable reader for querying entries from Flash.
pub struct SSTable<'a, F: Flash> {
    /// Flash storage.
    flash: &'a mut F,
    /// Base offset in Flash.
    base_offset: usize,
    /// SSTable header.
    header: SSTableHeader,
    /// Entry offsets for binary search (could be loaded lazily).
    entry_offsets: heapless::Vec<u32, 256>,
}

impl<'a, F: Flash> SSTable<'a, F> {
    /// Open an existing SSTable from Flash.
    pub fn open(flash: &'a mut F, base_offset: usize) -> Result<Self> {
        // Read header
        let mut header_buf = [0u8; SSTableHeader::SIZE];
        flash.read(base_offset, &mut header_buf)?;

        let header = SSTableHeader::from_bytes(&header_buf)
            .ok_or(Error::InvalidStateFormat)?;

        // Read entry offsets (simplified: assuming fixed-size entries)
        let entry_offsets = heapless::Vec::new();

        Ok(Self {
            flash,
            base_offset,
            header,
            entry_offsets,
        })
    }

    /// Get an entry by key using binary search.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<StateEntry>> {
        // Quick check using key range
        if !self.header.might_contain(key) {
            return Ok(None);
        }

        // Linear scan for now (would use binary search with entry_offsets)
        let data_start = self.base_offset + SSTableHeader::SIZE;
        let mut offset = data_start;
        let end_offset = self.base_offset + self.header.total_size as usize;

        let mut buf = [0u8; 512];

        while offset < end_offset {
            // Read entry
            let read_len = (end_offset - offset).min(512);
            self.flash.read(offset, &mut buf[..read_len])?;

            // Check for empty
            if buf[..read_len].iter().all(|&b| b == 0xFF) {
                break;
            }

            // Parse entry
            if let Ok(entry) = StateEntry::from_bytes(&buf[..read_len]) {
                if entry.key.as_slice() == key {
                    return Ok(Some(entry));
                }
                // Move to next entry
                offset += entry.to_bytes().len();
            } else {
                break;
            }
        }

        Ok(None)
    }

    /// Get the number of entries in this SSTable.
    pub fn entry_count(&self) -> u16 {
        self.header.entry_count
    }

    /// Get the total size of this SSTable.
    pub fn total_size(&self) -> u32 {
        self.header.total_size
    }

    /// Get the creation timestamp.
    pub fn created_at(&self) -> Timestamp {
        Timestamp(self.header.created_at)
    }
}

/// SSTable writer for creating new SSTables.
pub struct SSTableBuilder {
    /// Entries to write.
    entries: heapless::Vec<StateEntry, 256>,
    /// Current header.
    header: SSTableHeader,
}

impl SSTableBuilder {
    /// Create a new SSTable builder.
    pub fn new() -> Self {
        Self {
            entries: heapless::Vec::new(),
            header: SSTableHeader::new(0, SSTableHeader::SIZE as u32),
        }
    }

    /// Add an entry to the SSTable.
    pub fn add(&mut self, entry: StateEntry) -> Result<()> {
        self.header.update_key_range(&entry.key);
        self.header.entry_count += 1;
        self.header.total_size += entry.to_bytes().len() as u32;
        self.entries.push(entry).map_err(|_| Error::BufferFull)?;
        Ok(())
    }

    /// Write the SSTable to Flash.
    pub fn write<F: Flash>(self, flash: &mut F, base_offset: usize) -> Result<usize> {
        // Sort entries by key
        let mut entries = self.entries;
        // Simple bubble sort for no_std (entries should already be sorted from memtable)

        // Calculate total size
        let mut total_size = SSTableHeader::SIZE;
        for entry in entries.iter() {
            total_size += entry.to_bytes().len();
        }

        // Write header
        let mut header = self.header;
        header.total_size = total_size as u32;
        header.created_at = 0; // Would use real timestamp
        flash.write(base_offset, &header.to_bytes())?;

        // Write entries
        let mut offset = base_offset + SSTableHeader::SIZE;
        for entry in entries.iter() {
            let bytes = entry.to_bytes();
            flash.write(offset, &bytes)?;
            offset += bytes.len();
        }

        Ok(total_size)
    }

    /// Get the number of entries added.
    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }
}

impl Default for SSTableBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sstable_header_serialization() {
        let mut header = SSTableHeader::new(10, 1024);
        header.update_key_range(b"apple");
        header.update_key_range(b"zebra");

        let bytes = header.to_bytes();
        let recovered = SSTableHeader::from_bytes(&bytes).unwrap();

        assert_eq!(header.magic, recovered.magic);
        assert_eq!(header.entry_count, recovered.entry_count);
        assert_eq!(header.total_size, recovered.total_size);
        assert_eq!(header.min_key_prefix, recovered.min_key_prefix);
        assert_eq!(header.max_key_prefix, recovered.max_key_prefix);
    }

    #[test]
    fn test_sstable_header_key_range() {
        let mut header = SSTableHeader::new(0, 0);
        header.update_key_range(b"banana");
        header.update_key_range(b"apple");
        header.update_key_range(b"cherry");

        assert!(header.might_contain(b"banana"));
        assert!(header.might_contain(b"apple"));
        assert!(header.might_contain(b"avocado")); // Within range
        assert!(!header.might_contain(b"zzz")); // Out of range
    }
}
