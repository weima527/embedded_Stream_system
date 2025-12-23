//! WAL entry types and iterators.

use crate::error::{Error, Result};
use crate::hal::Flash;

/// Magic number for WAL entries.
pub const WAL_MAGIC: u16 = 0x574C; // "WL" in little-endian

/// WAL entry header.
///
/// Layout:
/// - magic: 2 bytes (0x574C)
/// - length: 2 bytes (payload length, max 65535)
/// - sequence: 8 bytes (monotonically increasing)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, packed)]
pub struct WalEntryHeader {
    /// Magic number for validation.
    pub magic: u16,
    /// Payload length in bytes.
    pub length: u16,
    /// Sequence number.
    pub sequence: u64,
}

impl WalEntryHeader {
    /// Size of the header in bytes.
    pub const SIZE: usize = 12;

    /// Create a new WAL entry header.
    pub const fn new(length: u16, sequence: u64) -> Self {
        Self {
            magic: WAL_MAGIC,
            length,
            sequence,
        }
    }

    /// Serialize header to bytes.
    pub fn to_bytes(&self) -> [u8; Self::SIZE] {
        let mut bytes = [0u8; Self::SIZE];
        bytes[0..2].copy_from_slice(&self.magic.to_le_bytes());
        bytes[2..4].copy_from_slice(&self.length.to_le_bytes());
        bytes[4..12].copy_from_slice(&self.sequence.to_le_bytes());
        bytes
    }

    /// Deserialize header from bytes.
    pub fn from_bytes(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < Self::SIZE {
            return None;
        }

        let magic = u16::from_le_bytes([bytes[0], bytes[1]]);
        if magic != WAL_MAGIC {
            return None;
        }

        let length = u16::from_le_bytes([bytes[2], bytes[3]]);
        let sequence = u64::from_le_bytes([
            bytes[4], bytes[5], bytes[6], bytes[7],
            bytes[8], bytes[9], bytes[10], bytes[11],
        ]);

        Some(Self {
            magic,
            length,
            sequence,
        })
    }
}

/// A complete WAL entry including header and payload.
#[derive(Debug, Clone)]
pub struct WalEntry {
    /// Entry header.
    pub header: WalEntryHeader,
    /// Entry payload.
    pub payload: heapless::Vec<u8, 256>,
    /// Offset in WAL where this entry starts.
    pub offset: usize,
}

impl WalEntry {
    /// Get the total size of this entry (header + payload + CRC).
    pub fn total_size(&self) -> usize {
        WalEntryHeader::SIZE + self.header.length as usize + 4
    }

    /// Get the sequence number.
    pub fn sequence(&self) -> u64 {
        self.header.sequence
    }

    /// Get the next offset after this entry.
    pub fn next_offset(&self) -> usize {
        self.offset + self.total_size()
    }
}

/// Iterator over WAL entries.
pub struct WalEntryIterator<'a, F: Flash> {
    wal: &'a mut super::Wal<F>,
    current_offset: usize,
    end_offset: usize,
}

impl<'a, F: Flash> WalEntryIterator<'a, F> {
    /// Create a new entry iterator.
    pub fn new(wal: &'a mut super::Wal<F>, start: usize, end: usize) -> Self {
        Self {
            wal,
            current_offset: start,
            end_offset: end,
        }
    }

    /// Get the next entry, if available.
    pub fn next_entry(&mut self) -> Option<Result<WalEntry>> {
        if self.current_offset >= self.end_offset {
            return None;
        }

        match self.wal.read_entry(self.current_offset) {
            Ok(entry) => {
                self.current_offset = entry.next_offset();
                Some(Ok(entry))
            }
            Err(e) => Some(Err(e)),
        }
    }
}

/// Batch of entries for efficient processing.
#[derive(Debug)]
pub struct WalEntryBatch<const N: usize> {
    /// Entries in the batch.
    entries: heapless::Vec<WalEntry, N>,
    /// First offset in the batch.
    first_offset: usize,
    /// Last offset in the batch (exclusive).
    last_offset: usize,
}

impl<const N: usize> WalEntryBatch<N> {
    /// Create a new empty batch.
    pub const fn new() -> Self {
        Self {
            entries: heapless::Vec::new(),
            first_offset: 0,
            last_offset: 0,
        }
    }

    /// Add an entry to the batch.
    pub fn push(&mut self, entry: WalEntry) -> Result<()> {
        if self.entries.is_empty() {
            self.first_offset = entry.offset;
        }
        self.last_offset = entry.next_offset();
        self.entries.push(entry).map_err(|_| Error::BufferFull)
    }

    /// Get all entries in the batch.
    pub fn entries(&self) -> &[WalEntry] {
        &self.entries
    }

    /// Get the number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if the batch is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Get the offset range covered by this batch.
    pub fn offset_range(&self) -> (usize, usize) {
        (self.first_offset, self.last_offset)
    }

    /// Clear the batch.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.first_offset = 0;
        self.last_offset = 0;
    }
}

impl<const N: usize> Default for WalEntryBatch<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_header_serialization() {
        let header = WalEntryHeader::new(100, 12345);
        let bytes = header.to_bytes();
        let recovered = WalEntryHeader::from_bytes(&bytes).unwrap();

        assert_eq!(header.magic, recovered.magic);
        assert_eq!(header.length, recovered.length);
        assert_eq!(header.sequence, recovered.sequence);
    }

    #[test]
    fn test_header_invalid_magic() {
        let mut bytes = WalEntryHeader::new(100, 0).to_bytes();
        bytes[0] = 0xFF; // Corrupt magic
        assert!(WalEntryHeader::from_bytes(&bytes).is_none());
    }

    #[test]
    fn test_entry_batch() {
        let mut batch: WalEntryBatch<8> = WalEntryBatch::new();
        assert!(batch.is_empty());

        let entry = WalEntry {
            header: WalEntryHeader::new(10, 0),
            payload: heapless::Vec::new(),
            offset: 0,
        };

        batch.push(entry).unwrap();
        assert_eq!(batch.len(), 1);
    }
}
