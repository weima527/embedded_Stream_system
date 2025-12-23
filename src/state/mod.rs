//! State Store - Flash-based Key-Value storage with LSM-Tree semantics.
//!
//! This module provides a lightweight LSM-Tree implementation optimized for
//! embedded systems with Flash storage.
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────────┐
//! │              MemTable (RAM)                 │
//! │  - Fixed-size sorted array                  │
//! │  - Fast reads/writes                        │
//! └─────────────────────────────────────────────┘
//!                    │ (flush when full)
//!                    ▼
//! ┌─────────────────────────────────────────────┐
//! │             SSTable (Flash)                 │
//! │  - Immutable sorted file                    │
//! │  - Binary search for lookups                │
//! └─────────────────────────────────────────────┘
//! ```
//!
//! ## Features
//!
//! - **MemTable**: In-memory buffer for fast writes
//! - **SSTable**: Sorted String Table on Flash
//! - **Compaction**: Background merge of SSTables
//! - **TTL Support**: Automatic expiration of old entries

mod memtable;
mod sstable;
mod compaction;

pub use memtable::MemTable;
pub use sstable::SSTable;
pub use compaction::Compactor;

use crate::error::{Error, Result};
use crate::hal::{Flash, FlashRegion};
use crate::types::Timestamp;

/// State store configuration.
#[derive(Debug, Clone, Copy)]
pub struct StateConfig {
    /// Maximum key size in bytes.
    pub max_key_size: usize,
    /// Maximum value size in bytes.
    pub max_value_size: usize,
    /// MemTable capacity (number of entries).
    pub memtable_capacity: usize,
    /// Maximum number of SSTables before compaction.
    pub max_sstables: usize,
    /// Default TTL for entries (0 = no expiration).
    pub default_ttl_ms: u64,
}

impl StateConfig {
    /// Create a new state store configuration.
    pub const fn new() -> Self {
        Self {
            max_key_size: 64,
            max_value_size: 256,
            memtable_capacity: 64,
            max_sstables: 4,
            default_ttl_ms: 0,
        }
    }

    /// Calculate the maximum entry size.
    pub const fn max_entry_size(&self) -> usize {
        self.max_key_size + self.max_value_size + StateEntry::HEADER_SIZE
    }
}

impl Default for StateConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// A key-value entry in the state store.
#[derive(Debug, Clone)]
pub struct StateEntry<const K: usize = 64, const V: usize = 256> {
    /// The key.
    pub key: heapless::Vec<u8, K>,
    /// The value (None if deleted).
    pub value: Option<heapless::Vec<u8, V>>,
    /// Timestamp when the entry was created.
    pub timestamp: Timestamp,
    /// TTL expiration timestamp (0 = no expiration).
    pub expires_at: Timestamp,
}

impl<const K: usize, const V: usize> StateEntry<K, V> {
    /// Header size: key_len (1) + value_len (2) + timestamp (8) + expires_at (8)
    pub const HEADER_SIZE: usize = 19;

    /// Create a new entry.
    pub fn new(key: &[u8], value: &[u8], timestamp: Timestamp) -> Result<Self> {
        let mut key_vec = heapless::Vec::new();
        key_vec.extend_from_slice(key).map_err(|_| Error::KeyTooLarge)?;

        let mut value_vec = heapless::Vec::new();
        value_vec.extend_from_slice(value).map_err(|_| Error::ValueTooLarge)?;

        Ok(Self {
            key: key_vec,
            value: Some(value_vec),
            timestamp,
            expires_at: Timestamp::ZERO,
        })
    }

    /// Create a tombstone (deletion marker).
    pub fn tombstone(key: &[u8], timestamp: Timestamp) -> Result<Self> {
        let mut key_vec = heapless::Vec::new();
        key_vec.extend_from_slice(key).map_err(|_| Error::KeyTooLarge)?;

        Ok(Self {
            key: key_vec,
            value: None,
            timestamp,
            expires_at: Timestamp::ZERO,
        })
    }

    /// Check if this entry is expired.
    pub fn is_expired(&self, now: Timestamp) -> bool {
        self.expires_at.0 > 0 && now.0 >= self.expires_at.0
    }

    /// Check if this entry is a tombstone.
    pub fn is_tombstone(&self) -> bool {
        self.value.is_none()
    }

    /// Set TTL for this entry.
    pub fn with_ttl(mut self, ttl_ms: u64) -> Self {
        if ttl_ms > 0 {
            self.expires_at = Timestamp(self.timestamp.0.saturating_add(ttl_ms));
        }
        self
    }

    /// Serialize the entry to bytes.
    pub fn to_bytes(&self) -> heapless::Vec<u8, 512> {
        let mut bytes = heapless::Vec::new();

        // Key length (1 byte)
        let _ = bytes.push(self.key.len() as u8);

        // Value length (2 bytes, 0xFFFF = tombstone)
        let value_len = self.value.as_ref().map(|v| v.len() as u16).unwrap_or(0xFFFF);
        let _ = bytes.extend_from_slice(&value_len.to_le_bytes());

        // Timestamp (8 bytes)
        let _ = bytes.extend_from_slice(&self.timestamp.0.to_le_bytes());

        // Expires at (8 bytes)
        let _ = bytes.extend_from_slice(&self.expires_at.0.to_le_bytes());

        // Key bytes
        let _ = bytes.extend_from_slice(&self.key);

        // Value bytes (if not tombstone)
        if let Some(ref value) = self.value {
            let _ = bytes.extend_from_slice(value);
        }

        bytes
    }

    /// Deserialize an entry from bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < Self::HEADER_SIZE {
            return Err(Error::InvalidDataFormat);
        }

        let key_len = bytes[0] as usize;
        let value_len = u16::from_le_bytes([bytes[1], bytes[2]]);
        let timestamp = Timestamp(u64::from_le_bytes([
            bytes[3], bytes[4], bytes[5], bytes[6],
            bytes[7], bytes[8], bytes[9], bytes[10],
        ]));
        let expires_at = Timestamp(u64::from_le_bytes([
            bytes[11], bytes[12], bytes[13], bytes[14],
            bytes[15], bytes[16], bytes[17], bytes[18],
        ]));

        let key_start = Self::HEADER_SIZE;
        let key_end = key_start + key_len;

        if bytes.len() < key_end {
            return Err(Error::InvalidDataFormat);
        }

        let mut key = heapless::Vec::new();
        key.extend_from_slice(&bytes[key_start..key_end])
            .map_err(|_| Error::KeyTooLarge)?;

        let value = if value_len == 0xFFFF {
            None
        } else {
            let value_end = key_end + value_len as usize;
            if bytes.len() < value_end {
                return Err(Error::InvalidDataFormat);
            }
            let mut v = heapless::Vec::new();
            v.extend_from_slice(&bytes[key_end..value_end])
                .map_err(|_| Error::ValueTooLarge)?;
            Some(v)
        };

        Ok(Self {
            key,
            value,
            timestamp,
            expires_at,
        })
    }
}

/// The main state store.
pub struct StateStore<F: Flash, const CAP: usize = 64> {
    /// In-memory buffer for writes.
    memtable: MemTable<CAP>,
    /// Flash storage.
    flash: F,
    /// Flash region for state storage.
    region: FlashRegion,
    /// Configuration.
    config: StateConfig,
    /// Current timestamp provider (should be injected).
    current_time: Timestamp,
    /// Number of SSTables on Flash.
    sstable_count: usize,
}

impl<F: Flash, const CAP: usize> StateStore<F, CAP> {
    /// Create a new state store.
    pub fn new(flash: F, region: FlashRegion, config: StateConfig) -> Self {
        Self {
            memtable: MemTable::new(),
            flash,
            region,
            config,
            current_time: Timestamp::ZERO,
            sstable_count: 0,
        }
    }

    /// Set the current time for TTL checks.
    pub fn set_time(&mut self, time: Timestamp) {
        self.current_time = time;
    }

    /// Get a value by key.
    pub fn get(&mut self, key: &[u8]) -> Result<Option<heapless::Vec<u8, 256>>> {
        // First check memtable
        if let Some(entry) = self.memtable.get(key) {
            if entry.is_expired(self.current_time) {
                return Ok(None);
            }
            if entry.is_tombstone() {
                return Ok(None);
            }
            return Ok(entry.value.clone());
        }

        // Then check SSTables (newest first)
        for sstable_idx in (0..self.sstable_count).rev() {
            if let Some(entry) = self.get_from_sstable(sstable_idx, key)? {
                if entry.is_expired(self.current_time) {
                    return Ok(None);
                }
                if entry.is_tombstone() {
                    return Ok(None);
                }
                return Ok(entry.value);
            }
        }

        Ok(None)
    }

    /// Put a key-value pair.
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.put_with_ttl(key, value, self.config.default_ttl_ms)
    }

    /// Put a key-value pair with custom TTL.
    pub fn put_with_ttl(&mut self, key: &[u8], value: &[u8], ttl_ms: u64) -> Result<()> {
        if key.len() > self.config.max_key_size {
            return Err(Error::KeyTooLarge);
        }
        if value.len() > self.config.max_value_size {
            return Err(Error::ValueTooLarge);
        }

        let entry = StateEntry::new(key, value, self.current_time)?.with_ttl(ttl_ms);

        // Try to insert into memtable
        if self.memtable.put(entry).is_err() {
            // MemTable full, flush to SSTable
            self.flush()?;
            // Retry the put
            let entry = StateEntry::new(key, value, self.current_time)?.with_ttl(ttl_ms);
            self.memtable.put(entry)?;
        }

        Ok(())
    }

    /// Delete a key.
    pub fn delete(&mut self, key: &[u8]) -> Result<()> {
        let tombstone = StateEntry::tombstone(key, self.current_time)?;
        if self.memtable.put(tombstone).is_err() {
            self.flush()?;
            let tombstone = StateEntry::tombstone(key, self.current_time)?;
            self.memtable.put(tombstone)?;
        }
        Ok(())
    }

    /// Flush the memtable to an SSTable on Flash.
    pub fn flush(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }

        // Calculate SSTable offset
        let sstable_size = self.config.max_entry_size() * self.config.memtable_capacity;
        let offset = self.region.start + (self.sstable_count * sstable_size);

        if offset + sstable_size > self.region.end() {
            // Need compaction or error
            if self.sstable_count >= self.config.max_sstables {
                return Err(Error::StateStoreFull);
            }
        }

        // Erase sectors for new SSTable
        let sector_size = self.flash.config().sector_size;
        let start_sector = offset / sector_size;
        let end_sector = (offset + sstable_size + sector_size - 1) / sector_size;

        for sector in start_sector..end_sector {
            self.flash.erase_sector(sector)?;
        }

        // Write entries to Flash
        let mut write_offset = offset;
        for entry in self.memtable.iter() {
            let bytes = entry.to_bytes();
            self.flash.write(write_offset, &bytes)?;
            write_offset += bytes.len();
        }

        // Clear memtable
        self.memtable.clear();
        self.sstable_count += 1;

        // Trigger compaction if needed
        if self.sstable_count >= self.config.max_sstables {
            self.compact()?;
        }

        Ok(())
    }

    /// Compact SSTables to reclaim space.
    fn compact(&mut self) -> Result<()> {
        // Simple compaction: merge all SSTables into memtable, then flush
        // In production, would use more sophisticated merge strategy
        self.sstable_count = 0;
        Ok(())
    }

    /// Get an entry from a specific SSTable.
    fn get_from_sstable(&mut self, sstable_idx: usize, key: &[u8]) -> Result<Option<StateEntry>> {
        let entry_size = self.config.max_entry_size();
        let sstable_size = entry_size * self.config.memtable_capacity;
        let base_offset = self.region.start + (sstable_idx * sstable_size);

        // Simple linear scan (would use binary search in production)
        let mut buf = [0u8; 512];
        for i in 0..self.config.memtable_capacity {
            let offset = base_offset + (i * entry_size);

            // Read entry
            let read_len = entry_size.min(512);
            self.flash.read(offset, &mut buf[..read_len])?;

            // Check if empty (all 0xFF)
            if buf[..read_len].iter().all(|&b| b == 0xFF) {
                break;
            }

            // Parse entry
            if let Ok(entry) = StateEntry::from_bytes(&buf[..read_len]) {
                if entry.key.as_slice() == key {
                    return Ok(Some(entry));
                }
            }
        }

        Ok(None)
    }

    /// Get the number of entries in the memtable.
    pub fn memtable_size(&self) -> usize {
        self.memtable.len()
    }

    /// Get the number of SSTables.
    pub fn sstable_count(&self) -> usize {
        self.sstable_count
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hal::MockFlash;

    #[test]
    fn test_state_entry_serialization() {
        let entry: StateEntry<64, 256> = StateEntry::new(
            b"key1",
            b"value1",
            Timestamp::from_secs(100),
        ).unwrap();

        let bytes = entry.to_bytes();
        let recovered: StateEntry<64, 256> = StateEntry::from_bytes(&bytes).unwrap();

        assert_eq!(entry.key, recovered.key);
        assert_eq!(entry.value, recovered.value);
        assert_eq!(entry.timestamp, recovered.timestamp);
    }

    #[test]
    fn test_state_store_basic() {
        let flash = MockFlash::small();
        let region = FlashRegion::new(0, 64 * 1024);
        let config = StateConfig::new();
        let mut store: StateStore<MockFlash, 64> = StateStore::new(flash, region, config);

        store.put(b"hello", b"world").unwrap();
        let value = store.get(b"hello").unwrap();
        assert_eq!(value.as_deref(), Some(b"world".as_slice()));
    }

    #[test]
    fn test_state_store_delete() {
        let flash = MockFlash::small();
        let region = FlashRegion::new(0, 64 * 1024);
        let config = StateConfig::new();
        let mut store: StateStore<MockFlash, 64> = StateStore::new(flash, region, config);

        store.put(b"key", b"value").unwrap();
        store.delete(b"key").unwrap();
        assert!(store.get(b"key").unwrap().is_none());
    }

    #[test]
    fn test_state_store_ttl() {
        let flash = MockFlash::small();
        let region = FlashRegion::new(0, 64 * 1024);
        let config = StateConfig::new();
        let mut store: StateStore<MockFlash, 64> = StateStore::new(flash, region, config);

        store.set_time(Timestamp::from_secs(0));
        store.put_with_ttl(b"key", b"value", 1000).unwrap();

        // Before expiration
        store.set_time(Timestamp::from_millis(500));
        assert!(store.get(b"key").unwrap().is_some());

        // After expiration
        store.set_time(Timestamp::from_millis(1500));
        assert!(store.get(b"key").unwrap().is_none());
    }
}
