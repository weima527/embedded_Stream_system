//! MemTable - In-memory sorted key-value buffer.
//!
//! The MemTable provides fast reads and writes in RAM before flushing to Flash.
//! It maintains entries sorted by key for efficient lookup and merging.

use crate::error::{Error, Result};
use super::StateEntry;

/// In-memory buffer for key-value pairs.
///
/// Maintains entries sorted by key for efficient lookup.
pub struct MemTable<const CAP: usize = 64> {
    /// Entries stored in sorted order.
    entries: heapless::Vec<StateEntry, CAP>,
}

impl<const CAP: usize> MemTable<CAP> {
    /// Create a new empty MemTable.
    pub const fn new() -> Self {
        Self {
            entries: heapless::Vec::new(),
        }
    }

    /// Get an entry by key.
    ///
    /// Uses binary search for O(log n) lookup.
    pub fn get(&self, key: &[u8]) -> Option<&StateEntry> {
        match self.binary_search(key) {
            Ok(idx) => Some(&self.entries[idx]),
            Err(_) => None,
        }
    }

    /// Put an entry into the MemTable.
    ///
    /// If the key already exists, it will be replaced.
    pub fn put(&mut self, entry: StateEntry) -> Result<()> {
        match self.binary_search(&entry.key) {
            Ok(idx) => {
                // Key exists, replace
                self.entries[idx] = entry;
                Ok(())
            }
            Err(idx) => {
                // Key doesn't exist, insert at sorted position
                if self.entries.len() >= CAP {
                    return Err(Error::BufferFull);
                }

                // Shift elements to make room
                self.entries.push(entry.clone()).map_err(|_| Error::BufferFull)?;
                let len = self.entries.len();
                for i in (idx + 1..len).rev() {
                    self.entries.swap(i, i - 1);
                }

                Ok(())
            }
        }
    }

    /// Remove an entry by key.
    pub fn remove(&mut self, key: &[u8]) -> Option<StateEntry> {
        if let Ok(idx) = self.binary_search(key) {
            Some(self.entries.remove(idx))
        } else {
            None
        }
    }

    /// Check if the MemTable contains a key.
    pub fn contains(&self, key: &[u8]) -> bool {
        self.binary_search(key).is_ok()
    }

    /// Get the number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if the MemTable is empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Check if the MemTable is full.
    pub fn is_full(&self) -> bool {
        self.entries.len() >= CAP
    }

    /// Get the capacity.
    pub const fn capacity(&self) -> usize {
        CAP
    }

    /// Clear all entries.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Iterate over all entries in sorted order.
    pub fn iter(&self) -> impl Iterator<Item = &StateEntry> {
        self.entries.iter()
    }

    /// Binary search for a key.
    ///
    /// Returns Ok(index) if found, Err(insert_index) if not found.
    fn binary_search(&self, key: &[u8]) -> core::result::Result<usize, usize> {
        self.entries.binary_search_by(|entry| entry.key.as_slice().cmp(key))
    }

    /// Get approximate memory usage in bytes.
    pub fn memory_usage(&self) -> usize {
        self.entries.iter().map(|e| {
            e.key.len() + e.value.as_ref().map(|v| v.len()).unwrap_or(0) + StateEntry::<64, 256>::HEADER_SIZE
        }).sum()
    }
}

impl<const CAP: usize> Default for MemTable<CAP> {
    fn default() -> Self {
        Self::new()
    }
}

/// Iterator over MemTable entries.
pub struct MemTableIter<'a, const CAP: usize> {
    inner: core::slice::Iter<'a, StateEntry>,
}

impl<'a, const CAP: usize> Iterator for MemTableIter<'a, CAP> {
    type Item = &'a StateEntry;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Timestamp;

    fn make_entry(key: &[u8], value: &[u8]) -> StateEntry {
        StateEntry::new(key, value, Timestamp::ZERO).unwrap()
    }

    #[test]
    fn test_memtable_put_get() {
        let mut table: MemTable<16> = MemTable::new();

        table.put(make_entry(b"b", b"2")).unwrap();
        table.put(make_entry(b"a", b"1")).unwrap();
        table.put(make_entry(b"c", b"3")).unwrap();

        assert_eq!(table.get(b"a").unwrap().value.as_ref().unwrap().as_slice(), b"1");
        assert_eq!(table.get(b"b").unwrap().value.as_ref().unwrap().as_slice(), b"2");
        assert_eq!(table.get(b"c").unwrap().value.as_ref().unwrap().as_slice(), b"3");
        assert!(table.get(b"d").is_none());
    }

    #[test]
    fn test_memtable_sorted_order() {
        let mut table: MemTable<16> = MemTable::new();

        table.put(make_entry(b"c", b"3")).unwrap();
        table.put(make_entry(b"a", b"1")).unwrap();
        table.put(make_entry(b"b", b"2")).unwrap();

        let keys: heapless::Vec<&[u8], 16> = table.iter().map(|e| e.key.as_slice()).collect();
        assert_eq!(keys.as_slice(), &[b"a".as_slice(), b"b".as_slice(), b"c".as_slice()]);
    }

    #[test]
    fn test_memtable_replace() {
        let mut table: MemTable<16> = MemTable::new();

        table.put(make_entry(b"key", b"old")).unwrap();
        table.put(make_entry(b"key", b"new")).unwrap();

        assert_eq!(table.len(), 1);
        assert_eq!(table.get(b"key").unwrap().value.as_ref().unwrap().as_slice(), b"new");
    }

    #[test]
    fn test_memtable_full() {
        let mut table: MemTable<2> = MemTable::new();

        table.put(make_entry(b"a", b"1")).unwrap();
        table.put(make_entry(b"b", b"2")).unwrap();

        assert!(table.is_full());
        assert!(table.put(make_entry(b"c", b"3")).is_err());
    }

    #[test]
    fn test_memtable_remove() {
        let mut table: MemTable<16> = MemTable::new();

        table.put(make_entry(b"key", b"value")).unwrap();
        assert!(table.contains(b"key"));

        table.remove(b"key");
        assert!(!table.contains(b"key"));
    }
}
