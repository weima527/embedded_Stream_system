//! Ring Buffer - Circular buffer for hot data in RAM.
//!
//! This module provides a lock-free ring buffer implementation optimized for
//! RTOS environments where interrupt handlers need to push data.
//!
//! ## Features
//!
//! - Fixed-size, no heap allocation
//! - Single producer, single consumer (SPSC) safe
//! - Supports both fixed-size and variable-size entries
//! - Overflow handling (drop oldest or block)

use core::sync::atomic::{AtomicUsize, Ordering};
use crate::error::{Error, Result};
use crate::types::{EventId, Timestamp};

/// Overflow policy when buffer is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverflowPolicy {
    /// Drop the new entry (newest-drop).
    DropNewest,
    /// Drop the oldest entry to make room (oldest-drop).
    DropOldest,
    /// Return an error.
    Error,
}

impl Default for OverflowPolicy {
    fn default() -> Self {
        Self::DropOldest
    }
}

/// A fixed-size ring buffer entry.
#[derive(Debug, Clone, Copy)]
#[repr(C)]
pub struct BufferEntry<const SIZE: usize = 64> {
    /// Entry ID.
    pub id: EventId,
    /// Timestamp.
    pub timestamp: Timestamp,
    /// Payload data.
    pub data: [u8; SIZE],
    /// Actual data length (may be less than SIZE).
    pub len: u16,
    /// Flags (reserved).
    pub flags: u16,
}

impl<const SIZE: usize> BufferEntry<SIZE> {
    /// Create a new buffer entry.
    pub fn new(id: EventId, timestamp: Timestamp, data: &[u8]) -> Result<Self> {
        if data.len() > SIZE {
            return Err(Error::BufferOverflow);
        }

        let mut entry = Self {
            id,
            timestamp,
            data: [0; SIZE],
            len: data.len() as u16,
            flags: 0,
        };

        entry.data[..data.len()].copy_from_slice(data);
        Ok(entry)
    }

    /// Get the payload data.
    pub fn payload(&self) -> &[u8] {
        &self.data[..self.len as usize]
    }

    /// Create an empty/invalid entry.
    pub const fn empty() -> Self {
        Self {
            id: EventId::INVALID,
            timestamp: Timestamp::ZERO,
            data: [0; SIZE],
            len: 0,
            flags: 0,
        }
    }

    /// Check if this entry is valid.
    pub fn is_valid(&self) -> bool {
        self.id != EventId::INVALID
    }
}

impl<const SIZE: usize> Default for BufferEntry<SIZE> {
    fn default() -> Self {
        Self::empty()
    }
}

/// Lock-free SPSC ring buffer.
///
/// This buffer is safe for single-producer, single-consumer use cases,
/// such as interrupt handler -> main task communication.
pub struct RingBuffer<const CAP: usize, const ENTRY_SIZE: usize = 64> {
    /// Buffer storage.
    entries: [BufferEntry<ENTRY_SIZE>; CAP],
    /// Write index (producer).
    write_idx: AtomicUsize,
    /// Read index (consumer).
    read_idx: AtomicUsize,
    /// Overflow policy.
    overflow_policy: OverflowPolicy,
    /// Number of dropped entries due to overflow.
    dropped_count: AtomicUsize,
    /// Next event ID to assign.
    next_id: AtomicUsize,
}

impl<const CAP: usize, const ENTRY_SIZE: usize> RingBuffer<CAP, ENTRY_SIZE> {
    /// Create a new ring buffer.
    ///
    /// # Const Generics
    /// - `CAP`: Buffer capacity (number of entries)
    /// - `ENTRY_SIZE`: Maximum size of each entry's payload
    pub const fn new() -> Self {
        const EMPTY: BufferEntry<64> = BufferEntry::empty();
        // This is a workaround for const generics limitations
        Self {
            entries: [BufferEntry::empty(); CAP],
            write_idx: AtomicUsize::new(0),
            read_idx: AtomicUsize::new(0),
            overflow_policy: OverflowPolicy::DropOldest,
            dropped_count: AtomicUsize::new(0),
            next_id: AtomicUsize::new(0),
        }
    }

    /// Set the overflow policy.
    pub fn set_overflow_policy(&mut self, policy: OverflowPolicy) {
        self.overflow_policy = policy;
    }

    /// Push data into the buffer.
    ///
    /// Returns the assigned EventId on success.
    pub fn push(&mut self, timestamp: Timestamp, data: &[u8]) -> Result<EventId> {
        if data.len() > ENTRY_SIZE {
            return Err(Error::BufferOverflow);
        }

        let write = self.write_idx.load(Ordering::Acquire);
        let read = self.read_idx.load(Ordering::Acquire);
        let next_write = (write + 1) % CAP;

        // Check if buffer is full
        if next_write == read {
            match self.overflow_policy {
                OverflowPolicy::DropNewest => {
                    self.dropped_count.fetch_add(1, Ordering::Relaxed);
                    return Err(Error::BufferFull);
                }
                OverflowPolicy::DropOldest => {
                    // Advance read pointer to drop oldest
                    self.read_idx.store((read + 1) % CAP, Ordering::Release);
                    self.dropped_count.fetch_add(1, Ordering::Relaxed);
                }
                OverflowPolicy::Error => {
                    return Err(Error::BufferFull);
                }
            }
        }

        // Assign event ID
        let id = EventId::new(self.next_id.fetch_add(1, Ordering::Relaxed) as u64);

        // Create and store entry
        let entry = BufferEntry::new(id, timestamp, data)?;
        self.entries[write] = entry;

        // Update write index
        self.write_idx.store(next_write, Ordering::Release);

        Ok(id)
    }

    /// Pop an entry from the buffer.
    pub fn pop(&mut self) -> Option<BufferEntry<ENTRY_SIZE>> {
        let read = self.read_idx.load(Ordering::Acquire);
        let write = self.write_idx.load(Ordering::Acquire);

        if read == write {
            // Buffer is empty
            return None;
        }

        let entry = self.entries[read].clone();
        self.read_idx.store((read + 1) % CAP, Ordering::Release);

        Some(entry)
    }

    /// Peek at the oldest entry without removing it.
    pub fn peek(&self) -> Option<&BufferEntry<ENTRY_SIZE>> {
        let read = self.read_idx.load(Ordering::Acquire);
        let write = self.write_idx.load(Ordering::Acquire);

        if read == write {
            return None;
        }

        Some(&self.entries[read])
    }

    /// Get the number of entries in the buffer.
    pub fn len(&self) -> usize {
        let write = self.write_idx.load(Ordering::Acquire);
        let read = self.read_idx.load(Ordering::Acquire);

        if write >= read {
            write - read
        } else {
            CAP - read + write
        }
    }

    /// Check if the buffer is empty.
    pub fn is_empty(&self) -> bool {
        let write = self.write_idx.load(Ordering::Acquire);
        let read = self.read_idx.load(Ordering::Acquire);
        write == read
    }

    /// Check if the buffer is full.
    pub fn is_full(&self) -> bool {
        let write = self.write_idx.load(Ordering::Acquire);
        let read = self.read_idx.load(Ordering::Acquire);
        (write + 1) % CAP == read
    }

    /// Get the capacity of the buffer.
    pub const fn capacity(&self) -> usize {
        CAP - 1 // One slot is always empty to distinguish full from empty
    }

    /// Get the number of dropped entries.
    pub fn dropped_count(&self) -> usize {
        self.dropped_count.load(Ordering::Relaxed)
    }

    /// Clear the buffer.
    pub fn clear(&mut self) {
        self.read_idx.store(0, Ordering::Release);
        self.write_idx.store(0, Ordering::Release);
    }

    /// Iterate over entries without removing them.
    pub fn iter(&self) -> RingBufferIter<'_, CAP, ENTRY_SIZE> {
        RingBufferIter {
            buffer: self,
            current: self.read_idx.load(Ordering::Acquire),
            end: self.write_idx.load(Ordering::Acquire),
        }
    }
}

impl<const CAP: usize, const ENTRY_SIZE: usize> Default for RingBuffer<CAP, ENTRY_SIZE> {
    fn default() -> Self {
        Self::new()
    }
}

/// Iterator over ring buffer entries.
pub struct RingBufferIter<'a, const CAP: usize, const ENTRY_SIZE: usize> {
    buffer: &'a RingBuffer<CAP, ENTRY_SIZE>,
    current: usize,
    end: usize,
}

impl<'a, const CAP: usize, const ENTRY_SIZE: usize> Iterator for RingBufferIter<'a, CAP, ENTRY_SIZE> {
    type Item = &'a BufferEntry<ENTRY_SIZE>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.current == self.end {
            return None;
        }

        let entry = &self.buffer.entries[self.current];
        self.current = (self.current + 1) % CAP;
        Some(entry)
    }
}

/// Time-based ring buffer that supports queries by timestamp range.
pub struct TimeOrderedBuffer<const CAP: usize, const ENTRY_SIZE: usize = 64> {
    /// Underlying ring buffer.
    inner: RingBuffer<CAP, ENTRY_SIZE>,
    /// Minimum timestamp in buffer (for range queries).
    min_timestamp: Timestamp,
    /// Maximum timestamp in buffer.
    max_timestamp: Timestamp,
}

impl<const CAP: usize, const ENTRY_SIZE: usize> TimeOrderedBuffer<CAP, ENTRY_SIZE> {
    /// Create a new time-ordered buffer.
    pub const fn new() -> Self {
        Self {
            inner: RingBuffer::new(),
            min_timestamp: Timestamp::MAX,
            max_timestamp: Timestamp::ZERO,
        }
    }

    /// Push a timestamped entry.
    pub fn push(&mut self, timestamp: Timestamp, data: &[u8]) -> Result<EventId> {
        let id = self.inner.push(timestamp, data)?;

        // Update timestamp bounds
        if timestamp.0 < self.min_timestamp.0 {
            self.min_timestamp = timestamp;
        }
        if timestamp.0 > self.max_timestamp.0 {
            self.max_timestamp = timestamp;
        }

        Ok(id)
    }

    /// Get entries in a timestamp range.
    pub fn range(&self, start: Timestamp, end: Timestamp) -> impl Iterator<Item = &BufferEntry<ENTRY_SIZE>> {
        self.inner.iter().filter(move |e| {
            e.timestamp.0 >= start.0 && e.timestamp.0 < end.0
        })
    }

    /// Evict entries older than the given timestamp.
    pub fn evict_before(&mut self, timestamp: Timestamp) {
        while let Some(entry) = self.inner.peek() {
            if entry.timestamp.0 < timestamp.0 {
                self.inner.pop();
            } else {
                break;
            }
        }

        // Update min timestamp
        if let Some(entry) = self.inner.peek() {
            self.min_timestamp = entry.timestamp;
        } else {
            self.min_timestamp = Timestamp::MAX;
            self.max_timestamp = Timestamp::ZERO;
        }
    }

    /// Get the timestamp range in the buffer.
    pub fn timestamp_range(&self) -> (Timestamp, Timestamp) {
        (self.min_timestamp, self.max_timestamp)
    }

    /// Get the number of entries.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Check if empty.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl<const CAP: usize, const ENTRY_SIZE: usize> Default for TimeOrderedBuffer<CAP, ENTRY_SIZE> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ring_buffer_basic() {
        let mut buffer: RingBuffer<8, 32> = RingBuffer::new();

        assert!(buffer.is_empty());

        buffer.push(Timestamp::from_secs(1), b"hello").unwrap();
        buffer.push(Timestamp::from_secs(2), b"world").unwrap();

        assert_eq!(buffer.len(), 2);

        let entry = buffer.pop().unwrap();
        assert_eq!(entry.payload(), b"hello");

        let entry = buffer.pop().unwrap();
        assert_eq!(entry.payload(), b"world");

        assert!(buffer.is_empty());
    }

    #[test]
    fn test_ring_buffer_overflow_drop_oldest() {
        let mut buffer: RingBuffer<4, 32> = RingBuffer::new();
        buffer.set_overflow_policy(OverflowPolicy::DropOldest);

        // Fill buffer (capacity is 3 due to sentinel)
        buffer.push(Timestamp::from_secs(1), b"a").unwrap();
        buffer.push(Timestamp::from_secs(2), b"b").unwrap();
        buffer.push(Timestamp::from_secs(3), b"c").unwrap();

        // This should drop "a"
        buffer.push(Timestamp::from_secs(4), b"d").unwrap();

        assert_eq!(buffer.dropped_count(), 1);

        let entry = buffer.pop().unwrap();
        assert_eq!(entry.payload(), b"b");
    }

    #[test]
    fn test_ring_buffer_overflow_error() {
        let mut buffer: RingBuffer<4, 32> = RingBuffer::new();
        buffer.set_overflow_policy(OverflowPolicy::Error);

        buffer.push(Timestamp::from_secs(1), b"a").unwrap();
        buffer.push(Timestamp::from_secs(2), b"b").unwrap();
        buffer.push(Timestamp::from_secs(3), b"c").unwrap();

        assert!(matches!(
            buffer.push(Timestamp::from_secs(4), b"d"),
            Err(Error::BufferFull)
        ));
    }

    #[test]
    fn test_time_ordered_buffer() {
        let mut buffer: TimeOrderedBuffer<16, 32> = TimeOrderedBuffer::new();

        buffer.push(Timestamp::from_secs(10), b"a").unwrap();
        buffer.push(Timestamp::from_secs(20), b"b").unwrap();
        buffer.push(Timestamp::from_secs(30), b"c").unwrap();

        let range: Vec<_> = buffer.range(Timestamp::from_secs(15), Timestamp::from_secs(25)).collect();
        assert_eq!(range.len(), 1);
        assert_eq!(range[0].payload(), b"b");
    }

    #[test]
    fn test_buffer_iterator() {
        let mut buffer: RingBuffer<8, 32> = RingBuffer::new();

        buffer.push(Timestamp::from_secs(1), b"one").unwrap();
        buffer.push(Timestamp::from_secs(2), b"two").unwrap();
        buffer.push(Timestamp::from_secs(3), b"three").unwrap();

        let payloads: Vec<_> = buffer.iter().map(|e| e.payload()).collect();
        assert_eq!(payloads, vec![b"one".as_slice(), b"two", b"three"]);
    }
}
