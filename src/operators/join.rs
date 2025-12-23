//! Join Operator - Combining streams and tables.
//!
//! This module provides join operators for enriching streams with
//! data from other streams or lookup tables:
//!
//! - **Lookup Join**: Enrich stream with data from a table
//! - **Stream-Stream Join**: Join two streams within a time window
//!
//! ## Example
//!
//! ```ignore
//! // Lookup join: enrich traffic events with device info
//! let lookup_table = LookupTable::new(state_store);
//! let join = JoinOp::lookup(lookup_table, |record| &record.key);
//! ```

use crate::error::{Error, Result};
use crate::types::{ProcessResult, Timestamp, Duration, EventId};
use crate::pipeline::Record;
use crate::pipeline::executor::{Operator, ProcessContext};

/// Join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// Inner join - only matching records.
    Inner,
    /// Left outer join - all left records, matching right records.
    LeftOuter,
    /// Lookup join - enrich stream with table data.
    Lookup,
}

/// Join configuration.
#[derive(Debug, Clone, Copy)]
pub struct JoinConfig {
    /// Join type.
    pub join_type: JoinType,
    /// Window size for stream-stream joins (ms).
    pub window_size_ms: u64,
    /// Whether to emit null for unmatched records (left outer join).
    pub emit_on_no_match: bool,
}

impl JoinConfig {
    /// Create a lookup join configuration.
    pub const fn lookup() -> Self {
        Self {
            join_type: JoinType::Lookup,
            window_size_ms: 0,
            emit_on_no_match: true, // Left outer join semantics
        }
    }

    /// Create an inner join configuration.
    pub const fn inner(window_size: Duration) -> Self {
        Self {
            join_type: JoinType::Inner,
            window_size_ms: window_size.0,
            emit_on_no_match: false,
        }
    }

    /// Create a left outer join configuration.
    pub const fn left_outer(window_size: Duration) -> Self {
        Self {
            join_type: JoinType::LeftOuter,
            window_size_ms: window_size.0,
            emit_on_no_match: true,
        }
    }
}

impl Default for JoinConfig {
    fn default() -> Self {
        Self::lookup()
    }
}

/// A lookup table for join operations.
///
/// This is an in-memory hash table for fast key-based lookups.
/// For larger tables, use the StateStore with Flash backing.
pub struct LookupTable<const CAP: usize = 256, const KEY_SIZE: usize = 64, const VAL_SIZE: usize = 128> {
    /// Table entries.
    entries: heapless::Vec<LookupEntry<KEY_SIZE, VAL_SIZE>, CAP>,
}

/// Entry in the lookup table.
#[derive(Clone)]
pub struct LookupEntry<const KEY_SIZE: usize = 64, const VAL_SIZE: usize = 128> {
    /// Entry key.
    pub key: heapless::Vec<u8, KEY_SIZE>,
    /// Entry value.
    pub value: heapless::Vec<u8, VAL_SIZE>,
    /// Last update timestamp.
    pub updated_at: Timestamp,
}

impl<const CAP: usize, const KEY_SIZE: usize, const VAL_SIZE: usize> LookupTable<CAP, KEY_SIZE, VAL_SIZE> {
    /// Create a new lookup table.
    pub const fn new() -> Self {
        Self {
            entries: heapless::Vec::new(),
        }
    }

    /// Insert or update an entry.
    pub fn put(&mut self, key: &[u8], value: &[u8], timestamp: Timestamp) -> Result<()> {
        // Check if key exists
        for entry in self.entries.iter_mut() {
            if entry.key.as_slice() == key {
                entry.value.clear();
                entry.value.extend_from_slice(value).map_err(|_| Error::ValueTooLarge)?;
                entry.updated_at = timestamp;
                return Ok(());
            }
        }

        // Insert new entry
        let mut key_vec = heapless::Vec::new();
        key_vec.extend_from_slice(key).map_err(|_| Error::KeyTooLarge)?;

        let mut value_vec = heapless::Vec::new();
        value_vec.extend_from_slice(value).map_err(|_| Error::ValueTooLarge)?;

        let entry = LookupEntry {
            key: key_vec,
            value: value_vec,
            updated_at: timestamp,
        };

        self.entries.push(entry).map_err(|_| Error::StateStoreFull)
    }

    /// Get a value by key.
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        for entry in self.entries.iter() {
            if entry.key.as_slice() == key {
                return Some(entry.value.as_slice());
            }
        }
        None
    }

    /// Remove an entry by key.
    pub fn remove(&mut self, key: &[u8]) -> bool {
        for i in 0..self.entries.len() {
            if self.entries[i].key.as_slice() == key {
                self.entries.remove(i);
                return true;
            }
        }
        false
    }

    /// Get the number of entries.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if empty.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Clear all entries.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Iterate over all entries.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.entries.iter().map(|e| (e.key.as_slice(), e.value.as_slice()))
    }
}

impl<const CAP: usize, const KEY_SIZE: usize, const VAL_SIZE: usize> Default for LookupTable<CAP, KEY_SIZE, VAL_SIZE> {
    fn default() -> Self {
        Self::new()
    }
}

/// Join operator for combining streams and tables.
pub struct JoinOp<const TABLE_CAP: usize = 256, const BUFFER_CAP: usize = 64> {
    /// Join configuration.
    config: JoinConfig,
    /// Lookup table for lookup joins.
    lookup_table: LookupTable<TABLE_CAP, 64, 128>,
    /// Buffer for stream-stream joins (right side).
    right_buffer: heapless::Vec<Record, BUFFER_CAP>,
    /// Current watermark.
    watermark: Timestamp,
}

impl<const TABLE_CAP: usize, const BUFFER_CAP: usize> JoinOp<TABLE_CAP, BUFFER_CAP> {
    /// Create a new join operator with lookup semantics.
    pub fn lookup() -> Self {
        Self {
            config: JoinConfig::lookup(),
            lookup_table: LookupTable::new(),
            right_buffer: heapless::Vec::new(),
            watermark: Timestamp::ZERO,
        }
    }

    /// Create a new inner join operator.
    pub fn inner(window_size: Duration) -> Self {
        Self {
            config: JoinConfig::inner(window_size),
            lookup_table: LookupTable::new(),
            right_buffer: heapless::Vec::new(),
            watermark: Timestamp::ZERO,
        }
    }

    /// Create a new left outer join operator.
    pub fn left_outer(window_size: Duration) -> Self {
        Self {
            config: JoinConfig::left_outer(window_size),
            lookup_table: LookupTable::new(),
            right_buffer: heapless::Vec::new(),
            watermark: Timestamp::ZERO,
        }
    }

    /// Update the lookup table with a new entry.
    pub fn update_table(&mut self, key: &[u8], value: &[u8], timestamp: Timestamp) -> Result<()> {
        self.lookup_table.put(key, value, timestamp)
    }

    /// Get the lookup table.
    pub fn table(&self) -> &LookupTable<TABLE_CAP, 64, 128> {
        &self.lookup_table
    }

    /// Get mutable access to the lookup table.
    pub fn table_mut(&mut self) -> &mut LookupTable<TABLE_CAP, 64, 128> {
        &mut self.lookup_table
    }

    /// Add a record to the right side buffer (for stream-stream joins).
    pub fn add_right(&mut self, record: Record) -> Result<()> {
        // Remove expired records first
        self.evict_expired();

        self.right_buffer.push(record).map_err(|_| Error::JoinBufferOverflow)
    }

    /// Evict expired records from the right buffer.
    fn evict_expired(&mut self) {
        let cutoff = self.watermark.0.saturating_sub(self.config.window_size_ms);
        self.right_buffer.retain(|r| r.timestamp.0 >= cutoff);
    }

    /// Perform lookup join.
    fn join_lookup(&self, record: &Record) -> Option<heapless::Vec<u8, 384>> {
        if let Some(right_value) = self.lookup_table.get(&record.key) {
            // Merge left and right values
            let mut result = heapless::Vec::new();
            let _ = result.extend_from_slice(&record.value);
            let _ = result.push(b'|'); // Separator
            let _ = result.extend_from_slice(right_value);
            Some(result)
        } else {
            None
        }
    }

    /// Perform stream-stream join.
    fn join_stream(&self, record: &Record) -> heapless::Vec<Record, 16> {
        let mut results = heapless::Vec::new();

        for right in self.right_buffer.iter() {
            // Check if keys match
            if record.key == right.key {
                // Check if within time window
                let time_diff = if record.timestamp.0 > right.timestamp.0 {
                    record.timestamp.0 - right.timestamp.0
                } else {
                    right.timestamp.0 - record.timestamp.0
                };

                if time_diff <= self.config.window_size_ms {
                    // Create joined record
                    let mut joined_value = heapless::Vec::new();
                    let _ = joined_value.extend_from_slice(&record.value);
                    let _ = joined_value.push(b'|');
                    let _ = joined_value.extend_from_slice(&right.value);

                    if let Ok(joined) = Record::new(
                        record.event_id,
                        record.timestamp,
                        &record.key,
                        &joined_value,
                    ) {
                        let _ = results.push(joined);
                    }
                }
            }
        }

        results
    }
}

impl<const TABLE_CAP: usize, const BUFFER_CAP: usize> Operator for JoinOp<TABLE_CAP, BUFFER_CAP> {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        match self.config.join_type {
            JoinType::Lookup => {
                if let Some(merged_value) = self.join_lookup(ctx.record) {
                    // Create enriched record
                    let enriched = Record::new(
                        ctx.record.event_id,
                        ctx.record.timestamp,
                        &ctx.record.key,
                        &merged_value,
                    )?;
                    ctx.emit(enriched)?;
                    Ok(ProcessResult::Continue)
                } else if self.config.emit_on_no_match {
                    // Left outer join: emit original record
                    ctx.emit(ctx.record.clone())?;
                    Ok(ProcessResult::Continue)
                } else {
                    // Inner join: filter out
                    Ok(ProcessResult::Filtered)
                }
            }
            JoinType::Inner | JoinType::LeftOuter => {
                let joined = self.join_stream(ctx.record);

                if joined.is_empty() {
                    if self.config.emit_on_no_match {
                        ctx.emit(ctx.record.clone())?;
                        Ok(ProcessResult::Continue)
                    } else {
                        Ok(ProcessResult::Filtered)
                    }
                } else {
                    for record in joined {
                        ctx.emit(record)?;
                    }
                    Ok(ProcessResult::Continue)
                }
            }
        }
    }

    fn on_watermark(&mut self, watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        self.watermark = watermark;
        self.evict_expired();
        Ok(heapless::Vec::new())
    }

    fn name(&self) -> &'static str {
        match self.config.join_type {
            JoinType::Inner => "inner_join",
            JoinType::LeftOuter => "left_outer_join",
            JoinType::Lookup => "lookup_join",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_record(id: u64, key: &[u8], value: &[u8]) -> Record {
        Record::new(
            EventId::new(id),
            Timestamp::from_millis(id),
            key,
            value,
        ).unwrap()
    }

    #[test]
    fn test_lookup_table() {
        let mut table: LookupTable<16, 32, 64> = LookupTable::new();

        table.put(b"key1", b"value1", Timestamp::ZERO).unwrap();
        table.put(b"key2", b"value2", Timestamp::ZERO).unwrap();

        assert_eq!(table.get(b"key1"), Some(b"value1".as_slice()));
        assert_eq!(table.get(b"key2"), Some(b"value2".as_slice()));
        assert_eq!(table.get(b"key3"), None);

        table.put(b"key1", b"updated", Timestamp::from_secs(1)).unwrap();
        assert_eq!(table.get(b"key1"), Some(b"updated".as_slice()));

        assert!(table.remove(b"key2"));
        assert_eq!(table.get(b"key2"), None);
    }

    #[test]
    fn test_lookup_join() {
        let mut join: JoinOp<16, 32> = JoinOp::lookup();

        // Populate lookup table
        join.update_table(b"device1", b"online", Timestamp::ZERO).unwrap();
        join.update_table(b"device2", b"offline", Timestamp::ZERO).unwrap();

        // Join with matching key
        let record = make_record(1, b"device1", b"100KB");
        let mut ctx = ProcessContext::new(&record, Timestamp::ZERO, 0);
        let result = join.process(&mut ctx).unwrap();

        assert_eq!(result, ProcessResult::Continue);
        let output = ctx.take_output();
        assert_eq!(output.len(), 1);
        assert!(output[0].value.as_slice().starts_with(b"100KB|online"));

        // Join with non-matching key (left outer join)
        let record2 = make_record(2, b"device3", b"200KB");
        let mut ctx2 = ProcessContext::new(&record2, Timestamp::ZERO, 0);
        let result2 = join.process(&mut ctx2).unwrap();

        assert_eq!(result2, ProcessResult::Continue);
        let output2 = ctx2.take_output();
        assert_eq!(output2.len(), 1);
        assert_eq!(output2[0].value.as_slice(), b"200KB");
    }

    #[test]
    fn test_stream_stream_join() {
        let mut join: JoinOp<16, 32> = JoinOp::inner(Duration::from_secs(10));

        // Add right side records
        join.add_right(make_record(1000, b"key1", b"right1")).unwrap();
        join.add_right(make_record(5000, b"key1", b"right2")).unwrap();

        // Join left record
        let left = make_record(3000, b"key1", b"left");
        let mut ctx = ProcessContext::new(&left, Timestamp::ZERO, 0);
        let result = join.process(&mut ctx).unwrap();

        assert_eq!(result, ProcessResult::Continue);
        let output = ctx.take_output();
        assert_eq!(output.len(), 2); // Matches both right records

        // Left record with no match
        let left2 = make_record(3000, b"key2", b"left2");
        let mut ctx2 = ProcessContext::new(&left2, Timestamp::ZERO, 0);
        let result2 = join.process(&mut ctx2).unwrap();

        assert_eq!(result2, ProcessResult::Filtered);
    }

    #[test]
    fn test_join_eviction() {
        let mut join: JoinOp<16, 32> = JoinOp::inner(Duration::from_secs(5));

        // Add right side record
        join.add_right(make_record(1000, b"key1", b"right")).unwrap();

        // Advance watermark past window
        join.on_watermark(Timestamp::from_millis(7000)).unwrap();

        // Old record should be evicted
        assert!(join.right_buffer.is_empty());
    }
}
