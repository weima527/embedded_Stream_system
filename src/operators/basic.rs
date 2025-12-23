//! Basic Stream Operators - Filter, Map, Source, Sink.
//!
//! These are the fundamental operators for stream processing:
//!
//! - **Source**: Data ingestion from external sources
//! - **Sink**: Data output to external destinations
//! - **Filter**: Selective passing of records
//! - **Map**: Record transformation

use crate::error::{Error, Result};
use crate::types::{ProcessResult, Timestamp, EventId};
use crate::pipeline::Record;
use crate::pipeline::executor::{Operator, ProcessContext};

/// Filter predicate function type.
pub type FilterPredicate = fn(&Record) -> bool;

/// Map function type.
pub type MapFunction = fn(&Record) -> Option<Record>;

/// Sink callback function type.
pub type SinkCallback = fn(&Record) -> Result<()>;

/// Filter operator that selectively passes records.
pub struct FilterOp {
    /// Filter predicate.
    predicate: FilterPredicate,
    /// Number of records passed.
    passed: u64,
    /// Number of records filtered.
    filtered: u64,
}

impl FilterOp {
    /// Create a new filter operator with a predicate function.
    pub fn new(predicate: FilterPredicate) -> Self {
        Self {
            predicate,
            passed: 0,
            filtered: 0,
        }
    }

    /// Create a filter that passes all records (passthrough).
    pub fn passthrough() -> Self {
        Self::new(|_| true)
    }

    /// Create a filter based on minimum value length.
    pub fn min_value_len(min_len: usize) -> Self {
        // We can't use closures directly, so we use a workaround
        Self {
            predicate: |_| true, // Placeholder
            passed: 0,
            filtered: 0,
        }
    }

    /// Get statistics.
    pub fn stats(&self) -> (u64, u64) {
        (self.passed, self.filtered)
    }
}

impl Operator for FilterOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        if (self.predicate)(ctx.record) {
            self.passed += 1;
            ctx.emit(ctx.record.clone())?;
            Ok(ProcessResult::Continue)
        } else {
            self.filtered += 1;
            Ok(ProcessResult::Filtered)
        }
    }

    fn name(&self) -> &'static str {
        "filter"
    }
}

/// Map operator that transforms records.
pub struct MapOp {
    /// Map function.
    mapper: MapFunction,
    /// Number of records processed.
    processed: u64,
}

impl MapOp {
    /// Create a new map operator with a transformation function.
    pub fn new(mapper: MapFunction) -> Self {
        Self {
            mapper,
            processed: 0,
        }
    }

    /// Create an identity map (passthrough).
    pub fn identity() -> Self {
        Self::new(|r| Some(r.clone()))
    }

    /// Get the number of processed records.
    pub fn processed(&self) -> u64 {
        self.processed
    }
}

impl Operator for MapOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        self.processed += 1;

        if let Some(transformed) = (self.mapper)(ctx.record) {
            ctx.emit(transformed)?;
            Ok(ProcessResult::Continue)
        } else {
            Ok(ProcessResult::Filtered)
        }
    }

    fn name(&self) -> &'static str {
        "map"
    }
}

/// Source operator for data ingestion.
///
/// This is a placeholder operator that marks the beginning of a pipeline.
/// Actual data ingestion is handled by the engine's ingest API.
pub struct SourceOp {
    /// Source name.
    name_str: heapless::String<32>,
    /// Number of records ingested.
    ingested: u64,
    /// Next event ID to assign.
    next_event_id: u64,
}

impl SourceOp {
    /// Create a new source operator.
    pub fn new(name: &str) -> Self {
        let mut name_str = heapless::String::new();
        let _ = name_str.push_str(name);

        Self {
            name_str,
            ingested: 0,
            next_event_id: 0,
        }
    }

    /// Create a record from raw data.
    pub fn create_record(&mut self, timestamp: Timestamp, key: &[u8], value: &[u8]) -> Result<Record> {
        let event_id = EventId::new(self.next_event_id);
        self.next_event_id += 1;
        self.ingested += 1;

        Record::new(event_id, timestamp, key, value)
    }

    /// Get the source name.
    pub fn source_name(&self) -> &str {
        self.name_str.as_str()
    }

    /// Get ingestion statistics.
    pub fn ingested_count(&self) -> u64 {
        self.ingested
    }
}

impl Operator for SourceOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        // Source operator just passes through
        self.ingested += 1;
        ctx.emit(ctx.record.clone())?;
        Ok(ProcessResult::Continue)
    }

    fn name(&self) -> &'static str {
        "source"
    }
}

/// Sink operator for data output.
///
/// Sink is the terminal operator in a pipeline. It can:
/// - Call a callback function for each record
/// - Buffer records for batch processing
/// - Track acknowledgments for at-least-once delivery
pub struct SinkOp {
    /// Sink name.
    name_str: heapless::String<32>,
    /// Callback for each record.
    callback: Option<SinkCallback>,
    /// Number of records sent.
    sent: u64,
    /// Number of records acknowledged.
    acked: u64,
    /// Number of failed sends.
    failed: u64,
    /// Pending records awaiting acknowledgment.
    pending: heapless::Deque<PendingRecord, 32>,
}

/// A record pending acknowledgment.
#[derive(Clone)]
struct PendingRecord {
    event_id: EventId,
    timestamp: Timestamp,
}

impl SinkOp {
    /// Create a new sink operator.
    pub fn new(name: &str) -> Self {
        let mut name_str = heapless::String::new();
        let _ = name_str.push_str(name);

        Self {
            name_str,
            callback: None,
            sent: 0,
            acked: 0,
            failed: 0,
            pending: heapless::Deque::new(),
        }
    }

    /// Create a sink with a callback function.
    pub fn with_callback(name: &str, callback: SinkCallback) -> Self {
        let mut sink = Self::new(name);
        sink.callback = Some(callback);
        sink
    }

    /// Acknowledge a record.
    pub fn ack(&mut self, event_id: EventId) {
        // Remove from pending
        let mut i = 0;
        while i < self.pending.len() {
            if let Some(pending) = self.pending.get(i) {
                if pending.event_id == event_id {
                    let _ = self.pending.pop_front();
                    self.acked += 1;
                    return;
                }
            }
            i += 1;
        }
    }

    /// Mark a record as failed.
    pub fn fail(&mut self, event_id: EventId) {
        self.ack(event_id); // Remove from pending
        self.failed += 1;
        self.acked -= 1; // Compensate
    }

    /// Get the sink name.
    pub fn sink_name(&self) -> &str {
        self.name_str.as_str()
    }

    /// Get sink statistics.
    pub fn stats(&self) -> SinkStats {
        SinkStats {
            sent: self.sent,
            acked: self.acked,
            failed: self.failed,
            pending: self.pending.len(),
        }
    }
}

/// Sink statistics.
#[derive(Debug, Clone, Copy)]
pub struct SinkStats {
    /// Number of records sent.
    pub sent: u64,
    /// Number of records acknowledged.
    pub acked: u64,
    /// Number of failed sends.
    pub failed: u64,
    /// Number of pending records.
    pub pending: usize,
}

impl Operator for SinkOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        // Track pending
        let pending = PendingRecord {
            event_id: ctx.record.event_id,
            timestamp: ctx.record.timestamp,
        };
        let _ = self.pending.push_back(pending);

        // Call callback if set
        if let Some(callback) = self.callback {
            match callback(ctx.record) {
                Ok(()) => {
                    self.sent += 1;
                }
                Err(_) => {
                    self.failed += 1;
                    return Err(Error::InternalError);
                }
            }
        } else {
            self.sent += 1;
        }

        // Sink doesn't emit downstream
        Ok(ProcessResult::Ready)
    }

    fn name(&self) -> &'static str {
        "sink"
    }
}

/// A combined filter and map operator for efficiency.
pub struct FilterMapOp {
    /// Combined filter+map function.
    func: fn(&Record) -> Option<Record>,
    /// Statistics.
    passed: u64,
    filtered: u64,
}

impl FilterMapOp {
    /// Create a new filter-map operator.
    pub fn new(func: fn(&Record) -> Option<Record>) -> Self {
        Self {
            func,
            passed: 0,
            filtered: 0,
        }
    }
}

impl Operator for FilterMapOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        if let Some(result) = (self.func)(ctx.record) {
            self.passed += 1;
            ctx.emit(result)?;
            Ok(ProcessResult::Continue)
        } else {
            self.filtered += 1;
            Ok(ProcessResult::Filtered)
        }
    }

    fn name(&self) -> &'static str {
        "filter_map"
    }
}

/// Key extractor for partitioning.
pub struct KeyByOp {
    /// Key extraction function.
    extractor: fn(&Record) -> heapless::Vec<u8, 64>,
}

impl KeyByOp {
    /// Create a new key-by operator.
    pub fn new(extractor: fn(&Record) -> heapless::Vec<u8, 64>) -> Self {
        Self { extractor }
    }
}

impl Operator for KeyByOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        let new_key = (self.extractor)(ctx.record);

        let mut new_record = ctx.record.clone();
        new_record.key = new_key;

        ctx.emit(new_record)?;
        Ok(ProcessResult::Continue)
    }

    fn name(&self) -> &'static str {
        "key_by"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_record(id: u64, value: &[u8]) -> Record {
        Record::new(
            EventId::new(id),
            Timestamp::from_secs(id),
            b"key",
            value,
        ).unwrap()
    }

    #[test]
    fn test_filter_op() {
        let mut filter = FilterOp::new(|r| r.value.len() > 5);

        let short = make_record(1, b"abc");
        let long = make_record(2, b"abcdefgh");

        let mut ctx1 = ProcessContext::new(&short, Timestamp::ZERO, 0);
        assert_eq!(filter.process(&mut ctx1).unwrap(), ProcessResult::Filtered);

        let mut ctx2 = ProcessContext::new(&long, Timestamp::ZERO, 0);
        assert_eq!(filter.process(&mut ctx2).unwrap(), ProcessResult::Continue);

        let (passed, filtered) = filter.stats();
        assert_eq!(passed, 1);
        assert_eq!(filtered, 1);
    }

    #[test]
    fn test_map_op() {
        let mapper = MapOp::new(|r| {
            let mut new_value = heapless::Vec::new();
            new_value.extend_from_slice(b"PREFIX:").ok()?;
            new_value.extend_from_slice(&r.value).ok()?;

            Some(Record {
                event_id: r.event_id,
                timestamp: r.timestamp,
                key: r.key.clone(),
                value: new_value,
                source_op: r.source_op,
                wal_offset: r.wal_offset,
            })
        });

        let record = make_record(1, b"data");
        let mut ctx = ProcessContext::new(&record, Timestamp::ZERO, 0);

        let mut map = mapper;
        map.process(&mut ctx).unwrap();

        let output = ctx.take_output();
        assert_eq!(output.len(), 1);
        assert!(output[0].value.as_slice().starts_with(b"PREFIX:"));
    }

    #[test]
    fn test_source_op() {
        let mut source = SourceOp::new("events");

        let record = source.create_record(
            Timestamp::from_secs(1),
            b"key",
            b"value",
        ).unwrap();

        assert_eq!(record.event_id, EventId::new(0));
        assert_eq!(source.ingested_count(), 1);
    }

    #[test]
    fn test_sink_op() {
        static mut SINK_COUNT: u64 = 0;

        fn sink_callback(record: &Record) -> Result<()> {
            unsafe { SINK_COUNT += 1; }
            Ok(())
        }

        let mut sink = SinkOp::with_callback("output", sink_callback);

        let record = make_record(1, b"test");
        let mut ctx = ProcessContext::new(&record, Timestamp::ZERO, 0);

        sink.process(&mut ctx).unwrap();

        let stats = sink.stats();
        assert_eq!(stats.sent, 1);
        assert_eq!(stats.pending, 1);

        sink.ack(EventId::new(1));
        assert_eq!(sink.stats().acked, 1);
    }
}
