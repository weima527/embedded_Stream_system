//! Stream Operators - Building blocks for stream processing.
//!
//! This module provides various operators for transforming and analyzing
//! streaming data:
//!
//! - **Source/Sink**: Data ingestion and output
//! - **Filter/Map**: Record transformation
//! - **Window**: Time-based grouping
//! - **Join**: Combining streams

mod window;
mod join;
mod basic;

pub use window::{WindowOp, WindowConfig, WindowType, WindowState, WindowTrigger};
pub use join::{JoinOp, JoinConfig, JoinType, LookupTable};
pub use basic::{FilterOp, MapOp, SourceOp, SinkOp};

use crate::error::Result;
use crate::types::{ProcessResult, Timestamp};
use crate::pipeline::{Record, OperatorId};
use crate::pipeline::executor::{Operator, ProcessContext};

/// Operator context for accessing state and emitting records.
pub struct OperatorContext<'a> {
    /// Current operator ID.
    pub operator_id: OperatorId,
    /// Current watermark.
    pub watermark: Timestamp,
    /// Input record.
    pub record: &'a Record,
}

impl<'a> OperatorContext<'a> {
    /// Create a new operator context.
    pub fn new(operator_id: OperatorId, watermark: Timestamp, record: &'a Record) -> Self {
        Self {
            operator_id,
            watermark,
            record,
        }
    }
}

/// A no-op operator for testing and placeholders.
pub struct NoOp;

impl Operator for NoOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        ctx.emit(ctx.record.clone())?;
        Ok(ProcessResult::Continue)
    }

    fn name(&self) -> &'static str {
        "noop"
    }
}

/// Operator that logs records (for debugging).
pub struct LogOp {
    /// Log prefix.
    pub prefix: &'static str,
    /// Counter for logged records.
    count: u64,
}

impl LogOp {
    /// Create a new log operator.
    pub const fn new(prefix: &'static str) -> Self {
        Self { prefix, count: 0 }
    }

    /// Get the number of logged records.
    pub fn count(&self) -> u64 {
        self.count
    }
}

impl Operator for LogOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        self.count += 1;

        #[cfg(feature = "defmt-logging")]
        defmt::info!(
            "{}: event_id={}, timestamp={}, key_len={}, value_len={}",
            self.prefix,
            ctx.record.event_id.0,
            ctx.record.timestamp.0,
            ctx.record.key.len(),
            ctx.record.value.len()
        );

        ctx.emit(ctx.record.clone())?;
        Ok(ProcessResult::Continue)
    }

    fn name(&self) -> &'static str {
        "log"
    }
}

/// Operator that drops all records.
pub struct BlackholeOp {
    /// Counter for dropped records.
    count: u64,
}

impl BlackholeOp {
    /// Create a new blackhole operator.
    pub const fn new() -> Self {
        Self { count: 0 }
    }

    /// Get the number of dropped records.
    pub fn count(&self) -> u64 {
        self.count
    }
}

impl Default for BlackholeOp {
    fn default() -> Self {
        Self::new()
    }
}

impl Operator for BlackholeOp {
    fn process(&mut self, _ctx: &mut ProcessContext) -> Result<ProcessResult> {
        self.count += 1;
        Ok(ProcessResult::Filtered)
    }

    fn name(&self) -> &'static str {
        "blackhole"
    }
}

/// Operator that counts records.
pub struct CounterOp {
    /// Total count.
    count: u64,
    /// Window count (reset on watermark).
    window_count: u64,
    /// Last watermark.
    last_watermark: Timestamp,
}

impl CounterOp {
    /// Create a new counter operator.
    pub const fn new() -> Self {
        Self {
            count: 0,
            window_count: 0,
            last_watermark: Timestamp::ZERO,
        }
    }

    /// Get the total count.
    pub fn total(&self) -> u64 {
        self.count
    }

    /// Get the current window count.
    pub fn window_count(&self) -> u64 {
        self.window_count
    }
}

impl Default for CounterOp {
    fn default() -> Self {
        Self::new()
    }
}

impl Operator for CounterOp {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        self.count += 1;
        self.window_count += 1;
        ctx.emit(ctx.record.clone())?;
        Ok(ProcessResult::Continue)
    }

    fn on_watermark(&mut self, watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        if watermark.0 > self.last_watermark.0 {
            self.window_count = 0;
            self.last_watermark = watermark;
        }
        Ok(heapless::Vec::new())
    }

    fn name(&self) -> &'static str {
        "counter"
    }
}

/// Batch operator that collects records and emits them in batches.
pub struct BatchOp<const SIZE: usize = 16> {
    /// Buffered records.
    buffer: heapless::Vec<Record, SIZE>,
    /// Maximum batch size.
    max_size: usize,
    /// Timeout for incomplete batches (ms).
    timeout_ms: u64,
    /// First record timestamp in current batch.
    batch_start: Timestamp,
}

impl<const SIZE: usize> BatchOp<SIZE> {
    /// Create a new batch operator.
    pub fn new(max_size: usize, timeout_ms: u64) -> Self {
        Self {
            buffer: heapless::Vec::new(),
            max_size: max_size.min(SIZE),
            timeout_ms,
            batch_start: Timestamp::ZERO,
        }
    }

    /// Get the current batch size.
    pub fn current_size(&self) -> usize {
        self.buffer.len()
    }

    /// Flush the current batch.
    fn flush(&mut self) -> heapless::Vec<Record, SIZE> {
        let batch = core::mem::take(&mut self.buffer);
        self.batch_start = Timestamp::ZERO;
        batch
    }
}

impl<const SIZE: usize> Operator for BatchOp<SIZE> {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        // Record batch start time
        if self.buffer.is_empty() {
            self.batch_start = ctx.record.timestamp;
        }

        // Add to buffer
        let _ = self.buffer.push(ctx.record.clone());

        // Check if batch is full
        if self.buffer.len() >= self.max_size {
            // Emit all records in batch
            for record in self.flush() {
                ctx.emit(record)?;
            }
            return Ok(ProcessResult::Ready);
        }

        Ok(ProcessResult::Buffered)
    }

    fn on_watermark(&mut self, watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        // Check for timeout
        if !self.buffer.is_empty() && self.batch_start.0 > 0 {
            if watermark.0.saturating_sub(self.batch_start.0) >= self.timeout_ms {
                // Timeout, emit partial batch
                let batch = self.flush();
                let mut result = heapless::Vec::new();
                for record in batch {
                    let _ = result.push(record);
                }
                return Ok(result);
            }
        }
        Ok(heapless::Vec::new())
    }

    fn name(&self) -> &'static str {
        "batch"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::EventId;

    fn make_record(id: u64, value: &[u8]) -> Record {
        Record::new(
            EventId::new(id),
            Timestamp::from_secs(id),
            b"key",
            value,
        ).unwrap()
    }

    #[test]
    fn test_counter_op() {
        let mut counter = CounterOp::new();
        let record = make_record(1, b"test");

        let mut ctx = ProcessContext::new(&record, Timestamp::ZERO, 0);
        counter.process(&mut ctx).unwrap();

        assert_eq!(counter.total(), 1);
        assert_eq!(counter.window_count(), 1);

        // Advance watermark
        counter.on_watermark(Timestamp::from_secs(10)).unwrap();
        assert_eq!(counter.window_count(), 0);
    }

    #[test]
    fn test_batch_op() {
        let mut batch: BatchOp<4> = BatchOp::new(3, 1000);

        let r1 = make_record(1, b"a");
        let r2 = make_record(2, b"b");
        let r3 = make_record(3, b"c");

        let mut ctx1 = ProcessContext::new(&r1, Timestamp::ZERO, 0);
        let result1 = batch.process(&mut ctx1).unwrap();
        assert_eq!(result1, ProcessResult::Buffered);

        let mut ctx2 = ProcessContext::new(&r2, Timestamp::ZERO, 0);
        batch.process(&mut ctx2).unwrap();

        let mut ctx3 = ProcessContext::new(&r3, Timestamp::ZERO, 0);
        let result3 = batch.process(&mut ctx3).unwrap();
        assert_eq!(result3, ProcessResult::Ready);
        assert_eq!(batch.current_size(), 0);
    }
}
