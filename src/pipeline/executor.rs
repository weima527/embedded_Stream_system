//! Pipeline executor for processing records through the operator DAG.

use crate::error::{Error, Result};
use crate::types::{ProcessResult, Timestamp, Offset};
use super::{Pipeline, PipelineState, Record, OperatorId, PipelineMetrics};

/// Context passed to operators during processing.
pub struct ProcessContext<'a> {
    /// Current record being processed.
    pub record: &'a Record,
    /// Pipeline watermark.
    pub watermark: Timestamp,
    /// Current operator ID.
    pub operator_id: OperatorId,
    /// Output buffer for emitted records.
    output: heapless::Vec<Record, 16>,
}

impl<'a> ProcessContext<'a> {
    /// Create a new process context.
    pub fn new(record: &'a Record, watermark: Timestamp, operator_id: OperatorId) -> Self {
        Self {
            record,
            watermark,
            operator_id,
            output: heapless::Vec::new(),
        }
    }

    /// Emit a record to downstream operators.
    pub fn emit(&mut self, record: Record) -> Result<()> {
        self.output.push(record).map_err(|_| Error::BufferFull)
    }

    /// Get emitted records.
    pub fn take_output(&mut self) -> heapless::Vec<Record, 16> {
        core::mem::take(&mut self.output)
    }
}

/// Operator trait that all stream operators must implement.
pub trait Operator {
    /// Process a single record.
    ///
    /// Returns the processing result indicating what happened to the record.
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult>;

    /// Called when the watermark advances.
    ///
    /// This allows time-based operators (like windows) to trigger.
    fn on_watermark(&mut self, _watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        Ok(heapless::Vec::new())
    }

    /// Called when the operator should checkpoint its state.
    fn checkpoint(&mut self) -> Result<()> {
        Ok(())
    }

    /// Restore operator state from checkpoint.
    fn restore(&mut self, _state: &[u8]) -> Result<()> {
        Ok(())
    }

    /// Get operator name for debugging.
    fn name(&self) -> &'static str {
        "unnamed"
    }
}

/// Pipeline executor that runs the operator DAG.
pub struct PipelineExecutor<const N: usize = 16> {
    /// Operators in execution order.
    operators: heapless::Vec<OperatorSlot, N>,
    /// Processing metrics.
    metrics: PipelineMetrics,
    /// Pending records to process.
    pending: heapless::Deque<Record, 64>,
    /// Last checkpoint time.
    last_checkpoint: Timestamp,
}

/// Slot for storing an operator (type-erased for no_std).
struct OperatorSlot {
    /// Operator ID.
    id: OperatorId,
    /// Next operators in the DAG.
    next: heapless::Vec<OperatorId, 4>,
    /// Whether this is a source operator.
    is_source: bool,
    /// Whether this is a sink operator.
    is_sink: bool,
}

impl<const N: usize> PipelineExecutor<N> {
    /// Create a new pipeline executor.
    pub fn new() -> Self {
        Self {
            operators: heapless::Vec::new(),
            metrics: PipelineMetrics::default(),
            pending: heapless::Deque::new(),
            last_checkpoint: Timestamp::ZERO,
        }
    }

    /// Register an operator.
    pub fn register_operator(&mut self, id: OperatorId, is_source: bool, is_sink: bool) -> Result<()> {
        let slot = OperatorSlot {
            id,
            next: heapless::Vec::new(),
            is_source,
            is_sink,
        };
        self.operators.push(slot).map_err(|_| Error::TooManyOperators)
    }

    /// Connect two operators.
    pub fn connect(&mut self, from: OperatorId, to: OperatorId) -> Result<()> {
        for slot in self.operators.iter_mut() {
            if slot.id == from {
                slot.next.push(to).map_err(|_| Error::TooManyOperators)?;
                return Ok(());
            }
        }
        Err(Error::OperatorNotFound)
    }

    /// Submit a record for processing.
    pub fn submit(&mut self, record: Record) -> Result<()> {
        self.pending.push_back(record).map_err(|_| Error::BufferFull)
    }

    /// Process pending records.
    ///
    /// This is the main execution loop. Call this from your RTOS task.
    pub fn process<O: Operator>(
        &mut self,
        pipeline: &mut Pipeline,
        operators: &mut [&mut O],
    ) -> Result<usize> {
        if pipeline.state() != PipelineState::Running {
            return Err(Error::PipelineNotRunning);
        }

        let mut processed = 0;
        let batch_size = pipeline.config().batch_size;

        while let Some(record) = self.pending.pop_front() {
            if processed >= batch_size {
                // Put back the record and return
                let _ = self.pending.push_front(record);
                break;
            }

            // Process through the DAG
            self.process_record(pipeline, operators, record)?;
            processed += 1;
        }

        self.metrics.events_processed += processed as u64;
        Ok(processed)
    }

    /// Process a single record through the operator chain.
    fn process_record<O: Operator>(
        &mut self,
        pipeline: &Pipeline,
        operators: &mut [&mut O],
        record: Record,
    ) -> Result<()> {
        // Start with source operators or first operator
        let mut current_records = heapless::Vec::<Record, 16>::new();
        current_records.push(record).map_err(|_| Error::BufferFull)?;

        // Process through each operator level
        for (idx, op) in operators.iter_mut().enumerate() {
            let mut next_records = heapless::Vec::<Record, 16>::new();

            for rec in current_records.iter() {
                let mut ctx = ProcessContext::new(rec, pipeline.watermark(), idx as OperatorId);

                match op.process(&mut ctx)? {
                    ProcessResult::Continue | ProcessResult::Ready => {
                        // Pass through or emit output
                        for out in ctx.take_output() {
                            next_records.push(out).map_err(|_| Error::BufferFull)?;
                        }
                        // If no explicit output, pass the input through
                        if next_records.is_empty() {
                            next_records.push(rec.clone()).map_err(|_| Error::BufferFull)?;
                        }
                    }
                    ProcessResult::Filtered => {
                        self.metrics.events_filtered += 1;
                        // Record is dropped
                    }
                    ProcessResult::Buffered => {
                        // Record is held by operator (e.g., window)
                    }
                    ProcessResult::NeedMoreData => {
                        // Operator needs more data
                    }
                }
            }

            current_records = next_records;
            if current_records.is_empty() {
                break;
            }
        }

        Ok(())
    }

    /// Advance the watermark and trigger time-based operators.
    pub fn advance_watermark<O: Operator>(
        &mut self,
        pipeline: &mut Pipeline,
        operators: &mut [&mut O],
        new_watermark: Timestamp,
    ) -> Result<()> {
        if new_watermark.0 <= pipeline.watermark().0 {
            return Ok(());
        }

        pipeline.advance_watermark(new_watermark);

        // Notify all operators
        for op in operators.iter_mut() {
            let triggered = op.on_watermark(new_watermark)?;
            for record in triggered {
                self.submit(record)?;
            }
        }

        Ok(())
    }

    /// Trigger a checkpoint.
    pub fn checkpoint<O: Operator>(
        &mut self,
        operators: &mut [&mut O],
        current_time: Timestamp,
    ) -> Result<()> {
        for op in operators.iter_mut() {
            op.checkpoint()?;
        }
        self.last_checkpoint = current_time;
        Ok(())
    }

    /// Get processing metrics.
    pub fn metrics(&self) -> &PipelineMetrics {
        &self.metrics
    }

    /// Get the number of pending records.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    /// Clear all pending records.
    pub fn clear_pending(&mut self) {
        self.pending.clear();
    }
}

impl<const N: usize> Default for PipelineExecutor<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::EventId;

    struct PassthroughOp;

    impl Operator for PassthroughOp {
        fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
            ctx.emit(ctx.record.clone())?;
            Ok(ProcessResult::Continue)
        }

        fn name(&self) -> &'static str {
            "passthrough"
        }
    }

    struct FilterOp {
        min_value_len: usize,
    }

    impl Operator for FilterOp {
        fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
            if ctx.record.value.len() >= self.min_value_len {
                ctx.emit(ctx.record.clone())?;
                Ok(ProcessResult::Continue)
            } else {
                Ok(ProcessResult::Filtered)
            }
        }

        fn name(&self) -> &'static str {
            "filter"
        }
    }

    #[test]
    fn test_executor_passthrough() {
        let config = super::super::PipelineConfig::new(1);
        let mut pipeline = super::super::Pipeline::new(config);
        pipeline.start().unwrap();

        let mut executor: PipelineExecutor<8> = PipelineExecutor::new();
        let mut op = PassthroughOp;

        let record = Record::new(
            EventId::new(1),
            Timestamp::from_secs(1),
            b"key",
            b"value",
        ).unwrap();

        executor.submit(record).unwrap();
        let processed = executor.process(&mut pipeline, &mut [&mut op]).unwrap();

        assert_eq!(processed, 1);
        assert_eq!(executor.metrics().events_processed, 1);
    }

    #[test]
    fn test_executor_filter() {
        let config = super::super::PipelineConfig::new(1);
        let mut pipeline = super::super::Pipeline::new(config);
        pipeline.start().unwrap();

        let mut executor: PipelineExecutor<8> = PipelineExecutor::new();
        let mut op = FilterOp { min_value_len: 10 };

        // Short value - should be filtered
        let record1 = Record::new(
            EventId::new(1),
            Timestamp::from_secs(1),
            b"key",
            b"short",
        ).unwrap();

        // Long value - should pass
        let record2 = Record::new(
            EventId::new(2),
            Timestamp::from_secs(2),
            b"key",
            b"this is a long value",
        ).unwrap();

        executor.submit(record1).unwrap();
        executor.submit(record2).unwrap();
        executor.process(&mut pipeline, &mut [&mut op]).unwrap();

        assert_eq!(executor.metrics().events_filtered, 1);
    }
}
