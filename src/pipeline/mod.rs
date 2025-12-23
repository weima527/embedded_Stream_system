//! Pipeline - DAG-based stream processing execution engine.
//!
//! The pipeline module provides the core execution engine for stream processing.
//! It manages the lifecycle of operators and handles data flow between them.
//!
//! ## Architecture
//!
//! ```text
//! ┌──────────────────────────────────────────────────────────────┐
//! │                        Pipeline                              │
//! │  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐  │
//! │  │ Source  │───▶│ Filter  │───▶│ Window  │───▶│  Sink   │  │
//! │  └─────────┘    └─────────┘    └─────────┘    └─────────┘  │
//! │       │              │              │              │        │
//! │       └──────────────┴──────────────┴──────────────┘        │
//! │                            │                                 │
//! │                    ┌───────▼───────┐                        │
//! │                    │ State Store   │                        │
//! │                    └───────────────┘                        │
//! └──────────────────────────────────────────────────────────────┘
//! ```

mod executor;
mod builder;

pub use executor::PipelineExecutor;
pub use builder::PipelineBuilder;

use crate::error::{Error, Result};
use crate::types::{EventId, Timestamp, Offset, ProcessResult};
use crate::config::MAX_PIPELINE_OPERATORS;

/// Pipeline identifier.
pub type PipelineId = u16;

/// Operator identifier within a pipeline.
pub type OperatorId = u8;

/// Pipeline configuration.
#[derive(Debug, Clone, Copy)]
pub struct PipelineConfig {
    /// Pipeline identifier.
    pub id: PipelineId,
    /// Maximum number of events to process in one batch.
    pub batch_size: usize,
    /// Processing timeout in milliseconds.
    pub timeout_ms: u64,
    /// Whether to enable checkpointing.
    pub checkpoint_enabled: bool,
    /// Checkpoint interval in milliseconds.
    pub checkpoint_interval_ms: u64,
}

impl PipelineConfig {
    /// Create a new pipeline configuration.
    pub const fn new(id: PipelineId) -> Self {
        Self {
            id,
            batch_size: 16,
            timeout_ms: 1000,
            checkpoint_enabled: true,
            checkpoint_interval_ms: 5000,
        }
    }

    /// Set the batch size.
    pub const fn with_batch_size(mut self, size: usize) -> Self {
        self.batch_size = size;
        self
    }

    /// Set the timeout.
    pub const fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = timeout_ms;
        self
    }
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Pipeline state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PipelineState {
    /// Pipeline is created but not started.
    Created,
    /// Pipeline is running.
    Running,
    /// Pipeline is paused.
    Paused,
    /// Pipeline is stopped.
    Stopped,
    /// Pipeline encountered an error.
    Error,
}

/// A data record flowing through the pipeline.
#[derive(Debug, Clone)]
pub struct Record {
    /// Event identifier.
    pub event_id: EventId,
    /// Event timestamp.
    pub timestamp: Timestamp,
    /// Record key (for partitioning/joining).
    pub key: heapless::Vec<u8, 64>,
    /// Record value/payload.
    pub value: heapless::Vec<u8, 256>,
    /// Source operator that produced this record.
    pub source_op: OperatorId,
    /// WAL offset for commit tracking.
    pub wal_offset: Offset,
}

impl Record {
    /// Create a new record.
    pub fn new(
        event_id: EventId,
        timestamp: Timestamp,
        key: &[u8],
        value: &[u8],
    ) -> Result<Self> {
        let mut key_vec = heapless::Vec::new();
        key_vec.extend_from_slice(key).map_err(|_| Error::KeyTooLarge)?;

        let mut value_vec = heapless::Vec::new();
        value_vec.extend_from_slice(value).map_err(|_| Error::ValueTooLarge)?;

        Ok(Self {
            event_id,
            timestamp,
            key: key_vec,
            value: value_vec,
            source_op: 0,
            wal_offset: Offset::ZERO,
        })
    }

    /// Create a record with WAL offset.
    pub fn with_offset(mut self, offset: Offset) -> Self {
        self.wal_offset = offset;
        self
    }

    /// Set the source operator.
    pub fn with_source(mut self, op: OperatorId) -> Self {
        self.source_op = op;
        self
    }
}

/// Operator connection in the DAG.
#[derive(Debug, Clone, Copy)]
pub struct OperatorLink {
    /// Source operator ID.
    pub from: OperatorId,
    /// Target operator ID.
    pub to: OperatorId,
}

/// Pipeline definition.
pub struct Pipeline {
    /// Pipeline configuration.
    config: PipelineConfig,
    /// Current state.
    state: PipelineState,
    /// Operator connections (DAG edges).
    links: heapless::Vec<OperatorLink, 32>,
    /// Number of operators.
    operator_count: usize,
    /// Last processed event ID.
    last_event_id: EventId,
    /// Last committed offset.
    last_commit_offset: Offset,
    /// Current watermark.
    watermark: Timestamp,
}

impl Pipeline {
    /// Create a new pipeline.
    pub fn new(config: PipelineConfig) -> Self {
        Self {
            config,
            state: PipelineState::Created,
            links: heapless::Vec::new(),
            operator_count: 0,
            last_event_id: EventId::FIRST,
            last_commit_offset: Offset::ZERO,
            watermark: Timestamp::ZERO,
        }
    }

    /// Get the pipeline ID.
    pub fn id(&self) -> PipelineId {
        self.config.id
    }

    /// Get the current state.
    pub fn state(&self) -> PipelineState {
        self.state
    }

    /// Add an operator to the pipeline.
    pub fn add_operator(&mut self) -> Result<OperatorId> {
        if self.operator_count >= MAX_PIPELINE_OPERATORS {
            return Err(Error::TooManyOperators);
        }

        let id = self.operator_count as OperatorId;
        self.operator_count += 1;
        Ok(id)
    }

    /// Link two operators.
    pub fn link(&mut self, from: OperatorId, to: OperatorId) -> Result<()> {
        if from as usize >= self.operator_count || to as usize >= self.operator_count {
            return Err(Error::OperatorNotFound);
        }

        self.links.push(OperatorLink { from, to })
            .map_err(|_| Error::TooManyOperators)?;

        Ok(())
    }

    /// Start the pipeline.
    pub fn start(&mut self) -> Result<()> {
        match self.state {
            PipelineState::Created | PipelineState::Stopped | PipelineState::Paused => {
                self.state = PipelineState::Running;
                Ok(())
            }
            PipelineState::Running => Ok(()), // Already running
            PipelineState::Error => Err(Error::PipelineNotRunning),
        }
    }

    /// Pause the pipeline.
    pub fn pause(&mut self) -> Result<()> {
        if self.state == PipelineState::Running {
            self.state = PipelineState::Paused;
        }
        Ok(())
    }

    /// Stop the pipeline.
    pub fn stop(&mut self) -> Result<()> {
        self.state = PipelineState::Stopped;
        Ok(())
    }

    /// Update the watermark.
    pub fn advance_watermark(&mut self, new_watermark: Timestamp) {
        if new_watermark.0 > self.watermark.0 {
            self.watermark = new_watermark;
        }
    }

    /// Get the current watermark.
    pub fn watermark(&self) -> Timestamp {
        self.watermark
    }

    /// Get the configuration.
    pub fn config(&self) -> &PipelineConfig {
        &self.config
    }

    /// Get the last committed offset.
    pub fn last_commit_offset(&self) -> Offset {
        self.last_commit_offset
    }

    /// Update the commit offset.
    pub fn commit(&mut self, offset: Offset) {
        self.last_commit_offset = offset;
    }

    /// Get the operator links.
    pub fn links(&self) -> &[OperatorLink] {
        &self.links
    }

    /// Get the number of operators.
    pub fn operator_count(&self) -> usize {
        self.operator_count
    }
}

/// Pipeline metrics.
#[derive(Debug, Clone, Copy, Default)]
pub struct PipelineMetrics {
    /// Total events processed.
    pub events_processed: u64,
    /// Total events filtered out.
    pub events_filtered: u64,
    /// Total processing errors.
    pub processing_errors: u64,
    /// Average processing latency (microseconds).
    pub avg_latency_us: u32,
    /// Maximum processing latency (microseconds).
    pub max_latency_us: u32,
    /// Current throughput (events/second).
    pub throughput: u32,
    /// Last watermark value.
    pub watermark: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pipeline_creation() {
        let config = PipelineConfig::new(1);
        let pipeline = Pipeline::new(config);

        assert_eq!(pipeline.id(), 1);
        assert_eq!(pipeline.state(), PipelineState::Created);
    }

    #[test]
    fn test_pipeline_operators() {
        let config = PipelineConfig::new(1);
        let mut pipeline = Pipeline::new(config);

        let op1 = pipeline.add_operator().unwrap();
        let op2 = pipeline.add_operator().unwrap();
        let op3 = pipeline.add_operator().unwrap();

        assert_eq!(op1, 0);
        assert_eq!(op2, 1);
        assert_eq!(op3, 2);

        pipeline.link(op1, op2).unwrap();
        pipeline.link(op2, op3).unwrap();

        assert_eq!(pipeline.links().len(), 2);
    }

    #[test]
    fn test_pipeline_lifecycle() {
        let config = PipelineConfig::new(1);
        let mut pipeline = Pipeline::new(config);

        assert_eq!(pipeline.state(), PipelineState::Created);

        pipeline.start().unwrap();
        assert_eq!(pipeline.state(), PipelineState::Running);

        pipeline.pause().unwrap();
        assert_eq!(pipeline.state(), PipelineState::Paused);

        pipeline.start().unwrap();
        assert_eq!(pipeline.state(), PipelineState::Running);

        pipeline.stop().unwrap();
        assert_eq!(pipeline.state(), PipelineState::Stopped);
    }

    #[test]
    fn test_record_creation() {
        let record = Record::new(
            EventId::new(1),
            Timestamp::from_secs(100),
            b"key1",
            b"value1",
        ).unwrap();

        assert_eq!(record.key.as_slice(), b"key1");
        assert_eq!(record.value.as_slice(), b"value1");
    }
}
