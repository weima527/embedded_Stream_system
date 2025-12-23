//! Pipeline builder for fluent API construction.

use crate::error::{Error, Result};
use crate::types::Duration;
use super::{Pipeline, PipelineConfig, PipelineId, OperatorId};

/// Builder for constructing pipelines with a fluent API.
pub struct PipelineBuilder {
    /// Pipeline configuration.
    config: PipelineConfig,
    /// Operator definitions.
    operators: heapless::Vec<OperatorDef, 16>,
    /// Operator links.
    links: heapless::Vec<(OperatorId, OperatorId), 32>,
}

/// Definition of an operator in the pipeline.
#[derive(Debug, Clone)]
pub struct OperatorDef {
    /// Operator ID.
    pub id: OperatorId,
    /// Operator type.
    pub op_type: OperatorType,
    /// Operator name.
    pub name: heapless::String<32>,
}

/// Type of operator.
#[derive(Debug, Clone)]
pub enum OperatorType {
    /// Source operator (data ingestion).
    Source {
        /// Source name/identifier.
        source_name: heapless::String<32>,
    },
    /// Sink operator (data output).
    Sink {
        /// Sink name/identifier.
        sink_name: heapless::String<32>,
    },
    /// Filter operator.
    Filter,
    /// Map/Transform operator.
    Map,
    /// Window operator.
    Window {
        /// Window type.
        window_type: WindowType,
        /// Window size in milliseconds.
        size_ms: u64,
        /// Slide interval in milliseconds (for sliding windows).
        slide_ms: u64,
    },
    /// Join operator.
    Join {
        /// Join type.
        join_type: JoinType,
        /// Right side table/stream name.
        right_side: heapless::String<32>,
        /// Join key field.
        key_field: heapless::String<32>,
    },
    /// Aggregate operator.
    Aggregate {
        /// Aggregation function.
        function: AggregateFunction,
    },
}

/// Window type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowType {
    /// Tumbling window (non-overlapping).
    Tumbling,
    /// Sliding window (overlapping).
    Sliding,
    /// Session window (gap-based).
    Session,
}

/// Join type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// Inner join.
    Inner,
    /// Left outer join.
    LeftOuter,
    /// Lookup join (against a table).
    Lookup,
}

/// Aggregation function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFunction {
    /// Count of events.
    Count,
    /// Sum of values.
    Sum,
    /// Average of values.
    Avg,
    /// Minimum value.
    Min,
    /// Maximum value.
    Max,
}

impl PipelineBuilder {
    /// Create a new pipeline builder.
    pub fn new(id: PipelineId) -> Self {
        Self {
            config: PipelineConfig::new(id),
            operators: heapless::Vec::new(),
            links: heapless::Vec::new(),
        }
    }

    /// Set the batch size.
    pub fn batch_size(mut self, size: usize) -> Self {
        self.config.batch_size = size;
        self
    }

    /// Set the processing timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.timeout_ms = timeout.as_millis();
        self
    }

    /// Enable checkpointing.
    pub fn checkpoint_interval(mut self, interval: Duration) -> Self {
        self.config.checkpoint_enabled = true;
        self.config.checkpoint_interval_ms = interval.as_millis();
        self
    }

    /// Add a source operator.
    pub fn source(mut self, name: &str) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut source_name = heapless::String::new();
        let _ = source_name.push_str(name);

        let def = OperatorDef {
            id,
            op_type: OperatorType::Source { source_name: source_name.clone() },
            name: source_name,
        };
        let _ = self.operators.push(def);
        self
    }

    /// Add a sink operator.
    pub fn sink(mut self, name: &str) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut sink_name = heapless::String::new();
        let _ = sink_name.push_str(name);

        let def = OperatorDef {
            id,
            op_type: OperatorType::Sink { sink_name: sink_name.clone() },
            name: sink_name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add a filter operator.
    pub fn filter(mut self) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut name = heapless::String::new();
        let _ = name.push_str("filter");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Filter,
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add a map operator.
    pub fn map(mut self) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut name = heapless::String::new();
        let _ = name.push_str("map");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Map,
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add a tumbling window operator.
    pub fn tumbling_window(mut self, size: Duration) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut name = heapless::String::new();
        let _ = name.push_str("tumbling_window");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Window {
                window_type: WindowType::Tumbling,
                size_ms: size.as_millis(),
                slide_ms: size.as_millis(),
            },
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add a sliding window operator.
    pub fn sliding_window(mut self, size: Duration, slide: Duration) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut name = heapless::String::new();
        let _ = name.push_str("sliding_window");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Window {
                window_type: WindowType::Sliding,
                size_ms: size.as_millis(),
                slide_ms: slide.as_millis(),
            },
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add a lookup join operator.
    pub fn join_lookup(mut self, table: &str, key_field: &str) -> Self {
        let id = self.operators.len() as OperatorId;

        let mut right_side = heapless::String::new();
        let _ = right_side.push_str(table);

        let mut key = heapless::String::new();
        let _ = key.push_str(key_field);

        let mut name = heapless::String::new();
        let _ = name.push_str("join_lookup");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Join {
                join_type: JoinType::Lookup,
                right_side,
                key_field: key,
            },
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Add an aggregate operator.
    pub fn aggregate(mut self, function: AggregateFunction) -> Self {
        let id = self.operators.len() as OperatorId;
        let mut name = heapless::String::new();
        let _ = name.push_str("aggregate");

        let def = OperatorDef {
            id,
            op_type: OperatorType::Aggregate { function },
            name,
        };

        // Auto-link to previous operator
        if !self.operators.is_empty() {
            let prev_id = (self.operators.len() - 1) as OperatorId;
            let _ = self.links.push((prev_id, id));
        }

        let _ = self.operators.push(def);
        self
    }

    /// Manually link two operators.
    pub fn link(mut self, from: OperatorId, to: OperatorId) -> Self {
        let _ = self.links.push((from, to));
        self
    }

    /// Build the pipeline.
    pub fn build(self) -> Result<(Pipeline, heapless::Vec<OperatorDef, 16>)> {
        if self.operators.is_empty() {
            return Err(Error::InvalidPipelineConfig);
        }

        let mut pipeline = Pipeline::new(self.config);

        // Add operators
        for _ in 0..self.operators.len() {
            pipeline.add_operator()?;
        }

        // Add links
        for (from, to) in self.links.iter() {
            pipeline.link(*from, *to)?;
        }

        Ok((pipeline, self.operators))
    }

    /// Get the operator definitions.
    pub fn operators(&self) -> &[OperatorDef] {
        &self.operators
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_builder_basic() {
        let (pipeline, ops) = PipelineBuilder::new(1)
            .source("traffic")
            .filter()
            .sink("alerts")
            .build()
            .unwrap();

        assert_eq!(pipeline.id(), 1);
        assert_eq!(ops.len(), 3);
        assert_eq!(pipeline.links().len(), 2);
    }

    #[test]
    fn test_builder_with_window() {
        let (pipeline, ops) = PipelineBuilder::new(1)
            .source("events")
            .sliding_window(Duration::from_secs(30), Duration::from_secs(10))
            .aggregate(AggregateFunction::Count)
            .sink("output")
            .build()
            .unwrap();

        assert_eq!(ops.len(), 4);

        match &ops[1].op_type {
            OperatorType::Window { window_type, size_ms, slide_ms } => {
                assert_eq!(*window_type, WindowType::Sliding);
                assert_eq!(*size_ms, 30000);
                assert_eq!(*slide_ms, 10000);
            }
            _ => panic!("Expected window operator"),
        }
    }

    #[test]
    fn test_builder_with_join() {
        let (_, ops) = PipelineBuilder::new(1)
            .source("traffic")
            .join_lookup("devices", "mac_addr")
            .sink("enriched")
            .build()
            .unwrap();

        match &ops[1].op_type {
            OperatorType::Join { join_type, right_side, key_field } => {
                assert_eq!(*join_type, JoinType::Lookup);
                assert_eq!(right_side.as_str(), "devices");
                assert_eq!(key_field.as_str(), "mac_addr");
            }
            _ => panic!("Expected join operator"),
        }
    }
}
