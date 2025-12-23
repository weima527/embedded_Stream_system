//! # MicroStream Engine (MSE)
//!
//! A zero-copy, no-GC, Flash-native embedded stream processing engine for RTOS environments.
//!
//! ## Features
//!
//! - **Zero-Copy Processing**: Uses FlatBuffers for direct binary access without deserialization
//! - **Flash-Native Storage**: WAL and state storage optimized for NOR/NAND Flash
//! - **At-Least-Once Semantics**: Guaranteed delivery through persistent WAL and offset tracking
//! - **Stream Operations**: Sliding/Tumbling windows, Hash Join, Filter, Map
//! - **Minimal Footprint**: Designed for RTOS with limited RAM (< 64KB typical)
//!
//! ## Architecture
//!
//! ```text
//! ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
//! │   Source    │───▶│   Window    │───▶│    Join     │
//! │  Operator   │    │   Manager   │    │  Operator   │
//! └─────────────┘    └─────────────┘    └─────────────┘
//!        │                  │                  │
//!        ▼                  ▼                  ▼
//! ┌─────────────────────────────────────────────────────┐
//! │              State Store (Flash KV)                 │
//! └─────────────────────────────────────────────────────┘
//!        │
//!        ▼
//! ┌─────────────────────────────────────────────────────┐
//! │           WAL (Write-Ahead Log on Flash)            │
//! └─────────────────────────────────────────────────────┘
//! ```
//!
//! ## Example
//!
//! ```ignore
//! use microstream::prelude::*;
//!
//! // Initialize engine with Flash storage
//! let mut engine = Engine::new(flash_storage)?;
//!
//! // Create a pipeline
//! let pipeline = Pipeline::builder()
//!     .source("traffic_events")
//!     .window(WindowConfig::sliding(Duration::secs(30), Duration::secs(10)))
//!     .join_lookup("device_table", |event| event.mac_addr)
//!     .filter(|event| event.traffic_bytes > 1_000_000)
//!     .sink(alert_handler)
//!     .build()?;
//!
//! // Ingest data
//! engine.ingest(&pipeline, raw_data)?;
//! ```

#![no_std]
#![cfg_attr(not(feature = "std"), no_main)]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]
#![allow(dead_code)] // During development

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "std")]
extern crate std;

// Core modules
pub mod error;
pub mod types;

// Hardware abstraction layer
pub mod hal;

// Write-Ahead Log for durability
pub mod wal;

// State storage (Flash-based KV store)
pub mod state;

// Ring buffer for hot data
pub mod buffer;

// Stream processing pipeline
pub mod pipeline;

// Stream operators
pub mod operators;

// C FFI for RTOS integration
#[cfg(feature = "alloc")]
pub mod ffi;

// Re-exports for convenient access
pub mod prelude {
    //! Convenient re-exports for common types and traits.

    pub use crate::error::{Error, Result};
    pub use crate::types::*;
    pub use crate::hal::{Flash, FlashStorage};
    pub use crate::wal::{Wal, WalConfig, WalEntry};
    pub use crate::state::{StateStore, StateConfig};
    pub use crate::buffer::RingBuffer;
    pub use crate::pipeline::{Pipeline, PipelineBuilder, PipelineConfig};
    pub use crate::operators::{
        Operator, OperatorContext,
        SourceOp, SinkOp, FilterOp, MapOp,
        WindowOp, WindowConfig, WindowType,
        JoinOp, JoinConfig, JoinType,
    };
}

/// Engine configuration constants
pub mod config {
    /// Default WAL segment size (4KB aligned for Flash)
    pub const DEFAULT_WAL_SEGMENT_SIZE: usize = 4096;

    /// Default state store memtable size
    pub const DEFAULT_MEMTABLE_SIZE: usize = 4096;

    /// Default ring buffer capacity (number of entries)
    pub const DEFAULT_RING_BUFFER_CAPACITY: usize = 256;

    /// Default window slide interval in milliseconds
    pub const DEFAULT_WINDOW_SLIDE_MS: u64 = 1000;

    /// Maximum number of operators in a pipeline
    pub const MAX_PIPELINE_OPERATORS: usize = 16;

    /// Maximum key size for state store
    pub const MAX_KEY_SIZE: usize = 64;

    /// Maximum value size for state store
    pub const MAX_VALUE_SIZE: usize = 256;

    /// CRC polynomial for data integrity
    pub const CRC_POLYNOMIAL: u32 = 0x04C11DB7;
}

/// Version information
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Library name
pub const NAME: &str = "MicroStream Engine";
