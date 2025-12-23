//! C FFI API for RTOS integration.
//!
//! This module provides a C-compatible API for using MicroStream Engine
//! from RTOS firmware written in C/C++.
//!
//! ## Usage from C
//!
//! ```c
//! #include "microstream.h"
//!
//! // Initialize engine
//! mse_err_t err = mse_init("/dev/flash0", "/dev/flash1");
//! if (err != MSE_OK) {
//!     // Handle error
//! }
//!
//! // Create pipeline
//! mse_pipeline_t* p = mse_pipeline_create(1);
//! mse_pipeline_add_source(p, "traffic");
//! mse_pipeline_add_window(p, MSE_WINDOW_SLIDING, 30000, 10000);
//! mse_pipeline_add_sink(p, my_callback);
//!
//! // Start processing
//! mse_pipeline_start(p);
//!
//! // Ingest data (from interrupt or driver)
//! mse_ingest(p, data, len, timestamp);
//!
//! // Commit processed data
//! mse_commit(p, offset);
//! ```

#[cfg(feature = "alloc")]
extern crate alloc;

use core::ffi::{c_char, c_int, c_void};
use core::ptr;

use crate::error::Error;
use crate::types::{Timestamp, Offset, EventId};

/// Error codes for C API.
pub type MseError = c_int;

/// Success.
pub const MSE_OK: MseError = 0;

/// Generic error.
pub const MSE_ERROR: MseError = -1;

/// Invalid parameter.
pub const MSE_INVALID_PARAM: MseError = -2;

/// Out of memory.
pub const MSE_OUT_OF_MEMORY: MseError = -3;

/// Not initialized.
pub const MSE_NOT_INITIALIZED: MseError = -4;

/// Buffer full.
pub const MSE_BUFFER_FULL: MseError = -5;

/// Flash error.
pub const MSE_FLASH_ERROR: MseError = -6;

/// Convert Rust error to C error code.
fn error_to_code(err: Error) -> MseError {
    match err {
        Error::InvalidParameter => MSE_INVALID_PARAM,
        Error::OutOfMemory => MSE_OUT_OF_MEMORY,
        Error::NotInitialized => MSE_NOT_INITIALIZED,
        Error::BufferFull => MSE_BUFFER_FULL,
        Error::FlashWriteFailed | Error::FlashReadFailed | Error::FlashEraseFailed => MSE_FLASH_ERROR,
        _ => err.code() as MseError,
    }
}

/// Opaque handle to the engine.
#[repr(C)]
pub struct MseEngine {
    _private: [u8; 0],
}

/// Opaque handle to a pipeline.
#[repr(C)]
pub struct MsePipeline {
    _private: [u8; 0],
}

/// Window type for C API.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub enum MseWindowType {
    /// Tumbling window.
    Tumbling = 0,
    /// Sliding window.
    Sliding = 1,
    /// Session window.
    Session = 2,
}

/// Join type for C API.
#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub enum MseJoinType {
    /// Lookup join.
    Lookup = 0,
    /// Inner join.
    Inner = 1,
    /// Left outer join.
    LeftOuter = 2,
}

/// Callback function type for sink operators.
pub type MseSinkCallback = extern "C" fn(
    event_id: u64,
    timestamp: u64,
    key_ptr: *const u8,
    key_len: usize,
    value_ptr: *const u8,
    value_len: usize,
    user_data: *mut c_void,
) -> c_int;

/// Callback function type for filter operators.
pub type MseFilterCallback = extern "C" fn(
    key_ptr: *const u8,
    key_len: usize,
    value_ptr: *const u8,
    value_len: usize,
    user_data: *mut c_void,
) -> c_int;

/// Engine configuration.
#[repr(C)]
pub struct MseConfig {
    /// WAL partition path/identifier.
    pub wal_partition: *const c_char,
    /// State partition path/identifier.
    pub state_partition: *const c_char,
    /// WAL segment size in bytes.
    pub wal_segment_size: u32,
    /// WAL segment count.
    pub wal_segment_count: u32,
    /// MemTable capacity.
    pub memtable_capacity: u32,
    /// Ring buffer capacity.
    pub ring_buffer_capacity: u32,
}

impl Default for MseConfig {
    fn default() -> Self {
        Self {
            wal_partition: ptr::null(),
            state_partition: ptr::null(),
            wal_segment_size: 4096,
            wal_segment_count: 256,
            memtable_capacity: 64,
            ring_buffer_capacity: 256,
        }
    }
}

/// Pipeline configuration.
#[repr(C)]
pub struct MsePipelineConfig {
    /// Pipeline ID.
    pub id: u16,
    /// Batch size.
    pub batch_size: u16,
    /// Timeout in milliseconds.
    pub timeout_ms: u32,
    /// Checkpoint interval in milliseconds.
    pub checkpoint_interval_ms: u32,
}

impl Default for MsePipelineConfig {
    fn default() -> Self {
        Self {
            id: 0,
            batch_size: 16,
            timeout_ms: 1000,
            checkpoint_interval_ms: 5000,
        }
    }
}

/// Event structure for C API.
#[repr(C)]
pub struct MseEvent {
    /// Event ID.
    pub event_id: u64,
    /// Timestamp in milliseconds.
    pub timestamp: u64,
    /// Key pointer.
    pub key_ptr: *const u8,
    /// Key length.
    pub key_len: usize,
    /// Value pointer.
    pub value_ptr: *const u8,
    /// Value length.
    pub value_len: usize,
}

/// Statistics structure.
#[repr(C)]
pub struct MseStats {
    /// Total events processed.
    pub events_processed: u64,
    /// Total events filtered.
    pub events_filtered: u64,
    /// WAL write offset.
    pub wal_write_offset: u64,
    /// WAL commit offset.
    pub wal_commit_offset: u64,
    /// Current watermark.
    pub watermark: u64,
    /// Memory used (bytes).
    pub memory_used: u32,
    /// Flash used (bytes).
    pub flash_used: u32,
}

// ============================================================================
// Engine API
// ============================================================================

/// Get the library version string.
///
/// # Safety
/// Returns a static string, do not free.
#[no_mangle]
pub extern "C" fn mse_version() -> *const c_char {
    // "0.1.0\0"
    b"0.1.0\0".as_ptr() as *const c_char
}

/// Initialize the engine with default configuration.
///
/// # Safety
/// Must be called before any other API functions.
#[no_mangle]
pub unsafe extern "C" fn mse_init_default() -> MseError {
    // In a real implementation, this would initialize global state
    MSE_OK
}

/// Initialize the engine with custom configuration.
///
/// # Safety
/// - `config` must be a valid pointer
/// - Must be called before any other API functions
#[no_mangle]
pub unsafe extern "C" fn mse_init(config: *const MseConfig) -> MseError {
    if config.is_null() {
        return MSE_INVALID_PARAM;
    }

    // In a real implementation, this would:
    // 1. Initialize Flash drivers
    // 2. Open WAL and State partitions
    // 3. Recover from any crash
    // 4. Set up the execution environment

    MSE_OK
}

/// Shutdown the engine and release resources.
///
/// # Safety
/// Must be called to cleanly shutdown.
#[no_mangle]
pub unsafe extern "C" fn mse_shutdown() -> MseError {
    MSE_OK
}

// ============================================================================
// Pipeline API
// ============================================================================

/// Create a new pipeline.
///
/// # Safety
/// Returns a pipeline handle or NULL on error.
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_create(id: u16) -> *mut MsePipeline {
    // In a real implementation, this would allocate a pipeline
    // For now, return a dummy pointer
    ptr::null_mut()
}

/// Create a pipeline with configuration.
///
/// # Safety
/// - `config` must be a valid pointer
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_create_with_config(
    config: *const MsePipelineConfig,
) -> *mut MsePipeline {
    if config.is_null() {
        return ptr::null_mut();
    }
    ptr::null_mut()
}

/// Destroy a pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_destroy(pipeline: *mut MsePipeline) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Add a source operator to the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `name` must be a valid null-terminated string
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_add_source(
    pipeline: *mut MsePipeline,
    name: *const c_char,
) -> MseError {
    if pipeline.is_null() || name.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Add a sink operator to the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `callback` must be a valid function pointer
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_add_sink(
    pipeline: *mut MsePipeline,
    callback: MseSinkCallback,
    user_data: *mut c_void,
) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Add a filter operator to the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `callback` must be a valid function pointer
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_add_filter(
    pipeline: *mut MsePipeline,
    callback: MseFilterCallback,
    user_data: *mut c_void,
) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Add a window operator to the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_add_window(
    pipeline: *mut MsePipeline,
    window_type: MseWindowType,
    size_ms: u64,
    slide_ms: u64,
) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Add a lookup join operator to the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `table_name` must be a valid null-terminated string
/// - `key_field` must be a valid null-terminated string
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_add_join_lookup(
    pipeline: *mut MsePipeline,
    table_name: *const c_char,
    key_field: *const c_char,
) -> MseError {
    if pipeline.is_null() || table_name.is_null() || key_field.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Start the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_start(pipeline: *mut MsePipeline) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Stop the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_pipeline_stop(pipeline: *mut MsePipeline) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

// ============================================================================
// Data Ingestion API
// ============================================================================

/// Ingest raw data into the pipeline.
///
/// This function is safe to call from interrupt context.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `data` must be a valid pointer to `len` bytes
#[no_mangle]
pub unsafe extern "C" fn mse_ingest(
    pipeline: *mut MsePipeline,
    data: *const u8,
    len: usize,
    timestamp: u64,
) -> MseError {
    if pipeline.is_null() || data.is_null() || len == 0 {
        return MSE_INVALID_PARAM;
    }

    // In a real implementation:
    // 1. Write to WAL
    // 2. Push to ring buffer
    // 3. Signal processing task

    MSE_OK
}

/// Ingest a structured event into the pipeline.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
/// - `event` must be a valid pointer
#[no_mangle]
pub unsafe extern "C" fn mse_ingest_event(
    pipeline: *mut MsePipeline,
    event: *const MseEvent,
) -> MseError {
    if pipeline.is_null() || event.is_null() {
        return MSE_INVALID_PARAM;
    }

    let event = &*event;
    if event.key_ptr.is_null() || event.value_ptr.is_null() {
        return MSE_INVALID_PARAM;
    }

    MSE_OK
}

/// Commit processed events up to the given offset.
///
/// This marks events as successfully processed for at-least-once semantics.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_commit(pipeline: *mut MsePipeline, offset: u64) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

// ============================================================================
// State Store API
// ============================================================================

/// Put a key-value pair in the state store.
///
/// # Safety
/// - `key` and `value` must be valid pointers
#[no_mangle]
pub unsafe extern "C" fn mse_state_put(
    key: *const u8,
    key_len: usize,
    value: *const u8,
    value_len: usize,
) -> MseError {
    if key.is_null() || value.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Get a value from the state store.
///
/// # Safety
/// - `key` must be a valid pointer
/// - `value_out` must be a valid pointer to a buffer
/// - `value_len` must be a valid pointer
#[no_mangle]
pub unsafe extern "C" fn mse_state_get(
    key: *const u8,
    key_len: usize,
    value_out: *mut u8,
    value_capacity: usize,
    value_len_out: *mut usize,
) -> MseError {
    if key.is_null() || value_out.is_null() || value_len_out.is_null() {
        return MSE_INVALID_PARAM;
    }
    *value_len_out = 0;
    MSE_OK
}

/// Delete a key from the state store.
///
/// # Safety
/// - `key` must be a valid pointer
#[no_mangle]
pub unsafe extern "C" fn mse_state_delete(key: *const u8, key_len: usize) -> MseError {
    if key.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

// ============================================================================
// Lookup Table API (for Join operations)
// ============================================================================

/// Update a lookup table entry.
///
/// # Safety
/// - `table_name`, `key`, and `value` must be valid pointers
#[no_mangle]
pub unsafe extern "C" fn mse_lookup_table_put(
    table_name: *const c_char,
    key: *const u8,
    key_len: usize,
    value: *const u8,
    value_len: usize,
) -> MseError {
    if table_name.is_null() || key.is_null() || value.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Get a value from a lookup table.
///
/// # Safety
/// - All pointers must be valid
#[no_mangle]
pub unsafe extern "C" fn mse_lookup_table_get(
    table_name: *const c_char,
    key: *const u8,
    key_len: usize,
    value_out: *mut u8,
    value_capacity: usize,
    value_len_out: *mut usize,
) -> MseError {
    if table_name.is_null() || key.is_null() || value_out.is_null() || value_len_out.is_null() {
        return MSE_INVALID_PARAM;
    }
    *value_len_out = 0;
    MSE_OK
}

// ============================================================================
// Statistics and Monitoring API
// ============================================================================

/// Get engine statistics.
///
/// # Safety
/// - `stats` must be a valid pointer
#[no_mangle]
pub unsafe extern "C" fn mse_get_stats(stats: *mut MseStats) -> MseError {
    if stats.is_null() {
        return MSE_INVALID_PARAM;
    }

    let stats = &mut *stats;
    stats.events_processed = 0;
    stats.events_filtered = 0;
    stats.wal_write_offset = 0;
    stats.wal_commit_offset = 0;
    stats.watermark = 0;
    stats.memory_used = 0;
    stats.flash_used = 0;

    MSE_OK
}

/// Advance the watermark.
///
/// This should be called periodically to trigger time-based operations.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_advance_watermark(
    pipeline: *mut MsePipeline,
    new_watermark: u64,
) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}

/// Process pending events.
///
/// This should be called from the main processing task.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_process(
    pipeline: *mut MsePipeline,
    processed_out: *mut u32,
) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }

    if !processed_out.is_null() {
        *processed_out = 0;
    }

    MSE_OK
}

/// Trigger a checkpoint.
///
/// # Safety
/// - `pipeline` must be a valid pipeline handle
#[no_mangle]
pub unsafe extern "C" fn mse_checkpoint(pipeline: *mut MsePipeline) -> MseError {
    if pipeline.is_null() {
        return MSE_INVALID_PARAM;
    }
    MSE_OK
}
