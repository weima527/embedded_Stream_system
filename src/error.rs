//! Error types for MicroStream Engine.
//!
//! This module provides a unified error type that covers all possible
//! failure modes in the stream processing engine.

use core::fmt;

/// Result type alias for MicroStream operations.
pub type Result<T> = core::result::Result<T, Error>;

/// Unified error type for MicroStream Engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    // ========== Flash/Storage Errors ==========
    /// Flash write operation failed
    FlashWriteFailed,
    /// Flash read operation failed
    FlashReadFailed,
    /// Flash erase operation failed
    FlashEraseFailed,
    /// Flash is full, no space available
    FlashFull,
    /// Flash address out of bounds
    FlashAddressOutOfBounds,
    /// Flash alignment error (address not aligned to page/sector boundary)
    FlashAlignmentError,
    /// Flash hardware error
    FlashHardwareError,

    // ========== WAL Errors ==========
    /// WAL is corrupted (CRC mismatch or invalid structure)
    WalCorrupted,
    /// WAL segment is full
    WalSegmentFull,
    /// WAL entry too large for segment
    WalEntryTooLarge,
    /// WAL recovery failed
    WalRecoveryFailed,
    /// Invalid WAL offset
    WalInvalidOffset,

    // ========== State Store Errors ==========
    /// Key not found in state store
    KeyNotFound,
    /// Key too large for state store
    KeyTooLarge,
    /// Value too large for state store
    ValueTooLarge,
    /// State store is full (memtable and SSTable)
    StateStoreFull,
    /// State store compaction failed
    CompactionFailed,
    /// Invalid state store format
    InvalidStateFormat,

    // ========== Buffer Errors ==========
    /// Ring buffer is full
    BufferFull,
    /// Ring buffer is empty
    BufferEmpty,
    /// Buffer overflow (data too large)
    BufferOverflow,

    // ========== Pipeline Errors ==========
    /// Pipeline configuration is invalid
    InvalidPipelineConfig,
    /// Too many operators in pipeline
    TooManyOperators,
    /// Operator not found
    OperatorNotFound,
    /// Pipeline is not running
    PipelineNotRunning,
    /// Pipeline already exists
    PipelineAlreadyExists,
    /// Invalid operator connection
    InvalidOperatorConnection,

    // ========== Window Errors ==========
    /// Window configuration is invalid
    InvalidWindowConfig,
    /// Window is full (too many entries)
    WindowFull,
    /// Window timeout (late data)
    WindowTimeout,
    /// Invalid watermark
    InvalidWatermark,

    // ========== Join Errors ==========
    /// Join configuration is invalid
    InvalidJoinConfig,
    /// Join key extraction failed
    JoinKeyExtractionFailed,
    /// Join buffer overflow
    JoinBufferOverflow,
    /// Join table not found
    JoinTableNotFound,

    // ========== Serialization Errors ==========
    /// Serialization failed
    SerializationFailed,
    /// Deserialization failed
    DeserializationFailed,
    /// Invalid data format
    InvalidDataFormat,
    /// Data integrity check failed (CRC error)
    DataIntegrityError,

    // ========== Resource Errors ==========
    /// Out of memory
    OutOfMemory,
    /// Resource busy
    ResourceBusy,
    /// Resource not available
    ResourceNotAvailable,
    /// Timeout waiting for resource
    Timeout,

    // ========== System Errors ==========
    /// System not initialized
    NotInitialized,
    /// System already initialized
    AlreadyInitialized,
    /// Invalid parameter
    InvalidParameter,
    /// Operation not supported
    NotSupported,
    /// Internal error (should not happen)
    InternalError,
}

impl Error {
    /// Returns true if this is a recoverable error.
    ///
    /// Recoverable errors can be retried or handled gracefully.
    #[inline]
    pub fn is_recoverable(&self) -> bool {
        matches!(
            self,
            Error::BufferFull
                | Error::BufferEmpty
                | Error::ResourceBusy
                | Error::Timeout
                | Error::WindowTimeout
        )
    }

    /// Returns true if this is a fatal error.
    ///
    /// Fatal errors indicate data corruption or hardware failure.
    #[inline]
    pub fn is_fatal(&self) -> bool {
        matches!(
            self,
            Error::WalCorrupted
                | Error::FlashHardwareError
                | Error::DataIntegrityError
                | Error::InternalError
        )
    }

    /// Returns the error code for FFI.
    #[inline]
    pub fn code(&self) -> i32 {
        match self {
            // Flash errors: -100 to -109
            Error::FlashWriteFailed => -100,
            Error::FlashReadFailed => -101,
            Error::FlashEraseFailed => -102,
            Error::FlashFull => -103,
            Error::FlashAddressOutOfBounds => -104,
            Error::FlashAlignmentError => -105,
            Error::FlashHardwareError => -106,

            // WAL errors: -200 to -209
            Error::WalCorrupted => -200,
            Error::WalSegmentFull => -201,
            Error::WalEntryTooLarge => -202,
            Error::WalRecoveryFailed => -203,
            Error::WalInvalidOffset => -204,

            // State store errors: -300 to -309
            Error::KeyNotFound => -300,
            Error::KeyTooLarge => -301,
            Error::ValueTooLarge => -302,
            Error::StateStoreFull => -303,
            Error::CompactionFailed => -304,
            Error::InvalidStateFormat => -305,

            // Buffer errors: -400 to -409
            Error::BufferFull => -400,
            Error::BufferEmpty => -401,
            Error::BufferOverflow => -402,

            // Pipeline errors: -500 to -509
            Error::InvalidPipelineConfig => -500,
            Error::TooManyOperators => -501,
            Error::OperatorNotFound => -502,
            Error::PipelineNotRunning => -503,
            Error::PipelineAlreadyExists => -504,
            Error::InvalidOperatorConnection => -505,

            // Window errors: -600 to -609
            Error::InvalidWindowConfig => -600,
            Error::WindowFull => -601,
            Error::WindowTimeout => -602,
            Error::InvalidWatermark => -603,

            // Join errors: -700 to -709
            Error::InvalidJoinConfig => -700,
            Error::JoinKeyExtractionFailed => -701,
            Error::JoinBufferOverflow => -702,
            Error::JoinTableNotFound => -703,

            // Serialization errors: -800 to -809
            Error::SerializationFailed => -800,
            Error::DeserializationFailed => -801,
            Error::InvalidDataFormat => -802,
            Error::DataIntegrityError => -803,

            // Resource errors: -900 to -909
            Error::OutOfMemory => -900,
            Error::ResourceBusy => -901,
            Error::ResourceNotAvailable => -902,
            Error::Timeout => -903,

            // System errors: -1000 to -1009
            Error::NotInitialized => -1000,
            Error::AlreadyInitialized => -1001,
            Error::InvalidParameter => -1002,
            Error::NotSupported => -1003,
            Error::InternalError => -1004,
        }
    }

    /// Create an error from FFI error code.
    #[inline]
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            -100 => Some(Error::FlashWriteFailed),
            -101 => Some(Error::FlashReadFailed),
            -102 => Some(Error::FlashEraseFailed),
            -103 => Some(Error::FlashFull),
            -104 => Some(Error::FlashAddressOutOfBounds),
            -105 => Some(Error::FlashAlignmentError),
            -106 => Some(Error::FlashHardwareError),

            -200 => Some(Error::WalCorrupted),
            -201 => Some(Error::WalSegmentFull),
            -202 => Some(Error::WalEntryTooLarge),
            -203 => Some(Error::WalRecoveryFailed),
            -204 => Some(Error::WalInvalidOffset),

            -300 => Some(Error::KeyNotFound),
            -301 => Some(Error::KeyTooLarge),
            -302 => Some(Error::ValueTooLarge),
            -303 => Some(Error::StateStoreFull),
            -304 => Some(Error::CompactionFailed),
            -305 => Some(Error::InvalidStateFormat),

            -400 => Some(Error::BufferFull),
            -401 => Some(Error::BufferEmpty),
            -402 => Some(Error::BufferOverflow),

            -500 => Some(Error::InvalidPipelineConfig),
            -501 => Some(Error::TooManyOperators),
            -502 => Some(Error::OperatorNotFound),
            -503 => Some(Error::PipelineNotRunning),
            -504 => Some(Error::PipelineAlreadyExists),
            -505 => Some(Error::InvalidOperatorConnection),

            -600 => Some(Error::InvalidWindowConfig),
            -601 => Some(Error::WindowFull),
            -602 => Some(Error::WindowTimeout),
            -603 => Some(Error::InvalidWatermark),

            -700 => Some(Error::InvalidJoinConfig),
            -701 => Some(Error::JoinKeyExtractionFailed),
            -702 => Some(Error::JoinBufferOverflow),
            -703 => Some(Error::JoinTableNotFound),

            -800 => Some(Error::SerializationFailed),
            -801 => Some(Error::DeserializationFailed),
            -802 => Some(Error::InvalidDataFormat),
            -803 => Some(Error::DataIntegrityError),

            -900 => Some(Error::OutOfMemory),
            -901 => Some(Error::ResourceBusy),
            -902 => Some(Error::ResourceNotAvailable),
            -903 => Some(Error::Timeout),

            -1000 => Some(Error::NotInitialized),
            -1001 => Some(Error::AlreadyInitialized),
            -1002 => Some(Error::InvalidParameter),
            -1003 => Some(Error::NotSupported),
            -1004 => Some(Error::InternalError),

            _ => None,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::FlashWriteFailed => write!(f, "Flash write operation failed"),
            Error::FlashReadFailed => write!(f, "Flash read operation failed"),
            Error::FlashEraseFailed => write!(f, "Flash erase operation failed"),
            Error::FlashFull => write!(f, "Flash storage is full"),
            Error::FlashAddressOutOfBounds => write!(f, "Flash address out of bounds"),
            Error::FlashAlignmentError => write!(f, "Flash address alignment error"),
            Error::FlashHardwareError => write!(f, "Flash hardware error"),

            Error::WalCorrupted => write!(f, "WAL is corrupted"),
            Error::WalSegmentFull => write!(f, "WAL segment is full"),
            Error::WalEntryTooLarge => write!(f, "WAL entry too large"),
            Error::WalRecoveryFailed => write!(f, "WAL recovery failed"),
            Error::WalInvalidOffset => write!(f, "Invalid WAL offset"),

            Error::KeyNotFound => write!(f, "Key not found in state store"),
            Error::KeyTooLarge => write!(f, "Key too large for state store"),
            Error::ValueTooLarge => write!(f, "Value too large for state store"),
            Error::StateStoreFull => write!(f, "State store is full"),
            Error::CompactionFailed => write!(f, "State store compaction failed"),
            Error::InvalidStateFormat => write!(f, "Invalid state store format"),

            Error::BufferFull => write!(f, "Ring buffer is full"),
            Error::BufferEmpty => write!(f, "Ring buffer is empty"),
            Error::BufferOverflow => write!(f, "Buffer overflow"),

            Error::InvalidPipelineConfig => write!(f, "Invalid pipeline configuration"),
            Error::TooManyOperators => write!(f, "Too many operators in pipeline"),
            Error::OperatorNotFound => write!(f, "Operator not found"),
            Error::PipelineNotRunning => write!(f, "Pipeline is not running"),
            Error::PipelineAlreadyExists => write!(f, "Pipeline already exists"),
            Error::InvalidOperatorConnection => write!(f, "Invalid operator connection"),

            Error::InvalidWindowConfig => write!(f, "Invalid window configuration"),
            Error::WindowFull => write!(f, "Window is full"),
            Error::WindowTimeout => write!(f, "Window timeout"),
            Error::InvalidWatermark => write!(f, "Invalid watermark"),

            Error::InvalidJoinConfig => write!(f, "Invalid join configuration"),
            Error::JoinKeyExtractionFailed => write!(f, "Join key extraction failed"),
            Error::JoinBufferOverflow => write!(f, "Join buffer overflow"),
            Error::JoinTableNotFound => write!(f, "Join table not found"),

            Error::SerializationFailed => write!(f, "Serialization failed"),
            Error::DeserializationFailed => write!(f, "Deserialization failed"),
            Error::InvalidDataFormat => write!(f, "Invalid data format"),
            Error::DataIntegrityError => write!(f, "Data integrity check failed"),

            Error::OutOfMemory => write!(f, "Out of memory"),
            Error::ResourceBusy => write!(f, "Resource is busy"),
            Error::ResourceNotAvailable => write!(f, "Resource not available"),
            Error::Timeout => write!(f, "Operation timed out"),

            Error::NotInitialized => write!(f, "System not initialized"),
            Error::AlreadyInitialized => write!(f, "System already initialized"),
            Error::InvalidParameter => write!(f, "Invalid parameter"),
            Error::NotSupported => write!(f, "Operation not supported"),
            Error::InternalError => write!(f, "Internal error"),
        }
    }
}

#[cfg(feature = "defmt-logging")]
impl defmt::Format for Error {
    fn format(&self, f: defmt::Formatter) {
        defmt::write!(f, "{}", self.code())
    }
}
