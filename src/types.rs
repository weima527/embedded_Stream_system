//! Core types for MicroStream Engine.
//!
//! This module defines the fundamental data structures used throughout
//! the stream processing engine.

use core::ops::{Add, Sub};

/// Timestamp in milliseconds since epoch (or system boot for RTOS).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Timestamp(pub u64);

impl Timestamp {
    /// Create a new timestamp from milliseconds.
    #[inline]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    /// Create a new timestamp from seconds.
    #[inline]
    pub const fn from_secs(secs: u64) -> Self {
        Self(secs * 1000)
    }

    /// Get the timestamp value in milliseconds.
    #[inline]
    pub const fn as_millis(&self) -> u64 {
        self.0
    }

    /// Get the timestamp value in seconds.
    #[inline]
    pub const fn as_secs(&self) -> u64 {
        self.0 / 1000
    }

    /// Zero timestamp.
    pub const ZERO: Self = Self(0);

    /// Maximum timestamp.
    pub const MAX: Self = Self(u64::MAX);

    /// Check if this timestamp is before another.
    #[inline]
    pub fn is_before(&self, other: &Self) -> bool {
        self.0 < other.0
    }

    /// Check if this timestamp is after another.
    #[inline]
    pub fn is_after(&self, other: &Self) -> bool {
        self.0 > other.0
    }

    /// Saturating subtraction.
    #[inline]
    pub fn saturating_sub(&self, duration: Duration) -> Self {
        Self(self.0.saturating_sub(duration.0))
    }

    /// Saturating addition.
    #[inline]
    pub fn saturating_add(&self, duration: Duration) -> Self {
        Self(self.0.saturating_add(duration.0))
    }
}

impl Add<Duration> for Timestamp {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Duration) -> Self::Output {
        Self(self.0 + rhs.0)
    }
}

impl Sub for Timestamp {
    type Output = Duration;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Duration(self.0.saturating_sub(rhs.0))
    }
}

/// Duration in milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Duration(pub u64);

impl Duration {
    /// Create a new duration from milliseconds.
    #[inline]
    pub const fn from_millis(ms: u64) -> Self {
        Self(ms)
    }

    /// Create a new duration from seconds.
    #[inline]
    pub const fn from_secs(secs: u64) -> Self {
        Self(secs * 1000)
    }

    /// Create a new duration from minutes.
    #[inline]
    pub const fn from_mins(mins: u64) -> Self {
        Self(mins * 60 * 1000)
    }

    /// Get the duration value in milliseconds.
    #[inline]
    pub const fn as_millis(&self) -> u64 {
        self.0
    }

    /// Get the duration value in seconds.
    #[inline]
    pub const fn as_secs(&self) -> u64 {
        self.0 / 1000
    }

    /// Zero duration.
    pub const ZERO: Self = Self(0);

    /// Maximum duration.
    pub const MAX: Self = Self(u64::MAX);
}

impl Add for Duration {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        Self(self.0 + rhs.0)
    }
}

impl Sub for Duration {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        Self(self.0.saturating_sub(rhs.0))
    }
}

/// Unique identifier for events in the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct EventId(pub u64);

impl EventId {
    /// Create a new event ID.
    #[inline]
    pub const fn new(id: u64) -> Self {
        Self(id)
    }

    /// Get the next event ID.
    #[inline]
    pub fn next(&self) -> Self {
        Self(self.0.wrapping_add(1))
    }

    /// Invalid event ID (used as a sentinel).
    pub const INVALID: Self = Self(u64::MAX);

    /// First valid event ID.
    pub const FIRST: Self = Self(0);
}

/// Offset in the WAL or buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Offset(pub u64);

impl Offset {
    /// Create a new offset.
    #[inline]
    pub const fn new(offset: u64) -> Self {
        Self(offset)
    }

    /// Get the raw offset value.
    #[inline]
    pub const fn as_u64(&self) -> u64 {
        self.0
    }

    /// Zero offset.
    pub const ZERO: Self = Self(0);

    /// Invalid offset.
    pub const INVALID: Self = Self(u64::MAX);

    /// Advance the offset by a given amount.
    #[inline]
    pub fn advance(&mut self, amount: u64) {
        self.0 = self.0.wrapping_add(amount);
    }
}

/// MAC address (6 bytes) commonly used in network equipment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(C)]
pub struct MacAddress(pub [u8; 6]);

impl MacAddress {
    /// Create a new MAC address.
    #[inline]
    pub const fn new(bytes: [u8; 6]) -> Self {
        Self(bytes)
    }

    /// Get the MAC address as bytes.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 6] {
        &self.0
    }

    /// Broadcast MAC address.
    pub const BROADCAST: Self = Self([0xFF; 6]);

    /// Zero MAC address.
    pub const ZERO: Self = Self([0x00; 6]);

    /// Convert to u64 for hashing (uses lower 6 bytes of u64).
    #[inline]
    pub fn to_u64(&self) -> u64 {
        let mut bytes = [0u8; 8];
        bytes[2..8].copy_from_slice(&self.0);
        u64::from_be_bytes(bytes)
    }
}

/// IPv4 address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct Ipv4Address(pub [u8; 4]);

impl Ipv4Address {
    /// Create a new IPv4 address.
    #[inline]
    pub const fn new(a: u8, b: u8, c: u8, d: u8) -> Self {
        Self([a, b, c, d])
    }

    /// Get the address as bytes.
    #[inline]
    pub const fn as_bytes(&self) -> &[u8; 4] {
        &self.0
    }

    /// Convert to u32.
    #[inline]
    pub fn to_u32(&self) -> u32 {
        u32::from_be_bytes(self.0)
    }

    /// Broadcast address.
    pub const BROADCAST: Self = Self([255, 255, 255, 255]);

    /// Loopback address.
    pub const LOCALHOST: Self = Self([127, 0, 0, 1]);
}

/// Stream event header (common fields for all events).
///
/// This is a compact 24-byte header optimized for embedded systems.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, packed)]
pub struct EventHeader {
    /// Event ID (monotonically increasing).
    pub event_id: EventId,
    /// Event timestamp.
    pub timestamp: Timestamp,
    /// Payload length in bytes.
    pub payload_len: u32,
    /// CRC32 checksum of payload.
    pub checksum: u32,
}

impl EventHeader {
    /// Size of the header in bytes.
    pub const SIZE: usize = core::mem::size_of::<Self>();

    /// Create a new event header.
    #[inline]
    pub const fn new(event_id: EventId, timestamp: Timestamp, payload_len: u32, checksum: u32) -> Self {
        Self {
            event_id,
            timestamp,
            payload_len,
            checksum,
        }
    }
}

/// Traffic event (example schema for network monitoring).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct TrafficEvent {
    /// Event timestamp.
    pub timestamp: Timestamp,
    /// Source MAC address.
    pub src_mac: MacAddress,
    /// Destination MAC address.
    pub dst_mac: MacAddress,
    /// Traffic bytes transferred.
    pub traffic_bytes: u32,
    /// Packet count.
    pub packet_count: u16,
    /// Protocol (e.g., TCP=6, UDP=17).
    pub protocol: u8,
    /// Flags (reserved).
    pub flags: u8,
}

impl TrafficEvent {
    /// Size of the traffic event in bytes.
    pub const SIZE: usize = core::mem::size_of::<Self>();

    /// Create a new traffic event.
    #[inline]
    pub const fn new(
        timestamp: Timestamp,
        src_mac: MacAddress,
        dst_mac: MacAddress,
        traffic_bytes: u32,
        packet_count: u16,
        protocol: u8,
    ) -> Self {
        Self {
            timestamp,
            src_mac,
            dst_mac,
            traffic_bytes,
            packet_count,
            protocol,
            flags: 0,
        }
    }
}

/// Device status (example schema for device state table).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub struct DeviceStatus {
    /// Device MAC address (primary key).
    pub mac_addr: MacAddress,
    /// Online status (1 = online, 0 = offline).
    pub is_online: u8,
    /// Last seen timestamp.
    pub last_seen: Timestamp,
    /// Device type code.
    pub device_type: u8,
    /// Signal strength (dBm, if wireless).
    pub signal_strength: i8,
    /// Reserved for alignment.
    pub _reserved: [u8; 3],
}

impl DeviceStatus {
    /// Size of the device status in bytes.
    pub const SIZE: usize = core::mem::size_of::<Self>();
}

/// Watermark for event-time processing.
///
/// A watermark indicates that no events with timestamp less than
/// the watermark value are expected to arrive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Watermark(pub Timestamp);

impl Watermark {
    /// Create a new watermark.
    #[inline]
    pub const fn new(timestamp: Timestamp) -> Self {
        Self(timestamp)
    }

    /// Get the watermark timestamp.
    #[inline]
    pub const fn timestamp(&self) -> Timestamp {
        self.0
    }

    /// Initial watermark (no events processed yet).
    pub const INITIAL: Self = Self(Timestamp::ZERO);

    /// Check if an event timestamp is late (before watermark).
    #[inline]
    pub fn is_late(&self, event_time: Timestamp) -> bool {
        event_time.0 < self.0.0
    }

    /// Advance the watermark.
    #[inline]
    pub fn advance(&mut self, new_timestamp: Timestamp) {
        if new_timestamp.0 > self.0.0 {
            self.0 = new_timestamp;
        }
    }
}

/// Processing result for operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessResult {
    /// Event was processed successfully, continue to next operator.
    Continue,
    /// Event was filtered out, stop processing this event.
    Filtered,
    /// Event was buffered (e.g., for windowing), don't emit yet.
    Buffered,
    /// Processing completed with output ready.
    Ready,
    /// Need more data before producing output.
    NeedMoreData,
}

/// Commit status for at-least-once semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStatus {
    /// Commit pending (data in WAL, not yet processed).
    Pending,
    /// Data is being processed.
    Processing,
    /// Data successfully committed and acknowledged.
    Committed,
    /// Commit failed, will retry.
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timestamp_arithmetic() {
        let t1 = Timestamp::from_secs(10);
        let t2 = Timestamp::from_secs(5);
        let d = Duration::from_secs(3);

        assert_eq!((t1 - t2).as_secs(), 5);
        assert_eq!((t2 + d).as_secs(), 8);
    }

    #[test]
    fn test_event_header_size() {
        // Ensure compact representation
        assert_eq!(EventHeader::SIZE, 24);
    }

    #[test]
    fn test_mac_address_to_u64() {
        let mac = MacAddress::new([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]);
        assert_eq!(mac.to_u64(), 0x0011223344550000u64.swap_bytes() >> 16);
    }
}
