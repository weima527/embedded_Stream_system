//! Traffic Analysis Example
//!
//! This example demonstrates using MicroStream Engine for network traffic
//! analysis on an embedded router/AP device.
//!
//! Scenario: Monitor network traffic, detect anomalies, and enrich
//! traffic events with device information.

#![no_std]
#![no_main]

// In a real RTOS environment, you would use a custom allocator or static memory

use microstream::prelude::*;
use microstream::hal::{MockFlash, FlashRegion};
use microstream::wal::{Wal, WalConfig};
use microstream::state::{StateStore, StateConfig};
use microstream::buffer::RingBuffer;
use microstream::pipeline::{Pipeline, PipelineConfig, PipelineBuilder, Record};
use microstream::pipeline::executor::{PipelineExecutor, Operator, ProcessContext};
use microstream::operators::{WindowOp, JoinOp, FilterOp, SinkOp};
use microstream::types::{Duration, Timestamp, EventId, MacAddress, TrafficEvent};

/// Example: Traffic event processing pipeline
///
/// Pipeline structure:
/// ```
/// Source -> Window(30s sliding, 10s slide) -> Join(device_table) -> Filter -> Sink
/// ```
fn example_pipeline() {
    // Create mock flash storage (in production, use real Flash HAL)
    let flash = MockFlash::new();
    let wal_region = FlashRegion::new(0, 1024 * 1024); // 1MB for WAL
    let state_region = FlashRegion::new(1024 * 1024, 512 * 1024); // 512KB for state

    // Initialize WAL
    let wal_config = WalConfig::new(4096, 256);
    let mut wal = Wal::new(flash, wal_region, wal_config);

    // Initialize State Store
    let flash2 = MockFlash::new();
    let state_config = StateConfig::default();
    let mut state_store: StateStore<MockFlash, 64> = StateStore::new(flash2, state_region, state_config);

    // Create ring buffer for hot data
    let mut ring_buffer: RingBuffer<256, 64> = RingBuffer::new();

    // Build the pipeline using fluent API
    let (pipeline, _operators) = PipelineBuilder::new(1)
        .batch_size(16)
        .timeout(Duration::from_secs(1))
        .source("traffic_events")
        .sliding_window(Duration::from_secs(30), Duration::from_secs(10))
        .join_lookup("device_table", "mac_addr")
        .filter()
        .sink("alerts")
        .build()
        .expect("Failed to build pipeline");

    // Create operator instances
    let mut window_op: WindowOp<8, 64> = WindowOp::sliding(
        Duration::from_secs(30),
        Duration::from_secs(10),
    );

    let mut join_op: JoinOp<256, 64> = JoinOp::lookup();

    // Populate the lookup table with device info
    join_op.update_table(
        &[0x00, 0x11, 0x22, 0x33, 0x44, 0x55], // MAC address
        b"laptop,online,192.168.1.100",
        Timestamp::ZERO,
    ).expect("Failed to update lookup table");

    join_op.update_table(
        &[0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF],
        b"phone,online,192.168.1.101",
        Timestamp::ZERO,
    ).expect("Failed to update lookup table");

    // Create pipeline executor
    let mut executor: PipelineExecutor<16> = PipelineExecutor::new();

    // Simulate data ingestion
    for i in 0..100 {
        let timestamp = Timestamp::from_secs(i);

        // Create a traffic event
        let traffic_event = TrafficEvent::new(
            timestamp,
            MacAddress::new([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]),
            MacAddress::new([0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
            1024 * (i as u32 + 1), // Increasing traffic
            10,
            6, // TCP
        );

        // Convert to bytes (in production, use FlatBuffers)
        let event_bytes = unsafe {
            core::slice::from_raw_parts(
                &traffic_event as *const _ as *const u8,
                core::mem::size_of::<TrafficEvent>(),
            )
        };

        // Ingest into ring buffer
        let _ = ring_buffer.push(timestamp, event_bytes);
    }

    // Process the data
    // In a real RTOS, this would be called from a task loop
    // while let Some(entry) = ring_buffer.pop() {
    //     let record = Record::new(
    //         entry.id,
    //         entry.timestamp,
    //         &entry.data[..6], // MAC address as key
    //         &entry.data,
    //     ).expect("Failed to create record");
    //
    //     executor.submit(record).expect("Failed to submit record");
    // }

    // Advance watermark to trigger windows
    // executor.advance_watermark(&mut pipeline, &mut [&mut window_op], Timestamp::from_secs(100))
    //     .expect("Failed to advance watermark");
}

/// Example: Alert callback for sink
fn alert_callback(record: &Record) -> Result<()> {
    // In production, send to network or log
    // defmt::info!("ALERT: event_id={}, ts={}", record.event_id.0, record.timestamp.0);
    Ok(())
}

/// Example: Custom filter for high-traffic detection
struct HighTrafficFilter {
    threshold_bytes: u32,
}

impl HighTrafficFilter {
    fn new(threshold_bytes: u32) -> Self {
        Self { threshold_bytes }
    }
}

impl Operator for HighTrafficFilter {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        // Parse traffic bytes from the record value
        if ctx.record.value.len() >= 4 {
            let traffic_bytes = u32::from_le_bytes([
                ctx.record.value[0],
                ctx.record.value[1],
                ctx.record.value[2],
                ctx.record.value[3],
            ]);

            if traffic_bytes > self.threshold_bytes {
                ctx.emit(ctx.record.clone())?;
                return Ok(ProcessResult::Continue);
            }
        }

        Ok(ProcessResult::Filtered)
    }

    fn name(&self) -> &'static str {
        "high_traffic_filter"
    }
}

/// Example: Aggregation operator for counting
struct TrafficCounter {
    total_bytes: u64,
    event_count: u64,
}

impl TrafficCounter {
    fn new() -> Self {
        Self {
            total_bytes: 0,
            event_count: 0,
        }
    }

    fn stats(&self) -> (u64, u64) {
        (self.total_bytes, self.event_count)
    }
}

impl Operator for TrafficCounter {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        self.event_count += 1;

        // Parse and accumulate traffic bytes
        if ctx.record.value.len() >= 4 {
            let traffic_bytes = u32::from_le_bytes([
                ctx.record.value[0],
                ctx.record.value[1],
                ctx.record.value[2],
                ctx.record.value[3],
            ]);
            self.total_bytes += traffic_bytes as u64;
        }

        ctx.emit(ctx.record.clone())?;
        Ok(ProcessResult::Continue)
    }

    fn on_watermark(&mut self, watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        // Emit aggregate on watermark
        let mut result = heapless::Vec::new();

        let agg_value = self.total_bytes.to_le_bytes();
        if let Ok(record) = Record::new(
            EventId::new(0),
            watermark,
            b"aggregate",
            &agg_value,
        ) {
            let _ = result.push(record);
        }

        // Reset for next window
        self.total_bytes = 0;
        self.event_count = 0;

        Ok(result)
    }

    fn name(&self) -> &'static str {
        "traffic_counter"
    }
}

// Entry point for no_std environments
#[cfg(not(test))]
#[panic_handler]
fn panic(_info: &core::panic::PanicInfo) -> ! {
    loop {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_high_traffic_filter() {
        let mut filter = HighTrafficFilter::new(1000);

        // Low traffic - should be filtered
        let low_value = 500u32.to_le_bytes();
        let low_record = Record::new(
            EventId::new(1),
            Timestamp::ZERO,
            b"key",
            &low_value,
        ).unwrap();

        let mut ctx = ProcessContext::new(&low_record, Timestamp::ZERO, 0);
        assert_eq!(filter.process(&mut ctx).unwrap(), ProcessResult::Filtered);

        // High traffic - should pass
        let high_value = 2000u32.to_le_bytes();
        let high_record = Record::new(
            EventId::new(2),
            Timestamp::ZERO,
            b"key",
            &high_value,
        ).unwrap();

        let mut ctx2 = ProcessContext::new(&high_record, Timestamp::ZERO, 0);
        assert_eq!(filter.process(&mut ctx2).unwrap(), ProcessResult::Continue);
    }
}
