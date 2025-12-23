# MicroStream Engine (MSE)

A zero-copy, no-GC, Flash-native embedded stream processing engine for RTOS environments.

## Overview

MicroStream Engine is designed for resource-constrained embedded systems like network routers, access points, and IoT gateways. It provides stream processing capabilities similar to Apache Flink but with a footprint suitable for RTOS environments with limited RAM and Flash storage.

## Features

- **Zero-Copy Processing**: Uses FlatBuffers for direct binary access without deserialization
- **Flash-Native Storage**: WAL and state storage optimized for NOR/NAND Flash
- **At-Least-Once Semantics**: Guaranteed delivery through persistent WAL and offset tracking
- **Stream Operations**: Sliding/Tumbling windows, Hash Join, Filter, Map
- **Minimal Footprint**: Designed for RTOS with limited RAM (< 64KB typical)
- **No Heap Allocation**: Uses `no_std` Rust with static memory allocation

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        Pipeline                              │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐  │
│  │ Source  │───▶│ Window  │───▶│  Join   │───▶│  Sink   │  │
│  └─────────┘    └─────────┘    └─────────┘    └─────────┘  │
│       │              │              │              │        │
│       └──────────────┴──────────────┴──────────────┘        │
│                            │                                 │
│                    ┌───────▼───────┐                        │
│                    │ State Store   │                        │
│                    │ (Flash KV)    │                        │
│                    └───────────────┘                        │
└──────────────────────────────────────────────────────────────┘
                            │
                    ┌───────▼───────┐
                    │     WAL       │
                    │ (Flash Ring)  │
                    └───────────────┘
```

## Quick Start

### Rust API

```rust
use microstream::prelude::*;

// Build a pipeline
let (pipeline, _) = PipelineBuilder::new(1)
    .source("traffic_events")
    .sliding_window(Duration::from_secs(30), Duration::from_secs(10))
    .join_lookup("device_table", "mac_addr")
    .filter()
    .sink("alerts")
    .build()?;

// Ingest data
executor.submit(record)?;

// Process
executor.process(&mut pipeline, &mut operators)?;
```

### C API

```c
#include "microstream.h"

// Initialize engine
mse_init_default();

// Create pipeline
mse_pipeline_t* p = mse_pipeline_create(1);
mse_pipeline_add_source(p, "traffic");
mse_pipeline_add_window(p, MSE_WINDOW_SLIDING, 30000, 10000);
mse_pipeline_add_join_lookup(p, "devices", "mac_addr");
mse_pipeline_add_sink(p, alert_callback, NULL);
mse_pipeline_start(p);

// Ingest data (from interrupt or driver)
mse_ingest(p, data, len, timestamp);

// Process in main task
mse_process(p, NULL);

// Commit processed data
mse_commit(p, offset);
```

## Core Components

### Write-Ahead Log (WAL)
- Circular buffer on Flash for durability
- Supports at-least-once delivery semantics
- Automatic recovery on restart

### State Store
- LSM-Tree based key-value store
- MemTable (RAM) + SSTables (Flash)
- TTL support for automatic expiration
- Background compaction

### Ring Buffer
- Lock-free SPSC buffer for hot data
- Safe for interrupt-to-task communication
- Configurable overflow policy

### Window Operators
- Tumbling windows (non-overlapping)
- Sliding windows (overlapping)
- Session windows (gap-based)
- Watermark-based triggering

### Join Operators
- Lookup join against Flash-backed tables
- Stream-stream join with time windows
- Left outer join support

## Building

### Requirements
- Rust 1.70+ with `no_std` support
- ARM cross-compilation toolchain (for embedded targets)

### Build for embedded
```bash
# Add embedded target
rustup target add thumbv7em-none-eabihf

# Build static library
cargo build --release --target thumbv7em-none-eabihf
```

### Build for testing (host)
```bash
cargo build --features std
cargo test
```

## Integration with RTOS

MicroStream Engine is designed to integrate with various RTOS:

- **FreeRTOS**: Use the C API from a FreeRTOS task
- **Zephyr**: Compatible with Zephyr's threading model
- **ThreadX**: Works with ThreadX semaphores and queues
- **Bare metal**: Can run in a simple super-loop

### Memory Layout Example

```
Flash Layout (4MB):
┌────────────────────────┐ 0x000000
│     WAL (2MB)          │
│   - Segments: 512x4KB  │
├────────────────────────┤ 0x200000
│   State Store (1.2MB)  │
│   - SSTables           │
├────────────────────────┤ 0x330000
│  Window Buffer (800KB) │
│   - Overflow storage   │
└────────────────────────┘ 0x400000

RAM Layout (64KB):
┌────────────────────────┐ 0x0000
│   Ring Buffer (8KB)    │
├────────────────────────┤ 0x2000
│   MemTable (4KB)       │
├────────────────────────┤ 0x3000
│   Window State (4KB)   │
├────────────────────────┤ 0x4000
│   Join Buffer (4KB)    │
├────────────────────────┤ 0x5000
│   Stack/Other (44KB)   │
└────────────────────────┘ 0x10000
```

## Performance

Typical performance on ARM Cortex-M4 @ 168MHz:

- **Throughput**: ~10,000 events/second
- **Latency**: < 1ms per event (without Flash I/O)
- **Memory**: < 20KB RAM for basic pipeline
- **Flash Writes**: Batched for wear leveling

## License

MIT OR Apache-2.0

## Contributing

Contributions are welcome! Please see CONTRIBUTING.md for guidelines.
