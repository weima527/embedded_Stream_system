//! Hardware Abstraction Layer (HAL) for MicroStream Engine.
//!
//! This module provides traits and implementations for interacting with
//! Flash storage on embedded systems. It abstracts away the specifics of
//! different Flash types (NOR, NAND) and filesystems (LittleFS, raw).

mod flash;
mod mock;

pub use flash::*;
pub use mock::MockFlash;
