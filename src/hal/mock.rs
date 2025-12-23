//! Mock Flash implementation for testing.
//!
//! This module provides an in-memory Flash simulation that behaves like
//! real Flash memory (erase-before-write semantics, sector-based erasure).

#[cfg(feature = "alloc")]
extern crate alloc;

#[cfg(feature = "alloc")]
use alloc::vec::Vec;

use crate::error::{Error, Result};
use crate::hal::flash::{Flash, FlashConfig, FlashExt};

/// Mock Flash storage for testing.
///
/// This simulates Flash memory behavior:
/// - All bytes start as 0xFF (erased state)
/// - Writing can only change bits from 1 to 0
/// - Erasing a sector sets all bytes to 0xFF
#[cfg(feature = "alloc")]
pub struct MockFlash {
    /// Simulated Flash memory.
    data: Vec<u8>,
    /// Flash configuration.
    config: FlashConfig,
    /// Erase count per sector.
    erase_counts: Vec<u32>,
    /// Bad sectors (for NAND simulation).
    bad_sectors: Vec<bool>,
    /// Whether to simulate write errors.
    simulate_errors: bool,
    /// Error counter for deterministic testing.
    error_countdown: Option<usize>,
}

#[cfg(feature = "alloc")]
impl MockFlash {
    /// Create a new mock Flash with default configuration.
    pub fn new() -> Self {
        Self::with_config(FlashConfig::nor_flash_4kb())
    }

    /// Create a new mock Flash with custom configuration.
    pub fn with_config(config: FlashConfig) -> Self {
        let sector_count = config.sector_count;
        Self {
            data: alloc::vec![0xFF; config.total_size],
            config,
            erase_counts: alloc::vec![0; sector_count],
            bad_sectors: alloc::vec![false; sector_count],
            simulate_errors: false,
            error_countdown: None,
        }
    }

    /// Create a small mock Flash for unit tests (64KB).
    pub fn small() -> Self {
        let config = FlashConfig {
            total_size: 64 * 1024,
            page_size: 256,
            sector_size: 4096,
            sector_count: 16,
            write_alignment: 1,
            read_alignment: 1,
        };
        Self::with_config(config)
    }

    /// Enable error simulation.
    pub fn with_errors(mut self) -> Self {
        self.simulate_errors = true;
        self
    }

    /// Set a countdown until the next error.
    pub fn error_after(&mut self, operations: usize) {
        self.error_countdown = Some(operations);
    }

    /// Check if the next operation should fail.
    fn should_fail(&mut self) -> bool {
        if let Some(ref mut count) = self.error_countdown {
            if *count == 0 {
                self.error_countdown = None;
                return true;
            }
            *count -= 1;
        }
        false
    }

    /// Get raw access to the data for testing.
    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Get mutable access to the data for testing.
    pub fn data_mut(&mut self) -> &mut [u8] {
        &mut self.data
    }

    /// Mark a sector as bad.
    pub fn set_bad_sector(&mut self, sector: usize) {
        if sector < self.bad_sectors.len() {
            self.bad_sectors[sector] = true;
        }
    }

    /// Check if a byte can be written (Flash semantics: can only set 1->0).
    fn can_write_byte(existing: u8, new: u8) -> bool {
        // Check that we're only clearing bits, not setting them
        (existing & new) == new
    }

    /// Validate that a write operation follows Flash semantics.
    fn validate_write(&self, offset: usize, data: &[u8]) -> Result<()> {
        for (i, &new_byte) in data.iter().enumerate() {
            let addr = offset + i;
            if addr >= self.data.len() {
                return Err(Error::FlashAddressOutOfBounds);
            }
            let existing = self.data[addr];
            if !Self::can_write_byte(existing, new_byte) {
                // Would need to erase first
                return Err(Error::FlashWriteFailed);
            }
        }
        Ok(())
    }
}

#[cfg(feature = "alloc")]
impl Default for MockFlash {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "alloc")]
impl Flash for MockFlash {
    fn read(&mut self, offset: usize, buffer: &mut [u8]) -> Result<usize> {
        if self.should_fail() {
            return Err(Error::FlashReadFailed);
        }

        if offset >= self.data.len() {
            return Err(Error::FlashAddressOutOfBounds);
        }

        let available = self.data.len() - offset;
        let to_read = buffer.len().min(available);

        buffer[..to_read].copy_from_slice(&self.data[offset..offset + to_read]);
        Ok(to_read)
    }

    fn write(&mut self, offset: usize, data: &[u8]) -> Result<usize> {
        if self.should_fail() {
            return Err(Error::FlashWriteFailed);
        }

        // Check alignment
        if !self.config.is_write_aligned(offset) {
            return Err(Error::FlashAlignmentError);
        }

        // Check bounds
        if offset + data.len() > self.data.len() {
            return Err(Error::FlashAddressOutOfBounds);
        }

        // Validate Flash write semantics
        self.validate_write(offset, data)?;

        // Check for bad sector
        let sector = self.config.sector_index(offset);
        if sector < self.bad_sectors.len() && self.bad_sectors[sector] {
            return Err(Error::FlashWriteFailed);
        }

        // Perform write
        self.data[offset..offset + data.len()].copy_from_slice(data);
        Ok(data.len())
    }

    fn erase_sector(&mut self, sector: usize) -> Result<()> {
        if self.should_fail() {
            return Err(Error::FlashEraseFailed);
        }

        if sector >= self.config.sector_count {
            return Err(Error::FlashAddressOutOfBounds);
        }

        if self.bad_sectors[sector] {
            return Err(Error::FlashEraseFailed);
        }

        let start = self.config.sector_start(sector);
        let end = start + self.config.sector_size;

        // Set all bytes to 0xFF (erased state)
        for byte in &mut self.data[start..end] {
            *byte = 0xFF;
        }

        // Increment erase count
        self.erase_counts[sector] += 1;

        Ok(())
    }

    fn config(&self) -> &FlashConfig {
        &self.config
    }

    fn sync(&mut self) -> Result<()> {
        // Mock Flash is always in sync
        Ok(())
    }
}

#[cfg(feature = "alloc")]
impl FlashExt for MockFlash {
    fn sector_erase_count(&self, sector: usize) -> Option<u32> {
        self.erase_counts.get(sector).copied()
    }

    fn is_bad_sector(&self, sector: usize) -> bool {
        self.bad_sectors.get(sector).copied().unwrap_or(false)
    }

    fn mark_bad_sector(&mut self, sector: usize) -> Result<()> {
        if sector >= self.bad_sectors.len() {
            return Err(Error::FlashAddressOutOfBounds);
        }
        self.bad_sectors[sector] = true;
        Ok(())
    }
}

/// Fixed-size mock Flash for no_std testing (no heap allocation).
///
/// This is a compile-time sized Flash for use in truly no_std environments.
pub struct StaticMockFlash<const SIZE: usize, const SECTOR_SIZE: usize> {
    data: [u8; SIZE],
    config: FlashConfig,
}

impl<const SIZE: usize, const SECTOR_SIZE: usize> StaticMockFlash<SIZE, SECTOR_SIZE> {
    /// Create a new static mock Flash.
    pub const fn new() -> Self {
        Self {
            data: [0xFF; SIZE],
            config: FlashConfig {
                total_size: SIZE,
                page_size: 256,
                sector_size: SECTOR_SIZE,
                sector_count: SIZE / SECTOR_SIZE,
                write_alignment: 1,
                read_alignment: 1,
            },
        }
    }

    /// Get raw access to the data.
    pub fn data(&self) -> &[u8; SIZE] {
        &self.data
    }
}

impl<const SIZE: usize, const SECTOR_SIZE: usize> Default for StaticMockFlash<SIZE, SECTOR_SIZE> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const SIZE: usize, const SECTOR_SIZE: usize> Flash for StaticMockFlash<SIZE, SECTOR_SIZE> {
    fn read(&mut self, offset: usize, buffer: &mut [u8]) -> Result<usize> {
        if offset >= SIZE {
            return Err(Error::FlashAddressOutOfBounds);
        }

        let available = SIZE - offset;
        let to_read = buffer.len().min(available);

        buffer[..to_read].copy_from_slice(&self.data[offset..offset + to_read]);
        Ok(to_read)
    }

    fn write(&mut self, offset: usize, data: &[u8]) -> Result<usize> {
        if offset + data.len() > SIZE {
            return Err(Error::FlashAddressOutOfBounds);
        }

        // Validate Flash write semantics (can only set bits to 0)
        for (i, &new_byte) in data.iter().enumerate() {
            let existing = self.data[offset + i];
            if (existing & new_byte) != new_byte {
                return Err(Error::FlashWriteFailed);
            }
        }

        self.data[offset..offset + data.len()].copy_from_slice(data);
        Ok(data.len())
    }

    fn erase_sector(&mut self, sector: usize) -> Result<()> {
        if sector >= SIZE / SECTOR_SIZE {
            return Err(Error::FlashAddressOutOfBounds);
        }

        let start = sector * SECTOR_SIZE;
        let end = start + SECTOR_SIZE;

        for byte in &mut self.data[start..end] {
            *byte = 0xFF;
        }

        Ok(())
    }

    fn config(&self) -> &FlashConfig {
        &self.config
    }
}

#[cfg(all(test, feature = "alloc"))]
mod tests {
    use super::*;

    #[test]
    fn test_mock_flash_read_write() {
        let mut flash = MockFlash::small();

        // Write some data
        let data = [0x12, 0x34, 0x56, 0x78];
        assert_eq!(flash.write(0, &data).unwrap(), 4);

        // Read it back
        let mut buffer = [0u8; 4];
        assert_eq!(flash.read(0, &mut buffer).unwrap(), 4);
        assert_eq!(buffer, data);
    }

    #[test]
    fn test_mock_flash_erase_before_write() {
        let mut flash = MockFlash::small();

        // First write
        flash.write(0, &[0x00]).unwrap();

        // Second write should fail (can't change 0 back to 1)
        assert!(flash.write(0, &[0xFF]).is_err());

        // Erase the sector
        flash.erase_sector(0).unwrap();

        // Now we can write again
        flash.write(0, &[0xAB]).unwrap();

        let mut buf = [0u8; 1];
        flash.read(0, &mut buf).unwrap();
        assert_eq!(buf[0], 0xAB);
    }

    #[test]
    fn test_mock_flash_erase_count() {
        let mut flash = MockFlash::small();

        assert_eq!(flash.sector_erase_count(0), Some(0));

        flash.erase_sector(0).unwrap();
        assert_eq!(flash.sector_erase_count(0), Some(1));

        flash.erase_sector(0).unwrap();
        flash.erase_sector(0).unwrap();
        assert_eq!(flash.sector_erase_count(0), Some(3));
    }

    #[test]
    fn test_mock_flash_bad_sector() {
        let mut flash = MockFlash::small();

        flash.set_bad_sector(1);
        assert!(flash.is_bad_sector(1));
        assert!(!flash.is_bad_sector(0));

        // Writing to bad sector should fail
        let sector_start = flash.config().sector_size;
        assert!(flash.write(sector_start, &[0x00]).is_err());
    }

    #[test]
    fn test_static_mock_flash() {
        // 16KB Flash with 4KB sectors
        let mut flash: StaticMockFlash<16384, 4096> = StaticMockFlash::new();

        flash.write(100, &[0x11, 0x22, 0x33]).unwrap();

        let mut buf = [0u8; 3];
        flash.read(100, &mut buf).unwrap();
        assert_eq!(buf, [0x11, 0x22, 0x33]);
    }
}
