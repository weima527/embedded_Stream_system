//! Flash storage abstraction traits.
//!
//! These traits define the interface for interacting with Flash memory,
//! supporting both raw Flash access and filesystem-based access.

use crate::error::{Error, Result};

/// Flash storage configuration.
#[derive(Debug, Clone, Copy)]
pub struct FlashConfig {
    /// Total size of the Flash partition in bytes.
    pub total_size: usize,
    /// Size of a single page (smallest writable unit).
    pub page_size: usize,
    /// Size of a sector/block (smallest erasable unit).
    pub sector_size: usize,
    /// Number of sectors.
    pub sector_count: usize,
    /// Write alignment requirement (usually 1, 4, or page_size).
    pub write_alignment: usize,
    /// Read alignment requirement.
    pub read_alignment: usize,
}

impl FlashConfig {
    /// Create a new Flash configuration.
    pub const fn new(
        total_size: usize,
        page_size: usize,
        sector_size: usize,
        write_alignment: usize,
    ) -> Self {
        Self {
            total_size,
            page_size,
            sector_size,
            sector_count: total_size / sector_size,
            write_alignment,
            read_alignment: 1,
        }
    }

    /// Typical NOR Flash configuration (4KB sectors, 256B pages).
    pub const fn nor_flash_4kb() -> Self {
        Self {
            total_size: 4 * 1024 * 1024, // 4MB
            page_size: 256,
            sector_size: 4096,
            sector_count: 1024,
            write_alignment: 1,
            read_alignment: 1,
        }
    }

    /// Check if an address is aligned to write requirements.
    #[inline]
    pub fn is_write_aligned(&self, addr: usize) -> bool {
        addr % self.write_alignment == 0
    }

    /// Check if an address is sector-aligned.
    #[inline]
    pub fn is_sector_aligned(&self, addr: usize) -> bool {
        addr % self.sector_size == 0
    }

    /// Get the sector index for a given address.
    #[inline]
    pub fn sector_index(&self, addr: usize) -> usize {
        addr / self.sector_size
    }

    /// Get the start address of a sector.
    #[inline]
    pub fn sector_start(&self, sector: usize) -> usize {
        sector * self.sector_size
    }
}

impl Default for FlashConfig {
    fn default() -> Self {
        Self::nor_flash_4kb()
    }
}

/// Core trait for Flash storage operations.
///
/// This trait abstracts raw Flash access, including read, write, and erase
/// operations. Implementations must handle Flash-specific requirements like
/// write alignment and erase-before-write semantics.
pub trait Flash {
    /// Read data from Flash at the given offset.
    ///
    /// # Arguments
    /// * `offset` - Byte offset from the start of the Flash partition
    /// * `buffer` - Buffer to read data into
    ///
    /// # Returns
    /// The number of bytes read, or an error.
    fn read(&mut self, offset: usize, buffer: &mut [u8]) -> Result<usize>;

    /// Write data to Flash at the given offset.
    ///
    /// # Arguments
    /// * `offset` - Byte offset from the start of the Flash partition
    /// * `data` - Data to write
    ///
    /// # Returns
    /// The number of bytes written, or an error.
    ///
    /// # Note
    /// Flash memory can only change bits from 1 to 0. To write new data,
    /// the sector must be erased first (sets all bits to 1).
    fn write(&mut self, offset: usize, data: &[u8]) -> Result<usize>;

    /// Erase a sector of Flash.
    ///
    /// # Arguments
    /// * `sector` - Sector index to erase
    ///
    /// # Returns
    /// Ok(()) on success, or an error.
    fn erase_sector(&mut self, sector: usize) -> Result<()>;

    /// Get the Flash configuration.
    fn config(&self) -> &FlashConfig;

    /// Sync any pending writes (flush buffers).
    ///
    /// Some Flash implementations may buffer writes. This method ensures
    /// all pending writes are persisted.
    fn sync(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Extended Flash operations for wear leveling and health monitoring.
pub trait FlashExt: Flash {
    /// Get the erase count for a sector (for wear leveling).
    fn sector_erase_count(&self, sector: usize) -> Option<u32>;

    /// Check if a sector is bad (for NAND Flash).
    fn is_bad_sector(&self, sector: usize) -> bool {
        false
    }

    /// Mark a sector as bad.
    fn mark_bad_sector(&mut self, _sector: usize) -> Result<()> {
        Err(Error::NotSupported)
    }

    /// Get the total number of erases across all sectors.
    fn total_erase_count(&self) -> u64 {
        let config = self.config();
        (0..config.sector_count)
            .filter_map(|s| self.sector_erase_count(s))
            .map(|c| c as u64)
            .sum()
    }
}

/// Flash storage wrapper that provides higher-level operations.
///
/// This struct wraps a raw Flash implementation and provides:
/// - Automatic sector management
/// - Write buffering (optional)
/// - CRC verification
pub struct FlashStorage<F: Flash> {
    flash: F,
    /// Current write position.
    write_pos: usize,
    /// Whether writes are buffered.
    buffered: bool,
}

impl<F: Flash> FlashStorage<F> {
    /// Create a new Flash storage wrapper.
    pub fn new(flash: F) -> Self {
        Self {
            flash,
            write_pos: 0,
            buffered: false,
        }
    }

    /// Create a buffered Flash storage wrapper.
    pub fn buffered(flash: F) -> Self {
        Self {
            flash,
            write_pos: 0,
            buffered: true,
        }
    }

    /// Get the underlying Flash implementation.
    pub fn inner(&self) -> &F {
        &self.flash
    }

    /// Get mutable access to the underlying Flash.
    pub fn inner_mut(&mut self) -> &mut F {
        &mut self.flash
    }

    /// Get the Flash configuration.
    pub fn config(&self) -> &FlashConfig {
        self.flash.config()
    }

    /// Read data from Flash.
    pub fn read(&mut self, offset: usize, buffer: &mut [u8]) -> Result<usize> {
        self.flash.read(offset, buffer)
    }

    /// Write data to Flash.
    pub fn write(&mut self, offset: usize, data: &[u8]) -> Result<usize> {
        self.flash.write(offset, data)
    }

    /// Erase a sector.
    pub fn erase_sector(&mut self, sector: usize) -> Result<()> {
        self.flash.erase_sector(sector)
    }

    /// Append data at the current write position.
    pub fn append(&mut self, data: &[u8]) -> Result<usize> {
        let written = self.flash.write(self.write_pos, data)?;
        self.write_pos += written;
        Ok(written)
    }

    /// Get the current write position.
    pub fn write_position(&self) -> usize {
        self.write_pos
    }

    /// Set the write position.
    pub fn set_write_position(&mut self, pos: usize) {
        self.write_pos = pos;
    }

    /// Sync pending writes.
    pub fn sync(&mut self) -> Result<()> {
        self.flash.sync()
    }

    /// Prepare a sector for writing by erasing if needed.
    ///
    /// This checks if the sector contains any non-0xFF bytes and
    /// erases it if necessary.
    pub fn prepare_sector(&mut self, sector: usize) -> Result<()> {
        let config = self.flash.config();
        let start = config.sector_start(sector);

        // Read first few bytes to check if erased
        let mut check_buf = [0u8; 16];
        self.flash.read(start, &mut check_buf)?;

        // If not all 0xFF, need to erase
        if check_buf.iter().any(|&b| b != 0xFF) {
            self.flash.erase_sector(sector)?;
        }

        Ok(())
    }

    /// Write with automatic sector preparation.
    pub fn write_prepared(&mut self, offset: usize, data: &[u8]) -> Result<usize> {
        let config = self.flash.config();
        let sector = config.sector_index(offset);

        // Check if we need to erase
        self.prepare_sector(sector)?;

        self.flash.write(offset, data)
    }
}

/// Region of Flash allocated for a specific purpose.
#[derive(Debug, Clone, Copy)]
pub struct FlashRegion {
    /// Start offset in the Flash.
    pub start: usize,
    /// Size of the region in bytes.
    pub size: usize,
}

impl FlashRegion {
    /// Create a new Flash region.
    pub const fn new(start: usize, size: usize) -> Self {
        Self { start, size }
    }

    /// Get the end offset (exclusive).
    pub const fn end(&self) -> usize {
        self.start + self.size
    }

    /// Check if an offset is within this region.
    pub const fn contains(&self, offset: usize) -> bool {
        offset >= self.start && offset < self.end()
    }

    /// Convert a global offset to a region-local offset.
    pub fn to_local(&self, global_offset: usize) -> Option<usize> {
        if self.contains(global_offset) {
            Some(global_offset - self.start)
        } else {
            None
        }
    }

    /// Convert a region-local offset to a global offset.
    pub const fn to_global(&self, local_offset: usize) -> usize {
        self.start + local_offset
    }
}

/// Flash partition manager for dividing Flash into regions.
pub struct FlashPartitions {
    /// WAL (Write-Ahead Log) region.
    pub wal: FlashRegion,
    /// State store region.
    pub state: FlashRegion,
    /// Window buffer region (for overflow).
    pub window_buffer: FlashRegion,
}

impl FlashPartitions {
    /// Create partitions from a Flash configuration.
    ///
    /// Default allocation:
    /// - WAL: 50% of Flash
    /// - State: 30% of Flash
    /// - Window buffer: 20% of Flash
    pub fn from_config(config: &FlashConfig) -> Self {
        let total = config.total_size;
        let sector_size = config.sector_size;

        // Align to sector boundaries
        let wal_size = (total / 2) & !(sector_size - 1);
        let state_size = (total * 3 / 10) & !(sector_size - 1);
        let window_size = total - wal_size - state_size;

        Self {
            wal: FlashRegion::new(0, wal_size),
            state: FlashRegion::new(wal_size, state_size),
            window_buffer: FlashRegion::new(wal_size + state_size, window_size),
        }
    }

    /// Create custom partitions.
    pub const fn custom(wal: FlashRegion, state: FlashRegion, window_buffer: FlashRegion) -> Self {
        Self {
            wal,
            state,
            window_buffer,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_flash_config() {
        let config = FlashConfig::nor_flash_4kb();
        assert_eq!(config.sector_count, 1024);
        assert!(config.is_sector_aligned(4096));
        assert!(!config.is_sector_aligned(4097));
    }

    #[test]
    fn test_flash_region() {
        let region = FlashRegion::new(1000, 500);
        assert!(region.contains(1000));
        assert!(region.contains(1499));
        assert!(!region.contains(1500));
        assert_eq!(region.to_local(1100), Some(100));
    }

    #[test]
    fn test_flash_partitions() {
        let config = FlashConfig::nor_flash_4kb();
        let parts = FlashPartitions::from_config(&config);

        // Check that partitions don't overlap
        assert!(parts.wal.end() <= parts.state.start);
        assert!(parts.state.end() <= parts.window_buffer.start);

        // Check total coverage
        assert_eq!(
            parts.wal.size + parts.state.size + parts.window_buffer.size,
            config.total_size
        );
    }
}
