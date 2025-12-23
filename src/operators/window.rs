//! Window Operator - Time-based grouping of stream events.
//!
//! This module provides window operators for grouping events by time:
//!
//! - **Tumbling Window**: Non-overlapping, fixed-size windows
//! - **Sliding Window**: Overlapping windows with configurable slide
//! - **Session Window**: Gap-based windows that close after inactivity
//!
//! ## Example
//!
//! ```ignore
//! // 30-second tumbling window
//! let window = WindowOp::tumbling(Duration::from_secs(30));
//!
//! // 1-minute sliding window with 10-second slide
//! let window = WindowOp::sliding(Duration::from_secs(60), Duration::from_secs(10));
//! ```

use crate::error::{Error, Result};
use crate::types::{ProcessResult, Timestamp, Duration, EventId};
use crate::pipeline::Record;
use crate::pipeline::executor::{Operator, ProcessContext};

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

/// Window trigger type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowTrigger {
    /// Trigger when watermark passes window end.
    Watermark,
    /// Trigger after a count of events.
    Count(usize),
    /// Trigger periodically (for early results).
    ProcessingTime(u64),
}

impl Default for WindowTrigger {
    fn default() -> Self {
        Self::Watermark
    }
}

/// Window configuration.
#[derive(Debug, Clone, Copy)]
pub struct WindowConfig {
    /// Window type.
    pub window_type: WindowType,
    /// Window size in milliseconds.
    pub size_ms: u64,
    /// Slide interval in milliseconds (for sliding windows).
    pub slide_ms: u64,
    /// Gap timeout in milliseconds (for session windows).
    pub gap_ms: u64,
    /// Trigger type.
    pub trigger: WindowTrigger,
    /// Allowed lateness in milliseconds.
    pub allowed_lateness_ms: u64,
}

impl WindowConfig {
    /// Create a tumbling window configuration.
    pub fn tumbling(size: Duration) -> Self {
        Self {
            window_type: WindowType::Tumbling,
            size_ms: size.as_millis(),
            slide_ms: size.as_millis(),
            gap_ms: 0,
            trigger: WindowTrigger::Watermark,
            allowed_lateness_ms: 0,
        }
    }

    /// Create a sliding window configuration.
    pub fn sliding(size: Duration, slide: Duration) -> Self {
        Self {
            window_type: WindowType::Sliding,
            size_ms: size.as_millis(),
            slide_ms: slide.as_millis(),
            gap_ms: 0,
            trigger: WindowTrigger::Watermark,
            allowed_lateness_ms: 0,
        }
    }

    /// Create a session window configuration.
    pub fn session(gap: Duration) -> Self {
        Self {
            window_type: WindowType::Session,
            size_ms: 0, // Session windows have no fixed size
            slide_ms: 0,
            gap_ms: gap.as_millis(),
            trigger: WindowTrigger::Watermark,
            allowed_lateness_ms: 0,
        }
    }

    /// Set the trigger type.
    pub fn with_trigger(mut self, trigger: WindowTrigger) -> Self {
        self.trigger = trigger;
        self
    }

    /// Set allowed lateness.
    pub fn with_lateness(mut self, lateness: Duration) -> Self {
        self.allowed_lateness_ms = lateness.as_millis();
        self
    }
}

/// State of a single window.
#[derive(Debug, Clone)]
pub struct WindowState<const CAP: usize = 64> {
    /// Window start timestamp.
    pub start: Timestamp,
    /// Window end timestamp.
    pub end: Timestamp,
    /// Records in this window.
    pub records: heapless::Vec<Record, CAP>,
    /// Event count.
    pub count: usize,
    /// Whether the window has been triggered.
    pub triggered: bool,
}

impl<const CAP: usize> WindowState<CAP> {
    /// Create a new window state.
    pub fn new(start: Timestamp, end: Timestamp) -> Self {
        Self {
            start,
            end,
            records: heapless::Vec::new(),
            count: 0,
            triggered: false,
        }
    }

    /// Add a record to the window.
    pub fn add(&mut self, record: Record) -> Result<()> {
        self.records.push(record).map_err(|_| Error::WindowFull)?;
        self.count += 1;
        Ok(())
    }

    /// Check if a timestamp belongs to this window.
    pub fn contains(&self, timestamp: Timestamp) -> bool {
        timestamp.0 >= self.start.0 && timestamp.0 < self.end.0
    }

    /// Clear the window.
    pub fn clear(&mut self) {
        self.records.clear();
        self.count = 0;
        self.triggered = false;
    }
}

/// Window operator.
pub struct WindowOp<const MAX_WINDOWS: usize = 8, const WINDOW_CAP: usize = 64> {
    /// Window configuration.
    config: WindowConfig,
    /// Active windows.
    windows: heapless::Vec<WindowState<WINDOW_CAP>, MAX_WINDOWS>,
    /// Current watermark.
    watermark: Timestamp,
    /// Event counter (for count-based triggers).
    event_count: usize,
}

impl<const MAX_WINDOWS: usize, const WINDOW_CAP: usize> WindowOp<MAX_WINDOWS, WINDOW_CAP> {
    /// Create a new window operator.
    pub fn new(config: WindowConfig) -> Self {
        Self {
            config,
            windows: heapless::Vec::new(),
            watermark: Timestamp::ZERO,
            event_count: 0,
        }
    }

    /// Create a tumbling window operator.
    pub fn tumbling(size: Duration) -> Self {
        Self::new(WindowConfig::tumbling(size))
    }

    /// Create a sliding window operator.
    pub fn sliding(size: Duration, slide: Duration) -> Self {
        Self::new(WindowConfig::sliding(size, slide))
    }

    /// Create a session window operator.
    pub fn session(gap: Duration) -> Self {
        Self::new(WindowConfig::session(gap))
    }

    /// Get the window that contains the given timestamp.
    fn get_or_create_window(&mut self, timestamp: Timestamp) -> Result<usize> {
        // Check existing windows
        for (idx, window) in self.windows.iter().enumerate() {
            if window.contains(timestamp) {
                return Ok(idx);
            }
        }

        // Create new window
        let (start, end) = self.calculate_window_bounds(timestamp);

        // Check if we have space
        if self.windows.is_full() {
            // Try to evict an old window
            self.evict_old_windows()?;
        }

        let window = WindowState::new(start, end);
        self.windows.push(window).map_err(|_| Error::WindowFull)?;

        Ok(self.windows.len() - 1)
    }

    /// Calculate window start and end for a timestamp.
    fn calculate_window_bounds(&self, timestamp: Timestamp) -> (Timestamp, Timestamp) {
        match self.config.window_type {
            WindowType::Tumbling | WindowType::Sliding => {
                let size = self.config.size_ms;
                let start = (timestamp.0 / size) * size;
                let end = start + size;
                (Timestamp(start), Timestamp(end))
            }
            WindowType::Session => {
                // Session windows start at event time and extend with gap
                let start = timestamp;
                let end = Timestamp(timestamp.0 + self.config.gap_ms);
                (start, end)
            }
        }
    }

    /// Evict old windows that have been triggered.
    fn evict_old_windows(&mut self) -> Result<()> {
        // Remove triggered windows
        let mut i = 0;
        while i < self.windows.len() {
            if self.windows[i].triggered {
                self.windows.remove(i);
            } else {
                i += 1;
            }
        }

        if self.windows.is_full() {
            return Err(Error::WindowFull);
        }

        Ok(())
    }

    /// Get windows that should be triggered.
    fn get_triggerable_windows(&mut self, watermark: Timestamp) -> heapless::Vec<usize, MAX_WINDOWS> {
        let mut indices = heapless::Vec::new();

        for (idx, window) in self.windows.iter().enumerate() {
            if window.triggered {
                continue;
            }

            let should_trigger = match self.config.trigger {
                WindowTrigger::Watermark => {
                    watermark.0 >= window.end.0
                }
                WindowTrigger::Count(count) => {
                    window.count >= count
                }
                WindowTrigger::ProcessingTime(_) => {
                    // Would need a timer callback
                    false
                }
            };

            if should_trigger {
                let _ = indices.push(idx);
            }
        }

        indices
    }

    /// Get the number of active windows.
    pub fn window_count(&self) -> usize {
        self.windows.len()
    }

    /// Get the total number of buffered records.
    pub fn buffered_count(&self) -> usize {
        self.windows.iter().map(|w| w.count).sum()
    }
}

impl<const MAX_WINDOWS: usize, const WINDOW_CAP: usize> Operator for WindowOp<MAX_WINDOWS, WINDOW_CAP> {
    fn process(&mut self, ctx: &mut ProcessContext) -> Result<ProcessResult> {
        let timestamp = ctx.record.timestamp;

        // Check for late data
        if timestamp.0 < self.watermark.0.saturating_sub(self.config.allowed_lateness_ms) {
            // Too late, drop the event
            return Ok(ProcessResult::Filtered);
        }

        // For sliding windows, a record may belong to multiple windows
        match self.config.window_type {
            WindowType::Sliding => {
                // Calculate all windows this record belongs to
                let size = self.config.size_ms;
                let slide = self.config.slide_ms;

                // Find the earliest window that contains this timestamp
                let mut window_start = (timestamp.0 / slide) * slide;
                if window_start + size <= timestamp.0 {
                    window_start += slide;
                }

                // Add to all applicable windows
                while window_start <= timestamp.0 {
                    let start = Timestamp(window_start);
                    let end = Timestamp(window_start + size);

                    if timestamp.0 >= window_start && timestamp.0 < window_start + size {
                        // Find or create this window
                        let mut found = false;
                        for window in self.windows.iter_mut() {
                            if window.start == start && window.end == end {
                                window.add(ctx.record.clone())?;
                                found = true;
                                break;
                            }
                        }

                        if !found {
                            if self.windows.is_full() {
                                self.evict_old_windows()?;
                            }
                            let mut window = WindowState::new(start, end);
                            window.add(ctx.record.clone())?;
                            self.windows.push(window).map_err(|_| Error::WindowFull)?;
                        }
                    }

                    window_start += slide;
                }
            }
            WindowType::Tumbling | WindowType::Session => {
                let idx = self.get_or_create_window(timestamp)?;
                self.windows[idx].add(ctx.record.clone())?;
            }
        }

        self.event_count += 1;

        // Check for count-based trigger
        if let WindowTrigger::Count(count) = self.config.trigger {
            let indices = self.get_triggerable_windows(self.watermark);
            for idx in indices {
                self.windows[idx].triggered = true;
                for record in self.windows[idx].records.iter() {
                    ctx.emit(record.clone())?;
                }
            }
            if !indices.is_empty() {
                return Ok(ProcessResult::Ready);
            }
        }

        Ok(ProcessResult::Buffered)
    }

    fn on_watermark(&mut self, watermark: Timestamp) -> Result<heapless::Vec<Record, 16>> {
        self.watermark = watermark;

        let mut output = heapless::Vec::new();

        // Get windows to trigger
        let indices = self.get_triggerable_windows(watermark);

        for idx in indices {
            if idx < self.windows.len() {
                self.windows[idx].triggered = true;

                // Emit all records from this window
                for record in self.windows[idx].records.iter() {
                    let _ = output.push(record.clone());
                }
            }
        }

        // Clean up old windows
        let _ = self.evict_old_windows();

        Ok(output)
    }

    fn checkpoint(&mut self) -> Result<()> {
        // Would serialize window state to Flash
        Ok(())
    }

    fn name(&self) -> &'static str {
        match self.config.window_type {
            WindowType::Tumbling => "tumbling_window",
            WindowType::Sliding => "sliding_window",
            WindowType::Session => "session_window",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_record(ts: u64, value: &[u8]) -> Record {
        Record::new(
            EventId::new(ts),
            Timestamp::from_millis(ts),
            b"key",
            value,
        ).unwrap()
    }

    #[test]
    fn test_tumbling_window() {
        let mut window: WindowOp<8, 32> = WindowOp::tumbling(Duration::from_secs(10));

        // Add events in first window (0-10s)
        let r1 = make_record(1000, b"a");
        let r2 = make_record(5000, b"b");
        let r3 = make_record(9000, b"c");

        let mut ctx1 = ProcessContext::new(&r1, Timestamp::ZERO, 0);
        assert_eq!(window.process(&mut ctx1).unwrap(), ProcessResult::Buffered);

        let mut ctx2 = ProcessContext::new(&r2, Timestamp::ZERO, 0);
        window.process(&mut ctx2).unwrap();

        let mut ctx3 = ProcessContext::new(&r3, Timestamp::ZERO, 0);
        window.process(&mut ctx3).unwrap();

        assert_eq!(window.window_count(), 1);
        assert_eq!(window.buffered_count(), 3);

        // Advance watermark past window end
        let triggered = window.on_watermark(Timestamp::from_secs(11)).unwrap();
        assert_eq!(triggered.len(), 3);
    }

    #[test]
    fn test_sliding_window() {
        let mut window: WindowOp<8, 32> = WindowOp::sliding(
            Duration::from_secs(10),
            Duration::from_secs(5),
        );

        // Add event at 7 seconds - should be in windows [0-10] and [5-15]
        let r = make_record(7000, b"x");
        let mut ctx = ProcessContext::new(&r, Timestamp::ZERO, 0);
        window.process(&mut ctx).unwrap();

        // Should have created 2 windows
        assert_eq!(window.window_count(), 2);
    }

    #[test]
    fn test_window_lateness() {
        let config = WindowConfig::tumbling(Duration::from_secs(10))
            .with_lateness(Duration::from_secs(5));
        let mut window: WindowOp<8, 32> = WindowOp::new(config);

        // Set watermark at 20 seconds
        window.on_watermark(Timestamp::from_secs(20)).unwrap();

        // Event at 16 seconds should be accepted (within lateness)
        let r1 = make_record(16000, b"late");
        let mut ctx1 = ProcessContext::new(&r1, Timestamp::from_secs(20), 0);
        assert_eq!(window.process(&mut ctx1).unwrap(), ProcessResult::Buffered);

        // Event at 10 seconds should be dropped (too late)
        let r2 = make_record(10000, b"too_late");
        let mut ctx2 = ProcessContext::new(&r2, Timestamp::from_secs(20), 0);
        assert_eq!(window.process(&mut ctx2).unwrap(), ProcessResult::Filtered);
    }
}
