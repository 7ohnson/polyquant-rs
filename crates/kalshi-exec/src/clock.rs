//! Time source, replaceable so that tests need not wait.

use std::time::Instant;

pub trait Clock: Send + Sync {
    /// Unix seconds. Compared with decision and close times.
    fn wall(&self) -> f64;
    /// Seconds that never jump. Used for every interval.
    fn mono(&self) -> f64;
}

pub struct SystemClock(Instant);

impl Default for SystemClock {
    fn default() -> Self {
        SystemClock(Instant::now())
    }
}

impl Clock for SystemClock {
    fn wall(&self) -> f64 {
        kalshi_core::wall_s()
    }
    fn mono(&self) -> f64 {
        self.0.elapsed().as_secs_f64()
    }
}
