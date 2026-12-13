//! Records Kalshi 15-minute crypto markets to disk. Reads only, never places an order.
//!
//! ```text
//! <data_dir>/2026-01-31/13.jsonl.gz      every frame received in that UTC hour, text unchanged
//! <data_dir>/snap_2026-01-31.jsonl.gz    one row per market and second
//! <data_dir>/settled_2026-01-31.jsonl    results
//! <data_dir>/health.json                 current state, replaced every minute
//! <data_dir>/health_2026-01-31.jsonl     the same, one line per minute
//! ```
//!
//! A restart appends a new gzip member to the current file, so readers must accept multi-member files.

pub mod collector;
pub mod run;
pub mod snapshot;
pub mod throttle;
pub mod writer;

/// Seconds on a clock that never steps, for timeouts.
pub fn mono_s() -> f64 {
    use std::{sync::OnceLock, time::Instant};
    static T0: OnceLock<Instant> = OnceLock::new();
    T0.get_or_init(Instant::now).elapsed().as_secs_f64()
}
