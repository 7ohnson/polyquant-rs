//! Log throttling: one line per key and interval; the next one says how many were suppressed.

use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::Level;

pub struct Throttle {
    every: Duration,
    last: HashMap<String, Instant>,
    suppressed: HashMap<String, u64>,
}

impl Throttle {
    pub fn new(every_s: f64) -> Self {
        Throttle {
            every: Duration::from_secs_f64(every_s),
            last: HashMap::new(),
            suppressed: HashMap::new(),
        }
    }

    /// Returns whether the line was written.
    pub fn log(&mut self, key: &str, level: Level, msg: impl FnOnce() -> String) -> bool {
        let now = Instant::now();
        let ok = self
            .last
            .get(key)
            .is_none_or(|t| now.duration_since(*t) >= self.every);
        if !ok {
            *self.suppressed.entry(key.to_string()).or_default() += 1;
            return false;
        }
        let n = self.suppressed.remove(key).unwrap_or(0);
        let tail = if n > 0 {
            format!(" ({n} similar suppressed)")
        } else {
            String::new()
        };
        let m = msg();
        match level {
            Level::ERROR => tracing::error!("{m}{tail}"),
            Level::WARN => tracing::warn!("{m}{tail}"),
            Level::INFO => tracing::info!("{m}{tail}"),
            _ => tracing::debug!("{m}{tail}"),
        }
        self.last.insert(key.to_string(), now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn throttles() {
        let mut t = Throttle::new(60.0);
        assert!(t.log("a", Level::WARN, || "x".into()));
        assert!(!t.log("a", Level::WARN, || "x".into()));
        assert!(t.log("b", Level::WARN, || "y".into()));
        assert_eq!(t.suppressed.get("a"), Some(&1));
    }
}
