use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub type SleepFuture<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;

pub trait Clock: Send + Sync {
    fn wall(&self) -> f64;
    fn mono(&self) -> f64;
    fn sleep(&self, secs: f64) -> SleepFuture<'_>;
}

pub struct SystemClock {
    start: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        SystemClock {
            start: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn wall(&self) -> f64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0)
    }

    fn mono(&self) -> f64 {
        self.start.elapsed().as_secs_f64()
    }

    fn sleep(&self, secs: f64) -> SleepFuture<'_> {
        let d = if secs.is_finite() && secs > 0.0 {
            Duration::from_secs_f64(secs.min(3600.0))
        } else {
            Duration::ZERO
        };
        Box::pin(tokio::time::sleep(d))
    }
}

pub struct ManualClock {
    t: Mutex<(f64, f64)>,
}

impl ManualClock {
    pub fn new(wall: f64) -> Self {
        ManualClock {
            t: Mutex::new((wall, 1000.0)),
        }
    }

    pub fn advance(&self, secs: f64) {
        if let Ok(mut g) = self.t.lock() {
            g.0 += secs;
            g.1 += secs;
        }
    }

    pub fn set_wall(&self, wall: f64) {
        if let Ok(mut g) = self.t.lock() {
            let d = wall - g.0;
            g.0 = wall;
            if d > 0.0 {
                g.1 += d;
            }
        }
    }
}

impl Clock for ManualClock {
    fn wall(&self) -> f64 {
        self.t.lock().map(|g| g.0).unwrap_or(0.0)
    }

    fn mono(&self) -> f64 {
        self.t.lock().map(|g| g.1).unwrap_or(0.0)
    }

    fn sleep(&self, secs: f64) -> SleepFuture<'_> {
        if secs.is_finite() && secs > 0.0 {
            self.advance(secs);
        }
        Box::pin(tokio::task::yield_now())
    }
}
