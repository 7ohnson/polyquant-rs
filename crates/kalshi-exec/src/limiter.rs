//! Token bucket and 429 backoff for GET requests.
//!
//! Nothing waits here: a request that cannot go out now is left for the next tick, because waiting would
//! block the loop that sends orders. Orders and cancels skip the bucket, but their 429s count.

#[derive(Debug, Clone)]
pub struct RateLimiter {
    /// Seconds per token.
    interval: f64,
    /// How far ahead of schedule a burst may run.
    tau: f64,
    /// When the next token is due if the bucket is used at its steady rate.
    due: f64,
    blocked_until: f64,
    /// 429s in a row.
    streak: i32,
}

const BACKOFF_CAP_S: f64 = 60.0;

impl RateLimiter {
    pub fn new(per_second: f64, burst: u32) -> Self {
        RateLimiter {
            interval: 1.0 / per_second,
            tau: f64::from(burst.max(1) - 1) / per_second,
            due: 0.0,
            blocked_until: 0.0,
            streak: 0,
        }
    }

    /// Take a token if one is free now and at least `keep` more stay available. Otherwise nothing is taken
    /// and the error is the number of seconds until it would work.
    pub fn take(&mut self, now: f64, keep: u32) -> Result<(), f64> {
        let after = self.due.max(now) + self.interval * f64::from(keep);
        let wait = self.blocked_until.max(after - self.tau) - now;
        if wait > 1e-9 {
            return Err(wait);
        }
        self.due = self.due.max(now) + self.interval;
        Ok(())
    }

    /// Block for 1, 2, 4 ... seconds, or `retry_after` if that is longer, at most a minute.
    pub fn on_429(&mut self, now: f64, retry_after: Option<f64>) {
        let delay = 2f64
            .powi(self.streak.min(10))
            .max(retry_after.unwrap_or(0.0));
        self.streak += 1;
        self.blocked_until = self.blocked_until.max(now + delay.min(BACKOFF_CAP_S));
    }

    pub fn on_success(&mut self) {
        self.streak = 0;
    }
}

/// `Retry-After` is either seconds or an HTTP date.
pub fn parse_retry_after(v: Option<&str>, now_wall: f64) -> Option<f64> {
    let v = v?.trim();
    let s = match v.parse::<f64>() {
        Ok(x) if x.is_finite() => x,
        _ => chrono::DateTime::parse_from_rfc2822(v).ok()?.timestamp() as f64 - now_wall,
    };
    Some(s.max(0.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn near(r: Result<(), f64>, wait: f64) {
        assert!((r.unwrap_err() - wait).abs() < 1e-9, "{r:?}");
    }

    #[test]
    fn a_refused_take_costs_nothing() {
        let mut l = RateLimiter::new(2.0, 2);
        assert!(l.take(10.0, 0).is_ok());
        assert!(l.take(10.0, 0).is_ok());
        near(l.take(10.0, 0), 0.5);
        near(l.take(10.0, 0), 0.5);
        assert!(l.take(10.5, 0).is_ok());
        assert!(l.take(10.5, 0).is_err());
    }

    #[test]
    fn keep_leaves_tokens_for_the_urgent_caller() {
        let mut l = RateLimiter::new(2.0, 2);
        assert!(l.take(0.0, 1).is_ok());
        assert!(l.take(0.0, 1).is_err());
        assert!(l.take(0.0, 0).is_ok());
        assert!(l.take(0.5, 1).is_err());
        assert!(l.take(0.5, 0).is_ok());
        assert!(l.take(1.0, 1).is_err());
        assert!(l.take(1.5, 1).is_ok());
    }

    #[test]
    fn backoff_doubles_is_capped_and_resets() {
        let mut l = RateLimiter::new(2.0, 2);
        l.on_429(0.0, None);
        near(l.take(0.0, 0), 1.0);
        l.on_429(0.0, None);
        near(l.take(0.0, 0), 2.0);
        l.on_429(0.0, Some(30.0));
        near(l.take(0.0, 0), 30.0);
        l.on_429(0.0, Some(500.0));
        near(l.take(0.0, 0), 60.0);
        assert!(l.take(60.0, 0).is_ok());
        l.on_success();
        l.on_429(100.0, None);
        near(l.take(100.0, 0), 1.0);
    }

    #[test]
    fn retry_after_seconds_or_date() {
        let t = 1_445_412_480.0; // Wed, 21 Oct 2015 07:28:00 GMT
        let date = Some("Wed, 21 Oct 2015 07:28:00 GMT");
        assert_eq!(parse_retry_after(Some(" 1.5 "), 0.0), Some(1.5));
        assert_eq!(parse_retry_after(Some("-3"), 0.0), Some(0.0));
        assert_eq!(parse_retry_after(date, t - 7.0), Some(7.0));
        assert_eq!(parse_retry_after(date, t + 7.0), Some(0.0));
        assert_eq!(parse_retry_after(Some("soon"), 0.0), None);
        assert_eq!(parse_retry_after(None, 0.0), None);
    }
}
