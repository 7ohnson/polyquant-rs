use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub struct RateLimiter {
    interval: f64,
    tau: f64,
    base: f64,
    cap: f64,
    tat: f64,
    blocked_until: f64,
    pub n429: u32,
    pub total_429: u64,
    pub by_endpoint: BTreeMap<String, u64>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::new(2.0, 2, 1.0, 60.0)
    }
}

impl RateLimiter {
    pub fn new(rate: f64, burst: u32, backoff_base_s: f64, backoff_cap_s: f64) -> Self {
        let rate = if rate.is_finite() && rate > 0.0 {
            rate
        } else {
            2.0
        };
        RateLimiter {
            interval: 1.0 / rate,
            tau: (burst.max(1) - 1) as f64 / rate,
            base: backoff_base_s,
            cap: backoff_cap_s,
            tat: 0.0,
            blocked_until: 0.0,
            n429: 0,
            total_429: 0,
            by_endpoint: BTreeMap::new(),
        }
    }

    pub fn reserve(&mut self, now: f64) -> f64 {
        let start = now.max(self.blocked_until).max(self.tat - self.tau);
        self.tat = self.tat.max(start) + self.interval;
        start - now
    }

    pub fn try_reserve(&mut self, now: f64) -> Result<(), f64> {
        self.try_reserve_keep(now, 0)
    }

    pub fn try_reserve_keep(&mut self, now: f64, keep: u32) -> Result<(), f64> {
        let start = now.max(self.blocked_until).max(self.tat - self.tau);
        let last = self.tat.max(start) + self.interval * keep as f64 - self.tau;
        let need = if keep == 0 { start } else { start.max(last) };
        let wait = need - now;
        if wait > 1e-9 {
            return Err(wait);
        }
        self.tat = self.tat.max(start) + self.interval;
        Ok(())
    }

    pub fn on_429(&mut self, now: f64, retry_after: Option<f64>, endpoint: Option<&str>) -> f64 {
        *self
            .by_endpoint
            .entry(endpoint.unwrap_or("other").to_string())
            .or_insert(0) += 1;
        let mut delay = self
            .cap
            .min(self.base * 2f64.powi(self.n429.min(62) as i32));
        if let Some(ra) = retry_after {
            delay = self.cap.min(delay.max(ra));
        }
        self.n429 += 1;
        self.total_429 += 1;
        self.blocked_until = self.blocked_until.max(now + delay);
        delay
    }

    pub fn on_success(&mut self) {
        self.n429 = 0;
    }

    pub fn backoff_left(&self, now: f64) -> f64 {
        (self.blocked_until - now).max(0.0)
    }
}

pub fn parse_retry_after(v: Option<&str>, now_wall: f64) -> Option<f64> {
    let v = v?;
    if let Ok(x) = v.trim().parse::<f64>() {
        return Some(0.0f64.max(x));
    }
    chrono::DateTime::parse_from_rfc2822(v.trim())
        .ok()
        .map(|d| 0.0f64.max(d.timestamp() as f64 - now_wall))
}

pub fn endpoint_class(method: &str, path: &str, params: &[(&str, &str)]) -> &'static str {
    let path = path.split('?').next().unwrap_or(path);
    if path.starts_with("/exchange/status") {
        return "status";
    }
    if path == "/markets" {
        return if params
            .iter()
            .any(|(k, v)| *k == "status" && *v == "settled")
        {
            "settled"
        } else {
            "markets"
        };
    }
    if path.starts_with("/markets/") {
        return "market";
    }
    if path.starts_with("/portfolio/balance") {
        return "balance";
    }
    if path.contains("orders") {
        return match method {
            "POST" => "order_create",
            "DELETE" => "order_cancel",
            _ => "order_get",
        };
    }
    "other"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gcra_and_backoff_match_python_formula() {
        let mut l = RateLimiter::default();
        assert_eq!(l.reserve(10.0), 0.0);
        assert_eq!(l.reserve(10.0), 0.0);
        assert!((l.reserve(10.0) - 0.5).abs() < 1e-12);
        let mut l = RateLimiter::default();
        assert_eq!(l.on_429(0.0, None, Some("order_create")), 1.0);
        assert_eq!(l.on_429(0.0, None, None), 2.0);
        assert_eq!(l.on_429(0.0, Some(3.0), None), 4.0);
        assert_eq!(l.on_429(0.0, Some(30.0), None), 30.0);
        assert_eq!(l.on_429(0.0, Some(500.0), None), 60.0);
        assert_eq!(l.n429, 5);
        assert_eq!(l.by_endpoint.get("order_create"), Some(&1));
        assert_eq!(l.by_endpoint.get("other"), Some(&4));
        assert!((l.reserve(1.0) - 59.0).abs() < 1e-9);
        l.on_success();
        assert_eq!(l.n429, 0);
    }

    #[test]
    fn retry_after_and_endpoint_class() {
        assert_eq!(parse_retry_after(None, 0.0), None);
        assert_eq!(parse_retry_after(Some("2"), 0.0), Some(2.0));
        assert_eq!(parse_retry_after(Some(" 1.5 "), 0.0), Some(1.5));
        assert_eq!(parse_retry_after(Some("-3"), 0.0), Some(0.0));
        assert_eq!(parse_retry_after(Some("soon"), 0.0), None);
        let t = 1_445_412_480.0; // Wed, 21 Oct 2015 07:28:00 GMT
        assert_eq!(
            parse_retry_after(Some("Wed, 21 Oct 2015 07:28:00 GMT"), t - 7.0),
            Some(7.0)
        );
        assert_eq!(endpoint_class("GET", "/exchange/status", &[]), "status");
        assert_eq!(
            endpoint_class("GET", "/markets", &[("status", "settled")]),
            "settled"
        );
        assert_eq!(endpoint_class("GET", "/markets", &[]), "markets");
        assert_eq!(endpoint_class("GET", "/markets/KX-1", &[]), "market");
        assert_eq!(endpoint_class("GET", "/portfolio/balance", &[]), "balance");
        assert_eq!(
            endpoint_class("POST", "/portfolio/events/orders", &[]),
            "order_create"
        );
        assert_eq!(
            endpoint_class("DELETE", "/portfolio/events/orders/x", &[]),
            "order_cancel"
        );
        assert_eq!(
            endpoint_class("GET", "/portfolio/orders/x", &[]),
            "order_get"
        );
        assert_eq!(endpoint_class("GET", "/portfolio/orders", &[]), "order_get");
        assert_eq!(endpoint_class("GET", "/x", &[]), "other");
    }

    #[test]
    fn try_reserve_never_waits_or_consumes() {
        let mut l = RateLimiter::default();
        assert!(l.try_reserve(0.0).is_ok());
        assert!(l.try_reserve(0.0).is_ok());
        let w = l.try_reserve(0.0).unwrap_err();
        assert!((w - 0.5).abs() < 1e-9);
        assert!((l.try_reserve(0.0).unwrap_err() - 0.5).abs() < 1e-9, "没占");
        assert!(l.try_reserve(0.5).is_ok());
        assert!(l.try_reserve(0.5).is_err());
        l.on_429(1.0, Some(3.0), None);
        assert!((l.try_reserve(1.0).unwrap_err() - 3.0).abs() < 1e-9);
        assert!(l.try_reserve(4.0).is_ok());
    }

    #[test]
    fn try_reserve_keep_leaves_tokens() {
        let mut l = RateLimiter::default();
        assert!(l.try_reserve_keep(0.0, 1).is_ok());
        assert!(l.try_reserve_keep(0.0, 1).is_err());
        assert!(l.try_reserve_keep(0.0, 0).is_ok());
        assert!(l.try_reserve_keep(0.0, 0).is_err());
        assert!(l.try_reserve_keep(0.5, 1).is_err());
        assert!(l.try_reserve_keep(0.5, 0).is_ok());
        assert!(l.try_reserve_keep(1.0, 1).is_err());
        assert!(l.try_reserve_keep(1.5, 1).is_ok());
    }
}
