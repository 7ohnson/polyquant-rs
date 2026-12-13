//! Exponential backoff: base * 2^n capped at `cap`, with 20% jitter so that many clients do not reconnect
//! in step. A connection that lived at least `stable_s` resets it.

#[derive(Debug, Clone)]
pub struct Backoff {
    pub base: f64,
    pub cap: f64,
    pub stable_s: f64,
    pub n: u32,
}

impl Default for Backoff {
    fn default() -> Self {
        Backoff {
            base: 1.0,
            cap: 60.0,
            stable_s: 60.0,
            n: 0,
        }
    }
}

impl Backoff {
    pub fn new(base: f64, cap: f64, stable_s: f64) -> Self {
        Backoff {
            base,
            cap,
            stable_s,
            n: 0,
        }
    }

    /// Seconds to wait. `rnd` is in [0, 1).
    pub fn next_with(&mut self, conn_lived_s: f64, rnd: f64) -> f64 {
        if conn_lived_s >= self.stable_s {
            self.n = 0;
        }
        let d = self.cap.min(self.base * 2f64.powi(self.n.min(62) as i32));
        self.n += 1;
        d * (0.8 + 0.4 * rnd)
    }

    pub fn next(&mut self, conn_lived_s: f64) -> f64 {
        self.next_with(conn_lived_s, rand::random::<f64>())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn growth_cap_reset() {
        let mut b = Backoff::new(1.0, 8.0, 60.0);
        let v: Vec<f64> = (0..5).map(|_| b.next_with(0.0, 0.5)).collect();
        assert_eq!(v, vec![1.0, 2.0, 4.0, 8.0, 8.0]);
        assert_eq!(b.next_with(120.0, 0.5), 1.0);
        let lo = Backoff::new(1.0, 8.0, 60.0).next_with(0.0, 0.0);
        let hi = Backoff::new(1.0, 8.0, 60.0).next_with(0.0, 0.999_999);
        assert!((0.8..0.81).contains(&lo) && (1.19..1.2).contains(&hi));
    }
}
