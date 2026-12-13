//! Fair value of an "average above strike" contract.
//!
//! The contract settles on the mean of 60 one-second index samples taken just before the close. Inside
//! that window part of the mean is already known, so the fair value is not a plain price-vs-strike
//! normal: the known samples are locked in and only the remaining ones carry variance.

use std::collections::BTreeMap;

pub const EPS: f64 = 1e-9;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FairConfig {
    /// Samples in the settlement average.
    pub window_s: i64,
    /// A tick may stand in for this many following seconds without one.
    pub hold_s: f64,
    /// No fair value when the newest tick is older than this.
    pub max_age_s: f64,
    /// One-second volatility is measured on at least / at most this many trailing seconds.
    pub sigma_min_s: i64,
    pub sigma_max_s: i64,
    /// Second, slower volatility estimate. The larger of the two is used. 0 turns it off.
    pub sigma_long_s: i64,
    pub sigma_long_mult: f64,
    /// Volatility floor per second, in basis points of price.
    pub sigma_floor_bp: f64,
    pub q_min: f64,
    pub q_max: f64,
}

/// Index ticks resampled onto whole source seconds.
#[derive(Debug, Clone, Default)]
pub struct IndexSeries {
    /// (recv, px) of the newest tick by source time.
    last: Option<(f64, f64)>,
    /// Ticks by source time in milliseconds.
    ticks: BTreeMap<i64, f64>,
}

const KEEP_MS: i64 = 1_500_000;

impl IndexSeries {
    pub fn push(&mut self, recv_s: f64, src_s: f64, px: f64) {
        if !(px.is_finite() && px > 0.0 && src_s.is_finite()) {
            return;
        }
        let ms = (src_s * 1000.0).round() as i64;
        if self.ticks.last_key_value().is_none_or(|(k, _)| ms >= *k) {
            // A price that was already old when it arrived counts from its own time.
            self.last = Some((recv_s.min(src_s), px));
        }
        self.ticks.insert(ms, px);
        while let Some((&k, _)) = self.ticks.first_key_value() {
            if ms - k <= KEEP_MS {
                break;
            }
            self.ticks.pop_first();
        }
    }

    pub fn last(&self) -> Option<(f64, f64)> {
        self.last
    }

    /// Value at whole second `s`: the latest tick at or before it, if it is no older than `hold_s`.
    fn at(&self, s: i64, hold_s: f64) -> Option<f64> {
        let (&k, &v) = self.ticks.range(..=s * 1000).next_back()?;
        (s * 1000 - k <= (hold_s * 1000.0) as i64).then_some(v)
    }

    /// Mean over whole seconds `lo..=hi`. One missing second makes it `None`.
    pub fn mean(&self, lo: i64, hi: i64, hold_s: f64) -> Option<f64> {
        if hi < lo {
            return None;
        }
        let mut sum = 0.0;
        for s in lo..=hi {
            sum += self.at(s, hold_s)?;
        }
        Some(sum / (hi - lo + 1) as f64)
    }

    /// Standard deviation of one-second changes over up to `max_s` seconds ending at `now_s`.
    fn sigma(&self, now_s: i64, min_s: i64, max_s: i64, hold_s: f64) -> Option<f64> {
        let mut pts = Vec::with_capacity(max_s as usize + 1);
        for back in 0..=max_s {
            match self.at(now_s - back, hold_s) {
                Some(v) => pts.push(v),
                None => break,
            }
        }
        if (pts.len() as i64) < min_s + 1 || pts.len() < 3 {
            return None;
        }
        let d: Vec<f64> = pts.windows(2).map(|w| w[0] - w[1]).collect();
        let n = d.len() as f64;
        let m = d.iter().sum::<f64>() / n;
        Some((d.iter().map(|x| (x - m).powi(2)).sum::<f64>() / (n - 1.0)).sqrt())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub struct Fair {
    /// Probability that Up wins.
    pub q_up: f64,
    /// Projected settlement average.
    pub proj: f64,
    /// Standard error of the projection.
    pub se: f64,
}

fn phi(z: f64) -> f64 {
    0.5 * (1.0 + libm::erf(z / std::f64::consts::SQRT_2))
}

/// `now` is the decision second. Every sample used has a source time at or before it.
pub fn fair(
    cfg: &FairConfig,
    ix: &IndexSeries,
    now: i64,
    close_ts: i64,
    strike: f64,
) -> Result<Fair, &'static str> {
    let (recv, px) = ix.last().ok_or("index_missing")?;
    if now as f64 - recv > cfg.max_age_s + EPS {
        return Err("index_stale");
    }
    let (lo, hi) = (close_ts - cfg.window_s, close_ts - 1);
    // The sample for `now` itself is usually still in flight, so only completed seconds are locked in.
    let seen_hi = (now - 1).min(hi);
    let (mut sum, mut seen) = (0.0, 0);
    for s in lo..=seen_hi {
        sum += ix.at(s, cfg.hold_s).ok_or("index_gap")?;
        seen += 1;
    }
    let left = cfg.window_s - seen;
    let proj = (sum + px * left as f64) / cfg.window_s as f64;
    let sure = |up: bool| if up { cfg.q_max } else { cfg.q_min };
    if left == 0 {
        return Ok(Fair {
            q_up: sure(proj >= strike),
            proj,
            se: 0.0,
        });
    }
    let mut sig = ix
        .sigma(now - 1, cfg.sigma_min_s, cfg.sigma_max_s, cfg.hold_s)
        .ok_or("sigma_short")?
        .max(px * cfg.sigma_floor_bp / 1e4);
    if cfg.sigma_long_s > 0 {
        let long = ix
            .sigma(now - 1, cfg.sigma_long_s, cfg.sigma_long_s, cfg.hold_s)
            .ok_or("sigma_long_short")?;
        sig = sig.max(long * cfg.sigma_long_mult);
    }
    // Variance of the sum of the remaining samples of a random walk: the k-th nearest sample (0-based, of
    // n) is shared by n-k terms, which collapses to sum of offset * (2(n-k) - 1).
    let first = lo.max(seen_hi + 1);
    let unit: f64 = (0..left)
        .map(|k| (first + k - now).max(0) as f64 * (2 * (left - k) - 1) as f64)
        .sum();
    let se = sig * unit.sqrt() / cfg.window_s as f64;
    let q_up = if se <= 0.0 {
        sure(proj >= strike)
    } else {
        phi((proj - strike) / se).clamp(cfg.q_min, cfg.q_max)
    };
    Ok(Fair { q_up, proj, se })
}

#[cfg(test)]
mod tests {
    use super::*;

    pub fn cfg() -> FairConfig {
        FairConfig {
            window_s: 60,
            hold_s: 3.0,
            max_age_s: 3.0,
            sigma_min_s: 15,
            sigma_max_s: 60,
            sigma_long_s: 0,
            sigma_long_mult: 1.0,
            sigma_floor_bp: 0.1,
            q_min: 0.001,
            q_max: 0.999,
        }
    }

    fn series(from: i64, to: i64, f: impl Fn(i64) -> f64) -> IndexSeries {
        let mut s = IndexSeries::default();
        for t in from..=to {
            s.push(t as f64, t as f64, f(t));
        }
        s
    }

    #[test]
    fn at_the_money_is_a_coin_flip() {
        let s = series(0, 880, |t| 100.0 + (t % 2) as f64 * 0.02);
        let f = fair(&cfg(), &s, 880, 1000, 100.0).unwrap();
        assert!((f.q_up - 0.5).abs() < 0.1, "{f:?}");
    }

    #[test]
    fn locked_samples_outweigh_a_late_spot_move() {
        // 50 of 60 samples sit 1.0 above the strike, then spot drops 1.0 below it. A spot-only model says
        // Down, the settlement average is still clearly Up.
        let s = series(0, 990, |t| if t < 990 { 101.0 } else { 99.0 });
        let f = fair(&cfg(), &s, 990, 1000, 100.0).unwrap();
        assert!(f.proj > 100.5 && f.q_up > 0.95, "{f:?}");
    }

    #[test]
    fn variance_formula_matches_brute_force() {
        // Sum over all pairs of min(offset_i, offset_j).
        for left in 1..20i64 {
            let off: Vec<i64> = (0..left).collect();
            let brute: i64 = off
                .iter()
                .flat_map(|a| off.iter().map(move |b| *a.min(b)))
                .sum();
            let fast: i64 = (0..left).map(|k| k * (2 * (left - k) - 1)).sum();
            assert_eq!(brute, fast);
        }
    }

    #[test]
    fn missing_or_stale_data_gives_no_price() {
        let mut s = series(0, 960, |_| 100.0);
        assert_eq!(fair(&cfg(), &s, 970, 1000, 100.0), Err("index_stale"));
        s.push(980.0, 980.0, 100.0);
        assert_eq!(fair(&cfg(), &s, 980, 1000, 100.0), Err("index_gap"));
    }

    #[test]
    fn an_old_tick_arriving_late_is_not_the_current_price() {
        let mut s = series(0, 10, |_| 100.0);
        s.push(11.0, 5.0, 50.0);
        assert_eq!(s.last(), Some((10.0, 100.0)));
    }
}
