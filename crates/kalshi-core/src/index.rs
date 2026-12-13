//! CF Benchmarks index state (BRTI, ETHUSD_RTI, ...): latest value and 60-second average. Markets settle on
//! that average, and the exchange publishes it only on the 1 Hz channel, so a local average backs it up.

use crate::fixed::round_dp;
use std::collections::{HashMap, VecDeque};

pub const HIST_CAP: usize = 400;

#[derive(Debug, Clone, Default)]
pub struct IndexState {
    pub px: Option<f64>,
    pub srv_ms: Option<i64>,
    /// Local receive time, Unix seconds.
    pub recv: Option<f64>,
    pub ch: String,
    pub avg_srv: Option<f64>,
    pub avg_srv_recv: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct IndexTracker {
    pub state: HashMap<String, IndexState>,
    /// (channel, index id) to [(server ms, or local ms when absent; value)]
    pub hist: HashMap<(String, String), VecDeque<(f64, f64)>>,
}

impl IndexTracker {
    pub fn update(
        &mut self,
        ch: &str,
        iid: &str,
        val: f64,
        avg: Option<f64>,
        srv_ms: Option<i64>,
        now: f64,
    ) {
        let cur = self.state.entry(iid.to_string()).or_default();
        cur.px = Some(val);
        cur.srv_ms = srv_ms;
        cur.recv = Some(now);
        cur.ch = ch.to_string();
        if let Some(a) = avg {
            cur.avg_srv = Some(a);
            cur.avg_srv_recv = Some(now);
        }
        let t = srv_ms.map(|s| s as f64).unwrap_or(now * 1000.0);
        let h = self
            .hist
            .entry((ch.to_string(), iid.to_string()))
            .or_default();
        if h.len() >= HIST_CAP {
            h.pop_front();
        }
        h.push_back((t, val));
    }

    pub fn get(&self, iid: &str) -> Option<&IndexState> {
        self.state.get(iid)
    }

    /// 60-second average and where it came from: the server value if received within 5 s, else the local
    /// average of the 1 Hz history, else of the 5 Hz history.
    pub fn avg60(&self, iid: &str, now: f64) -> (Option<f64>, Option<String>) {
        if let Some(cur) = self.state.get(iid) {
            if let Some(a) = cur.avg_srv {
                if now - cur.avg_srv_recv.unwrap_or(0.0) <= 5.0 {
                    return (Some(a), Some("server".into()));
                }
            }
        }
        for ch in ["cfbenchmarks_value", "cfbenchmarks_value_5hz"] {
            if let Some(h) = self.hist.get(&(ch.to_string(), iid.to_string())) {
                let cut = now * 1000.0 - 60000.0;
                let xs: Vec<f64> = h
                    .iter()
                    .filter(|(t, _)| *t > cut)
                    .map(|(_, v)| *v)
                    .collect();
                if !xs.is_empty() {
                    let avg = xs.iter().sum::<f64>() / xs.len() as f64;
                    return (Some(round_dp(avg, 4)), Some(format!("local_{ch}")));
                }
            }
        }
        (None, None)
    }

    pub fn ids_sorted(&self) -> Vec<String> {
        let mut v: Vec<String> = self.state.keys().cloned().collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn avg60_local_then_server() {
        let mut t = IndexTracker::default();
        let now = 1_800_000_000.0;
        for i in 0..60 {
            t.update(
                "cfbenchmarks_value",
                "BRTI",
                60000.0 + i as f64,
                None,
                Some(((now - 59.5 + i as f64) * 1000.0) as i64),
                now,
            );
        }
        assert_eq!(
            t.avg60("BRTI", now),
            (Some(60029.5), Some("local_cfbenchmarks_value".into()))
        );
        t.update("cfbenchmarks_value", "BRTI", 1.0, Some(60001.0), None, now);
        assert_eq!(t.avg60("BRTI", now + 5.0).1.as_deref(), Some("server"));
        assert_eq!(
            t.avg60("BRTI", now + 5.1).1.as_deref(),
            Some("local_cfbenchmarks_value")
        );
        assert_eq!(t.avg60("NOPE", now), (None, None));
    }
}
