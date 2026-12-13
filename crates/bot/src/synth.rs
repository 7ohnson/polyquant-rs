//! Synthetic tape: a random-walk index and a market maker that prices each contract from a slightly stale
//! index. It exists so the whole pipeline can run offline with no account and no data. The quotes are
//! made up, so the results carry no information about real markets.

use market::{round_px, Book, Event, Level, MarketMeta, Side, Venue};
use rand::{rngs::StdRng, Rng, SeedableRng};

pub const MARK: &str = "synthetic";
const NS: i64 = 1_000_000_000;

pub fn tape(markets: u32, seed: u64) -> Vec<Event> {
    let mut rng = StdRng::seed_from_u64(seed);
    // Aligned to a quarter hour like the real contracts.
    let first_open: i64 = 1_800_000_000 / 900 * 900;
    let warm = first_open - 400;
    let end = first_open + 900 * markets as i64;
    let mut px = vec![100_000.0f64];
    let mut gauss =
        |sd: f64| -> f64 { sd * ((0..12).map(|_| rng.gen::<f64>()).sum::<f64>() - 6.0) };
    for _ in warm..end {
        let last = *px.last().unwrap();
        px.push(last + gauss(8.0));
    }
    let noise: Vec<f64> = (warm..=end).map(|_| gauss(0.02)).collect();
    let at = |t: i64| px[(t - warm).clamp(0, px.len() as i64 - 1) as usize];
    let mean = |lo: i64, hi: i64| (lo..hi).map(at).sum::<f64>() / (hi - lo) as f64;
    let mut out = vec![Event::Feed {
        recv_ns: warm * NS,
        connected: true,
        detail: MARK.into(),
    }];
    let mut settle = None;
    for t in warm..end {
        out.push(Event::Index {
            recv_ns: t * NS + NS / 20,
            asset: "BTC".into(),
            px: at(t),
            src_ts: t as f64,
        });
        if t < first_open {
            continue;
        }
        let open = first_open + (t - first_open) / 900 * 900;
        let close = open + 900;
        let id = format!("SYNTH-{open}");
        let strike = mean(open - 60, open);
        if t == open {
            if let Some(ev) = settle.take() {
                out.push(ev);
            }
            out.push(Event::Market {
                recv_ns: t * NS + NS / 10,
                meta: MarketMeta {
                    venue: Venue::Kalshi,
                    id: id.clone(),
                    asset: "BTC".into(),
                    open_ts: open,
                    close_ts: close,
                    strike: Some(strike),
                    up_token: String::new(),
                    down_token: String::new(),
                    condition_id: String::new(),
                    neg_risk: false,
                    tick: 0.01,
                    min_shares: 1.0,
                    fee_rate: 0.07,
                },
            });
            settle = Some(Event::Settled {
                recv_ns: close * NS + NS / 10,
                market: id.clone(),
                result: if mean(close - 60, close) >= strike {
                    Side::Up
                } else {
                    Side::Down
                },
            });
        }
        // The maker looks at spot only, two seconds late, and ignores what is already locked in.
        let left = (close - t) as f64;
        let z = (at(t - 2) - strike) / (8.0 * left.max(5.0).sqrt());
        let p = 1.0 / (1.0 + (-1.7 * z).exp()) + noise[(t - warm) as usize];
        let bid = ((p * 100.0).floor() / 100.0 - 0.01).clamp(0.01, 0.97);
        let down = round_px(1.0 - bid - 0.02);
        let side = |best: f64| -> Vec<Level> {
            (0..6)
                .map(|k| round_px(best - 0.01 * k as f64))
                .filter(|p| *p >= 0.01)
                .map(|px| Level { px, sz: 60.0 })
                .collect()
        };
        out.push(Event::Book {
            recv_ns: t * NS + NS / 5,
            exch_ms: Some(t * 1000 + 190),
            market: id,
            book: Book {
                up_bids: side(bid),
                down_bids: side(down),
            },
        });
    }
    out.extend(settle);
    out
}
