//! Run summary.

use market::{Account, Settlement};
use risk::Verdict;
use std::collections::{BTreeMap, BTreeSet};
use strategy::Decision;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Stats {
    markets: BTreeSet<String>,
    why: BTreeMap<(&'static str, String), u64>,
    pub orders: u64,
    pub blocked: u64,
    pub pnl: Vec<f64>,
    pub synthetic: bool,
    pub disconnects: u64,
}

impl Stats {
    /// True the first time a market is seen.
    pub fn market(&mut self, id: &str) -> bool {
        self.markets.insert(id.to_string())
    }
    pub fn feed_note(&mut self, connected: bool, detail: &str) {
        self.synthetic |= detail == crate::synth::MARK;
        self.disconnects += u64::from(!connected);
    }
    pub fn settled(&mut self, s: &Settlement) {
        self.pnl.push(s.pnl);
    }
    pub fn decision(&mut self, d: &Decision, v: Option<Verdict>) {
        let why = match v {
            Some(Verdict::Pass) => {
                self.orders += 1;
                "order".to_string()
            }
            Some(Verdict::Block(w) | Verdict::Halt(w)) => {
                self.blocked += 1;
                format!("risk: {w}")
            }
            None => d.why.to_string(),
        };
        *self.why.entry((d.rule, why)).or_default() += 1;
    }

    pub fn print(&self, a: &Account) {
        let n = self.pnl.len();
        let wins = self.pnl.iter().filter(|p| **p > 0.0).count();
        let (mut sum, mut peak, mut dd) = (0.0f64, 0.0f64, 0.0f64);
        for p in &self.pnl {
            sum += p;
            peak = peak.max(sum);
            dd = dd.max(peak - sum);
        }
        println!("markets seen      {}", self.markets.len());
        println!(
            "orders sent       {}   blocked by risk {}",
            self.orders, self.blocked
        );
        println!("markets settled   {n}   profitable {wins}");
        println!("net P&L           {sum:+.2} USD   max drawdown {dd:.2} USD");
        println!(
            "open exposure     {:.2} USD   unknown orders {}",
            a.exposure_usd, a.unknown
        );
        if let Some(h) = &a.halted {
            println!("HALTED            {h}");
        }
        if self.disconnects > 0 {
            println!("feed disconnects  {}", self.disconnects);
        }
        println!("\nseconds per outcome");
        for ((rule, why), c) in &self.why {
            println!("  {rule:<15} {why:<22} {c}");
        }
        if self.synthetic {
            println!("\nThis tape is synthetic. Its P&L says nothing about real markets.");
        }
    }
}
