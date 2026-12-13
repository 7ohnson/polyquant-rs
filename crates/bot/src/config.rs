use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub assets: Vec<String>,
    /// Length of the contracts to trade. Polymarket lists 5 and 15, Kalshi 15.
    pub interval_min: u32,
    pub strategy: strategy::Config,
    pub risk: risk::Limits,
    pub paper: Paper,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Paper {
    /// Orders fill against the book this long after the decision. Use your own measured value.
    pub latency_ms: u32,
    pub balance_usd: f64,
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        use anyhow::Context;
        let text = std::fs::read_to_string(path).with_context(|| path.display().to_string())?;
        let c: Config = serde_json::from_str(&text).with_context(|| path.display().to_string())?;
        c.validate()?;
        Ok(c)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.assets.is_empty(), "assets must not be empty");
        anyhow::ensure!(self.interval_min >= 1, "interval_min must be at least 1");
        anyhow::ensure!(
            self.paper.balance_usd.is_finite() && self.paper.balance_usd > 0.0,
            "paper.balance_usd must be positive"
        );
        self.strategy.validate()?;
        self.risk.validate()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    fn check(v: &Value, doc: &str) {
        for (name, v) in v.as_object().into_iter().flatten() {
            match v {
                Value::Object(_) => check(v, doc),
                _ => assert!(
                    doc.contains(&format!("| `{name}` | {v} |")),
                    "docs/CONFIG.md does not explain {name} with its sample value {v}"
                ),
            }
        }
    }

    #[test]
    fn every_setting_is_documented() {
        let v = serde_json::from_str(include_str!("../../../config/kalshi.json")).unwrap();
        check(&v, include_str!("../../../docs/CONFIG.md"));
    }
}
