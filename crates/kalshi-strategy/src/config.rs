use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub version: String,
    pub default_profile: String,
    pub rules: Rules,
    pub profiles: BTreeMap<String, Profile>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Rules {
    pub twap_window_s: f64,
    pub index_hold_s: f64,
    pub index_max_age_s: f64,
    pub sigma_grid_min_s: f64,
    pub sigma_grid_max_s: f64,
    pub q_min: f64,
    pub q_max: f64,
    pub mb_trem_min: f64,
    pub mb_trem_max: f64,
    pub mb_min_q: f64,
    pub mb_ask_min: f64,
    pub mb_ask_max: f64,
    pub mb_walk: f64,
    pub mb_limit_cap: f64,
    pub mb_first_max_tries: u32,
    pub mb2_trem_min: f64,
    pub mb2_trem_max: f64,
    pub mb2_min_q: f64,
    pub mb2_min_gap_s: f64,
    pub stop_q: f64,
    pub stop_min_gap_s: f64,
    pub stop_walk: f64,
    pub stop_min_trem: f64,
    pub c1_trem_min: f64,
    pub c1_trem_max: f64,
    pub c1_k_min: u32,
    pub c1_k_max: u32,
    pub c1_min_q: f64,
    pub c1_ask_min: f64,
    pub c1_ask_max: f64,
    pub c1_walk: f64,
    pub c1_max_fills_per_event: u32,
    pub c1_max_events: u32,
    pub c1_flip_max_gap_s: f64,
    pub c1_entry_trem_min: f64,
    pub c1_proj_gate: bool,
    pub fee_rate: f64,
    pub loss_streak_stop: u32,
    pub error_halt_n: u32,
    pub unknown_halt_s: f64,
    pub balance_frac: f64,
    pub balance_refresh_s: f64,
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
pub struct Profile {
    #[serde(default)]
    pub first_usd: Option<f64>,
    #[serde(default)]
    pub second_usd: Option<f64>,
    #[serde(default)]
    pub first_shares: Option<f64>,
    #[serde(default)]
    pub second_shares: Option<f64>,
    pub mb_market_cap_usd: f64,
    pub c1_shares: f64,
    pub c1_cap_scope: String,
    pub c1_market_cap_usd: f64,
    pub daily_stop_usd: f64,
    pub total_exposure_usd: f64,
    pub sigma_floor_bp: f64,
    pub sigma_mult: f64,
}

impl Config {
    pub fn parse(s: &str) -> Result<Self> {
        let c: Config = serde_json::from_str(s).context("config JSON 解析失败")?;
        c.validate()?;
        Ok(c)
    }

    pub fn load(p: &Path) -> Result<Self> {
        Self::parse(&std::fs::read_to_string(p).with_context(|| format!("读 {}", p.display()))?)
    }

    pub fn profile(&self, name: Option<&str>) -> Result<&Profile> {
        let n = name.unwrap_or(&self.default_profile);
        self.profiles
            .get(n)
            .with_context(|| format!("profile {n} 不存在"))
    }

    pub fn validate(&self) -> Result<()> {
        let r = &self.rules;
        if !(0.0 < r.q_min && r.q_min < r.q_max && r.q_max < 1.0) {
            bail!("q_min/q_max 非法");
        }
        if r.c1_k_min > r.c1_k_max || r.mb_trem_min > r.mb_trem_max || r.c1_trem_min > r.c1_trem_max
        {
            bail!("区间上下限颠倒");
        }
        if !self.profiles.contains_key(&self.default_profile) {
            bail!("default_profile {} 不在 profiles 里", self.default_profile);
        }
        for (n, p) in &self.profiles {
            let first = p.first_usd.is_some() || p.first_shares.is_some();
            if !first || p.daily_stop_usd <= 0.0 || p.mb_market_cap_usd <= 0.0 {
                bail!("profile {n}:缺首笔仓位或上限非正");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_half_poly_sizes() {
        let c = Config::parse(include_str!("../../../config/runner.example.json")).unwrap();
        let p = c.profile(None).unwrap();
        assert_eq!(c.default_profile, "half-poly");
        assert_eq!(
            (p.first_usd, p.second_usd, p.c1_shares),
            (Some(45.0), Some(30.0), 38.0)
        );
        assert_eq!(
            (p.mb_market_cap_usd, p.c1_market_cap_usd, p.daily_stop_usd),
            (112.0, 112.0, 100.0)
        );
        assert_eq!((c.rules.c1_k_min, c.rules.c1_k_max), (4, 10));
        assert!(c.profile(Some("nope")).is_err());
    }

    #[test]
    fn repo_config_schema_compatible() {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../configs/kalshi-v1.json");
        if p.exists() {
            Config::load(&p).unwrap();
        }
    }
}
