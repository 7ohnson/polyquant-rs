use chrono::{FixedOffset, TimeZone};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct AlarmCfg {
    pub name: String,
    pub window_s: f64,
    pub loss_ratio: f64,
    pub min_samples: usize,
    pub silence_s: f64,
    pub write_fail_n: u32,
    pub remind_s: f64,
    pub recover_s: f64,
}

pub fn min_samples_for(window_s: f64, health_interval_s: f64) -> usize {
    ((window_s / health_interval_s.max(0.001)) / 2.0)
        .ceil()
        .max(1.0) as usize
}

impl Default for AlarmCfg {
    fn default() -> Self {
        Self {
            name: "采集程序".into(),
            window_s: 3600.0,
            loss_ratio: 0.10,
            min_samples: min_samples_for(3600.0, 60.0),
            silence_s: 180.0,
            write_fail_n: 3,
            remind_s: 7200.0,
            recover_s: 600.0,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Input {
    pub now: f64,
    pub open_markets: usize,
    pub last_msg_age_s: Option<f64>,
    pub seq_gaps: u64,
    pub reconnects: u64,
    pub dropped: BTreeMap<String, u64>,
    pub health_ok: bool,
}

pub trait Notify: Send {
    fn notify(&self, text: &str) -> bool;
}

pub struct LogOnly;
impl Notify for LogOnly {
    fn notify(&self, _: &str) -> bool {
        false
    }
}

#[derive(Default, Debug, Clone)]
struct KeyState {
    firing: bool,
    since: f64,
    last_sent: f64,
    good_since: Option<f64>,
}

pub struct Alarm {
    pub cfg: AlarmCfg,
    notifier: Box<dyn Notify>,
    started: f64,
    prev: Option<Input>,
    window: VecDeque<(f64, BTreeMap<String, bool>)>,
    states: BTreeMap<String, KeyState>,
    write_fails: u32,
    pub sent: VecDeque<String>,
}

const SENT_CAP: usize = 32;
const SEQ_KEY: &str = "断号";
const STOP_KEY: &str = "停录";
const DISK_KEY: &str = "写盘";

fn group_cn(g: &str) -> &str {
    match g {
        "BTC" => "BTC",
        "ETH" => "ETH",
        "ALT" => "其它币(SOL、XRP、DOGE)",
        _ => "全部币",
    }
}

fn bj_hm(ts: f64) -> String {
    let tz = FixedOffset::east_opt(8 * 3600).expect("+8");
    match tz.timestamp_opt(ts as i64, 0).single() {
        Some(t) => t.format("%H:%M").to_string(),
        None => "?".into(),
    }
}

fn mins(s: f64) -> i64 {
    ((s / 60.0).round() as i64).max(1)
}

impl Alarm {
    pub fn new(cfg: AlarmCfg, notifier: Box<dyn Notify>, now: f64) -> Self {
        Self {
            cfg,
            notifier,
            started: now,
            prev: None,
            window: VecDeque::new(),
            states: BTreeMap::new(),
            write_fails: 0,
            sent: VecDeque::new(),
        }
    }

    fn emit(&mut self, text: String) {
        let queued = self.notifier.notify(&text);
        tracing::warn!(
            "采集报警{}:{}",
            if queued {
                "(已交给飞书发送)"
            } else {
                "(只记日志)"
            },
            text.replace('\n', " | ")
        );
        if self.sent.len() >= SENT_CAP {
            self.sent.pop_front();
        }
        self.sent.push_back(text);
    }

    pub fn observe(&mut self, inp: Input) {
        let now = inp.now;
        self.write_fails = if inp.health_ok {
            0
        } else {
            self.write_fails + 1
        };
        let disk_bad = self.write_fails >= self.cfg.write_fail_n;
        self.step(DISK_KEY, disk_bad, now, None);

        let silence = inp.last_msg_age_s.unwrap_or(now - self.started).max(0.0);
        let stop_bad = inp.open_markets > 0 && silence >= self.cfg.silence_s;
        self.step(STOP_KEY, stop_bad, now, Some((silence, inp.open_markets)));

        if let Some(p) = &self.prev {
            let mut flags = BTreeMap::new();
            flags.insert(
                SEQ_KEY.to_string(),
                inp.seq_gaps > p.seq_gaps || inp.reconnects > p.reconnects,
            );
            for (g, v) in &inp.dropped {
                let before = p.dropped.get(g).copied().unwrap_or(0);
                flags.insert(format!("丢帧:{g}"), *v > before);
            }
            self.window.push_back((now, flags));
        }
        while let Some((t, _)) = self.window.front() {
            if now - *t > self.cfg.window_s {
                self.window.pop_front();
            } else {
                break;
            }
        }
        let n = self.window.len();
        let mut keys: Vec<String> = self
            .window
            .iter()
            .flat_map(|(_, f)| f.keys().cloned())
            .collect();
        keys.sort();
        keys.dedup();
        for k in keys {
            let bad_n = self
                .window
                .iter()
                .filter(|(_, f)| f.get(&k).copied().unwrap_or(false))
                .count();
            let denom = n.max(2 * self.cfg.min_samples).max(1);
            let ratio = bad_n as f64 / denom as f64;
            let bad = n >= self.cfg.min_samples && ratio >= self.cfg.loss_ratio;
            self.step(&k, bad, now, Some((bad_n as f64, n)));
        }
        self.prev = Some(inp);
    }

    fn step(&mut self, key: &str, bad: bool, now: f64, ctx: Option<(f64, usize)>) {
        let st = self.states.entry(key.to_string()).or_default().clone();
        let mut ns = st.clone();
        let mut out = None;
        if bad {
            ns.good_since = None;
            if !st.firing {
                ns.firing = true;
                ns.since = now;
                ns.last_sent = now;
                out = Some(self.text_bad(key, ctx, false));
            } else if now - st.last_sent >= self.cfg.remind_s {
                ns.last_sent = now;
                out = Some(self.text_bad(key, ctx, true));
            }
        } else if st.firing {
            let gs = st.good_since.unwrap_or(now);
            ns.good_since = Some(gs);
            if now - gs >= self.cfg.recover_s {
                out = Some(self.text_ok(key, now - st.since));
                ns = KeyState::default();
            }
        }
        self.states.insert(key.to_string(), ns);
        if let Some(t) = out {
            self.emit(t);
        }
    }

    fn text_bad(&self, key: &str, ctx: Option<(f64, usize)>, again: bool) -> String {
        let nm = &self.cfg.name;
        let still = if again { "仍然" } else { "" };
        let win = mins(self.cfg.window_s);
        match key {
            STOP_KEY => {
                let (s, m) = ctx.unwrap_or((0.0, 0));
                format!(
                    "交易机{nm}有问题：{still}已经 {} 分钟没收到交易所的数据，开着的 {m} 个市场盘口都没在录。\n\
                     交易程序不受影响；采集程序会自己重连，连上会再发一条「已恢复」。\n\
                     需要你做：无；如果 30 分钟后还没收到「已恢复」，开个 Polyquant 会话让 Claude 查交易机上的采集程序。",
                    mins(s)
                )
            }
            DISK_KEY => format!(
                "交易机{nm}有问题：{still}连续 {} 次写不进磁盘，盘口可能没存下来。\n\
                 交易程序不受影响。\n\
                 需要你做：开个 Polyquant 会话，让 Claude 查交易机的磁盘。",
                self.write_fails
            ),
            SEQ_KEY => {
                let (b, _) = ctx.unwrap_or((0.0, 0));
                format!(
                    "交易机{nm}有问题：{still}最近 {win} 分钟里有 {} 分钟盘口断了号或断线重连，这些时段的盘口录不全。\n\
                     交易程序不受影响；断开后采集程序会自己重新订阅。\n\
                     需要你做：无；如果 2 小时后又收到这条，开个 Polyquant 会话让 Claude 查交易机上的采集程序。",
                    b as usize
                )
            }
            k => {
                let g = k.strip_prefix("丢帧:").unwrap_or(k);
                let (b, _) = ctx.unwrap_or((0.0, 0));
                format!(
                    "交易机{nm}有问题：{still}最近 {win} 分钟里有 {} 分钟 {} 的盘口没存下来，当天的存盘额度用完了。\n\
                     交易程序不受影响；到北京时间 8 点额度重置后会自己恢复。\n\
                     需要你做：开个 Polyquant 会话，让 Claude 看要不要调大交易机采集程序的存盘额度。",
                    b as usize,
                    group_cn(g)
                )
            }
        }
    }

    fn text_ok(&self, key: &str, dur_s: f64) -> String {
        let nm = &self.cfg.name;
        let what = match key {
            STOP_KEY => "又收到交易所的数据了".to_string(),
            DISK_KEY => "又能写进磁盘了".to_string(),
            SEQ_KEY => "盘口不再断号".to_string(),
            k => format!(
                "{} 的盘口又存全了",
                group_cn(k.strip_prefix("丢帧:").unwrap_or(k))
            ),
        };
        format!(
            "交易机{nm}已恢复正常：{what}，这次持续了约 {} 分钟。\n需要你做：无",
            mins(dur_s)
        )
    }

    pub fn test_text(name: &str, ts: f64) -> String {
        format!(
            "测试提醒：交易机{name}的提醒能正常发到飞书，这条不用管。\n发送时间北京时间 {}。\n需要你做：无",
            bj_hm(ts)
        )
    }
}

pub struct FeishuConf {
    app_id: String,
    secret: String,
    rid_type: String,
    rid: String,
}

pub fn load_feishu(path: &Path) -> anyhow::Result<FeishuConf> {
    let txt = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("读不到飞书配置文件({}):{}", path.display(), e.kind()))?;
    let mut m = BTreeMap::new();
    for l in txt.lines() {
        let l = l.trim();
        if l.is_empty() || l.starts_with('#') || !l.contains('=') {
            continue;
        }
        let (k, v) = l.split_once('=').expect("含 =");
        let k = k.trim();
        let k = k.strip_prefix("export ").map(str::trim).unwrap_or(k);
        m.insert(
            k.to_string(),
            v.trim().trim_matches(|c| c == '\'' || c == '"').to_string(),
        );
    }
    let get = |k: &str| {
        m.get(k)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("飞书配置缺 {k}"))
    };
    let sf = PathBuf::from(get("FEISHU_APP_SECRET_FILE")?);
    let sf = if sf.is_relative() {
        path.parent().unwrap_or(Path::new(".")).join(sf)
    } else {
        sf
    };
    let secret = std::fs::read_to_string(&sf)
        .map_err(|e| anyhow::anyhow!("读不到飞书密钥文件:{}", e.kind()))?
        .trim()
        .to_string();
    Ok(FeishuConf {
        app_id: get("FEISHU_APP_ID")?,
        secret,
        rid_type: get("FEISHU_RECEIVE_ID_TYPE")?,
        rid: get("FEISHU_RECEIVE_ID")?,
    })
}

async fn post(
    http: &reqwest::Client,
    url: &str,
    tok: Option<&str>,
    body: &serde_json::Value,
) -> anyhow::Result<serde_json::Value> {
    let mut rq = http.post(url).json(body);
    if let Some(t) = tok {
        rq = rq.bearer_auth(t);
    }
    let r = rq
        .send()
        .await
        .map_err(|e| anyhow::anyhow!("飞书请求失败:{}", e.without_url()))?;
    let v: serde_json::Value = r
        .json()
        .await
        .map_err(|e| anyhow::anyhow!("飞书回包不是 JSON:{}", e.without_url()))?;
    if v.get("code").and_then(|c| c.as_i64()) != Some(0) {
        anyhow::bail!(
            "飞书返回 code={}",
            v.get("code").cloned().unwrap_or_default()
        );
    }
    Ok(v)
}

pub async fn send_feishu(env_path: &Path, text: &str) -> anyhow::Result<()> {
    let c = load_feishu(env_path)?;
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()?;
    let base = std::env::var("PQ_FEISHU_BASE").unwrap_or_else(|_| "https://open.feishu.cn".into());
    let tok = post(
        &http,
        &format!("{base}/open-apis/auth/v3/tenant_access_token/internal"),
        None,
        &serde_json::json!({"app_id": c.app_id, "app_secret": c.secret}),
    )
    .await?;
    let tok = tok
        .get("tenant_access_token")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow::anyhow!("飞书没给令牌"))?
        .to_string();
    let content = serde_json::json!({ "text": text }).to_string();
    post(
        &http,
        &format!(
            "{base}/open-apis/im/v1/messages?receive_id_type={}",
            c.rid_type
        ),
        Some(&tok),
        &serde_json::json!({"receive_id": c.rid, "msg_type": "text", "content": content}),
    )
    .await?;
    Ok(())
}

pub struct FeishuNotifier {
    tx: tokio::sync::mpsc::Sender<String>,
}

impl FeishuNotifier {
    pub fn spawn(env_path: PathBuf) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);
        tokio::spawn(async move {
            while let Some(text) = rx.recv().await {
                match tokio::time::timeout(Duration::from_secs(40), send_feishu(&env_path, &text))
                    .await
                {
                    Ok(Ok(())) => tracing::info!("采集报警已发到飞书"),
                    Ok(Err(e)) => tracing::warn!("采集报警发飞书失败(录制不受影响):{e}"),
                    Err(_) => tracing::warn!("采集报警发飞书超时(录制不受影响)"),
                }
            }
        });
        Self { tx }
    }
}

impl Notify for FeishuNotifier {
    fn notify(&self, text: &str) -> bool {
        match self.tx.try_send(text.to_string()) {
            Ok(()) => true,
            Err(_) => {
                tracing::warn!("采集报警发送队列满或已关,这条只记日志");
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    struct Rec(Arc<Mutex<Vec<String>>>, bool);
    impl Notify for Rec {
        fn notify(&self, t: &str) -> bool {
            self.0.lock().unwrap().push(t.to_string());
            !self.1
        }
    }

    fn mk(fail: bool) -> (Alarm, Arc<Mutex<Vec<String>>>) {
        let v = Arc::new(Mutex::new(Vec::new()));
        let a = Alarm::new(AlarmCfg::default(), Box::new(Rec(v.clone(), fail)), 0.0);
        (a, v)
    }

    fn inp(now: f64, dropped_btc: u64) -> Input {
        let mut d = BTreeMap::new();
        d.insert("BTC".to_string(), dropped_btc);
        d.insert("ETH".to_string(), 0);
        Input {
            now,
            open_markets: 10,
            last_msg_age_s: Some(0.1),
            dropped: d,
            health_ok: true,
            ..Default::default()
        }
    }

    fn assert_wording(t: &str) {
        let lines: Vec<&str> = t.lines().collect();
        assert!((2..=5).contains(&lines.len()), "{t}");
        assert!(lines.last().unwrap().starts_with("需要你做："), "{t}");
        let mut s = t.to_string();
        for ok in ["Polyquant", "Claude", "BTC", "ETH", "SOL", "XRP", "DOGE"] {
            s = s.replace(ok, "");
        }
        assert!(!s.chars().any(|c| c.is_ascii_alphabetic()), "有英文:{t}");
    }

    #[test]
    fn loss_over_threshold_fires_once_then_reminds_and_recovers() {
        let (mut a, v) = mk(false);
        let mut dropped = 0;
        for m in 0..=10 {
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        assert!(v.lock().unwrap().is_empty());
        for m in 11..=70 {
            dropped += 5;
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        let got = v.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].contains("BTC") && got[0].contains("存盘额度"));
        assert_wording(&got[0]);
        for m in 71..=165 {
            dropped += 5;
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        let got = v.lock().unwrap().clone();
        assert_eq!(got.len(), 2, "{got:?}");
        assert!(got[1].contains("仍然"));
        for m in 166..=300 {
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        let got = v.lock().unwrap().clone();
        assert_eq!(got.len(), 3, "{got:?}");
        assert!(got[2].contains("已恢复"));
        assert_wording(&got[2]);
    }

    #[test]
    fn flapping_does_not_storm() {
        let (mut a, v) = mk(false);
        let mut dropped = 0;
        for m in 0..180 {
            if m % 2 == 0 {
                dropped += 1;
            }
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        assert_eq!(v.lock().unwrap().len(), 2, "{:?}", v.lock().unwrap());
    }

    #[test]
    fn below_threshold_and_startup_quiet() {
        let (mut a, v) = mk(false);
        let mut d = 0;
        for m in 0..300 {
            if (30..35).contains(&(m % 60)) {
                d += 1;
            }
            a.observe(inp(m as f64 * 60.0, d));
        }
        assert!(v.lock().unwrap().is_empty(), "{:?}", v.lock().unwrap());
    }

    #[test]
    fn silence_with_open_markets_fires_outage_once() {
        let (mut a, v) = mk(false);
        for m in 0..20 {
            let mut i = inp(m as f64 * 60.0, 0);
            i.last_msg_age_s = Some((m as f64 * 60.0 - 120.0).max(0.0));
            a.observe(i);
        }
        let got = v.lock().unwrap().clone();
        assert_eq!(got.len(), 1, "{got:?}");
        assert!(got[0].contains("没收到交易所的数据"));
        assert_wording(&got[0]);
        let (mut b, w) = mk(false);
        for m in 0..20 {
            let mut i = inp(m as f64 * 60.0, 0);
            i.open_markets = 0;
            i.last_msg_age_s = Some(m as f64 * 60.0);
            b.observe(i);
        }
        assert!(w.lock().unwrap().is_empty());
    }

    #[test]
    fn seq_gaps_and_disk_fail_fire() {
        let (mut a, v) = mk(false);
        for m in 0..45u64 {
            let mut i = inp(m as f64 * 60.0, 0);
            i.seq_gaps = m;
            i.health_ok = m < 20;
            a.observe(i);
        }
        let got = v.lock().unwrap().clone();
        assert!(got.iter().any(|t| t.contains("断了号")), "{got:?}");
        assert!(got.iter().any(|t| t.contains("写不进磁盘")), "{got:?}");
        for t in &got {
            assert_wording(t);
        }
    }

    #[test]
    fn send_failure_keeps_judging() {
        let (mut a, v) = mk(true);
        let mut dropped = 0;
        for m in 0..200 {
            if m > 20 {
                dropped += 1;
            }
            a.observe(inp(m as f64 * 60.0, dropped));
        }
        assert_eq!(v.lock().unwrap().len(), 2);
        assert_eq!(a.sent.len(), 2);
    }

    #[test]
    fn min_samples_scale_with_window_and_sent_is_bounded() {
        assert_eq!(min_samples_for(3600.0, 60.0), 30);
        assert_eq!(min_samples_for(600.0, 60.0), 5);
        assert_eq!(min_samples_for(7200.0, 60.0), 60);
        assert_eq!(min_samples_for(10.0, 60.0), 1);
        let (mut a, _) = mk(false);
        for i in 0..100 {
            a.emit(format!("x{i}\n需要你做：无"));
        }
        assert_eq!(a.sent.len(), SENT_CAP);
        assert!(a.sent.back().unwrap().starts_with("x99"));
    }

    #[test]
    fn test_text_wording() {
        assert_wording(&Alarm::test_text("采集程序", 1_795_722_088.0));
        assert_wording(&Alarm::test_text("每小时阶梯采集程序", 0.0));
    }

    #[test]
    fn feishu_conf_relative_secret() {
        let d = std::env::temp_dir().join(format!("pq_alarm_conf_{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("s"), "x\n").unwrap();
        std::fs::write(
            d.join("n.env"),
            "# c\nexport FEISHU_APP_ID='a'\nFEISHU_APP_SECRET_FILE=s\nFEISHU_RECEIVE_ID_TYPE=open_id\nFEISHU_RECEIVE_ID=\"r\"\n",
        )
        .unwrap();
        let c = load_feishu(&d.join("n.env")).unwrap();
        assert_eq!(
            (c.app_id.as_str(), c.secret.as_str(), c.rid.as_str()),
            ("a", "x", "r")
        );
        assert!(load_feishu(&d.join("missing.env")).is_err());
        std::fs::remove_dir_all(&d).ok();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn feishu_notifier_never_blocks_on_failure() {
        let n = FeishuNotifier::spawn(PathBuf::from("/nonexistent/pq_notify.env"));
        let t0 = std::time::Instant::now();
        for _ in 0..100 {
            n.notify("测试");
        }
        assert!(t0.elapsed() < Duration::from_millis(200));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
