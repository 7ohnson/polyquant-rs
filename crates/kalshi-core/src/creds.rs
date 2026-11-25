use crate::sign::Signer;
use anyhow::{bail, Context, Result};
use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

pub struct Credentials {
    pub key_id: String,
    pub signer: Signer,
    pub env: String,
}

impl Credentials {
    pub fn key_id_tail(&self) -> &str {
        let n = self.key_id.len();
        self.key_id.get(n.saturating_sub(4)..).unwrap_or("")
    }
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Credentials(env={}, key_id=...{}, {:?})",
            self.env,
            self.key_id_tail(),
            self.signer
        )
    }
}

pub fn default_env_files() -> Vec<PathBuf> {
    let mut v = vec![PathBuf::from("/etc/polyquant/secrets/kalshi.env")];
    if let Some(h) = std::env::var_os("HOME") {
        v.push(PathBuf::from(h).join(".config/polyquant/kalshi.env"));
    }
    v
}

pub fn expand_user(p: &str) -> PathBuf {
    if let Some(rest) = p.strip_prefix("~/") {
        if let Some(h) = std::env::var_os("HOME") {
            return PathBuf::from(h).join(rest);
        }
    }
    PathBuf::from(p)
}

pub fn check_mode(p: &Path) -> Result<()> {
    let mode = std::fs::metadata(p)
        .with_context(|| format!("无法读取 {}", p.display()))?
        .permissions()
        .mode()
        & 0o7777;
    let real = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    if real.starts_with(CREDENTIAL_DIR) {
        if mode & 0o007 != 0 {
            bail!(
                "[拒绝] {} 权限为 0o{:o}(凭据目录要求 other 位为 0)",
                p.display(),
                mode
            );
        }
        return Ok(());
    }
    if mode & 0o077 != 0 {
        bail!(
            "[拒绝] {} 权限为 0o{:o},请 chmod 600 {}",
            p.display(),
            mode,
            p.display()
        );
    }
    Ok(())
}

pub const CREDENTIAL_DIR: &str = "/run/credentials/";

pub fn parse_env_text(text: &str) -> HashMap<String, String> {
    let mut cfg = HashMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=') {
            let v = v.trim().trim_matches('"').trim_matches('\'');
            cfg.insert(k.trim().to_string(), v.to_string());
        }
    }
    cfg
}

pub fn load_signer(path: &Path) -> Result<Signer> {
    check_mode(path)?;
    let pem = std::fs::read_to_string(path)
        .with_context(|| format!("无法读取私钥 {}", path.display()))?;
    Signer::from_pem(&pem)
}

pub fn load_credentials(
    env_file: Option<&Path>,
    env_override: Option<&str>,
    key_file: Option<&Path>,
) -> Result<Credentials> {
    let files: Vec<PathBuf> = match env_file {
        Some(f) => vec![f.to_path_buf()],
        None => default_env_files(),
    };
    let mut cfg: HashMap<String, String> = HashMap::new();
    for f in files {
        if !f.try_exists().unwrap_or(false) {
            continue;
        }
        check_mode(&f)?;
        cfg = parse_env_text(
            &std::fs::read_to_string(&f).with_context(|| format!("无法读取 {}", f.display()))?,
        );
        break;
    }
    for k in ["KALSHI_KEY_ID", "KALSHI_PRIVATE_KEY_PATH", "KALSHI_ENV"] {
        if cfg.get(k).is_none_or(|v| v.is_empty()) {
            if let Ok(v) = std::env::var(k) {
                if !v.is_empty() {
                    cfg.insert(k.to_string(), v);
                }
            }
        }
    }
    if let Some(k) = key_file {
        cfg.insert(
            "KALSHI_PRIVATE_KEY_PATH".into(),
            k.to_string_lossy().into_owned(),
        );
    }
    let key_id = cfg.get("KALSHI_KEY_ID").filter(|v| !v.is_empty()).cloned();
    let key_path = cfg
        .get("KALSHI_PRIVATE_KEY_PATH")
        .filter(|v| !v.is_empty())
        .cloned();
    let (Some(key_id), Some(key_path)) = (key_id, key_path) else {
        bail!("[缺配置] 需要 KALSHI_KEY_ID 与 KALSHI_PRIVATE_KEY_PATH(--env-file 或 /etc/polyquant/secrets/kalshi.env)");
    };
    let env = env_override
        .map(str::to_string)
        .or_else(|| cfg.get("KALSHI_ENV").filter(|v| !v.is_empty()).cloned())
        .unwrap_or_else(|| "prod".into());
    if crate::hosts(&env).is_none() {
        bail!("[配置错] KALSHI_ENV={env}");
    }
    let signer = load_signer(&expand_user(&key_path))?;
    Ok(Credentials {
        key_id,
        signer,
        env,
    })
}

pub fn load_credentials_strict(env_file: &Path) -> Result<Credentials> {
    check_mode(env_file)?;
    let cfg = parse_env_text(
        &std::fs::read_to_string(env_file)
            .with_context(|| format!("无法读取 {}", env_file.display()))?,
    );
    let get = |k: &str| cfg.get(k).filter(|v| !v.is_empty()).cloned();
    let (Some(key_id), Some(key_path)) = (get("KALSHI_KEY_ID"), get("KALSHI_PRIVATE_KEY_PATH"))
    else {
        bail!(
            "[缺配置] {} 里须有 KALSHI_KEY_ID 与 KALSHI_PRIVATE_KEY_PATH(不读进程环境变量)",
            env_file.display()
        );
    };
    let Some(env) = get("KALSHI_ENV") else {
        bail!(
            "[缺配置] {} 里须写 KALSHI_ENV(环境只认凭据文件自己写的)",
            env_file.display()
        );
    };
    if crate::hosts(&env).is_none() {
        bail!("[配置错] KALSHI_ENV={env}");
    }
    let signer = load_signer(&expand_user(&key_path))?;
    Ok(Credentials {
        key_id,
        signer,
        env,
    })
}
