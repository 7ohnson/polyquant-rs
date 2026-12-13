//! Credentials come from one env file, never from process environment variables, which leak into child
//! processes and crash reports:
//!
//! ```text
//! KALSHI_API_KEY_ID=...                  # key id shown by the exchange
//! KALSHI_PRIVATE_KEY_PATH=kalshi.pem     # relative to this file, or absolute, or ~/...
//! KALSHI_ENV=demo                        # optional: "prod" or "demo", the side that issued the key
//! ```
//!
//! Both files must be mode 0600. Under systemd, `LoadCredential=kalshi.env:...` and
//! `LoadCredential=kalshi.pem:...` work without further settings: the env file is then found in
//! `$CREDENTIALS_DIRECTORY`.

use crate::sign::Signer;
use anyhow::{bail, ensure, Context, Result};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// No `Debug` on purpose, see [`Signer`].
#[derive(Clone)]
pub struct Credentials {
    pub key_id: String,
    pub signer: Arc<Signer>,
    /// `KALSHI_ENV` when the file states it.
    pub env: Option<String>,
}

impl Credentials {
    /// Last four characters, enough to tell keys apart in a log.
    pub fn key_id_tail(&self) -> &str {
        let n = self.key_id.len();
        self.key_id.get(n.saturating_sub(4)..).unwrap_or("")
    }

    /// Refuse to use a key against an environment its file does not name.
    pub fn check_env(&self, env: &str) -> Result<()> {
        match &self.env {
            Some(e) if e != env => {
                bail!("credentials file is for KALSHI_ENV={e}, but {env} was requested")
            }
            _ => Ok(()),
        }
    }
}

/// systemd mounts `LoadCredential` files below this directory with mode 0440.
#[cfg(unix)]
const CREDENTIAL_DIR: &str = "/run/credentials/";

/// Refuse a secret that group or others can access. systemd credentials may be group readable, because
/// systemd itself sets that mode and restricts the directory to the service.
#[cfg(unix)]
pub fn check_mode(p: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(p)
        .with_context(|| format!("cannot read {}", p.display()))?
        .permissions()
        .mode()
        & 0o7777;
    let real = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let forbidden = if real.starts_with(CREDENTIAL_DIR) {
        0o007
    } else {
        0o077
    };
    ensure!(
        mode & forbidden == 0,
        "refusing {}: mode is {mode:04o}, run chmod 600 on it",
        p.display()
    );
    Ok(())
}

#[cfg(not(unix))]
pub fn check_mode(_p: &Path) -> Result<()> {
    Ok(())
}

fn parse_env_text(text: &str) -> HashMap<&str, &str> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.starts_with('#'))
        .filter_map(|l| l.split_once('='))
        .map(|(k, v)| (k.trim(), v.trim().trim_matches('"').trim_matches('\'')))
        .filter(|(_, v)| !v.is_empty())
        .collect()
}

pub fn load_signer(path: &Path) -> Result<Signer> {
    check_mode(path)?;
    let pem = std::fs::read_to_string(path)
        .with_context(|| format!("cannot read private key {}", path.display()))?;
    Signer::from_pem(&pem)
}

/// Load from `env_file`, or from `$CREDENTIALS_DIRECTORY/kalshi.env` when `None`.
pub fn load_credentials(env_file: Option<&Path>) -> Result<Credentials> {
    let file = match env_file {
        Some(f) => f.to_path_buf(),
        None => {
            let dir = std::env::var_os("CREDENTIALS_DIRECTORY").context(
                "no credentials file given and $CREDENTIALS_DIRECTORY is not set (see LoadCredential in systemd.exec)",
            )?;
            PathBuf::from(dir).join("kalshi.env")
        }
    };
    check_mode(&file)?;
    let text = std::fs::read_to_string(&file)
        .with_context(|| format!("cannot read {}", file.display()))?;
    let cfg = parse_env_text(&text);
    let (Some(key_id), Some(key_path)) = (
        cfg.get("KALSHI_API_KEY_ID"),
        cfg.get("KALSHI_PRIVATE_KEY_PATH"),
    ) else {
        bail!(
            "{} must set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH",
            file.display()
        );
    };
    let env = cfg.get("KALSHI_ENV").map(|s| s.to_string());
    if let Some(e) = &env {
        ensure!(
            crate::hosts(e).is_some(),
            "KALSHI_ENV must be prod or demo, not {e}"
        );
    }
    let key_path = match (key_path.strip_prefix("~/"), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) => PathBuf::from(home).join(rest),
        // `join` keeps an absolute path as it is.
        _ => file.parent().unwrap_or(Path::new("")).join(key_path),
    };
    Ok(Credentials {
        key_id: key_id.to_string(),
        signer: Arc::new(load_signer(&key_path)?),
        env,
    })
}
