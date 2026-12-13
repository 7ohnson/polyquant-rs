//! Credentials from an env-style file that only its owner can read.
//!
//! ```text
//! POLYMARKET_PRIVATE_KEY=0x...      # key that owns the account
//! POLYMARKET_FUNDER=0x...           # address that holds the funds (shown on your profile)
//! POLYMARKET_WALLET_TYPE=deposit    # deposit, proxy, safe or eoa
//! # Optional. Derived from the private key when absent:
//! POLYMARKET_API_KEY=...
//! POLYMARKET_API_SECRET=...
//! POLYMARKET_API_PASSPHRASE=...
//! # Optional. Needed for the settlement index stream only:
//! CHAINLINK_API_KEY=...
//! ```

use crate::sign::{checksum, unhex, Address, Signer, WalletType};
use std::collections::HashMap;
use std::fmt;
use std::path::Path;

/// API credentials of the CLOB. `Debug` hides all of them.
#[derive(Clone)]
pub struct ApiCreds {
    pub key: String,
    pub secret: String,
    pub passphrase: String,
}

impl fmt::Debug for ApiCreds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiCreds(..)")
    }
}

#[derive(Clone)]
pub struct Creds {
    pub signer: Signer,
    pub funder: Address,
    pub wallet: WalletType,
    pub api: Option<ApiCreds>,
    pub chainlink_key: Option<String>,
}

impl fmt::Debug for Creds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Creds({:?}, {})", self.wallet, checksum(&self.funder))
    }
}

impl Creds {
    /// Errors name the problem and the field, never a value.
    pub fn load(path: &Path) -> Result<Self, String> {
        kalshi_core::creds::check_mode(path).map_err(|e| format!("{e:#}"))?;
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let mut vars = HashMap::new();
        for (n, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (k, v) = line
                .strip_prefix("export ")
                .unwrap_or(line)
                .split_once('=')
                .ok_or_else(|| format!("line {}: expected NAME=value", n + 1))?;
            let v = v.trim();
            let v = ['"', '\'']
                .iter()
                .find_map(|q| v.strip_prefix(*q)?.strip_suffix(*q))
                .unwrap_or(v);
            if vars.insert(k.trim().to_string(), v.to_string()).is_some() {
                return Err(format!("line {}: {} is set twice", n + 1, k.trim()));
            }
        }
        let mut take = |k: &str| vars.remove(k).filter(|v| !v.is_empty());
        let need = |k: &str, v: Option<String>| v.ok_or(format!("{k} is missing"));
        let key = need("POLYMARKET_PRIVATE_KEY", take("POLYMARKET_PRIVATE_KEY"))?;
        let signer = unhex::<32>(&key)
            .and_then(|k| Signer::from_bytes(&k))
            .ok_or("POLYMARKET_PRIVATE_KEY is not a valid 32-byte hex key")?;
        let funder = need("POLYMARKET_FUNDER", take("POLYMARKET_FUNDER"))?;
        let funder = unhex(&funder).ok_or("POLYMARKET_FUNDER is not an address")?;
        let wallet = need("POLYMARKET_WALLET_TYPE", take("POLYMARKET_WALLET_TYPE"))?;
        let wallet = WalletType::parse(&wallet)
            .ok_or("POLYMARKET_WALLET_TYPE must be deposit, proxy, safe or eoa")?;
        if (wallet == WalletType::Eoa) != (funder == signer.address()) {
            return Err(
                "POLYMARKET_FUNDER must be the key's own address for wallet type eoa, and the smart \
                 wallet's address for every other type"
                    .into(),
            );
        }
        let api = match (
            take("POLYMARKET_API_KEY"),
            take("POLYMARKET_API_SECRET"),
            take("POLYMARKET_API_PASSPHRASE"),
        ) {
            (Some(key), Some(secret), Some(passphrase)) => Some(ApiCreds {
                key,
                secret,
                passphrase,
            }),
            (None, None, None) => None,
            _ => return Err("set all three POLYMARKET_API_* fields or none".into()),
        };
        Ok(Creds {
            signer,
            funder,
            wallet,
            api,
            chainlink_key: take("CHAINLINK_API_KEY"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sign::{hex0x, keccak};
    use std::os::unix::fs::PermissionsExt;

    fn env(extra: &str) -> String {
        let key = hex0x(&keccak(b"polyquant test key"));
        format!(
            "# comment\nexport POLYMARKET_PRIVATE_KEY=\"{key}\"\n\
             POLYMARKET_FUNDER=0x1111111111111111111111111111111111111111\n{extra}"
        )
    }

    #[test]
    fn reads_fields_and_never_prints_them() {
        let c = Creds::parse(&env(
            "POLYMARKET_WALLET_TYPE=deposit\nPOLYMARKET_API_KEY=kk\n\
             POLYMARKET_API_SECRET='c2VjcmV0'\nPOLYMARKET_API_PASSPHRASE=pp\nCHAINLINK_API_KEY=cl",
        ))
        .unwrap();
        assert_eq!(c.wallet, WalletType::Deposit);
        assert_eq!(c.api.as_ref().unwrap().secret, "c2VjcmV0");
        let shown = format!("{c:?} {:?} {:?}", c.api, c.signer);
        for secret in [
            "c2VjcmV0",
            "kk",
            "pp",
            &hex0x(&keccak(b"polyquant test key"))[2..],
        ] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[test]
    fn refuses_incomplete_or_contradictory_files() {
        for (extra, want) in [
            ("", "POLYMARKET_WALLET_TYPE is missing"),
            ("POLYMARKET_WALLET_TYPE=magic", "must be deposit"),
            ("POLYMARKET_WALLET_TYPE=eoa", "own address"),
            (
                "POLYMARKET_WALLET_TYPE=safe\nPOLYMARKET_API_KEY=k",
                "all three",
            ),
            ("POLYMARKET_FUNDER=0x22", "set twice"),
            ("junk", "expected NAME=value"),
        ] {
            let e = Creds::parse(&env(extra)).unwrap_err();
            assert!(e.contains(want), "{e}");
        }
    }

    #[test]
    fn file_must_be_private() {
        let dir = std::env::temp_dir().join(format!("poly-creds-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("poly.env");
        std::fs::write(&path, env("POLYMARKET_WALLET_TYPE=proxy")).unwrap();
        let mode = |m| std::fs::set_permissions(&path, std::fs::Permissions::from_mode(m)).unwrap();
        mode(0o644);
        assert!(Creds::load(&path).unwrap_err().contains("chmod 600"));
        mode(0o600);
        assert!(Creds::load(&path).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
