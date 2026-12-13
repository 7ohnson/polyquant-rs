//! Request signing. The message is `timestamp_ms + method + path` without the query string, signed with
//! Ed25519 or RSA-PSS-SHA256 (32-byte salt) and sent base64-encoded in three `KALSHI-ACCESS-*` headers.

use anyhow::{anyhow, Result};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use ed25519_dalek::Signer as _;
use rsa::pkcs1::DecodeRsaPrivateKey;
use rsa::pkcs8::DecodePrivateKey;
use rsa::signature::{RandomizedSigner, SignatureEncoding, Verifier};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

pub const H_KEY: &str = "KALSHI-ACCESS-KEY";
pub const H_TS: &str = "KALSHI-ACCESS-TIMESTAMP";
pub const H_SIG: &str = "KALSHI-ACCESS-SIGNATURE";

/// Deliberately has no `Debug`: key material must not be able to reach a log line.
pub enum Signer {
    Ed25519(Box<ed25519_dalek::SigningKey>),
    RsaPss(Box<rsa::pss::BlindedSigningKey<Sha256>>),
}

pub fn message(ts_ms: &str, method: &str, path: &str) -> String {
    let p = path.split('?').next().unwrap_or(path);
    format!("{ts_ms}{method}{p}")
}

pub fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

impl Signer {
    /// PEM private key: PKCS#8 Ed25519, PKCS#8 RSA or PKCS#1 RSA. The PKCS#8 header does not name the
    /// algorithm, so each parser is tried in turn.
    pub fn from_pem(pem: &str) -> Result<Self> {
        if let Ok(k) = ed25519_dalek::SigningKey::from_pkcs8_pem(pem) {
            return Ok(Signer::Ed25519(Box::new(k)));
        }
        let rsa_key = rsa::RsaPrivateKey::from_pkcs8_pem(pem)
            .or_else(|_| rsa::RsaPrivateKey::from_pkcs1_pem(pem))
            .map_err(|_| {
                anyhow!("cannot parse private key (need PEM: PKCS#8 Ed25519, or PKCS#1/PKCS#8 RSA)")
            })?;
        Ok(Signer::RsaPss(Box::new(rsa::pss::BlindedSigningKey::<
            Sha256,
        >::new(rsa_key))))
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Signer::Ed25519(_) => "Ed25519",
            Signer::RsaPss(_) => "RSA",
        }
    }

    pub fn sign_raw(&self, msg: &[u8]) -> Vec<u8> {
        match self {
            Signer::Ed25519(k) => k.sign(msg).to_bytes().to_vec(),
            Signer::RsaPss(k) => k.sign_with_rng(&mut rand::thread_rng(), msg).to_vec(),
        }
    }

    pub fn sign(&self, ts_ms: &str, method: &str, path: &str) -> String {
        B64.encode(self.sign_raw(message(ts_ms, method, path).as_bytes()))
    }

    /// Verify with the matching public key. Used by tests and the fake server.
    pub fn verify(&self, ts_ms: &str, method: &str, path: &str, sig_b64: &str) -> bool {
        let Ok(sig) = B64.decode(sig_b64) else {
            return false;
        };
        let msg = message(ts_ms, method, path);
        match self {
            Signer::Ed25519(k) => {
                let Ok(s) = ed25519_dalek::Signature::from_slice(&sig) else {
                    return false;
                };
                k.verifying_key().verify_strict(msg.as_bytes(), &s).is_ok()
            }
            Signer::RsaPss(k) => {
                use rsa::signature::Keypair;
                let vk = k.verifying_key();
                let Ok(s) = rsa::pss::Signature::try_from(sig.as_slice()) else {
                    return false;
                };
                vk.verify(msg.as_bytes(), &s).is_ok()
            }
        }
    }

    /// The three auth headers, stamped with the current time.
    pub fn auth_headers(
        &self,
        key_id: &str,
        method: &str,
        path: &str,
    ) -> [(&'static str, String); 3] {
        let ts = now_ms().to_string();
        let sig = self.sign(&ts, method, path);
        [(H_KEY, key_id.to_string()), (H_TS, ts), (H_SIG, sig)]
    }
}
