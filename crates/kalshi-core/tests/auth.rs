//! Signing and credential loading. Every key is generated here; none is stored in the repository.

use ed25519_dalek::pkcs8::EncodePrivateKey as _;
use kalshi_core::creds::load_credentials;
use kalshi_core::sign::Signer;
use rsa::pkcs1::EncodeRsaPrivateKey as _;
use rsa::pkcs8::LineEnding;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

fn ed25519_pem() -> String {
    ed25519_dalek::SigningKey::generate(&mut rand::thread_rng())
        .to_pkcs8_pem(LineEnding::LF)
        .unwrap()
        .to_string()
}

fn check(s: &Signer, other: &Signer) {
    for (ts, method, path) in [
        ("1700000000000", "GET", "/trade-api/ws/v2"),
        (
            "1700000000001",
            "POST",
            "/trade-api/v2/portfolio/events/orders",
        ),
    ] {
        let sig = s.sign(ts, method, path);
        assert!(s.verify(ts, method, path, &sig));
        assert!(
            s.verify(ts, method, &format!("{path}?a=b"), &sig),
            "the query is not signed"
        );
        assert!(!s.verify(ts, "DELETE", path, &sig));
        assert!(!s.verify(ts, method, "/other", &sig));
        assert!(!s.verify("1", method, path, &sig));
        assert!(!s.verify(ts, method, path, "not base64"));
        assert!(!other.verify(ts, method, path, &sig));
    }
}

#[test]
fn ed25519_and_rsa_sign_and_verify() {
    let ed = Signer::from_pem(&ed25519_pem()).unwrap();
    let key = rsa::RsaPrivateKey::new(&mut rand::thread_rng(), 2048).unwrap();
    let pkcs1 = Signer::from_pem(&key.to_pkcs1_pem(LineEnding::LF).unwrap()).unwrap();
    let pkcs8 = Signer::from_pem(&key.to_pkcs8_pem(LineEnding::LF).unwrap()).unwrap();
    assert_eq!((ed.kind(), pkcs1.kind()), ("Ed25519", "RSA"));
    check(&ed, &pkcs1);
    check(&pkcs1, &ed);
    // Both encodings hold the same key, and PSS salts make two signatures differ.
    let (a, b) = (pkcs1.sign("1", "GET", "/a"), pkcs8.sign("1", "GET", "/a"));
    assert_ne!(a, b);
    assert!(pkcs8.verify("1", "GET", "/a", &a) && pkcs1.verify("1", "GET", "/a", &b));
    assert!(Signer::from_pem("not a key").is_err());
}

#[test]
fn auth_headers() {
    let s = Signer::from_pem(&ed25519_pem()).unwrap();
    let h = s.auth_headers("key-id", "GET", "/trade-api/ws/v2");
    assert_eq!(h[0], ("KALSHI-ACCESS-KEY", "key-id".to_string()));
    assert_eq!(h[1].0, "KALSHI-ACCESS-TIMESTAMP");
    assert_eq!(h[1].1.len(), 13, "milliseconds");
    assert_eq!(h[2].0, "KALSHI-ACCESS-SIGNATURE");
    assert!(s.verify(&h[1].1, "GET", "/trade-api/ws/v2", &h[2].1));
}

fn write(p: &Path, text: &str, mode: u32) {
    std::fs::write(p, text).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// A directory holding key.pem and kalshi.env, both 0600.
fn files(tag: &str, env_text: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kalshi-creds-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    write(&d.join("key.pem"), &ed25519_pem(), 0o600);
    write(&d.join("kalshi.env"), env_text, 0o600);
    d
}

fn error(env_file: &Path) -> String {
    let e = load_credentials(Some(env_file)).err().expect("must refuse");
    format!("{e:#}")
}

const GOOD: &str = "# comment\nKALSHI_API_KEY_ID=\"abcd-1234\"\nKALSHI_PRIVATE_KEY_PATH=key.pem\n";

#[test]
fn loads_a_key_next_to_the_env_file() {
    let d = files("ok", GOOD);
    let c = load_credentials(Some(&d.join("kalshi.env"))).unwrap();
    assert_eq!((c.key_id.as_str(), c.key_id_tail()), ("abcd-1234", "1234"));
    assert_eq!(c.env, None);
    assert!(c.check_env("prod").is_ok());
    write(
        &d.join("kalshi.env"),
        &format!("{GOOD}KALSHI_ENV=demo\n"),
        0o600,
    );
    let c = load_credentials(Some(&d.join("kalshi.env"))).unwrap();
    assert!(c.check_env("demo").is_ok() && c.check_env("prod").is_err());
    // systemd sets this variable for LoadCredential.
    std::env::set_var("CREDENTIALS_DIRECTORY", &d);
    assert_eq!(load_credentials(None).unwrap().key_id, "abcd-1234");
    std::env::remove_var("CREDENTIALS_DIRECTORY");
    assert!(load_credentials(None).is_err());
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn refuses_files_that_others_can_read() {
    let d = files("mode", GOOD);
    let env = d.join("kalshi.env");
    let chmod = |f: &str, m| {
        std::fs::set_permissions(d.join(f), std::fs::Permissions::from_mode(m)).unwrap()
    };
    for (f, mode) in [("kalshi.env", 0o644), ("key.pem", 0o640)] {
        chmod(f, mode);
        assert!(error(&env).contains("chmod 600"), "{f}");
        chmod(f, 0o600);
    }
    assert!(load_credentials(Some(&env)).is_ok());
    std::fs::remove_dir_all(&d).ok();
}

#[test]
fn refuses_incomplete_files_and_never_reads_process_environment() {
    let d = files("bad", "KALSHI_PRIVATE_KEY_PATH=key.pem\n");
    let env = d.join("kalshi.env");
    std::env::set_var("KALSHI_API_KEY_ID", "from-process");
    assert!(error(&env).contains("KALSHI_API_KEY_ID"));
    std::env::remove_var("KALSHI_API_KEY_ID");
    write(&env, &format!("{GOOD}KALSHI_ENV=staging\n"), 0o600);
    assert!(error(&env).contains("staging"));
    write(&d.join("key.pem"), "SECRET-TEXT", 0o600);
    write(&env, GOOD, 0o600);
    assert!(!error(&env).contains("SECRET-TEXT"));
    assert!(error(&d.join("missing.env")).contains("missing.env"));
    std::fs::remove_dir_all(&d).ok();
}
