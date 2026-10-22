use kalshi_core::creds::{check_mode, load_credentials};
use kalshi_core::sign::Signer;
use serde_json::Value;
use std::os::unix::fs::PermissionsExt;

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/sign_vectors.json")).unwrap()
}

#[test]
fn ed25519_matches_python_bytewise() {
    let fx = fixture();
    let s = Signer::from_pem(fx["ed25519_pem"].as_str().unwrap()).unwrap();
    assert_eq!(s.kind(), "Ed25519PrivateKey");
    for c in fx["cases"].as_array().unwrap() {
        let (ts, m, p) = (
            c["ts"].as_str().unwrap(),
            c["method"].as_str().unwrap(),
            c["path"].as_str().unwrap(),
        );
        assert_eq!(
            s.sign(ts, m, p),
            c["ed25519_sig"].as_str().unwrap(),
            "{m} {p}"
        );
        assert!(s.verify(ts, m, p, c["ed25519_sig"].as_str().unwrap()));
        assert!(!s.verify(
            ts,
            m,
            "/trade-api/v2/other",
            c["ed25519_sig"].as_str().unwrap()
        ));
    }
}

#[test]
fn rsa_pss_cross_verify() {
    let fx = fixture();
    let mut out = Vec::new();
    for key in ["rsa_pkcs1_pem", "rsa_pkcs8_pem"] {
        let s = Signer::from_pem(fx[key].as_str().unwrap()).unwrap();
        assert_eq!(s.kind(), "RSAPrivateKey");
        for c in fx["cases"].as_array().unwrap() {
            let (ts, m, p) = (
                c["ts"].as_str().unwrap(),
                c["method"].as_str().unwrap(),
                c["path"].as_str().unwrap(),
            );
            assert!(
                s.verify(ts, m, p, c["rsa_pss_sig"].as_str().unwrap()),
                "{key} {m} {p}"
            );
            let mine = s.sign(ts, m, p);
            assert_ne!(mine, c["rsa_pss_sig"].as_str().unwrap());
            assert!(s.verify(ts, m, p, &mine));
            out.push(serde_json::json!({"ts": ts, "method": m, "path": p, "rsa_pss_sig": mine}));
        }
    }
    if let Ok(p) = std::env::var("KALSHI_RS_SIGN_OUT") {
        std::fs::write(p, serde_json::json!({"cases": out}).to_string()).unwrap();
    }
}

#[test]
fn headers_and_query_stripped() {
    let fx = fixture();
    let s = Signer::from_pem(fx["ed25519_pem"].as_str().unwrap()).unwrap();
    let h = s.auth_headers("abcd-1234", "GET", "/trade-api/ws/v2");
    assert_eq!(h[0], ("KALSHI-ACCESS-KEY", "abcd-1234".to_string()));
    assert_eq!(h[1].0, "KALSHI-ACCESS-TIMESTAMP");
    assert_eq!(h[1].1.len(), 13);
    assert!(s.verify(&h[1].1, "GET", "/trade-api/ws/v2", &h[2].1));
    assert_eq!(s.sign("1", "GET", "/a?b=c"), s.sign("1", "GET", "/a"));
    assert!(
        Signer::from_pem("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n").is_err()
    );
    assert_eq!(format!("{s:?}"), "Ed25519PrivateKey");
}

#[test]
fn refuses_non_600_env_and_key() {
    let fx = fixture();
    let d = std::env::temp_dir().join(format!("kalshi-creds-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    let keyp = d.join("k.pem");
    let envp = d.join("kalshi.env");
    std::fs::write(&keyp, fx["ed25519_pem"].as_str().unwrap()).unwrap();
    std::fs::write(
        &envp,
        format!(
            "KALSHI_KEY_ID=\"abcd-1234\"\nKALSHI_PRIVATE_KEY_PATH={}\n# c\n",
            keyp.display()
        ),
    )
    .unwrap();
    let chmod = |p: &std::path::Path, m| {
        std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap()
    };
    chmod(&keyp, 0o600);
    chmod(&envp, 0o644);
    assert!(check_mode(&envp).is_err());
    let e = load_credentials(Some(&envp), None, None)
        .unwrap_err()
        .to_string();
    assert!(e.contains("[拒绝]"), "{e}");
    chmod(&envp, 0o600);
    chmod(&keyp, 0o640);
    assert!(load_credentials(Some(&envp), None, None).is_err());
    chmod(&keyp, 0o600);
    let c = load_credentials(Some(&envp), None, None).unwrap();
    assert_eq!(
        (c.key_id.as_str(), c.env.as_str(), c.key_id_tail()),
        ("abcd-1234", "prod", "1234")
    );
    assert!(!format!("{c:?}").contains("abcd-"));
    let c = load_credentials(Some(&envp), Some("demo"), Some(&keyp)).unwrap();
    assert_eq!(c.env, "demo");
    assert!(load_credentials(Some(&envp), Some("staging"), None).is_err());
    std::fs::remove_dir_all(&d).ok();
}
