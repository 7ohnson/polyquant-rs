use kalshi_core::creds::load_credentials_strict;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

fn tmpdir(tag: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("kc-strict-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn write600(p: &Path, s: &str) {
    std::fs::write(p, s).unwrap();
    std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
}

fn files(tag: &str, env_line: &str) -> PathBuf {
    let d = tmpdir(tag);
    let fx: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sign_vectors.json"),
        )
        .unwrap(),
    )
    .unwrap();
    let k = d.join("k.pem");
    write600(&k, fx["ed25519_pem"].as_str().unwrap());
    let e = d.join("k.env");
    write600(
        &e,
        &format!(
            "KALSHI_KEY_ID=kid-test\nKALSHI_PRIVATE_KEY_PATH={}\n{env_line}",
            k.display()
        ),
    );
    e
}

#[test]
fn strict_reads_env_from_file_only() {
    let e = files("demo", "KALSHI_ENV=demo\n");
    let c = load_credentials_strict(&e).unwrap();
    assert_eq!(c.env, "demo");
    let e = files("prod", "KALSHI_ENV=prod\n");
    assert_eq!(load_credentials_strict(&e).unwrap().env, "prod");
}

#[test]
fn strict_refuses_missing_env_and_ignores_process_env() {
    std::env::set_var("KALSHI_ENV", "demo");
    let e = files("noenv", "");
    let err = load_credentials_strict(&e).unwrap_err().to_string();
    assert!(err.contains("KALSHI_ENV"), "{err}");
    std::env::remove_var("KALSHI_ENV");
    let e = files("bogus", "KALSHI_ENV=staging\n");
    assert!(load_credentials_strict(&e).is_err());
}

#[test]
fn strict_refuses_group_readable_file() {
    let e = files("mode", "KALSHI_ENV=demo\n");
    std::fs::set_permissions(&e, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(load_credentials_strict(&e).is_err());
}
