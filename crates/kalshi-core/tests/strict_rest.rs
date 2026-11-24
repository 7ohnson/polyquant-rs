use kalshi_core::rest::{strict_url, Rest, SendErrorKind, StrictUrl, REST_PATHS, WS_PATHS};
use kalshi_core::sign::Signer;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn server(reply: String) -> (u16, Arc<AtomicUsize>) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    let n = Arc::new(AtomicUsize::new(0));
    let n2 = n.clone();
    std::thread::spawn(move || {
        for s in l.incoming() {
            let Ok(mut s) = s else { break };
            let mut buf = [0u8; 8192];
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            if s.read(&mut buf).unwrap_or(0) == 0 {
                continue;
            }
            n2.fetch_add(1, Ordering::SeqCst);
            let _ = s.write_all(reply.as_bytes());
        }
    });
    (port, n)
}

fn ok_body(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

fn redirect_to(port2: u16) -> String {
    format!("HTTP/1.1 308 Permanent Redirect\r\nLocation: http://127.0.0.1:{port2}/trade-api/v2/markets/X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
}

fn test_key() -> (String, Arc<Signer>) {
    (
        "kid-test".into(),
        Arc::new(Signer::Ed25519(Box::new(
            ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]),
        ))),
    )
}

#[test]
fn strict_url_table() {
    let ok = |u: &str, host: &str, port: u16, lb: bool| {
        let s: StrictUrl = strict_url(u, REST_PATHS).unwrap_or_else(|e| panic!("{u}: {e}"));
        assert_eq!(
            (s.host.as_str(), s.port, s.loopback),
            (host, port, lb),
            "{u}"
        );
    };
    ok(
        "https://external-api.demo.kalshi.co",
        "external-api.demo.kalshi.co",
        443,
        false,
    );
    ok(
        "https://external-api.demo.kalshi.co/",
        "external-api.demo.kalshi.co",
        443,
        false,
    );
    ok("http://127.0.0.1:5555", "127.0.0.1", 5555, true);
    ok("http://localhost:9", "localhost", 9, false);
    ok("http://127.0.0.2:9", "127.0.0.2", 9, true);
    ok("http://[::1]:2", "::1", 2, true);
    ok("https://KALSHI.COM", "kalshi.com", 443, false);
    ok(
        "https://External-API.Kalshi.com:8443",
        "external-api.kalshi.com",
        8443,
        false,
    );
    ok("http://localhost.evil.com", "localhost.evil.com", 80, false);
    ok("http://127.0.0.1.evil.com", "127.0.0.1.evil.com", 80, false);
    let bad = [
        "http://127.0.0.1:1\\@external-api.demo.kalshi.co/..",
        "https://api.elections.kalshi.com\\@external-api.demo.kalshi.co/..",
        "https://x@external-api.demo.kalshi.co",
        "https://user:pw@external-api.demo.kalshi.co",
        "https://external-api.demo.kalshi.co%2F@127.0.0.1",
        "https://external-api%2Edemo.kalshi.co",
        "https://external-api.demo.kalshi.co /x",
        " https://external-api.demo.kalshi.co",
        "https://external-api.demo.kalshi.co\t",
        "https://external-api.demo.kalshi.co/..",
        "https://external-api.demo.kalshi.co/a/../",
        "https://external-api.demo.kalshi.co?x=1",
        "https://external-api.demo.kalshi.co#f",
        "https://external-api.demo.kalshi.co/trade-api/v2",
        "https://api.elections.kalshi.com.",
        "https://external-api.demo.kalshi.co.",
        "https://external-api\u{ff0e}demo.kalshi.co",
        "https://xn--kalshi-abc.com",
        "https://kälshi.com",
        "http://2130706433:1",
        "http://0177.0.0.1:1",
        "http://127.1:1",
        "http://0x7f.0.0.1:1",
        "ftp://127.0.0.1",
        "file:///etc/passwd",
        "http://:80",
        "http://127.0.0.1:99999",
        "127.0.0.1:5555",
    ];
    for u in bad {
        assert!(strict_url(u, REST_PATHS).is_err(), "应拒:{u:?}");
    }
    let w = strict_url(
        "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2",
        WS_PATHS,
    )
    .unwrap();
    assert_eq!(
        (w.host.as_str(), w.port),
        ("external-api-ws.demo.kalshi.co", 443)
    );
    assert!(
        strict_url("ws://127.0.0.1:7/trade-api/ws/v2", WS_PATHS)
            .unwrap()
            .loopback
    );
    for u in [
        "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2/..",
        "wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2?x",
        "wss://external-api-ws.demo.kalshi.co/other",
        "wss://a\\@external-api-ws.demo.kalshi.co/trade-api/ws/v2",
    ] {
        assert!(strict_url(u, WS_PATHS).is_err(), "应拒:{u:?}");
    }
    let e = strict_url(
        "https://user:secretpw@external-api.demo.kalshi.co",
        REST_PATHS,
    )
    .unwrap_err();
    assert!(!e.contains("secretpw"), "{e}");
}

#[test]
fn new_strict_refuses_backslash_base() {
    assert!(Rest::new_strict("http://127.0.0.1:1\\@external-api.demo.kalshi.co/..", None).is_err());
    assert!(Rest::new_strict("http://127.0.0.1:1", None).is_ok());
}

#[tokio::test]
async fn strict_rest_does_not_follow_redirects() {
    let (p2, n2) = server(ok_body("{\"market\":{}}"));
    let (p1, n1) = server(redirect_to(p2));
    let r = Rest::new_strict(&format!("http://127.0.0.1:{p1}"), Some(test_key())).unwrap();
    assert!(
        r.get("/markets/X", &[], false).await.is_err(),
        "GET 3xx 应失败"
    );
    let e = r
        .send_signed(
            "POST",
            "/portfolio/events/orders",
            &[],
            Some(b"{}"),
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();
    assert_ne!(
        e.kind,
        SendErrorKind::NotSent,
        "POST 已经发到第一台,不能算没发"
    );
    assert!(e.msg.contains("308"), "{}", e.msg);
    let e = r
        .send_signed(
            "GET",
            "/portfolio/balance",
            &[],
            None,
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();
    assert!(e.msg.contains("308"), "{}", e.msg);
    assert_eq!(n1.load(Ordering::SeqCst), 3);
    assert_eq!(n2.load(Ordering::SeqCst), 0, "第二台不应收到任何请求");
    let old = Rest::new(&format!("http://127.0.0.1:{p1}"), None).unwrap();
    assert!(old.get("/markets/X", &[], false).await.is_ok());
    assert_eq!(n2.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn strict_rest_rechecks_final_url() {
    let (p1, n1) = server(ok_body("{}"));
    let r = Rest::new_strict(&format!("http://127.0.0.1:{p1}"), Some(test_key())).unwrap();
    assert_eq!(r.pinned(), Some(("127.0.0.1", p1)));
    assert!(r.get("/markets/X", &[], false).await.is_ok());
    for path in ["\\@evil.example/x", "/..\\..@evil.example"] {
        let e = r
            .send_signed("GET", path, &[], None, Duration::from_secs(2))
            .await
            .unwrap_err();
        assert_eq!(e.kind, SendErrorKind::NotSent, "{path}: {}", e.msg);
        assert!(r.get(path, &[], false).await.is_err());
    }
    assert_eq!(n1.load(Ordering::SeqCst), 1);
    assert_eq!(
        Rest::new("http://127.0.0.1:1", None).unwrap().pinned(),
        None
    );
}

#[test]
fn new_strict_requires_https_off_loopback() {
    for u in [
        "http://external-api.demo.kalshi.co",
        "http://localhost:9",
        "http://example.invalid:8080",
    ] {
        let e = Rest::new_strict(u, None)
            .err()
            .unwrap_or_else(|| panic!("应拒:{u}"));
        assert!(e.to_string().contains("https"), "{u}: {e}");
    }
    assert!(Rest::new_strict("https://external-api.demo.kalshi.co", None).is_ok());
    assert!(Rest::new_strict("http://127.0.0.1:1", None).is_ok());
    assert!(Rest::new_strict("http://[::1]:1", None).is_ok());
}

#[tokio::test]
async fn strict_rest_ignores_env_proxy() {
    let (pp, np) = server(ok_body("{}"));
    std::env::set_var("HTTPS_PROXY", format!("http://127.0.0.1:{pp}"));
    let r = Rest::new_strict("https://example.invalid", None).unwrap();
    assert!(r.get("/markets/X", &[], false).await.is_err());
    assert_eq!(np.load(Ordering::SeqCst), 0, "严格客户端不应经过代理");
    let old = Rest::new("https://example.invalid", None).unwrap();
    let _ = old.get("/markets/X", &[], false).await;
    std::env::remove_var("HTTPS_PROXY");
    assert!(np.load(Ordering::SeqCst) >= 1, "对照:旧构造走环境代理");
}
