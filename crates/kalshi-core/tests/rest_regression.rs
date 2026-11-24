use kalshi_core::rest::{Rest, SendErrorKind};
use kalshi_core::sign::{Signer, H_KEY, H_SIG, H_TS};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Clone, Debug)]
struct Seen {
    head: String,
    body: Vec<u8>,
    at: Instant,
}

impl Seen {
    fn line(&self) -> &str {
        self.head.split("\r\n").next().unwrap_or("")
    }
    fn hdr(&self, k: &str) -> Option<String> {
        self.head.split("\r\n").find_map(|l| {
            l.split_once(':')
                .filter(|(n, _)| n.trim().eq_ignore_ascii_case(k))
                .map(|(_, v)| v.trim().to_string())
        })
    }
}

#[derive(Clone)]
enum Reply {
    Full(u16, &'static str),
    Silent,
    Half,
}

async fn server(replies: Vec<Reply>) -> (String, Arc<Mutex<Vec<Seen>>>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let replies = Arc::new(Mutex::new(replies.into_iter()));
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            let (seen, replies) = (s2.clone(), replies.clone());
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let end = loop {
                        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break i + 4;
                        }
                        let n = s.read(&mut tmp).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    };
                    let head = String::from_utf8_lossy(&buf[..end]).to_string();
                    buf.drain(..end);
                    let mut sn = Seen {
                        head,
                        body: Vec::new(),
                        at: Instant::now(),
                    };
                    let clen: usize = sn
                        .hdr("Content-Length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    while buf.len() < clen {
                        let n = s.read(&mut tmp).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    sn.body = buf.drain(..clen).collect();
                    seen.lock().unwrap().push(sn);
                    let r = replies
                        .lock()
                        .unwrap()
                        .next()
                        .unwrap_or(Reply::Full(200, "{}"));
                    match r {
                        Reply::Full(code, body) => {
                            let ra = if code == 429 {
                                "Retry-After: 3\r\n"
                            } else {
                                ""
                            };
                            let resp = format!(
                                "HTTP/1.1 {code} X\r\nContent-Type: application/json\r\n{ra}Content-Length: {}\r\n\r\n{body}",
                                body.len()
                            );
                            let _ = s.write_all(resp.as_bytes()).await;
                        }
                        Reply::Silent => {
                            tokio::time::sleep(Duration::from_secs(5)).await;
                            return;
                        }
                        Reply::Half => {
                            let _ = s
                                .write_all(b"HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: 40\r\n\r\n{\"order_id\": \"x")
                                .await;
                            return;
                        }
                    }
                }
            });
        }
    });
    (format!("http://{addr}"), seen)
}

fn signer() -> Arc<Signer> {
    Arc::new(Signer::Ed25519(Box::new(
        ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]),
    )))
}

fn seen(s: &Arc<Mutex<Vec<Seen>>>) -> Vec<Seen> {
    s.lock().unwrap().clone()
}

#[tokio::test]
async fn get_behaviour_unchanged() {
    let (base, log) = server(vec![
        Reply::Full(200, r#"{"balance": 12345}"#),
        Reply::Full(200, r#"{"markets": [{"ticker": "A"}], "cursor": ""}"#),
        Reply::Full(429, "{}"),
        Reply::Full(404, r#"{"error": "nf"}"#),
        Reply::Full(404, r#"{"error": "nf"}"#),
        Reply::Full(401, r#"{"error": "auth"}"#),
    ])
    .await;
    let sg = signer();
    let rest = Rest::new(&base, Some(("kid-1".into(), sg.clone()))).unwrap();
    let v = rest.balance().await.unwrap();
    assert_eq!(v["balance"], 12345);
    let ms = rest.open_markets("KXBTC15M").await.unwrap();
    assert_eq!(ms.len(), 1);
    let e = rest.exchange_status().await.unwrap_err().to_string();
    assert_eq!(e, "REST 429 限速");
    assert_eq!(rest.market("KX-NONE").await.unwrap(), None);
    let e = rest
        .get("/markets/zz", &[], false)
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(e, r#"GET /markets/zz HTTP 404: {"error": "nf"}"#);
    let e = rest
        .get("/portfolio/balance", &[], true)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        e.starts_with("GET /portfolio/balance HTTP 401(签名/key id/环境不匹配或时钟偏差)"),
        "{e}"
    );
    let s = seen(&log);
    assert_eq!(s.len(), 6);
    assert_eq!(s[0].line(), "GET /trade-api/v2/portfolio/balance HTTP/1.1");
    assert_eq!(s[0].hdr(H_KEY).as_deref(), Some("kid-1"));
    let ts = s[0].hdr(H_TS).unwrap();
    assert_eq!(ts.len(), 13);
    assert!(sg.verify(
        &ts,
        "GET",
        "/trade-api/v2/portfolio/balance",
        &s[0].hdr(H_SIG).unwrap()
    ));
    assert_eq!(s[0].hdr("Content-Type"), None, "已有 GET 不带 Content-Type");
    assert_eq!(
        s[0].hdr("User-Agent").as_deref(),
        Some("polyquant-kalshi-rs/0.1")
    );
    assert_eq!(
        s[1].line(),
        "GET /trade-api/v2/markets?series_ticker=KXBTC15M&status=open&limit=20 HTTP/1.1"
    );
    assert_eq!(s[1].hdr(H_KEY), None);
    assert_eq!(s[1].hdr(H_SIG), None);
    for w in s.windows(2) {
        assert!(
            w[1].at.duration_since(w[0].at) >= Duration::from_millis(240),
            "间隔太短"
        );
    }
}

#[tokio::test]
async fn send_signed_post_delete_timeout_half() {
    let (base, log) = server(vec![
        Reply::Full(201, r#"{"order_id": "o1"}"#),
        Reply::Full(429, r#"{"error": "slow"}"#),
        Reply::Full(200, r#"{"reduced_by": "1.00"}"#),
        Reply::Silent,
    ])
    .await;
    let sg = signer();
    let rest = Rest::new(&base, Some(("kid-2".into(), sg.clone()))).unwrap();
    let body = br#"{"ticker": "KX-1", "count": "5.00"}"#;
    let t = Duration::from_secs(5);
    let r = rest
        .send_signed("POST", "/portfolio/events/orders", &[], Some(body), t)
        .await
        .unwrap();
    assert_eq!((r.status, r.text.as_str()), (201, r#"{"order_id": "o1"}"#));
    let r = rest
        .send_signed("POST", "/portfolio/events/orders", &[], Some(body), t)
        .await
        .unwrap();
    assert_eq!((r.status, r.retry_after.as_deref()), (429, Some("3")));
    let r = rest
        .send_signed(
            "DELETE",
            "/portfolio/events/orders/o1",
            &[("market_ticker", "KX-1")],
            None,
            t,
        )
        .await
        .unwrap();
    assert_eq!(r.status, 200);
    let t0 = Instant::now();
    let e = rest
        .send_signed(
            "GET",
            "/portfolio/orders/o1",
            &[],
            None,
            Duration::from_millis(300),
        )
        .await
        .unwrap_err();
    assert_eq!(e.kind, SendErrorKind::Timeout);
    assert!(t0.elapsed() < Duration::from_secs(3));
    let s = seen(&log);
    assert_eq!(
        s[0].line(),
        "POST /trade-api/v2/portfolio/events/orders HTTP/1.1"
    );
    assert_eq!(s[0].body, body.to_vec(), "请求体逐字节原样");
    assert_eq!(
        s[0].hdr("Content-Type").as_deref(),
        Some("application/json")
    );
    let ts = s[0].hdr(H_TS).unwrap();
    assert!(sg.verify(
        &ts,
        "POST",
        "/trade-api/v2/portfolio/events/orders",
        &s[0].hdr(H_SIG).unwrap()
    ));
    assert_eq!(
        s[2].line(),
        "DELETE /trade-api/v2/portfolio/events/orders/o1?market_ticker=KX-1 HTTP/1.1"
    );
    let ts = s[2].hdr(H_TS).unwrap();
    assert!(sg.verify(
        &ts,
        "DELETE",
        "/trade-api/v2/portfolio/events/orders/o1",
        &s[2].hdr(H_SIG).unwrap()
    ));
    let msg = e.to_string();
    for x in &s {
        assert!(!msg.contains(&x.hdr(H_SIG).unwrap()));
    }
    assert!(!msg.contains("kid-2"));
}

#[tokio::test]
async fn send_signed_half_body_and_no_key() {
    let (base, log) = server(vec![Reply::Half]).await;
    let rest = Rest::new(&base, Some(("k".into(), signer()))).unwrap();
    let e = rest
        .send_signed(
            "POST",
            "/portfolio/events/orders",
            &[],
            Some(b"{}"),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert_eq!(e.kind, SendErrorKind::Body, "{e}");
    let bare = Rest::new(&base, None).unwrap();
    assert!(!bare.has_auth());
    let e = bare
        .send_signed(
            "POST",
            "/portfolio/events/orders",
            &[],
            Some(b"{}"),
            Duration::from_secs(5),
        )
        .await
        .unwrap_err();
    assert_eq!(e.kind, SendErrorKind::NotSent);
    assert_eq!(seen(&log).len(), 1, "没 key 时请求没有发出");
}
