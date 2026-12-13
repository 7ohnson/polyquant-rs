//! Minimal local HTTP server for tests. It answers one request per connection.

use std::future::Future;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    /// With the query string.
    pub path: String,
    /// Lower-case names, one `name: value` per line.
    pub headers: String,
    pub body: String,
}

/// Serves `handler` on a free local port and returns the base URL. `None` from the handler closes the
/// connection without an answer.
pub async fn serve<F, R>(handler: F) -> String
where
    F: Fn(Request) -> R + Clone + Send + Sync + 'static,
    R: Future<Output = Option<(u16, String)>> + Send,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let handler = handler.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0; 4096];
                let req = loop {
                    if let Some(r) = parse(&buf) {
                        break r;
                    }
                    match sock.read(&mut chunk).await {
                        Ok(n) if n > 0 => buf.extend(&chunk[..n]),
                        _ => return,
                    }
                };
                if let Some((code, body)) = handler(req).await {
                    let head = format!(
                        "HTTP/1.1 {code} X\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all((head + &body).as_bytes()).await;
                }
            });
        }
    });
    url
}

fn parse(buf: &[u8]) -> Option<Request> {
    let text = String::from_utf8_lossy(buf);
    let (head, body) = text.split_once("\r\n\r\n")?;
    let (first, headers) = head.split_once("\r\n").unwrap_or((head, ""));
    let headers: String = headers
        .lines()
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| format!("{}: {}\n", k.to_lowercase(), v.trim()))
        .collect();
    let len = headers
        .lines()
        .find_map(|l| l.strip_prefix("content-length: "))
        .map_or(0, |n| n.parse().unwrap_or(0));
    if body.len() < len {
        return None;
    }
    let mut first = first.split(' ');
    Some(Request {
        method: first.next()?.into(),
        path: first.next()?.into(),
        headers,
        body: body.into(),
    })
}
