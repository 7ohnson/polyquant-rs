//! Wiring. The layers below know nothing about each other; this crate connects feed -> engine -> risk ->
//! gateway and runs the same [`driver::Driver`] for replay, paper and live.

pub mod config;
pub mod driver;
pub mod paper;
pub mod report;
pub mod synth;
pub mod tape;

/// The WebSocket library logs whole frames at debug level, and some of them carry credentials. Whatever
/// `RUST_LOG` asks for, the libraries that see them stay quiet.
pub fn quiet_wire(f: tracing_subscriber::EnvFilter) -> tracing_subscriber::EnvFilter {
    [
        "tungstenite",
        "tokio_tungstenite",
        "hyper",
        "hyper_util",
        "reqwest",
        "rustls",
        "h2",
    ]
    .iter()
    .fold(f, |f, lib| {
        f.add_directive(format!("{lib}=warn").parse().expect("a valid directive"))
    })
}
