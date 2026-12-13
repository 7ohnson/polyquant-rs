//! Gzip output. The event loop only appends lines to a memory buffer; once a second the buffer goes to a
//! background thread that compresses and writes, so disk latency never delays the socket. The thread flushes
//! every `flush_s` seconds, which bounds what a crash can lose and can leave a truncated last line.

use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

enum WMsg {
    Data {
        stream: usize,
        path: PathBuf,
        bytes: Vec<u8>,
    },
    Flush {
        reply: Sender<()>,
    },
    Close {
        stream: usize,
        reply: Sender<()>,
    },
    /// Needed because every `GzWriter` holds a sender, so the channel never closes by itself.
    Shutdown,
}

struct StreamState {
    path: Option<PathBuf>,
    enc: Option<GzEncoder<BufWriter<File>>>,
    last_flush: Instant,
}

/// The background thread, shared by all streams.
pub struct WriterThread {
    tx: Option<Sender<WMsg>>,
    handle: Option<JoinHandle<()>>,
    errors: Arc<AtomicU64>,
}

impl WriterThread {
    pub fn spawn(flush_s: f64, level: u32) -> Self {
        let (tx, rx) = mpsc::channel();
        let flush = Duration::from_secs_f64(flush_s.max(0.0));
        let errors = Arc::new(AtomicU64::new(0));
        let handle = std::thread::Builder::new()
            .name("kalshi-writer".into())
            .spawn({
                let errors = errors.clone();
                move || writer_main(rx, flush, level, &errors)
            })
            .expect("spawn writer thread");
        WriterThread {
            tx: Some(tx),
            handle: Some(handle),
            errors,
        }
    }

    /// Failed opens, writes and flushes since start.
    pub fn errors(&self) -> u64 {
        self.errors.load(Ordering::Relaxed)
    }

    fn sender(&self) -> Sender<WMsg> {
        self.tx.as_ref().expect("writer alive").clone()
    }

    pub fn writer(
        &self,
        stream: usize,
        roll_s: f64,
        path_fn: Box<dyn Fn(f64) -> PathBuf + Send>,
    ) -> GzWriter {
        GzWriter {
            stream,
            tx: self.sender(),
            path_fn,
            roll_s,
            roll_start: 0.0,
            roll_at: -1.0,
            buf: Vec::with_capacity(1 << 16),
            buf_lines: 0,
            buf_path: None,
        }
    }

    /// Flush every stream and wait for it.
    pub fn flush_all(&self) {
        if let Some(tx) = &self.tx {
            let (rtx, rrx) = mpsc::channel();
            if tx.send(WMsg::Flush { reply: rtx }).is_ok() {
                let _ = rrx.recv_timeout(Duration::from_secs(10));
            }
        }
    }

    pub fn join(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(WMsg::Shutdown);
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for WriterThread {
    fn drop(&mut self) {
        self.join();
    }
}

fn open_enc(p: &PathBuf, level: u32) -> std::io::Result<GzEncoder<BufWriter<File>>> {
    if let Some(d) = p.parent() {
        std::fs::create_dir_all(d)?;
    }
    let f = OpenOptions::new().create(true).append(true).open(p)?;
    Ok(GzEncoder::new(
        BufWriter::with_capacity(1 << 16, f),
        Compression::new(level),
    ))
}

fn finish(st: &mut StreamState) -> std::io::Result<()> {
    st.path = None;
    match st.enc.take() {
        Some(e) => e.finish()?.flush(),
        None => Ok(()),
    }
}

fn writer_main(rx: Receiver<WMsg>, flush: Duration, level: u32, errors: &AtomicU64) {
    let mut streams: Vec<StreamState> = Vec::new();
    let get = |streams: &mut Vec<StreamState>, i: usize| {
        while streams.len() <= i {
            streams.push(StreamState {
                path: None,
                enc: None,
                last_flush: Instant::now(),
            });
        }
    };
    // Logged at powers of two, so a full disk does not flood the log.
    let check = |what: &str, r: std::io::Result<()>| {
        if let Err(e) = r {
            let n = errors.fetch_add(1, Ordering::Relaxed) + 1;
            if n.is_power_of_two() {
                tracing::error!("{what} failed: {e} ({n} write errors so far)");
            }
        }
    };
    while let Ok(m) = rx.recv() {
        match m {
            WMsg::Data {
                stream,
                path,
                bytes,
            } => {
                get(&mut streams, stream);
                let st = &mut streams[stream];
                if st.path.as_ref() != Some(&path) {
                    check("closing the previous file", finish(st));
                    match open_enc(&path, level) {
                        Ok(e) => {
                            st.enc = Some(e);
                            st.path = Some(path);
                            st.last_flush = Instant::now();
                        }
                        Err(e) => {
                            check(&format!("opening {}", path.display()), Err(e));
                            continue;
                        }
                    }
                }
                if let Some(enc) = st.enc.as_mut() {
                    check("write", enc.write_all(&bytes));
                    if st.last_flush.elapsed() >= flush {
                        check("flush", enc.flush());
                        st.last_flush = Instant::now();
                    }
                }
            }
            WMsg::Flush { reply } => {
                for st in streams.iter_mut() {
                    if let Some(e) = st.enc.as_mut() {
                        check("flush", e.flush());
                        st.last_flush = Instant::now();
                    }
                }
                let _ = reply.send(());
            }
            WMsg::Close { stream, reply } => {
                if stream < streams.len() {
                    check("close", finish(&mut streams[stream]));
                }
                let _ = reply.send(());
            }
            WMsg::Shutdown => break,
        }
    }
    for st in streams.iter_mut() {
        check("close", finish(st));
    }
}

/// Front end of one stream: format a line into the buffer returned by `begin`, then call `end`.
pub struct GzWriter {
    stream: usize,
    tx: Sender<WMsg>,
    path_fn: Box<dyn Fn(f64) -> PathBuf + Send>,
    roll_s: f64,
    roll_start: f64,
    roll_at: f64,
    buf: Vec<u8>,
    buf_lines: usize,
    buf_path: Option<PathBuf>,
}

/// Hand over early when a burst fills the buffer.
const MAX_BUF: usize = 20000;

impl GzWriter {
    #[inline]
    pub fn begin(&mut self, now: f64) -> &mut Vec<u8> {
        if !(self.roll_start <= now && now < self.roll_at) {
            self.drain();
            self.roll_start = (now / self.roll_s).floor() * self.roll_s;
            self.roll_at = self.roll_start + self.roll_s;
            self.buf_path = Some((self.path_fn)(now));
        }
        &mut self.buf
    }

    #[inline]
    pub fn end(&mut self) {
        self.buf_lines += 1;
        if self.buf_lines >= MAX_BUF {
            self.drain();
        }
    }

    pub fn write(&mut self, data: &[u8], now: f64) {
        self.begin(now).extend_from_slice(data);
        self.end();
    }

    /// Hand the buffered lines to the thread without waiting.
    pub fn drain(&mut self) {
        if self.buf.is_empty() {
            return;
        }
        let Some(path) = self.buf_path.clone() else {
            return;
        };
        let cap = self.buf.capacity();
        let bytes = std::mem::replace(&mut self.buf, Vec::with_capacity(cap));
        self.buf_lines = 0;
        let _ = self.tx.send(WMsg::Data {
            stream: self.stream,
            path,
            bytes,
        });
    }

    /// Drain, write the gzip trailer and wait.
    pub fn close(&mut self) {
        self.drain();
        let (rtx, rrx) = mpsc::channel();
        if self
            .tx
            .send(WMsg::Close {
                stream: self.stream,
                reply: rtx,
            })
            .is_ok()
        {
            let _ = rrx.recv_timeout(Duration::from_secs(10));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::MultiGzDecoder;
    use std::io::Read;

    #[test]
    fn roll_append_and_multimember() {
        let d = std::env::temp_dir().join(format!("kalshi-writer-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let dd = d.clone();
        let mut wt = WriterThread::spawn(0.0, 6);
        let mut w = wt.writer(
            0,
            3600.0,
            Box::new(move |t| dd.join(format!("{}.gz", (t / 3600.0).floor() as i64))),
        );
        w.write(b"a\n", 3600.0 * 10.0 + 1.0);
        w.write(b"b\n", 3600.0 * 10.0 + 2.0);
        w.write(b"c\n", 3600.0 * 11.0); // next hour, new file
        w.close();
        w.write(b"d\n", 3600.0 * 11.0 + 5.0); // after a close: a new gzip member
        w.close();
        wt.join();
        let read = |n: &str| {
            let mut s = String::new();
            MultiGzDecoder::new(File::open(d.join(n)).unwrap())
                .read_to_string(&mut s)
                .unwrap();
            s
        };
        assert_eq!(read("10.gz"), "a\nb\n");
        assert_eq!(read("11.gz"), "c\nd\n");
        std::fs::remove_dir_all(&d).ok();
    }
}
