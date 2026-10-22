use flate2::write::GzEncoder;
use flate2::Compression;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};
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
    Shutdown,
}

struct StreamState {
    path: Option<PathBuf>,
    enc: Option<GzEncoder<BufWriter<File>>>,
    last_flush: Instant,
}

pub struct WriterThread {
    tx: Option<Sender<WMsg>>,
    handle: Option<JoinHandle<()>>,
}

impl WriterThread {
    pub fn spawn(flush_s: f64, level: u32) -> Self {
        let (tx, rx) = mpsc::channel();
        let flush = Duration::from_secs_f64(flush_s.max(0.0));
        let handle = std::thread::Builder::new()
            .name("kalshi-writer".into())
            .spawn(move || writer_main(rx, flush, level))
            .expect("spawn writer thread");
        WriterThread {
            tx: Some(tx),
            handle: Some(handle),
        }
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
            lines: 0,
        }
    }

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

fn finish(st: &mut StreamState) {
    if let Some(e) = st.enc.take() {
        if let Ok(mut w) = e.finish() {
            let _ = w.flush();
        }
    }
    st.path = None;
}

fn writer_main(rx: Receiver<WMsg>, flush: Duration, level: u32) {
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
    let mut errs = 0u64;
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
                    finish(st);
                    match open_enc(&path, level) {
                        Ok(e) => {
                            st.enc = Some(e);
                            st.path = Some(path);
                            st.last_flush = Instant::now();
                        }
                        Err(e) => {
                            errs += 1;
                            if errs.is_power_of_two() {
                                tracing::error!(
                                    "打开 {} 失败: {e}(累计 {errs} 次)",
                                    path.display()
                                );
                            }
                            continue;
                        }
                    }
                }
                if let Some(enc) = st.enc.as_mut() {
                    if let Err(e) = enc.write_all(&bytes) {
                        errs += 1;
                        if errs.is_power_of_two() {
                            tracing::error!("写盘失败: {e}(累计 {errs} 次)");
                        }
                    }
                    if st.last_flush.elapsed() >= flush {
                        let _ = enc.flush();
                        st.last_flush = Instant::now();
                    }
                }
            }
            WMsg::Flush { reply } => {
                for st in streams.iter_mut() {
                    if let Some(e) = st.enc.as_mut() {
                        let _ = e.flush();
                        st.last_flush = Instant::now();
                    }
                }
                let _ = reply.send(());
            }
            WMsg::Close { stream, reply } => {
                if stream < streams.len() {
                    finish(&mut streams[stream]);
                }
                let _ = reply.send(());
            }
            WMsg::Shutdown => break,
        }
    }
    for st in streams.iter_mut() {
        finish(st);
    }
}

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
    pub lines: u64,
}

pub const MAX_BUF: usize = 20000;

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
        self.lines += 1;
        self.buf_lines += 1;
        if self.buf_lines >= MAX_BUF {
            self.drain();
        }
    }

    pub fn write(&mut self, data: &[u8], now: f64) {
        self.begin(now).extend_from_slice(data);
        self.end();
    }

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

    pub fn pending_bytes(&self) -> usize {
        self.buf.len()
    }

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
        w.write(b"c\n", 3600.0 * 11.0);
        w.close();
        w.write(b"d\n", 3600.0 * 11.0 + 5.0);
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
