//! Recorded events, one JSON object per line, gzip when the name ends in `.gz`.

use anyhow::{Context, Result};
use flate2::{read::MultiGzDecoder, write::GzEncoder, Compression};
use market::Event;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;

enum Out {
    Plain(BufWriter<File>),
    Gz(GzEncoder<BufWriter<File>>),
}

pub struct TapeWriter {
    out: Out,
    last_flush: i64,
}

impl TapeWriter {
    pub fn create(path: &Path) -> Result<Self> {
        if let Some(d) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(d)?;
        }
        let f = BufWriter::new(
            File::options()
                .write(true)
                .create_new(true)
                .open(path)
                .with_context(|| {
                    format!("{} (an existing tape is never overwritten)", path.display())
                })?,
        );
        let out = if path.extension().is_some_and(|e| e == "gz") {
            Out::Gz(GzEncoder::new(f, Compression::default()))
        } else {
            Out::Plain(f)
        };
        Ok(TapeWriter { out, last_flush: 0 })
    }

    pub fn write(&mut self, ev: &Event) -> Result<()> {
        let out: &mut dyn Write = match &mut self.out {
            Out::Plain(w) => w,
            Out::Gz(w) => w,
        };
        let mut line = serde_json::to_vec(ev)?;
        line.push(b'\n');
        out.write_all(&line)?;
        // A crash loses at most this much tape.
        if ev.recv_ns() - self.last_flush > 10_000_000_000 {
            out.flush()?;
            self.last_flush = ev.recv_ns();
        }
        Ok(())
    }

    pub fn finish(self) -> Result<()> {
        match self.out {
            Out::Plain(w) => w,
            Out::Gz(w) => w.finish()?,
        }
        .into_inner()?
        .sync_all()?;
        Ok(())
    }
}

/// Events in file order. A tape cut short by a crash ends at its last complete line.
pub fn read(path: &Path) -> Result<impl Iterator<Item = Result<Event>>> {
    let f = File::open(path).with_context(|| path.display().to_string())?;
    let r: Box<dyn Read> = if path.extension().is_some_and(|e| e == "gz") {
        Box::new(MultiGzDecoder::new(f))
    } else {
        Box::new(f)
    };
    let mut r = BufReader::new(r);
    let mut line = String::new();
    let mut n = 0u64;
    Ok(std::iter::from_fn(move || {
        line.clear();
        match r.read_line(&mut line) {
            Ok(0) => return None,
            Ok(_) if !line.ends_with('\n') => {
                tracing::warn!("tape ends in the middle of line {}", n + 1);
                return None;
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                tracing::warn!("tape is truncated after line {n}");
                return None;
            }
            Err(e) => return Some(Err(e.into())),
        }
        n += 1;
        Some(serde_json::from_str(&line).with_context(|| format!("tape line {n}")))
    }))
}
