use anyhow::{bail, Context, Result};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    match (a.first().map(String::as_str), a.len()) {
        (Some("conv"), 3 | 4) => {
            let level = a.get(3).map_or(Ok(3), |s| s.parse()).context("zstd 级别")?;
            conv(Path::new(&a[1]), Path::new(&a[2]), level)
        }
        (Some("verify"), 3) => {
            let t = Instant::now();
            let v = kalshi_rawpq::verify(Path::new(&a[1]), Path::new(&a[2]))?;
            println!("{}", serde_json::json!({"lines": v.lines, "src_sha256": v.src_sha256, "verify_s": t.elapsed().as_secs_f64()}));
            Ok(())
        }
        (Some("cat"), 2) => {
            let out = std::io::stdout().lock();
            let mut w = std::io::BufWriter::with_capacity(1 << 20, out);
            kalshi_rawpq::cat(Path::new(&a[1]), &mut w)?;
            w.flush()?;
            Ok(())
        }
        _ => bail!("用法:rawpq conv <src.jsonl.gz> <dst.parquet> [级别] | verify <src.jsonl.gz> <pq> | cat <pq>"),
    }
}

fn conv(src: &Path, dst: &Path, level: i32) -> Result<()> {
    let name = dst.file_name().context("目标没有文件名")?.to_string_lossy();
    let tmp: PathBuf = dst.with_file_name(format!(".{name}.{}.tmp", std::process::id()));
    let t = Instant::now();
    let r = (|| {
        let st = kalshi_rawpq::write_parquet(src, &tmp, level)?;
        let tw = t.elapsed().as_secs_f64();
        let v = kalshi_rawpq::verify(src, &tmp)?;
        if v.lines != st.lines || v.src_sha256 != st.src_sha256 {
            bail!("两遍读原文件结果不同:{} / {} 行", st.lines, v.lines);
        }
        std::fs::OpenOptions::new().write(true).open(&tmp)?.sync_all()?;
        Ok((st, tw))
    })();
    let (st, tw) = match r {
        Ok(x) => x,
        Err(e) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
    };
    if let Err(e) = std::fs::rename(&tmp, dst) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e.into());
    }
    if let Some(d) = dst.parent() {
        let _ = std::fs::File::open(if d.as_os_str().is_empty() { Path::new(".") } else { d }).and_then(|f| f.sync_all());
    }
    println!(
        "{}",
        serde_json::json!({
            "src": src, "dst": dst, "lines": st.lines, "raw_lines": st.raw_lines, "mm_json_lines": st.mm_json_lines,
            "final_newline": st.final_newline, "src_text_bytes": st.src_text_bytes, "src_sha256": st.src_sha256,
            "gz_bytes": std::fs::metadata(src)?.len(), "pq_bytes": std::fs::metadata(dst)?.len(), "zstd_level": level,
            "write_s": tw, "verify_s": t.elapsed().as_secs_f64() - tw, "verified": true,
        })
    );
    Ok(())
}
