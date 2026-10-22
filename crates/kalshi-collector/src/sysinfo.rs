use std::path::Path;

pub fn cpu_seconds() -> f64 {
    if let Ok(s) = std::fs::read_to_string("/proc/self/stat") {
        if let Some(i) = s.rfind(')') {
            let f: Vec<&str> = s[i + 1..].split_whitespace().collect();
            if let (Some(u), Some(st)) = (f.get(11), f.get(12)) {
                if let (Ok(u), Ok(st)) = (u.parse::<f64>(), st.parse::<f64>()) {
                    let tck = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
                    if tck > 0.0 {
                        return (u + st) / tck;
                    }
                }
            }
        }
    }
    rusage_cpu()
}

fn rusage() -> libc::rusage {
    unsafe {
        let mut ru: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut ru);
        ru
    }
}

pub fn rusage_cpu() -> f64 {
    let ru = rusage();
    let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    tv(ru.ru_utime) + tv(ru.ru_stime)
}

pub fn rss_mb() -> f64 {
    let r = |x: f64| (x * 10.0).round() / 10.0;
    if let Ok(s) = std::fs::read_to_string("/proc/self/statm") {
        if let Some(Ok(pages)) = s.split_whitespace().nth(1).map(str::parse::<f64>) {
            let ps = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as f64;
            return r(pages * ps / 1048576.0);
        }
    }
    let m = rusage().ru_maxrss as f64;
    r(if cfg!(target_os = "macos") {
        m / 1048576.0
    } else {
        m / 1024.0
    })
}

pub fn disk_free(p: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(p.as_os_str().as_bytes()).ok()?;
    unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        if libc::statvfs(c.as_ptr(), &mut st) != 0 {
            return None;
        }
        #[allow(clippy::unnecessary_cast)]
        Some(st.f_bavail as u64 * st.f_frsize as u64)
    }
}

pub fn dir_bytes(p: &Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else {
        return 0;
    };
    rd.filter_map(|e| e.ok())
        .filter_map(|e| e.metadata().ok())
        .map(|m| m.len())
        .sum()
}
