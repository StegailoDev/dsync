//! Live counters shared between transfer tasks and the progress printer.

use crate::proto::Totals;
use std::io::{IsTerminal, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

#[derive(Default)]
pub struct Stats {
    pub files: AtomicU64,
    pub dirs: AtomicU64,
    pub bytes: AtomicU64,
    pub files_planned: AtomicU64,
    pub bytes_planned: AtomicU64,
    pub files_transferred: AtomicU64,
    pub files_unchanged: AtomicU64,
    pub files_deleted: AtomicU64,
    pub literal_bytes: AtomicU64,
    pub matched_bytes: AtomicU64,
    pub payload_bytes: AtomicU64,
    pub errors: AtomicU64,
    pub list_done: AtomicBool,
}

impl Stats {
    pub fn add(counter: &AtomicU64, v: u64) {
        counter.fetch_add(v, Relaxed);
    }

    pub fn totals(&self) -> Totals {
        Totals {
            files: self.files.load(Relaxed),
            dirs: self.dirs.load(Relaxed),
            bytes: self.bytes.load(Relaxed),
            files_transferred: self.files_transferred.load(Relaxed),
            files_unchanged: self.files_unchanged.load(Relaxed),
            files_deleted: self.files_deleted.load(Relaxed),
            literal_bytes: self.literal_bytes.load(Relaxed),
            matched_bytes: self.matched_bytes.load(Relaxed),
            payload_bytes: self.payload_bytes.load(Relaxed),
            errors: self.errors.load(Relaxed),
        }
    }
}

pub fn human_bytes(v: f64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut v = v;
    let mut unit = 0;
    while v >= 1024.0 && unit + 1 < UNITS.len() {
        v /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{v:.0} {}", UNITS[unit])
    } else {
        format!("{v:.2} {}", UNITS[unit])
    }
}

/// Prints a single updating status line to stderr until dropped.
pub struct Progress {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Progress {
    pub fn start(stats: Arc<Stats>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let handle = std::thread::Builder::new()
            .name("dsync-progress".into())
            .spawn(move || {
                let started = Instant::now();
                let mut last_bytes = 0u64;
                let mut last_t = started;
                let mut rate = 0.0f64;
                let mut width = 0usize;
                let tty = std::io::stderr().is_terminal();
                let mut ticks = 0u32;
                while !flag.load(Relaxed) {
                    std::thread::sleep(Duration::from_millis(250));
                    ticks += 1;
                    if !tty && ticks % 8 != 0 {
                        continue;
                    }
                    let now = Instant::now();
                    let done = stats.literal_bytes.load(Relaxed) + stats.matched_bytes.load(Relaxed);
                    let dt = now.duration_since(last_t).as_secs_f64();
                    if dt >= 1.0 {
                        let inst = (done - last_bytes) as f64 / dt;
                        rate = if rate == 0.0 { inst } else { rate * 0.6 + inst * 0.4 };
                        last_bytes = done;
                        last_t = now;
                    }
                    let planned = stats.bytes_planned.load(Relaxed);
                    let files_done = stats.files_transferred.load(Relaxed);
                    let files_planned = stats.files_planned.load(Relaxed);
                    let pct = if planned > 0 {
                        format!("{:5.1}%", done as f64 * 100.0 / planned as f64)
                    } else {
                        "  ...".to_string()
                    };
                    let line = format!(
                        "{pct} {} / {}  {}/s  files {}/{}{}  {:.0}s",
                        human_bytes(done as f64),
                        human_bytes(planned as f64),
                        human_bytes(rate),
                        files_done,
                        files_planned,
                        if stats.list_done.load(Relaxed) { "" } else { "+" },
                        started.elapsed().as_secs_f64()
                    );
                    let mut err = std::io::stderr().lock();
                    if tty {
                        let pad = width.saturating_sub(line.len());
                        width = line.len();
                        let _ = write!(err, "\r{line}{}", " ".repeat(pad));
                    } else {
                        let _ = writeln!(err, "{line}");
                    }
                    let _ = err.flush();
                }
                if tty {
                    let mut err = std::io::stderr().lock();
                    let _ = write!(err, "\r{}\r", " ".repeat(width));
                    let _ = err.flush();
                }
            })
            .ok();
        Self { stop, handle }
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
