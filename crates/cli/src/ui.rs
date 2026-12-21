//! Terminal output.

use dsync::{Event, Progress, Report};
use std::io::{IsTerminal, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
pub struct Output {
    pub verbose: bool,
    pub quiet: bool,
    pub progress: bool,
    pub dry_run: bool,
    /// Running as `dsync serve`.
    pub daemon: bool,
}

pub struct Ui {
    output: Output,
    tty: bool,
    status: Mutex<Status>,
}

/// The single updating progress line.
#[derive(Default)]
struct Status {
    width: usize,
    rate: f64,
    last_bytes: u64,
    last_time: Duration,
    last_line: Duration,
}

impl Ui {
    pub fn new(output: Output) -> Arc<Self> {
        Arc::new(Self {
            output,
            tty: std::io::stderr().is_terminal(),
            status: Mutex::default(),
        })
    }

    pub fn event(&self, event: Event<'_>) {
        let o = &self.output;
        match event {
            Event::Warning(text) => self.line(&format!("dsync: {text}")),
            Event::Info(text) if o.verbose || o.daemon => self.line(&format!("dsync: {text}")),
            // The result of a dry run is this list, so it goes to stdout.
            Event::File(path) if o.dry_run && !o.quiet => print_line(path),
            Event::Deleted(path) if o.dry_run && !o.quiet => {
                print_line(&format!("deleting {path}"))
            }
            Event::File(path) if o.verbose => self.line(path),
            Event::Deleted(path) if o.verbose => self.line(&format!("deleting {path}")),
            Event::Progress(p) => self.progress(p),
            _ => {}
        }
    }

    /// Removes the progress line.
    pub fn finish(&self) {
        let mut status = self.status.lock().unwrap();
        clear(&mut status);
    }

    fn line(&self, text: &str) {
        let mut status = self.status.lock().unwrap();
        clear(&mut status);
        eprintln!("{text}");
    }

    fn progress(&self, p: Progress) {
        let mut s = self.status.lock().unwrap();
        // Logs get a line every two seconds.
        if !self.tty && p.elapsed - s.last_line < Duration::from_secs(2) {
            return;
        }
        s.last_line = p.elapsed;
        let dt = (p.elapsed - s.last_time).as_secs_f64();
        if dt >= 1.0 {
            let now = p.bytes_done.saturating_sub(s.last_bytes) as f64 / dt;
            s.rate = if s.rate == 0.0 {
                now
            } else {
                s.rate * 0.6 + now * 0.4
            };
            s.last_bytes = p.bytes_done;
            s.last_time = p.elapsed;
        }
        let percent = if p.bytes_total > 0 {
            format!(
                "{:5.1}%",
                p.bytes_done as f64 * 100.0 / p.bytes_total as f64
            )
        } else {
            "  ...".into()
        };
        let line = format!(
            "{percent} {} / {}  {}/s  files {}/{}{}  {:.0}s",
            human_bytes(p.bytes_done as f64),
            human_bytes(p.bytes_total as f64),
            human_bytes(s.rate),
            p.files_done,
            p.files_total,
            if p.list_complete { "" } else { "+" },
            p.elapsed.as_secs_f64()
        );
        let mut err = std::io::stderr().lock();
        if self.tty {
            let pad = s.width.saturating_sub(line.len());
            s.width = line.len();
            let _ = write!(err, "\r{line}{}", " ".repeat(pad));
        } else {
            let _ = writeln!(err, "{line}");
        }
        let _ = err.flush();
    }
}

/// Unlike `println!`, survives `dsync -n ... | head`.
fn print_line(text: &str) {
    let _ = writeln!(std::io::stdout(), "{text}");
}

fn clear(status: &mut Status) {
    if status.width > 0 {
        let mut err = std::io::stderr().lock();
        let _ = write!(err, "\r{}\r", " ".repeat(status.width));
        let _ = err.flush();
        status.width = 0;
    }
}

pub fn print_summary(r: &Report) {
    let t = &r.receiver;
    let secs = r.elapsed.as_secs_f64().max(1e-9);
    let mut line = format!(
        "{} files ({}), {} updated, {} unchanged",
        t.files,
        human_bytes(t.bytes as f64),
        t.files_transferred,
        t.files_unchanged
    );
    if t.files_deleted > 0 {
        line += &format!(", {} deleted", t.files_deleted);
    }
    if r.errors() > 0 {
        line += &format!(", {} errors", r.errors());
    }
    eprintln!("{line}");
    eprintln!(
        "sent {} as {}, reused {}, {:.2}s, {}/s",
        human_bytes(t.literal_bytes as f64),
        human_bytes(t.payload_bytes as f64),
        human_bytes(t.matched_bytes as f64),
        secs,
        human_bytes((t.literal_bytes + t.matched_bytes) as f64 / secs)
    );
}

fn human_bytes(mut v: f64) -> String {
    const UNITS: [&str; 6] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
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
