//! Terminal output.

use dsync::{Event, Probe, Progress, Report, Route, Synced};
use std::io::{IsTerminal, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default)]
pub struct Output {
    pub verbose: bool,
    pub quiet: bool,
    pub progress: bool,
    pub dry_run: bool,
    pub json: bool,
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
            Event::Watching { files, bytes } if o.json => print_line(&format!(
                "{{\"watching\":true,\"files\":{files},\"bytes\":{bytes}}}"
            )),
            Event::Watching { files, bytes } if !o.quiet => self.line(&format!(
                "watching {} ({}), Ctrl-C to stop",
                counted(files),
                human_bytes(bytes as f64)
            )),
            Event::Synced(s) if o.json => print_line(&synced_as_json(&s)),
            Event::Synced(s) if !o.quiet => self.line(&synced(&s)),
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

fn counted(files: u64) -> String {
    format!("{files} file{}", if files == 1 { "" } else { "s" })
}

/// "2 files ->, 1 file <-, 1 deleted, 3.20 KiB in 41 ms"
fn synced(s: &Synced) -> String {
    let mut parts = Vec::new();
    if s.to_dst > 0 {
        parts.push(format!("{} ->", counted(s.to_dst)));
    }
    if s.to_src > 0 {
        parts.push(format!("{} <-", counted(s.to_src)));
    }
    if s.moved > 0 {
        parts.push(format!("{} moved", s.moved));
    }
    if s.deleted > 0 {
        parts.push(format!("{} deleted", s.deleted));
    }
    let took = match s.elapsed.as_millis() {
        ms if ms < 1000 => format!("{ms} ms"),
        _ => format!("{:.2} s", s.elapsed.as_secs_f64()),
    };
    if s.literal_bytes > 0 {
        parts.push(format!("{} in {took}", human_bytes(s.literal_bytes as f64)));
    } else {
        parts.push(took);
    }
    parts.join(", ")
}

fn synced_as_json(s: &Synced) -> String {
    format!(
        concat!(
            "{{\"to_dst\":{},\"to_src\":{},\"moved\":{},\"deleted\":{},",
            "\"literal_bytes\":{},\"elapsed_s\":{:.3}}}"
        ),
        s.to_dst,
        s.to_src,
        s.moved,
        s.deleted,
        s.literal_bytes,
        s.elapsed.as_secs_f64()
    )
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
        "{} ({}), {} updated, {} unchanged",
        counted(t.files),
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

/// A table of the ways, with the fastest one marked.
pub fn print_probe(p: &Probe) {
    let speed = |v: Option<f64>| v.map_or(String::new(), |v| format!("{:.1} MB/s", v / 1e6));
    let has = |f: fn(&Route) -> bool| p.routes.iter().any(f);
    let (down, up) = (has(|r| r.down.is_some()), has(|r| r.up.is_some()));
    let mut rows = vec![["", "", "download", "upload", "answer after", ""].map(String::from)];
    for (i, r) in p.routes.iter().enumerate() {
        let note = match &r.error {
            Some(e) => e.clone(),
            None if p.fastest() == Some(i) => "fastest".into(),
            None => String::new(),
        };
        let rtt = r.rtt.filter(|_| r.error.is_none());
        rows.push([
            r.name.clone(),
            r.detail.clone(),
            speed(r.down),
            speed(r.up),
            rtt.map_or(String::new(), |t| {
                format!("{:.1} ms", t.as_secs_f64() * 1e3)
            }),
            note,
        ]);
    }
    let shown = [true, true, down, up, down || up, true];
    let width = |c: usize| rows.iter().map(|r| r[c].len()).max().unwrap_or(0);
    let widths: Vec<_> = (0..6).map(width).collect();
    for row in &rows {
        let mut line = String::new();
        for c in (0..6).filter(|c| shown[*c]) {
            let w = widths[c];
            line += &match c {
                0 | 1 | 5 => format!("{:w$}  ", row[c]),
                _ => format!("{:>w$}  ", row[c]),
            };
        }
        print_line(line.trim_end());
    }
    if let Some(c) = &p.compression {
        let result = match c.ratio {
            r if r < 1.05 => "the data cannot be compressed and is sent as it is".into(),
            r => format!("{r:.1} times less to send"),
        };
        print_line(&format!(
            "\nzstd level {}: {result}, at up to {:.0} MB/s",
            c.level,
            c.speed / 1e6
        ));
    }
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
