//! Terminal output.

use crate::Failure;
use crate::update::Update;
use dsync::internal::json_string;
use dsync::{Cleaned, Event, Probe, Progress, Report, Route, Synced};
use std::io::{IsTerminal, Write};
use std::sync::{Arc, Mutex, OnceLock};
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
        if o.json {
            return self.json_event(event);
        }
        match event {
            Event::Warning(text) => {
                let label = paint(YELLOW, "warning:");
                self.line(&format!("dsync: {label} {text}"));
            }
            Event::Info(text) if o.verbose || o.daemon => self.line(&format!("dsync: {text}")),
            // The result of a dry run is this list, so it goes to stdout.
            Event::File(path) if o.dry_run && !o.quiet => print_line(path),
            Event::Deleted(path) if o.dry_run && !o.quiet => {
                print_line(&format!("deleting {path}"))
            }
            Event::File(path) if o.verbose => self.line(path),
            Event::Deleted(path) if o.verbose => self.line(&format!("deleting {path}")),
            Event::Progress(p) => self.progress(p),
            Event::Watching { files, bytes } if !o.quiet => self.line(&format!(
                "watching {} ({}), Ctrl-C to stop",
                counted(files),
                human_bytes(bytes as f64)
            )),
            Event::Synced(s) if !o.quiet => self.line(&synced(&s)),
            _ => {}
        }
    }

    /// One object per line on stdout.
    fn json_event(&self, event: Event<'_>) {
        let o = &self.output;
        let named = |event: &str, key: &str, value: &str| {
            print_json(event, &format!("{{\"{key}\":{}}}", json_string(value)));
        };
        match event {
            Event::Warning(text) => named("warning", "message", text),
            Event::Info(text) if o.verbose => named("info", "message", text),
            Event::File(path) if o.verbose || o.dry_run => named("file", "path", path),
            Event::Deleted(path) if o.verbose || o.dry_run => named("deleted", "path", path),
            Event::Progress(p) => {
                let mut s = self.status.lock().unwrap();
                if p.elapsed - s.last_line < Duration::from_secs(1) {
                    return;
                }
                s.last_line = p.elapsed;
                print_json("progress", &progress_as_json(&p));
            }
            Event::Watching { files, bytes } => print_json(
                "watching",
                &format!("{{\"watching\":true,\"files\":{files},\"bytes\":{bytes}}}"),
            ),
            Event::Synced(s) => print_json("synced", &synced_as_json(&s)),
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
        let rate = match s.rate {
            0.0 => p.bytes_done as f64 / p.elapsed.as_secs_f64().max(0.001),
            rate => rate,
        };
        let line = progress_line(&p, rate, self.tty);
        let mut err = std::io::stderr().lock();
        if self.tty {
            let width = line.chars().count();
            let pad = s.width.saturating_sub(width);
            s.width = width;
            let _ = match knows_sequences() {
                // Without wrapping, so that it stays one line in a narrow window.
                true => write!(err, "\r\x1b[?7l{line}\x1b[K\x1b[?7h"),
                false => write!(err, "\r{line}{}", " ".repeat(pad)),
            };
        } else {
            let _ = writeln!(err, "{line}");
        }
        let _ = err.flush();
    }
}

/// " 45%  1.20 GiB of 2.65 GiB  850.00 MiB/s  3 of 10 files  2 s left"
fn progress_line(p: &Progress, rate: f64, bar: bool) -> String {
    let done = match p.bytes_total {
        0 => 0.0,
        total => (p.bytes_done as f64 / total as f64).min(1.0),
    };
    let mut line = String::new();
    if bar {
        const WIDTH: usize = 12;
        let full = (done * WIDTH as f64) as usize;
        line += &"█".repeat(full);
        line += &"░".repeat(WIDTH - full);
        line.push(' ');
    }
    line += &format!(
        "{:3.0}%  {} of {}  {}/s  {} of {}{} files",
        (done * 100.0).floor(),
        human_bytes(p.bytes_done as f64),
        human_bytes(p.bytes_total as f64),
        human_bytes(rate),
        p.files_done,
        p.files_total,
        if p.list_complete { "" } else { "+" },
    );
    let left = p.bytes_total.saturating_sub(p.bytes_done) as f64;
    if p.list_complete && left > 0.0 && rate > 0.0 {
        let left = Duration::from_secs_f64((left / rate).ceil().min(1e7));
        line += &format!("  {} left", human_time(left));
    }
    line
}

/// "42 s", "3 min 20 s", "2 h 5 min"
fn human_time(t: Duration) -> String {
    match t.as_secs() {
        s if s < 60 => format!("{s} s"),
        s if s < 3600 => format!("{} min {} s", s / 60, s % 60),
        s => format!("{} h {} min", s / 3600, s / 60 % 60),
    }
}

fn progress_as_json(p: &Progress) -> String {
    format!(
        concat!(
            "{{\"bytes_done\":{},\"bytes_total\":{},\"files_done\":{},\"files_total\":{},",
            "\"list_complete\":{},\"elapsed_s\":{:.3}}}"
        ),
        p.bytes_done,
        p.bytes_total,
        p.files_done,
        p.files_total,
        p.list_complete,
        p.elapsed.as_secs_f64()
    )
}

/// Prints an object with the kind of event as its first field.
pub fn print_json(event: &str, object: &str) {
    print_line(&format!("{{\"event\":\"{event}\",{}", &object[1..]));
}

pub fn print_error(e: &Failure, json: bool) {
    if json {
        let hint = e.hint.as_deref().map_or("null".into(), json_string);
        return print_json(
            "error",
            &format!(
                "{{\"error\":{{\"code\":\"{}\",\"message\":{},\"hint\":{hint}}}}}",
                e.kind.as_str(),
                json_string(&e.message)
            ),
        );
    }
    eprintln!("dsync: {} {}", paint(RED, "error:"), e.message);
    if let Some(hint) = &e.hint {
        eprintln!("{} {hint}", paint(CYAN, "hint:"));
    }
}

const RED: u8 = 31;
const YELLOW: u8 = 33;
const CYAN: u8 = 36;

/// For stderr.
fn paint(color: u8, text: &str) -> String {
    match has_colors() {
        true => format!("\x1b[1;{color}m{text}\x1b[0m"),
        false => text.into(),
    }
}

fn has_colors() -> bool {
    static COLORS: OnceLock<bool> = OnceLock::new();
    *COLORS.get_or_init(|| {
        let unwanted = std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty());
        !unwanted && knows_sequences()
    })
}

/// Whether stderr is a terminal that understands escape sequences.
fn knows_sequences() -> bool {
    static KNOWN: OnceLock<bool> = OnceLock::new();
    *KNOWN.get_or_init(|| {
        let dumb = std::env::var_os("TERM").is_some_and(|v| v == "dumb");
        !dumb && std::io::stderr().is_terminal() && enable_sequences()
    })
}

#[cfg(not(windows))]
fn enable_sequences() -> bool {
    true
}

/// Older consoles have to be asked to.
#[cfg(windows)]
fn enable_sequences() -> bool {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;
    unsafe extern "system" {
        fn GetConsoleMode(console: *mut c_void, mode: *mut u32) -> i32;
        fn SetConsoleMode(console: *mut c_void, mode: u32) -> i32;
    }
    const ENABLE_VIRTUAL_TERMINAL_PROCESSING: u32 = 4;
    let console = std::io::stderr().as_raw_handle();
    let mut mode = 0;
    // SAFETY: stderr stays open, and `mode` is writable.
    unsafe {
        GetConsoleMode(console, &mut mode) != 0
            && SetConsoleMode(console, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING) != 0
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
        let _ = match knows_sequences() {
            true => write!(err, "\r\x1b[K"),
            false => write!(err, "\r{}\r", " ".repeat(status.width)),
        };
        let _ = err.flush();
        status.width = 0;
    }
}

pub fn print_summary(r: &Report, dry_run: bool) {
    let t = &r.receiver;
    let secs = r.elapsed.as_secs_f64().max(1e-9);
    let mut line = format!(
        "{} ({}): {} updated, {} unchanged",
        counted(t.files),
        human_bytes(t.bytes as f64),
        t.files_transferred,
        t.files_unchanged
    );
    if t.files_deleted > 0 {
        line += &format!(", {} deleted", t.files_deleted);
    }
    if r.sender.files_ignored > 0 {
        line += &format!(", {} ignored", r.sender.files_ignored);
    }
    if r.errors() > 0 {
        line += &paint(RED, &format!(", {} failed", r.errors()));
    }
    if dry_run {
        eprintln!("{line}\nnothing was changed (--dry-run)");
        return;
    }
    eprintln!("{line}");
    eprintln!(
        "sent {} as {}, reused {}, {:.2} s, {}/s",
        human_bytes(t.literal_bytes as f64),
        human_bytes(t.payload_bytes as f64),
        human_bytes(t.matched_bytes as f64),
        secs,
        human_bytes((t.literal_bytes + t.matched_bytes) as f64 / secs)
    );
}

pub fn print_cleaned(c: &Cleaned, dry_run: bool) {
    let mut line = match c.removed.len() as u64 {
        0 => "nothing to remove".to_string(),
        count => {
            let bytes = human_bytes(c.bytes() as f64);
            format!("{} ({bytes}) removed", counted(count))
        }
    };
    if c.in_use > 0 {
        line += &format!(", {} in use", c.in_use);
    }
    if c.newer > 0 {
        line += &format!(", {} not old enough (see --older-than)", c.newer);
    }
    if !c.failed.is_empty() {
        line += &paint(RED, &format!(", {} failed", c.failed.len()));
    }
    if dry_run && !c.removed.is_empty() {
        line += "\nnothing was changed (--dry-run)";
    }
    eprintln!("{line}");
}

pub fn print_update(u: &Update) {
    let (from, to, path) = (u.from, &u.to, u.path.display());
    if !u.available() {
        return eprintln!("dsync {to} is installed already: {path}");
    }
    match u.updated {
        true => eprintln!("dsync {to} is installed, before it was {from}: {path}"),
        false => eprintln!("dsync {to} is available, {from} is installed: {path}"),
    }
    eprintln!("what is new: {}", u.notes());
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
