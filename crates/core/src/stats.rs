//! Live counters shared between transfer tasks and progress events.

use crate::event::{Event, Events, Progress};
use crate::limit::Limiter;
use crate::probe::json_string;
use crate::proto::{Options, Totals};
use crate::{ErrorKind, error::Error};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Something that could not be copied or deleted, see [`Report`](crate::Report).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Failed {
    /// As in [`Event::File`]. Empty if it is not about a single file.
    pub path: String,
    pub kind: ErrorKind,
    /// For people. The path is not always in it.
    pub message: String,
}

impl Failed {
    pub(crate) fn new(path: &str, e: &Error) -> Self {
        Self {
            path: path.into(),
            kind: e.kind(),
            message: e.message().into(),
        }
    }
}

/// A list of objects with `path`, `code` and `message`.
pub fn failed_as_json(failed: &[Failed]) -> String {
    let one = |e: &Failed| {
        let (path, message) = (json_string(&e.path), json_string(&e.message));
        let code = e.kind.as_str();
        format!("{{\"path\":{path},\"code\":\"{code}\",\"message\":{message}}}")
    };
    format!("[{}]", failed.iter().map(one).collect::<Vec<_>>().join(","))
}

/// How many of them to remember. All are counted.
const MOST_FAILED: usize = 10_000;

#[derive(Default)]
pub struct Stats {
    pub files: AtomicU64,
    pub dirs: AtomicU64,
    pub bytes: AtomicU64,
    pub files_planned: AtomicU64,
    pub bytes_planned: AtomicU64,
    pub files_transferred: AtomicU64,
    /// Those of them that went to the source.
    pub files_to_src: AtomicU64,
    pub files_unchanged: AtomicU64,
    pub files_deleted: AtomicU64,
    pub literal_bytes: AtomicU64,
    pub matched_bytes: AtomicU64,
    pub payload_bytes: AtomicU64,
    pub errors: AtomicU64,
    /// What they were about.
    failed: Mutex<Vec<Failed>>,
    pub files_ignored: AtomicU64,
    pub list_done: AtomicBool,
    /// For what leaves this computer, and for what comes from servers without dsync.
    pub up: Arc<Limiter>,
    pub down: Arc<Limiter>,
}

impl Stats {
    /// With the limits that the user wants.
    pub fn new(options: &Options) -> Self {
        Self {
            up: Arc::new(Limiter::new(options.bwlimit)),
            down: Arc::new(Limiter::new(options.bwlimit)),
            ..Self::default()
        }
    }

    /// For something that is counted by itself, within the same limits.
    pub fn apart(&self) -> Self {
        Self {
            up: self.up.clone(),
            down: self.down.clone(),
            ..Self::default()
        }
    }

    pub fn add(counter: &AtomicU64, v: u64) {
        counter.fetch_add(v, Relaxed);
    }

    /// Counts, remembers and reports something that did not work.
    pub fn fail(&self, events: &Events, path: &str, e: &Error) {
        self.fail_as(events, path, e, &format!("{path}: {}", e.full()));
    }

    /// The same, with another text for the user.
    pub fn fail_as(&self, events: &Events, path: &str, e: &Error, text: &str) {
        // All the others fail then, too, but that is not worth a word.
        if e.kind() != ErrorKind::Cancelled {
            events.warn(text);
        }
        self.failed(&[Failed::new(path, e)]);
    }

    /// Counts what was reported already.
    pub fn failed(&self, failed: &[Failed]) {
        Self::add(&self.errors, failed.len() as u64);
        let mut all = self.failed.lock().expect("failed lock");
        let room = MOST_FAILED.saturating_sub(all.len());
        all.extend(failed.iter().take(room).cloned());
    }

    pub fn all_failed(&self) -> Vec<Failed> {
        self.failed.lock().expect("failed lock").clone()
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
            files_ignored: self.files_ignored.load(Relaxed),
        }
    }
}

/// Emits [`Event::Progress`] a few times per second until aborted.
pub async fn report_progress(stats: Arc<Stats>, events: Events) {
    let started = Instant::now();
    let counts = || {
        [
            stats.literal_bytes.load(Relaxed) + stats.matched_bytes.load(Relaxed),
            stats.bytes_planned.load(Relaxed),
            stats.files_transferred.load(Relaxed),
            stats.files_planned.load(Relaxed),
        ]
    };
    // A session with many rounds has already counted some.
    let before = counts();
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let mut now = counts();
        for (now, before) in now.iter_mut().zip(before) {
            *now = now.saturating_sub(before);
        }
        let [bytes_done, bytes_total, files_done, files_total] = now;
        events.emit(Event::Progress(Progress {
            bytes_done,
            bytes_total,
            files_done,
            files_total,
            list_complete: stats.list_done.load(Relaxed),
            elapsed: started.elapsed(),
        }));
    }
}
