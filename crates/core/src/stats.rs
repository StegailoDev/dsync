//! Live counters shared between transfer tasks and progress events.

use crate::event::{Event, Events, Progress};
use crate::limit::Limiter;
use crate::proto::{Options, Totals};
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
    /// Those of them that went to the source.
    pub files_to_src: AtomicU64,
    pub files_unchanged: AtomicU64,
    pub files_deleted: AtomicU64,
    pub literal_bytes: AtomicU64,
    pub matched_bytes: AtomicU64,
    pub payload_bytes: AtomicU64,
    pub errors: AtomicU64,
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
