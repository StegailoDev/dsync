//! What a running transfer tells the program that started it.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

/// Something that happened during a transfer. The library never prints;
/// install a handler with [`Events::new`] to see these.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum Event<'a> {
    /// A file could not be transferred, or something else needs attention.
    /// The transfer goes on; failed files are counted in
    /// [`Totals::errors`](crate::Totals::errors).
    Warning(&'a str),
    /// How the connection was made and similar details.
    Info(&'a str),
    /// A file was transferred or, in a dry run, would be.
    File(&'a str),
    /// A destination entry was deleted or, in a dry run, would be.
    Deleted(&'a str),
    /// Sent a few times per second when [`Config::progress`](crate::Config::progress) is set.
    Progress(Progress),
}

/// A snapshot of a running transfer.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct Progress {
    /// Bytes of file content in place so far (received or reused).
    pub bytes_done: u64,
    /// Bytes of all files known to need a transfer.
    pub bytes_total: u64,
    pub files_done: u64,
    pub files_total: u64,
    /// The file list is complete, so the totals are final.
    pub list_complete: bool,
    pub elapsed: Duration,
}

type Handler = dyn Fn(Event<'_>) + Send + Sync;

/// An optional [`Event`] handler; the default ignores everything.
///
/// The handler is called from several threads and should return quickly.
#[derive(Clone, Default)]
pub struct Events(Option<Arc<Handler>>);

impl Events {
    pub fn new(handler: impl Fn(Event<'_>) + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(handler)))
    }

    pub(crate) fn emit(&self, event: Event<'_>) {
        if let Some(handler) = &self.0 {
            handler(event);
        }
    }

    pub(crate) fn warn(&self, message: impl AsRef<str>) {
        self.emit(Event::Warning(message.as_ref()));
    }

    pub(crate) fn info(&self, message: impl AsRef<str>) {
        self.emit(Event::Info(message.as_ref()));
    }
}

impl fmt::Debug for Events {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(if self.0.is_some() {
            "Events(set)"
        } else {
            "Events(none)"
        })
    }
}
