//! C API of dsync. `include/dsync.h` is the documentation and must be kept in
//! step with this file; `examples/sync.c` is compiled against it in CI.

#![allow(clippy::missing_safety_doc)]

use dsync::{Config, ErrorKind, Event, Events};
use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};

const DSYNC_OK: c_int = 0;
const DSYNC_ERROR: c_int = 1;
const DSYNC_PARTIAL: c_int = 23;

const DSYNC_EVENT_WARNING: c_int = 0;
const DSYNC_EVENT_INFO: c_int = 1;
const DSYNC_EVENT_FILE: c_int = 2;
const DSYNC_EVENT_DELETED: c_int = 3;

type EventFn = unsafe extern "C" fn(*mut c_void, c_int, *const c_char);
type ProgressFn = unsafe extern "C" fn(*mut c_void, *const DsyncProgress);

#[repr(C)]
pub struct DsyncProgress {
    bytes_done: u64,
    bytes_total: u64,
    files_done: u64,
    files_total: u64,
    list_complete: c_int,
    elapsed_seconds: f64,
}

#[repr(C)]
pub struct DsyncReport {
    files: u64,
    dirs: u64,
    bytes: u64,
    files_transferred: u64,
    files_unchanged: u64,
    files_deleted: u64,
    literal_bytes: u64,
    matched_bytes: u64,
    payload_bytes: u64,
    files_ignored: u64,
    errors: u64,
    elapsed_seconds: f64,
}

/// A callback and its argument.
#[derive(Clone, Copy)]
struct Callback<F>(F, *mut c_void);

// SAFETY: the header requires callbacks and their `user` pointer to be usable
// from any thread.
unsafe impl<F: Send> Send for Callback<F> {}
unsafe impl<F: Sync> Sync for Callback<F> {}

#[derive(Default)]
pub struct DsyncConfig {
    config: Config,
    on_event: Option<Callback<EventFn>>,
    on_progress: Option<Callback<ProgressFn>>,
}

/// What the functions about the last error return.
#[derive(Default)]
struct LastError {
    message: CString,
    code: CString,
    hint: Option<CString>,
}

thread_local! {
    static LAST_ERROR: RefCell<LastError> = RefCell::default();
}

struct Failure {
    message: String,
    kind: ErrorKind,
    hint: Option<String>,
}

impl From<dsync::Error> for Failure {
    fn from(e: dsync::Error) -> Self {
        Self {
            message: e.to_string(),
            kind: e.kind(),
            hint: e.hint().map(str::to_string),
        }
    }
}

/// How the functions here are called is all that is checked here.
impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self {
            message,
            kind: ErrorKind::Usage,
            hint: None,
        }
    }
}

impl From<&str> for Failure {
    fn from(message: &str) -> Self {
        message.to_string().into()
    }
}

fn set_error(e: &Failure) {
    let e = LastError {
        message: c_string(&e.message),
        code: c_string(e.kind.as_str()),
        hint: e.hint.as_deref().map(c_string),
    };
    LAST_ERROR.with(|last| *last.borrow_mut() = e);
}

fn c_string(s: &str) -> CString {
    CString::new(s)
        .unwrap_or_else(|_| CString::new(s.replace('\0', "\u{fffd}")).unwrap_or_default())
}

/// Runs `f`, turning errors and panics into `DSYNC_ERROR`.
fn guard(f: impl FnOnce() -> Result<c_int, Failure>) -> c_int {
    let result = catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| {
        let e = Failure::from("internal error");
        Err(Failure {
            kind: ErrorKind::Other,
            ..e
        })
    });
    result.unwrap_or_else(|e| {
        set_error(&e);
        DSYNC_ERROR
    })
}

unsafe fn text<'a>(p: *const c_char, what: &str) -> Result<&'a str, String> {
    if p.is_null() {
        return Err(format!("{what} is NULL"));
    }
    // SAFETY: the header requires a NUL-terminated string.
    unsafe { CStr::from_ptr(p) }
        .to_str()
        .map_err(|_| format!("{what} is not valid UTF-8"))
}

#[unsafe(no_mangle)]
pub extern "C" fn dsync_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

#[unsafe(no_mangle)]
pub extern "C" fn dsync_last_error() -> *const c_char {
    LAST_ERROR.with(|e| e.borrow().message.as_ptr())
}

#[unsafe(no_mangle)]
pub extern "C" fn dsync_last_error_code() -> *const c_char {
    LAST_ERROR.with(|e| e.borrow().code.as_ptr())
}

#[unsafe(no_mangle)]
pub extern "C" fn dsync_last_error_hint() -> *const c_char {
    LAST_ERROR.with(|e| {
        e.borrow()
            .hint
            .as_ref()
            .map_or(std::ptr::null(), |h| h.as_ptr())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn dsync_config_new() -> *mut DsyncConfig {
    Box::into_raw(Box::default())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsync_config_free(config: *mut DsyncConfig) {
    if !config.is_null() {
        // SAFETY: made by `dsync_config_new` and not freed before.
        drop(unsafe { Box::from_raw(config) });
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsync_config_set(
    config: *mut DsyncConfig,
    name: *const c_char,
    value: *const c_char,
) -> c_int {
    guard(|| {
        // SAFETY: the header requires a live config and valid strings.
        let (config, name, value) = unsafe {
            (
                config.as_mut().ok_or("config is NULL")?,
                text(name, "name")?,
                text(value, "value")?,
            )
        };
        config.config.set(name, value)?;
        Ok(DSYNC_OK)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsync_config_on_event(
    config: *mut DsyncConfig,
    callback: Option<EventFn>,
    user: *mut c_void,
) {
    // SAFETY: the header requires a live config.
    if let Some(config) = unsafe { config.as_mut() } {
        config.on_event = callback.map(|f| Callback(f, user));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsync_config_on_progress(
    config: *mut DsyncConfig,
    callback: Option<ProgressFn>,
    user: *mut c_void,
) {
    // SAFETY: the header requires a live config.
    if let Some(config) = unsafe { config.as_mut() } {
        config.on_progress = callback.map(|f| Callback(f, user));
    }
}

fn events(
    on_event: Option<Callback<EventFn>>,
    on_progress: Option<Callback<ProgressFn>>,
) -> Events {
    Events::new(move |event| {
        // Capture the whole wrappers, which are `Send`, not their fields.
        let (on_event, on_progress) = (&on_event, &on_progress);
        let (kind, message) = match event {
            Event::Warning(s) => (DSYNC_EVENT_WARNING, s),
            Event::Info(s) => (DSYNC_EVENT_INFO, s),
            Event::File(s) => (DSYNC_EVENT_FILE, s),
            Event::Deleted(s) => (DSYNC_EVENT_DELETED, s),
            Event::Progress(p) => {
                if let Some(Callback(f, user)) = on_progress {
                    let progress = DsyncProgress {
                        bytes_done: p.bytes_done,
                        bytes_total: p.bytes_total,
                        files_done: p.files_done,
                        files_total: p.files_total,
                        list_complete: p.list_complete.into(),
                        elapsed_seconds: p.elapsed.as_secs_f64(),
                    };
                    // SAFETY: a valid function per the header.
                    unsafe { f(*user, &progress) };
                }
                return;
            }
            _ => return,
        };
        if let Some(Callback(f, user)) = on_event {
            let message = c_string(message);
            // SAFETY: a valid function per the header.
            unsafe { f(*user, kind, message.as_ptr()) };
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn dsync_sync(
    src: *const c_char,
    dst: *const c_char,
    config: *const DsyncConfig,
    report: *mut DsyncReport,
) -> c_int {
    guard(|| {
        // SAFETY: the header requires valid strings and a live or NULL config.
        let (src, dst, given) = unsafe { (text(src, "src")?, text(dst, "dst")?, config.as_ref()) };
        let mut cfg = Config::default();
        if let Some(given) = given {
            cfg = given.config.clone();
            cfg.progress = given.on_progress.is_some();
            cfg.events = events(given.on_event, given.on_progress);
        }
        let r = dsync::sync(src, dst, &cfg)?;
        // SAFETY: the header requires writable memory or NULL.
        if let Some(out) = unsafe { report.as_mut() } {
            let t = &r.receiver;
            *out = DsyncReport {
                files: t.files,
                dirs: t.dirs,
                bytes: t.bytes,
                files_transferred: t.files_transferred,
                files_unchanged: t.files_unchanged,
                files_deleted: t.files_deleted,
                literal_bytes: t.literal_bytes,
                matched_bytes: t.matched_bytes,
                payload_bytes: t.payload_bytes,
                files_ignored: r.sender.files_ignored,
                errors: r.errors(),
                elapsed_seconds: r.elapsed.as_secs_f64(),
            };
        }
        if r.errors() > 0 {
            set_error(&Failure {
                message: format!("{} files failed", r.errors()),
                kind: ErrorKind::Other,
                hint: None,
            });
            return Ok(DSYNC_PARTIAL);
        }
        Ok(DSYNC_OK)
    })
}
