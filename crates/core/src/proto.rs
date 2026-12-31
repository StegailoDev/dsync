//! Protocol messages.
//!
//! Session layout (one QUIC connection):
//! * control stream (bidirectional, opened by the client):
//!   - client -> server: `HELLO`; server -> client: `HELLO_OK` or `ERROR`;
//!   - sender -> receiver: `LIST_BEGIN`, `ENTRIES`*, `WARN`*, `LIST_END`, `BYE`;
//!   - receiver -> sender: `WANT`*, `SIG`*, `WARN`*, `NOTE`*, `DONE`.
//!   - a server that watches: see `watch::peer`;
//!   - one that lists or removes files: see `files`, and `clean` for leftovers.
//! * one unidirectional stream per transferred file, opened by the sender:
//!   `FILE`, then `DATA` / `DATA_Z` / `COPY` frames, then `END` or `FAIL`.
//!   Large files are split into segments with a stream each. Such a stream may
//!   be reset (`MOVED`) and its segment sent again on another connection.

use crate::error::{Error, Result};
use crate::meta::{Meta, ns_to_system_time, system_time_ns};
use crate::stats::Failed;
use crate::wire::{Dec, Frame};
use crate::{ErrorKind, bail, err};
use std::time::SystemTime;

/// Version of the messages every dsync since 0.2 understands. It stays as it is:
/// whatever is new gets a bit in `FEATURES` instead, which both sides announce
/// at the end of `HELLO` and `HELLO_OK`. Version 0.2 ignores what follows there,
/// and so must every message be read. Only what both sides know is used.
pub const VERSION: u64 = 2;

/// Windows attributes at the end of each list entry.
pub const F_ATTRIBUTES: u64 = 1;
/// `WANT` may say which segments of a file the receiver has.
pub const F_RESUME: u64 = 2;
/// `HELLO` ends with [`Options::encode_filters`], `BYE` with the number of files
/// that were ignored, and the list may have entries that are.
pub const F_FILTERS: u64 = 4;
/// `HELLO` ends with [`Options::encode_limits`].
pub const F_LIMITS: u64 = 8;
/// `HELLO` ends with [`Options::encode_choice`]. Whatever fails has a kind: `FAIL`
/// ends with it, `REMOVED` has it, and the last `DONE` and `BYE` end with
/// [`encode_failed`].
pub const F_DETAILS: u64 = 16;
pub const FEATURES: u64 = F_ATTRIBUTES | F_RESUME | F_FILTERS | F_LIMITS | F_DETAILS;
pub const MAGIC: &[u8; 4] = b"DSYN";
pub const ALPN: &[u8] = b"dsync/1";

pub const T_HELLO: u8 = 1;
pub const T_HELLO_OK: u8 = 2;
pub const T_ERROR: u8 = 3;
pub const T_LIST_BEGIN: u8 = 4;
pub const T_ENTRIES: u8 = 5;
pub const T_LIST_END: u8 = 6;
pub const T_WANT: u8 = 7;
pub const T_DONE: u8 = 8;
pub const T_BYE: u8 = 9;
pub const T_WARN: u8 = 10;
/// First frame of an extra connection joining a running session.
pub const T_JOIN: u8 = 11;
/// Receiver -> sender: a path that was (or, in a dry run, would be) changed.
pub const T_NOTE: u8 = 12;
pub const NOTE_FILE: u8 = 0;
pub const NOTE_DELETED: u8 = 1;
/// No other files will be wanted, except to try again. Since 0.4; older versions
/// skip notes they do not know.
pub const NOTE_PLANNED: u8 = 2;

/// Receiver -> sender: a part of a signature that did not come with its `WANT`
/// because the old version of the file is still being read.
pub const T_SIG: u8 = 13;

/// Client -> server, on a stream of its own: something to do while watching.
pub const T_ROUND: u8 = 14;
/// Server -> client: what has changed in the directory it watches.
pub const T_CHANGES: u8 = 15;

/// The client of a `Probe` wants to get data for so many milliseconds.
pub const T_PROBE: u8 = 16;

/// Client -> server: paths of files to remove. Starts with whether they are the
/// last ones, as does the answer.
pub const T_REMOVE: u8 = 17;
/// Server -> client: what became of each of them.
pub const T_REMOVED: u8 = 18;

/// Client -> server: how old in milliseconds the leftovers have to be that are to
/// be removed. Server -> client: which those are, see `clean`.
pub const T_CLEAN: u8 = 19;

pub const T_FILE: u8 = 20;
pub const T_DATA: u8 = 21;
pub const T_DATA_Z: u8 = 22;
pub const T_COPY: u8 = 23;
pub const T_END: u8 = 24;
pub const T_FAIL: u8 = 25;

/// Error code of a stream whose sender started again on another connection. The
/// receiver uses it for data it already has.
pub const MOVED: u32 = 1;
/// Never sent: `read_frame` returns it for such a stream.
pub const T_MOVED: u8 = 26;

/// Transfer mode announced in `FILE`. `END` has the hash of the contents or,
/// for a delta, the hash of the hashes of all copied chunks and `DATA` frames.
pub const MODE_FULL: u8 = 0;
pub const MODE_DELTA: u8 = 1;
pub const MODE_UNCHANGED: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    File = 0,
    Dir = 1,
    Symlink = 2,
    /// It is there, but not copied: whoever deletes files has to know.
    Ignored = 3,
}

impl Kind {
    pub fn from_u8(v: u8) -> Result<Self> {
        Ok(match v {
            0 => Kind::File,
            1 => Kind::Dir,
            2 => Kind::Symlink,
            3 => Kind::Ignored,
            _ => bail!("unknown entry kind {v}"),
        })
    }
}

/// One item of the source tree. `path` is relative, `/`-separated.
#[derive(Clone, Debug)]
pub struct Entry {
    pub kind: Kind,
    pub path: String,
    pub size: u64,
    pub meta: Meta,
    pub link: String,
}

impl Entry {
    pub fn encode(&self, f: &mut Frame, features: u64) {
        f.u8(self.kind as u8)
            .str(&self.path)
            .var(self.size)
            .i64(self.meta.mtime)
            .i64(self.meta.btime)
            .var(u64::from(self.meta.mode));
        if self.kind == Kind::Symlink {
            f.str(&self.link);
        }
        if features & F_ATTRIBUTES != 0 {
            self.meta.encode_attributes(f);
        }
    }

    pub fn decode(d: &mut Dec<'_>, features: u64) -> Result<Self> {
        let kind = Kind::from_u8(d.u8()?)?;
        let path = d.str()?.to_string();
        let size = d.var()?;
        let mtime = d.i64()?;
        let btime = d.i64()?;
        let mode = d.var()? as u32;
        let link = if kind == Kind::Symlink {
            d.str()?.to_string()
        } else {
            String::new()
        };
        let attributes = if features & F_ATTRIBUTES != 0 {
            Meta::decode_attributes(d)?
        } else {
            None
        };
        Ok(Self {
            kind,
            path,
            size,
            meta: Meta {
                mtime,
                btime,
                mode,
                attributes,
            },
            link,
        })
    }
}

/// Role the server plays in the session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Sender = 0,
    Receiver = 1,
    /// Tells what is there and what changes, and does what the client asks for
    /// in `ROUND`s. Version 0.2 does not know it.
    Watch = 2,
    /// Measures the speed. Version 0.2 does not know it either.
    Probe = 3,
    /// Lists its files. New in version 0.4.3, like the next one.
    List = 4,
    /// Removes files that the client names.
    Remove = 5,
    /// Removes what interrupted transfers have left. New in version 0.6.
    Clean = 6,
}

impl Role {
    /// The first version that knows it.
    pub fn since(self) -> &'static str {
        match self {
            Role::Sender | Role::Receiver => "0.2",
            Role::Watch | Role::Probe => "0.3",
            Role::List | Role::Remove => "0.4.3",
            Role::Clean => "0.6",
        }
    }
}

/// What a client that watches says after its features.
/// It wants to change files on the server.
pub const W_WRITES: u64 = 1;
/// It ends when both sides are the same.
pub const W_ONCE: u64 = 2;
/// Its own directory exists, so the server may create the other one.
pub const W_EXISTS: u64 = 4;
/// And what the server says there: links are not supported.
pub const W_NO_LINKS: u64 = 1;

const MOST_PATTERNS: usize = 10_000;

/// What to transfer and how; both peers follow it.
#[derive(Clone, Debug)]
pub struct Options {
    /// zstd level; 0 disables compression.
    pub compress_level: i32,
    /// Compare file contents instead of size and modification time.
    pub checksum: bool,
    /// Delete destination entries missing from the source.
    pub delete: bool,
    /// Never use delta transfer.
    pub whole_file: bool,
    /// Change nothing, only report what would be done.
    pub dry_run: bool,
    /// Flush every file to disk before installing it.
    pub fsync: bool,
    /// Copy permission bits (Unix).
    pub preserve_perms: bool,
    /// Files (and segments of large files) transferred concurrently.
    pub jobs: usize,
    /// Patterns of paths to leave alone on both sides.
    pub excludes: Vec<String>,
    /// The same as regular expressions. They match any part of the path below
    /// the directory that is copied, with `/` between names.
    pub exclude_regexes: Vec<String>,
    /// Only copy files that were created or modified at this time or later.
    /// Others are left alone, also with `delete`.
    pub since: Option<SystemTime>,
    /// Only copy files that were neither created nor modified at this time or
    /// later.
    pub before: Option<SystemTime>,
    /// Which time counts for these two.
    pub time: FileTime,
    /// Files that are replaced or deleted at the destination are moved to this
    /// directory. The path starts at the destination, unless it is absolute.
    /// The directory itself is not copied, and nothing in it is deleted; if its path
    /// begins with a dot, like `.old/monday`, that is true for all of `.old`.
    pub backup_dir: Option<String>,
    /// If more files than this would be deleted, none are.
    pub max_delete: Option<u64>,
    /// The most bytes of file contents to send per second, in each direction.
    pub bwlimit: Option<u64>,
    /// Keep what has arrived of a large file after an interruption, so that the
    /// next transfer of it can continue. This is the default. Without it, nothing
    /// is left behind after an error or when a transfer is cancelled, and a file
    /// starts from its beginning if a connection to another dsync is lost.
    pub resume: bool,
    /// Copy only these files and directories. The paths start in the source, which
    /// has to be a directory; whether there is a slash at its end makes no
    /// difference then. One that does not exist is an error, but the others are
    /// copied nevertheless.
    pub files: Option<Vec<String>>,
}

/// Which time of a file counts. One that does not tell when it was created was
/// created when it was modified.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FileTime {
    /// Whichever is later.
    #[default]
    Either = 0,
    Modified = 1,
    Created = 2,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            compress_level: 3,
            checksum: false,
            delete: false,
            whole_file: false,
            dry_run: false,
            fsync: false,
            preserve_perms: true,
            jobs: 8,
            excludes: Vec::new(),
            exclude_regexes: Vec::new(),
            since: None,
            before: None,
            time: FileTime::default(),
            backup_dir: None,
            max_delete: None,
            bwlimit: None,
            resume: true,
            files: None,
        }
    }
}

impl Options {
    pub fn encode(&self, f: &mut Frame) {
        let flags = u64::from(self.checksum)
            | u64::from(self.delete) << 1
            | u64::from(self.whole_file) << 2
            | u64::from(self.dry_run) << 3
            | u64::from(self.fsync) << 4
            | u64::from(self.preserve_perms) << 5;
        f.var(flags)
            .i64(i64::from(self.compress_level))
            .var(self.jobs as u64)
            .var(self.excludes.len() as u64);
        for pattern in &self.excludes {
            f.str(pattern);
        }
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self> {
        let flags = d.var()?;
        let compress_level = i32::try_from(d.i64()?).map_err(|_| err!("bad compress level"))?;
        let jobs = d.usize()?.clamp(1, 64);
        let n = d.usize()?;
        if n > MOST_PATTERNS {
            bail!("too many exclude patterns");
        }
        let mut excludes = Vec::with_capacity(n);
        for _ in 0..n {
            excludes.push(d.str()?.to_string());
        }
        Ok(Self {
            compress_level,
            checksum: flags & 1 != 0,
            delete: flags & 2 != 0,
            whole_file: flags & 4 != 0,
            dry_run: flags & 8 != 0,
            fsync: flags & 16 != 0,
            preserve_perms: flags & 32 != 0,
            jobs,
            excludes,
            ..Self::default()
        })
    }

    pub fn has_times(&self) -> bool {
        self.since.is_some() || self.before.is_some()
    }

    /// What version 0.3 does not know.
    pub fn needs_filters(&self) -> bool {
        self.has_times() || !self.exclude_regexes.is_empty()
    }

    /// Whether the server has to know what version 0.4 does not.
    pub fn needs_limits(&self, server: Role) -> bool {
        match server {
            Role::Sender => self.bwlimit.is_some(),
            // Without `delete`, it does not matter how much may be deleted.
            Role::Receiver => self.backup_dir.is_some() || self.delete && self.max_delete.is_some(),
            // It does both, but the client decides what is deleted.
            Role::Watch => self.backup_dir.is_some() || self.bwlimit.is_some(),
            Role::Probe | Role::List | Role::Remove | Role::Clean => false,
        }
    }

    /// Whether the server has to know what version 0.5 does not.
    pub fn needs_choice(&self, server: Role) -> bool {
        match server {
            Role::Sender => self.files.is_some(),
            Role::Receiver | Role::Watch => !self.resume,
            Role::Probe | Role::List | Role::Remove | Role::Clean => false,
        }
    }

    pub fn encode_choice(&self, f: &mut Frame, server: Role) {
        let files = self.files.as_ref().filter(|_| server == Role::Sender);
        f.u8(u8::from(self.resume));
        f.var(files.map_or(0, |files| files.len() as u64 + 1));
        for file in files.into_iter().flatten() {
            f.str(file);
        }
    }

    pub fn decode_choice(&mut self, d: &mut Dec<'_>) -> Result<()> {
        self.resume = d.u8()? != 0;
        self.files = match d.var()? {
            0 => None,
            n => {
                let files = (1..n).map(|_| Ok(d.str()?.to_string()));
                Some(files.collect::<Result<_>>()?)
            }
        };
        Ok(())
    }

    pub fn encode_limits(&self, f: &mut Frame) {
        f.str(self.backup_dir.as_deref().unwrap_or_default());
        f.var(self.max_delete.map_or(0, |most| most.saturating_add(1)));
        f.var(self.bwlimit.unwrap_or(0));
    }

    pub fn decode_limits(&mut self, d: &mut Dec<'_>) -> Result<()> {
        self.backup_dir = Some(d.str()?.to_string()).filter(|dir| !dir.is_empty());
        self.max_delete = d.var()?.checked_sub(1);
        self.bwlimit = Some(d.var()?).filter(|rate| *rate > 0);
        Ok(())
    }

    pub fn encode_filters(&self, f: &mut Frame) {
        f.var(self.exclude_regexes.len() as u64);
        for regex in &self.exclude_regexes {
            f.str(regex);
        }
        f.u8(self.time as u8);
        for time in [self.since, self.before] {
            f.u8(u8::from(time.is_some()));
            if let Some(time) = time {
                f.i64(system_time_ns(time));
            }
        }
    }

    pub fn decode_filters(&mut self, d: &mut Dec<'_>) -> Result<()> {
        let n = d.usize()?;
        if n > MOST_PATTERNS {
            bail!("too many regular expressions");
        }
        for _ in 0..n {
            self.exclude_regexes.push(d.str()?.to_string());
        }
        self.time = match d.u8()? {
            0 => FileTime::Either,
            1 => FileTime::Modified,
            2 => FileTime::Created,
            v => bail!("unknown time {v}"),
        };
        for time in [&mut self.since, &mut self.before] {
            if d.u8()? != 0 {
                *time = Some(ns_to_system_time(d.i64()?));
            }
        }
        Ok(())
    }
}

pub struct Hello {
    pub token: Vec<u8>,
    pub server_role: Role,
    pub path: String,
    pub options: Options,
    pub features: u64,
    /// `W_*`, only with `Role::Watch`.
    pub watch: u64,
}

impl Hello {
    pub fn encode(&self) -> Frame {
        let mut f = Frame::new(T_HELLO);
        f.raw(MAGIC)
            .var(VERSION)
            .bytes(&self.token)
            .u8(self.server_role as u8)
            .str(&self.path);
        self.options.encode(&mut f);
        f.var(self.features);
        if self.server_role == Role::Watch {
            f.var(self.watch);
        }
        if self.features & F_FILTERS != 0 {
            self.options.encode_filters(&mut f);
        }
        if self.features & F_LIMITS != 0 {
            self.options.encode_limits(&mut f);
        }
        if self.features & F_DETAILS != 0 {
            self.options.encode_choice(&mut f, self.server_role);
        }
        f
    }

    pub fn decode(payload: &[u8]) -> Result<Self> {
        let mut d = Dec::new(payload);
        if d.raw(4)? != MAGIC {
            bail!("not a dsync peer");
        }
        let version = d.var()?;
        if version != VERSION {
            return Err(version_mismatch(version));
        }
        let token = d.bytes()?.to_vec();
        let server_role = match d.u8()? {
            0 => Role::Sender,
            1 => Role::Receiver,
            2 => Role::Watch,
            3 => Role::Probe,
            4 => Role::List,
            5 => Role::Remove,
            6 => Role::Clean,
            v => bail!("unknown role {v}"),
        };
        let path = d.str()?.to_string();
        let mut options = Options::decode(&mut d)?;
        let features = decode_features(&mut d)?;
        let watch = match server_role {
            Role::Watch => d.var()?,
            _ => 0,
        };
        if features & F_FILTERS != 0 {
            options.decode_filters(&mut d)?;
        }
        if features & F_LIMITS != 0 {
            options.decode_limits(&mut d)?;
        }
        if features & F_DETAILS != 0 {
            options.decode_choice(&mut d)?;
        }
        Ok(Self {
            token,
            server_role,
            path,
            options,
            features,
            watch,
        })
    }
}

/// Reads the end of `HELLO` or `HELLO_OK`. Returns what both sides know.
pub fn decode_features(d: &mut Dec<'_>) -> Result<u64> {
    Ok(if d.is_empty() { 0 } else { d.var()? } & FEATURES)
}

/// What one side of a transfer counted.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub struct Totals {
    /// Files in the source tree.
    pub files: u64,
    pub dirs: u64,
    /// Size of all files in the source tree.
    pub bytes: u64,
    pub files_transferred: u64,
    pub files_unchanged: u64,
    pub files_deleted: u64,
    /// File bytes that had to be sent.
    pub literal_bytes: u64,
    /// File bytes reused from the old version at the destination.
    pub matched_bytes: u64,
    /// Bytes sent for file contents after compression.
    pub payload_bytes: u64,
    pub errors: u64,
    /// Files that were not copied because of their name or time. What is in a
    /// directory that is left alone is not counted.
    pub files_ignored: u64,
}

impl Totals {
    pub fn encode(&self, f: &mut Frame) {
        for v in [
            self.files,
            self.dirs,
            self.bytes,
            self.files_transferred,
            self.files_unchanged,
            self.files_deleted,
            self.literal_bytes,
            self.matched_bytes,
            self.payload_bytes,
            self.errors,
        ] {
            f.var(v);
        }
    }

    pub fn decode(d: &mut Dec<'_>) -> Result<Self> {
        Ok(Self {
            files: d.var()?,
            dirs: d.var()?,
            bytes: d.var()?,
            files_transferred: d.var()?,
            files_unchanged: d.var()?,
            files_deleted: d.var()?,
            literal_bytes: d.var()?,
            matched_bytes: d.var()?,
            payload_bytes: d.var()?,
            errors: d.var()?,
            files_ignored: 0,
        })
    }
}

/// The other side need not know more than this.
const FAILED_BYTES: usize = 4 << 20;

pub fn encode_failed(failed: &[Failed], f: &mut Frame) {
    let mut left = FAILED_BYTES;
    let fits = |e: &&Failed| {
        let len = e.path.len() + e.message.len() + 30;
        let fits = len <= left;
        left -= len.min(left);
        fits
    };
    let failed: Vec<_> = failed.iter().take_while(fits).collect();
    f.var(failed.len() as u64);
    for Failed {
        path,
        kind,
        message,
    } in failed
    {
        f.str(path).str(kind.as_str()).str(message);
    }
}

/// Older versions have not sent any.
pub fn decode_failed(d: &mut Dec<'_>) -> Result<Vec<Failed>> {
    let count = if d.is_empty() { 0 } else { d.var()? };
    let one = |_| {
        Ok(Failed {
            path: d.str()?.to_string(),
            kind: ErrorKind::from_name(d.str()?),
            message: d.str()?.to_string(),
        })
    };
    (0..count).map(one).collect()
}

/// `FAIL`: why the rest of a file does not come.
pub fn fail_frame(e: &Error) -> Frame {
    let mut f = Frame::new(T_FAIL);
    f.str(e.message()).str(e.kind().as_str());
    f
}

/// Reads such a frame. Until version 0.5, it only had the message.
pub fn why_failed(payload: &[u8]) -> Error {
    let mut d = Dec::new(payload);
    let mut read = || -> Result<Error> {
        let e = Error::new(d.str()?);
        Ok(match d.is_empty() {
            true => e,
            false => e.of(ErrorKind::from_name(d.str()?)),
        })
    };
    read().unwrap_or_else(|e| e)
}

/// Tells the user what to do when the two sides do not fit together.
pub fn version_mismatch(other: u64) -> Error {
    let e = err!(
        "the two sides run incompatible versions of dsync (one is {}, with protocol {VERSION}, \
         the other one uses protocol {other}); install the same version on both",
        env!("CARGO_PKG_VERSION")
    );
    e.of(ErrorKind::Incompatible)
}

/// Version 0.3 only reads the message.
pub fn error_frame(e: &Error) -> Frame {
    let mut f = Frame::new(T_ERROR);
    f.str(e.message()).str(&e.to_text());
    f
}
