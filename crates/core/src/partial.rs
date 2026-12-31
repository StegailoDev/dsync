//! Temporary files, and large files that survive an interruption.
//!
//! A large file is put together from segments that arrive in any order. Next to
//! it lies a log with the hash of every segment that is complete. After an
//! interruption both stay, and the next attempt only needs what is missing. The
//! log is not trusted: a segment counts only if it still has its hash, so a
//! crash of the whole computer in between does no harm either.

use crate::chunk::{READ, read_at, write_at};
use crate::error::{Context, Result};
use crate::pool::Buffer;
use crate::tasks;
use crate::{bail, err, meta};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind::NotFound;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Duration;

/// Size of a segment between two dsyncs. Part of the protocol.
pub const SEGMENT: u64 = 8 << 20;

const TMP: &str = "dsync-tmp";
const PART: &str = "dsync-part";
const LOG: &str = "dsync-log";
const MAGIC: &[u8; 8] = b"DSYNLOG1";
/// Magic, identity, size of the file and of its segments.
const HEADER: usize = 8 + 32 + 8 + 8;
/// Number of a segment and its hash.
const RECORD: usize = 4 + 32;
/// Threads that check what an earlier attempt left.
const CHECKERS: usize = 8;

/// Reads a segment, given its offset and length, and returns its hash.
pub type HashOf = fn(&File, u64, u64) -> Result<[u8; 32]>;

/// For segments between two dsyncs.
pub fn plain_hash(file: &File, offset: u64, len: u64) -> Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    feed(&mut hasher, file, offset, len)?;
    Ok(*hasher.finalize().as_bytes())
}

/// Hashes a part of a file.
pub fn feed(hasher: &mut blake3::Hasher, file: &File, offset: u64, len: u64) -> Result<()> {
    let mut buf = Buffer::new(len.min(READ as u64) as usize);
    let mut done = 0;
    while done < len {
        let n = (len - done).min(READ as u64) as usize;
        read_at(file, &mut buf[..n], offset + done)?;
        hasher.update(&buf[..n]);
        done += n as u64;
    }
    Ok(())
}

/// A temporary file. Unless it is installed, it is deleted when dropped. One
/// with a log stays if any segment of it is complete.
pub struct Temp {
    path: PathBuf,
    file: Option<File>,
    log: Option<Log>,
    /// Whose turn it is to write.
    turn: Mutex<()>,
}

struct Log {
    path: PathBuf,
    /// Locked against other processes as long as it is open.
    file: Mutex<File>,
    segments: AtomicU64,
    useless: AtomicBool,
}

impl Temp {
    pub fn new(target: &Path) -> Result<Self> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let (path, file) = loop {
            let n = COUNTER.fetch_add(1, Relaxed);
            let path = sibling(target, &format!("{}-{n}.{TMP}", std::process::id()));
            // Another container may have a process with the same number.
            let mut options = OpenOptions::new();
            options.read(true).write(true).create(true).truncate(false);
            let file = options.open(&path);
            let file = file.with_ctx(|| format!("cannot create {}", path.display()))?;
            if lock(&file) != Lock::Taken {
                file.set_len(0)?;
                break (path, file);
            }
        };
        Ok(Self {
            path,
            file: Some(file),
            log: None,
            turn: Mutex::default(),
        })
    }

    /// Starts a file of `size` bytes that is of no use to anyone later.
    pub fn sized(target: &Path, size: u64) -> Result<Self> {
        let mut temp = Self::new(target)?;
        temp.allocate(size)?;
        Ok(temp)
    }

    /// Deletes what an earlier attempt left, unless it is in use.
    pub fn forget(target: &Path) {
        // This is not the size of any file.
        Self::resume(target, u64::MAX, 1, &[0; 32], plain_hash);
    }

    /// Starts a file of `size` bytes that can be continued later. `identity`
    /// tells versions of its source apart. If another process works on the same
    /// file, this becomes an ordinary temporary file.
    pub fn resumable(target: &Path, size: u64, segment: u64, identity: &[u8; 32]) -> Result<Self> {
        let path = sibling(target, PART);
        let log_path = sibling(target, LOG);
        let start = || -> Result<(File, File)> {
            let mut log = open_locked(&log_path, true)?;
            log.set_len(0)?;
            let mut header = Vec::with_capacity(HEADER);
            header.extend_from_slice(MAGIC);
            header.extend_from_slice(identity);
            header.extend_from_slice(&size.to_le_bytes());
            header.extend_from_slice(&segment.to_le_bytes());
            log.write_all(&header)?;
            let file = File::create(&path)?;
            Ok((log, file))
        };
        let mut temp = match start() {
            Ok((log, file)) => Self {
                path,
                file: Some(file),
                log: Some(Log {
                    path: log_path,
                    file: Mutex::new(log),
                    segments: AtomicU64::new(0),
                    useless: AtomicBool::new(false),
                }),
                turn: Mutex::default(),
            },
            Err(_) => return Self::sized(target, size),
        };
        temp.allocate(size)?;
        Ok(temp)
    }

    /// Finds what an earlier attempt left. Also returns which segments are
    /// complete, at least one of them. Deletes leftovers of another version.
    pub fn resume(
        target: &Path,
        size: u64,
        segment: u64,
        identity: &[u8; 32],
        hash_of: HashOf,
    ) -> Option<(Self, Vec<bool>)> {
        let path = sibling(target, PART);
        let log_path = sibling(target, LOG);
        let mut log = open_locked(&log_path, false).ok()?;
        let mut data = Vec::new();
        let read = log.read_to_end(&mut data);
        let mut temp = Self {
            file: OpenOptions::new().read(true).write(true).open(&path).ok(),
            path,
            log: Some(Log {
                path: log_path,
                file: Mutex::new(log),
                segments: AtomicU64::new(0),
                useless: AtomicBool::new(false),
            }),
            turn: Mutex::default(),
        };
        let valid = read.is_ok()
            && data.len() >= HEADER
            && data[..8] == MAGIC[..]
            && data[8..40] == identity[..]
            && data[40..48] == size.to_le_bytes()
            && data[48..HEADER] == segment.to_le_bytes()
            && temp
                .file
                .as_ref()
                .and_then(|f| f.metadata().ok())
                .is_some_and(|m| m.len() == size);
        if !valid {
            // Dropping it deletes both files.
            return None;
        }
        let mut hashes = vec![None; usize::try_from(size.div_ceil(segment)).ok()?];
        for record in data[HEADER..].chunks_exact(RECORD) {
            let (index, hash) = record.split_at(4);
            let index = u32::from_le_bytes(index.try_into().expect("4 bytes"));
            if let Some(slot) = hashes.get_mut(index as usize) {
                *slot = Some(<[u8; 32]>::try_from(hash).expect("32 bytes"));
            }
        }
        let have = check(temp.file(), size, segment, &hashes, hash_of);
        let count = have.iter().filter(|h| **h).count();
        temp.log.as_mut().expect("log").segments = AtomicU64::new(count as u64);
        // The crash may have left half a record at the end.
        let whole = data.len() - (data.len() - HEADER) % RECORD;
        let log = temp.log.as_ref().expect("log");
        let cut = {
            let mut file = log.file.lock().expect("log lock");
            file.set_len(whole as u64)
                .and_then(|()| file.seek(SeekFrom::End(0)))
        };
        (count > 0 && cut.is_ok()).then_some((temp, have))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn file(&self) -> &File {
        self.file.as_ref().expect("open until dropped")
    }

    /// Writes a piece, also while others write theirs.
    pub fn write(&self, data: &[u8], offset: u64) -> std::io::Result<()> {
        // Linux does one of them at a time and lets the others wait with their
        // processors busy. With this lock, they sleep.
        let turn = cfg!(target_os = "linux").then_some(&self.turn);
        let _turn = turn.map(|turn| turn.lock().expect("write lock"));
        write_at(self.file(), data, offset)
    }

    fn allocate(&mut self, size: u64) -> Result<()> {
        self.file()
            .set_len(size)
            .with_ctx(|| format!("cannot create {}", self.path.display()))
    }

    /// Remembers that a segment is written completely.
    pub fn complete(&self, segment: u64, hash: &[u8; 32]) {
        let Some(log) = &self.log else { return };
        let mut record = [0u8; RECORD];
        record[..4].copy_from_slice(&(segment as u32).to_le_bytes());
        record[4..].copy_from_slice(hash);
        // Without the record, the segment is sent again next time.
        if log
            .file
            .lock()
            .expect("log lock")
            .write_all(&record)
            .is_ok()
        {
            log.segments.fetch_add(1, Relaxed);
        }
    }

    /// Nothing of it can be used later.
    pub fn discard(&self) {
        if let Some(log) = &self.log {
            log.useless.store(true, Relaxed);
        }
    }

    /// Puts the finished file in its place.
    pub fn install(mut self, target: &Path) -> Result<()> {
        // Windows renames only closed files. Elsewhere, the lock has to stay.
        if cfg!(windows) {
            self.file = None;
        }
        // From here on, dropping it deletes what is left, also after an error.
        self.discard();
        match fs::rename(&self.path, target) {
            Ok(()) => Ok(()),
            // Windows refuses to replace read-only files.
            Err(_) if meta::unprotect(target) => Ok(fs::rename(&self.path, target)?),
            Err(e) => Err(err!("cannot install {}: {e}", target.display())),
        }
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        // Windows deletes only closed files. After an installation there is
        // nothing left under this name.
        if cfg!(windows) {
            self.file = None;
        }
        match self.log.take() {
            Some(log) if log.segments.load(Relaxed) > 0 && !log.useless.load(Relaxed) => {}
            Some(log) => {
                let _ = fs::remove_file(&self.path);
                drop(log.file);
                let _ = fs::remove_file(&log.path);
            }
            None => {
                let _ = fs::remove_file(&self.path);
            }
        }
    }
}

/// Which segments of a file have the hashes from its log.
fn check(
    file: &File,
    size: u64,
    segment_size: u64,
    hashes: &[Option<[u8; 32]>],
    hash_of: HashOf,
) -> Vec<bool> {
    let next = AtomicUsize::new(0);
    let have: Vec<_> = hashes.iter().map(|_| AtomicBool::new(false)).collect();
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .min(CHECKERS)
        .min(hashes.iter().flatten().count());
    let work = || {
        loop {
            let i = next.fetch_add(1, Relaxed);
            let Some(hash) = hashes.get(i) else { return };
            let Some(hash) = hash else { continue };
            let (offset, len) = segment(size, segment_size, i as u64);
            let ok = hash_of(file, offset, len).is_ok_and(|found| found == *hash);
            have[i].store(ok, Relaxed);
        }
    };
    std::thread::scope(|s| {
        for _ in 0..threads {
            let scope = tasks::current();
            s.spawn(|| tasks::within(scope, work));
        }
    });
    have.into_iter().map(AtomicBool::into_inner).collect()
}

/// Offset and length of a segment of a file.
pub fn segment(size: u64, segment: u64, index: u64) -> (u64, u64) {
    let offset = index * segment;
    (offset, segment.min(size - offset))
}

/// A bit for each segment, for `WANT`.
pub fn to_bits(have: &[bool]) -> Vec<u8> {
    have.chunks(8)
        .map(|bits| {
            bits.iter()
                .enumerate()
                .fold(0, |byte, (i, set)| byte | u8::from(*set) << i)
        })
        .collect()
}

pub fn from_bits(bits: &[u8], count: usize) -> Result<Vec<bool>> {
    if bits.len() != count.div_ceil(8) {
        bail!("wrong number of segments");
    }
    Ok((0..count)
        .map(|i| bits[i / 8] >> (i % 8) & 1 != 0)
        .collect())
}

/// Opens a file only if no other process has it locked.
pub fn open_locked(path: &Path, create: bool) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).append(true).create(create);
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        // `append` alone would not allow to cut the file.
        options.access_mode(0xC000_0000).share_mode(0);
    }
    let file = options.open(path)?;
    match lock(&file) {
        Lock::Taken => Err(std::io::ErrorKind::WouldBlock.into()),
        Lock::Ours | Lock::Unknown => Ok(file),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lock {
    /// Until the file is closed.
    Ours,
    /// Someone else has it, or has just deleted the file.
    Taken,
    /// The file system cannot tell.
    Unknown,
}

/// On Windows, whoever wants to know tries to open the file alone.
#[cfg(not(target_os = "linux"))]
pub fn lock(_: &File) -> Lock {
    match cfg!(windows) {
        true => Lock::Ours,
        false => Lock::Unknown,
    }
}

#[cfg(target_os = "linux")]
pub fn lock(file: &File) -> Lock {
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::MetadataExt;
    // SAFETY: a valid file descriptor.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let e = std::io::Error::last_os_error();
        return match e.kind() {
            std::io::ErrorKind::WouldBlock => Lock::Taken,
            _ => Lock::Unknown,
        };
    }
    match file.metadata() {
        Ok(meta) if meta.nlink() == 0 => Lock::Taken,
        _ => Lock::Ours,
    }
}

/// What a transfer left in a directory.
#[derive(Debug)]
pub struct Rest {
    /// The names of its files. The first one stands for all of them.
    pub names: Vec<String>,
    /// The file that it was to become. Long names are lost.
    pub target: String,
}

/// Finds such files among the names in a directory.
pub fn rests(names: &[String]) -> Vec<Rest> {
    let single = |name: &str| {
        // Nobody else gives files such names.
        let (target, id) = target_name(name, TMP)?.rsplit_once('.')?;
        let (process, number) = id.split_once('-')?;
        let is_number = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
        (is_number(process) && is_number(number)).then(|| Rest {
            names: vec![name.into()],
            target: target.into(),
        })
    };
    let mut out: Vec<_> = names.iter().filter_map(|name| single(name)).collect();
    let mut pairs = BTreeMap::<&str, Vec<String>>::new();
    // The part comes first.
    for suffix in [PART, LOG] {
        for name in names {
            if let Some(target) = target_name(name, suffix) {
                pairs.entry(target).or_default().push(name.clone());
            }
        }
    }
    out.extend(pairs.into_iter().map(|(target, names)| Rest {
        names,
        target: target.into(),
    }));
    out
}

/// How long after the last change a file counts as being in use where nothing
/// else tells.
const PROBABLY_USED: Duration = Duration::from_secs(24 * 3600);

/// Deletes what [`rests`] has found, or only checks whether that is possible.
/// Returns `false` if it is in use. `age` is how old it is.
pub fn remove(dir: &Path, rest: &Rest, age: Duration, dry_run: bool) -> std::io::Result<bool> {
    let first = dir.join(&rest.names[0]);
    let log = match target_name(&rest.names[0], TMP) {
        Some(_) => first.clone(),
        None => dir.join(format!(".{}.{LOG}", rest.target)),
    };
    // Whoever writes a part has its log locked, so the log is needed for that even
    // if it is not there.
    let is_there = log.try_exists()?;
    // It may be read-only.
    let open = || match is_there || dry_run {
        true => locked_for_reading(&log),
        false => open_locked(&log, true),
    };
    let locked = match open() {
        Ok(file) => Some(file),
        Err(e) if e.kind() == NotFound => None,
        Err(e) if is_in_use(&e) => return Ok(false),
        Err(e) => return Err(e),
    };
    let is_certain = locked.as_ref().is_none_or(|file| lock(file) == Lock::Ours);
    if !is_certain && age < PROBABLY_USED {
        return Ok(false);
    }
    if dry_run {
        return Ok(true);
    }
    if first != log {
        delete(&first)?;
    }
    if cfg!(windows) {
        drop(locked);
        delete(&log)?;
    } else {
        delete(&log)?;
        drop(locked);
    }
    Ok(true)
}

fn locked_for_reading(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    std::os::windows::fs::OpenOptionsExt::share_mode(&mut options, 0);
    let file = options.open(path)?;
    match lock(&file) {
        Lock::Taken => Err(std::io::ErrorKind::WouldBlock.into()),
        Lock::Ours | Lock::Unknown => Ok(file),
    }
}

/// Someone else may have deleted it.
fn delete(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(_) if meta::unprotect(path) => fs::remove_file(path),
        Err(e) if e.kind() == NotFound => Ok(()),
        result => result,
    }
}

pub fn is_in_use(e: &std::io::Error) -> bool {
    // ERROR_SHARING_VIOLATION
    e.kind() == std::io::ErrorKind::WouldBlock || cfg!(windows) && e.raw_os_error() == Some(32)
}

/// A hidden file next to `target`.
fn sibling(target: &Path, suffix: &str) -> PathBuf {
    let name = target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    // File systems allow about 255 bytes.
    if name.len() > 200 {
        let hash = blake3::hash(name.as_bytes()).to_hex();
        return target.with_file_name(format!(".{}.{suffix}", &hash[..32]));
    }
    target.with_file_name(format!(".{name}.{suffix}"))
}

/// Whether a file is one of those above. They are never copied.
pub fn is_temporary(name: &str) -> bool {
    [TMP, PART, LOG]
        .iter()
        .any(|s| target_name(name, s).is_some())
}

/// The name of the file that `name` is an unfinished version of.
pub fn unfinished(name: &str) -> Option<&str> {
    [PART, LOG].iter().find_map(|s| target_name(name, s))
}

fn target_name<'a>(name: &'a str, suffix: &str) -> Option<&'a str> {
    name.strip_prefix('.')?
        .strip_suffix(suffix)?
        .strip_suffix('.')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continues_with_what_is_intact() {
        let dir = std::env::temp_dir().join(format!("dsync-partial-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let target = dir.join("file");
        let files = || fs::read_dir(&dir).unwrap().count();
        let size = 4 * SEGMENT + 5;
        let id = [1; 32];
        let write = |t: &Temp, i: u64| {
            let (offset, len) = segment(size, SEGMENT, i);
            let data = vec![i as u8 + 1; len as usize];
            write_at(t.file(), &data, offset).unwrap();
            t.complete(i, blake3::hash(&data).as_bytes());
        };

        // Nothing complete, nothing left.
        drop(Temp::resumable(&target, size, SEGMENT, &id).unwrap());
        assert_eq!(files(), 0);

        let t = Temp::resumable(&target, size, SEGMENT, &id).unwrap();
        for i in [0, 2, 4] {
            write(&t, i);
        }
        // Someone else has to use another file.
        assert!(Temp::resume(&target, size, SEGMENT, &id, plain_hash).is_none());
        let other = Temp::resumable(&target, size, SEGMENT, &id).unwrap();
        assert!(other.log.is_none());
        drop(other);
        // Damage after the segment was complete.
        write_at(t.file(), b"x", 2 * SEGMENT + 9).unwrap();
        drop(t);
        assert_eq!(files(), 2);

        // Half a record.
        let log = sibling(&target, LOG);
        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        f.write_all(&[7; 9]).unwrap();
        drop(f);
        let (t, have) = Temp::resume(&target, size, SEGMENT, &id, plain_hash).unwrap();
        assert_eq!(have, [true, false, false, false, true]);
        assert_eq!(from_bits(&to_bits(&have), 5).unwrap(), have);
        write(&t, 1);
        drop(t);
        let (t, have) = Temp::resume(&target, size, SEGMENT, &id, plain_hash).unwrap();
        assert_eq!(have, [true, true, false, false, true]);
        for i in [2, 3] {
            write(&t, i);
        }
        t.install(&target).unwrap();
        assert_eq!(files(), 1);
        assert_eq!(fs::metadata(&target).unwrap().len(), size);

        // Leftovers of another version are of no use.
        let t = Temp::resumable(&target, size, SEGMENT, &id).unwrap();
        write(&t, 0);
        drop(t);
        assert!(Temp::resume(&target, size, SEGMENT, &[2; 32], plain_hash).is_none());
        assert_eq!(files(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn names() {
        let long = "x".repeat(250);
        let log = sibling(Path::new(&long), LOG);
        assert!(log.to_str().unwrap().len() < 100);
        assert!(is_temporary(log.to_str().unwrap()));
        assert_eq!(unfinished(".a.b.dsync-part"), Some("a.b"));
        assert_eq!(unfinished(".a.1-2.dsync-tmp"), None);
        assert!(is_temporary(".a.1-2.dsync-tmp"));
        assert!(!is_temporary("a.dsync-tmp") && !is_temporary(".dsync-tmp"));
    }
}
