//! `dsync update`: replaces this program with another release of it.

use crate::{Failure, Result, usage};
use dsync::internal::json_string;
use dsync::{Config, ErrorKind, Events};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

const CURRENT: &str = env!("CARGO_PKG_VERSION");
const SITE: &str = "https://dsync.stegailo.com";
const NOTES: &str = "https://github.com/StegailoDev/dsync/releases/tag";

/// Which of the released programs runs here, see release.yml.
const TARGET: Option<&str> = if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
    Some("x86_64-unknown-linux-musl")
} else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
    Some("aarch64-unknown-linux-musl")
} else if cfg!(all(windows, target_pointer_width = "64")) {
    // On ARM, Windows runs the x64 program.
    Some("x86_64-pc-windows-msvc")
} else {
    None
};
const PROGRAM: &str = if cfg!(windows) { "dsync.exe" } else { "dsync" };
/// How the names of our temporary directories begin.
const WORK: &str = ".dsync-update-";

pub struct Update {
    pub from: &'static str,
    pub to: String,
    pub path: PathBuf,
    /// Otherwise it is the same version, or this was a dry run.
    pub updated: bool,
}

impl Update {
    pub fn available(&self) -> bool {
        self.from != self.to
    }

    /// Where to read what is new.
    pub fn notes(&self) -> String {
        format!("{NOTES}/v{}", self.to)
    }

    pub fn to_json(&self) -> String {
        format!(
            "{{\"installed\":\"{}\",\"version\":\"{}\",\"updated\":{},\"path\":{}}}",
            self.from,
            self.to,
            self.updated,
            json_string(&self.path.display().to_string())
        )
    }
}

/// Installs the version that is wanted, or else the latest one if it is newer.
/// Returns `None` after Ctrl-C.
pub fn update(
    wanted: Option<&str>,
    dry_run: bool,
    progress: bool,
    events: Events,
) -> Result<Option<Update>> {
    let Some(target) = TARGET else {
        return Err(failure(
            ErrorKind::Other,
            "there are releases for Linux and Windows on x86-64 and ARM64 only",
            "cargo install dsync-cli --locked",
        ));
    };
    let site = std::env::var("DSYNC_BASE_URL").unwrap_or_else(|_| SITE.into());
    let site = site.trim_end_matches('/');
    let path = this_program()?;
    let to = match wanted {
        Some(text) => {
            let version = text.strip_prefix('v').unwrap_or(text);
            if order(version).is_none() {
                let text = format!("{text} is not a version");
                return Err(usage(text, "the form is dsync update [X.Y.Z]"));
            }
            version.to_string()
        }
        None => {
            let work = Work::new(&std::env::temp_dir())?;
            let Some(text) = fetch_text(&format!("{site}/dl/latest"), &work)? else {
                return Ok(None);
            };
            let version = text.trim().trim_start_matches('v').to_string();
            if order(&version).is_none() {
                let text = format!("{site}/dl/latest does not name a version");
                return Err(failure(ErrorKind::Other, &text, ""));
            }
            // This one may be newer, if somebody has built it.
            match order(&version) > order(CURRENT) {
                true => version,
                false => CURRENT.into(),
            }
        }
    };
    let mut update = Update {
        from: CURRENT,
        to,
        path,
        updated: false,
    };
    let dir = update.path.parent().unwrap_or(Path::new("."));
    if !dry_run {
        remove_old(dir);
    }
    if dry_run || !update.available() {
        return Ok(Some(update));
    }

    // In the same directory, so that the last step is only a change of names.
    // If that is not allowed, it is known before the download.
    let work = Work::new(dir)?;
    let name = format!("dsync-{}-{target}", update.to);
    let suffix = if cfg!(windows) { "zip" } else { "tar.gz" };
    let url = format!("{site}/dl/v{}/{name}.{suffix}", update.to);
    let sum = match fetch_text(&format!("{url}.sha256"), &work) {
        Err(e) if e.kind == ErrorKind::NotFound => {
            let text = format!("there is no dsync {} for {target}", update.to);
            let hint = format!("{SITE}/releases/ lists all versions");
            return Err(failure(ErrorKind::NotFound, &text, &hint));
        }
        sum => sum?,
    };
    let Some(sum) = sum else { return Ok(None) };
    let archive = work.0.join("archive");
    let mut cfg = Config::default();
    let sum = sum.split_whitespace().next().unwrap_or_default();
    cfg.set("digest", &format!("sha256:{sum}"))?;
    cfg.progress = progress;
    cfg.events = events;
    if !fetch(&url, &archive, cfg)? {
        return Ok(None);
    }

    let data = fs::read(&archive).map_err(|e| because(e, &archive))?;
    let inside = format!("{name}/{PROGRAM}");
    let data = match cfg!(windows) {
        true => from_zip(&data, &inside),
        false => from_tar(&data, &inside),
    };
    let data = data.map_err(|e| because(e, Path::new(&url)))?;
    let new = work.0.join(PROGRAM);
    fs::write(&new, data).map_err(|e| because(e, &new))?;
    copy_mode(&update.path, &new).map_err(|e| because(e, &new))?;
    check(&new, &update.to)?;
    install(&new, &update.path, &work)?;
    update.updated = true;
    Ok(Some(update))
}

/// `dsync --updated NAME`: started by an update on Windows, where a program
/// cannot be deleted while it runs. Waits a little for that to end.
pub fn finish(name: &str) {
    let ours = name.starts_with(WORK) && !name.contains(['/', '\\']);
    let Ok(path) = this_program() else { return };
    let Some(dir) = path.parent().filter(|_| ours) else {
        return;
    };
    for _ in 0..30 {
        match fs::remove_dir_all(dir.join(name)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => {
                std::thread::sleep(Duration::from_millis(100));
            }
            _ => return,
        }
    }
}

/// Where this program is, and not only a link to it.
fn this_program() -> Result<PathBuf> {
    let path = std::env::current_exe().map_err(|e| because(e, Path::new("dsync")))?;
    match fs::symlink_metadata(&path) {
        Ok(meta) if meta.is_symlink() => fs::canonicalize(&path).map_err(|e| because(e, &path)),
        Ok(_) => Ok(path),
        Err(e) => Err(because(e, &path)),
    }
}

/// A directory of our own, which is deleted at the end.
struct Work(PathBuf);

impl Work {
    fn new(parent: &Path) -> Result<Self> {
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        let nanos = now.map_or(0, |t| t.subsec_nanos());
        let path = parent.join(format!("{WORK}{}-{nanos:x}", std::process::id()));
        #[allow(unused_mut)]
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        // Fails if somebody else has made it.
        builder.create(&path).map_err(|e| because(e, parent))?;
        Ok(Self(path))
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Deletes what updates have left that could not finish.
fn remove_old(dir: &Path) {
    for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
        let ours = entry.file_name().to_string_lossy().starts_with(WORK);
        let age = || entry.metadata().ok()?.modified().ok()?.elapsed().ok();
        if ours && age().is_some_and(|age| age > Duration::from_secs(3600)) {
            let _ = fs::remove_dir_all(entry.path());
        }
    }
}

/// Downloads a file. Returns false after Ctrl-C.
fn fetch(url: &str, to: &Path, mut cfg: Config) -> Result<bool> {
    cfg.options.resume = false;
    let Some(name) = to.to_str() else {
        let text = format!("{} is not valid Unicode", to.display());
        return Err(failure(ErrorKind::Other, &text, ""));
    };
    let Some(report) = dsync::internal::run(url, name, &cfg, false)? else {
        return Ok(false);
    };
    match report.failed.first() {
        Some(f) => Err(failure(f.kind, &format!("{url}: {}", f.message), "")),
        None => Ok(true),
    }
}

fn fetch_text(url: &str, work: &Work) -> Result<Option<String>> {
    let path = work.0.join("text");
    if !fetch(url, &path, Config::default())? {
        return Ok(None);
    }
    let data = fs::read(&path).map_err(|e| because(e, &path))?;
    let _ = fs::remove_file(&path);
    Ok(Some(String::from_utf8_lossy(&data).into_owned()))
}

/// Runs it, which also shows that it is the right one for this computer.
fn check(program: &Path, version: &str) -> Result<()> {
    let run = Command::new(program)
        .arg("--version")
        .stdin(Stdio::null())
        .output();
    let run = run.map_err(|e| because(e, program))?;
    let text = String::from_utf8_lossy(&run.stdout);
    if !run.status.success() || text.trim() != format!("dsync {version}") {
        let text = format!("the downloaded dsync {version} does not work here");
        return Err(failure(ErrorKind::Other, &text, ""));
    }
    Ok(())
}

#[cfg(unix)]
fn copy_mode(from: &Path, to: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mode = fs::metadata(from)?.permissions().mode() & 0o777;
    fs::set_permissions(to, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn copy_mode(_: &Path, _: &Path) -> io::Result<()> {
    Ok(())
}

/// In one step: there is a whole program at any time.
#[cfg(not(windows))]
fn install(new: &Path, path: &Path, _: &Work) -> Result<()> {
    fs::rename(new, path).map_err(|e| because(e, path))
}

/// A program that runs can be renamed, but neither replaced nor deleted.
#[cfg(windows)]
fn install(new: &Path, path: &Path, work: &Work) -> Result<()> {
    let old = work.0.join("old.exe");
    rename(path, &old).map_err(|e| because(e, path))?;
    if let Err(e) = rename(new, path) {
        let _ = rename(&old, path);
        return Err(because(e, path));
    }
    // If this does not work, the next update deletes it.
    let _ = Command::new(path)
        .arg("--updated")
        .args(work.0.file_name())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn();
    Ok(())
}

/// Virus scanners like to look at new programs, and block them for a moment.
#[cfg(windows)]
fn rename(from: &Path, to: &Path) -> io::Result<()> {
    for _ in 0..20 {
        if fs::rename(from, to).is_ok() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    fs::rename(from, to)
}

fn damaged() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "the archive is not as expected")
}

fn inflate(data: &[u8]) -> io::Result<Vec<u8>> {
    miniz_oxide::inflate::decompress_to_vec(data).map_err(|_| damaged())
}

/// Takes one file out of a .tar.gz. Its checksum is known to be right.
fn from_tar(archive: &[u8], name: &str) -> io::Result<Vec<u8>> {
    let (header, mut rest) = archive.split_at_checked(10).ok_or_else(damaged)?;
    const HAS_NAME: u8 = 8;
    if header[..3] != [0x1f, 0x8b, 8] || header[3] & !HAS_NAME != 0 {
        return Err(damaged());
    }
    if header[3] == HAS_NAME {
        let end = rest.iter().position(|b| *b == 0).ok_or_else(damaged)?;
        rest = &rest[end + 1..];
    }
    let tar = inflate(rest)?;
    let mut rest = &tar[..];
    loop {
        let (header, after) = rest.split_at_checked(512).ok_or_else(damaged)?;
        let text = |from: usize, len: usize| {
            let field = header[from..from + len].split(|b| *b == 0).next();
            field.and_then(|f| std::str::from_utf8(f).ok())
        };
        // At the end of the archive are empty headers, without a size.
        let size = text(124, 12).and_then(|s| usize::from_str_radix(s.trim(), 8).ok());
        let size = size.ok_or_else(damaged)?;
        if text(0, 100) == Some(name) {
            return after.get(..size).map(<[u8]>::to_vec).ok_or_else(damaged);
        }
        rest = after
            .get(size.next_multiple_of(512)..)
            .ok_or_else(damaged)?;
    }
}

/// Takes one file out of a .zip, whose files have to tell their size in front
/// of them, as those of ci/package.sh do.
fn from_zip(archive: &[u8], name: &str) -> io::Result<Vec<u8>> {
    const SIZE_IS_BEHIND: usize = 8;
    let mut rest = archive;
    loop {
        let (header, after) = rest.split_at_checked(30).ok_or_else(damaged)?;
        let short = |at: usize| u16::from_le_bytes([header[at], header[at + 1]]) as usize;
        if header[..4] != *b"PK\x03\x04" || short(6) & SIZE_IS_BEHIND != 0 {
            return Err(damaged());
        }
        let packed = short(18) | short(20) << 16;
        let (found, after) = after.split_at_checked(short(26)).ok_or_else(damaged)?;
        let (_, after) = after.split_at_checked(short(28)).ok_or_else(damaged)?;
        let (data, after) = after.split_at_checked(packed).ok_or_else(damaged)?;
        if found == name.as_bytes() {
            return match short(8) {
                0 => Ok(data.to_vec()),
                8 => inflate(data),
                _ => Err(damaged()),
            };
        }
        rest = after;
    }
}

/// X.Y.Z, and whether it is a release and not X.Y.Z-rc.1, in the order of time.
fn order(version: &str) -> Option<([u64; 3], bool)> {
    let (numbers, pre) = match version.split_once('-') {
        Some((numbers, pre)) => (numbers, Some(pre)),
        None => (version, None),
    };
    // It becomes a part of addresses and names.
    let allowed = |c: char| c.is_ascii_alphanumeric() || c == '.' || c == '-';
    if pre.is_some_and(|pre| pre.is_empty() || !pre.chars().all(allowed)) {
        return None;
    }
    let mut parts = numbers.split('.').map(|n| {
        let digits = n.bytes().all(|b| b.is_ascii_digit());
        n.parse().ok().filter(|_| digits)
    });
    let numbers = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some((numbers, pre.is_none()))
}

fn failure(kind: ErrorKind, message: &str, hint: &str) -> Failure {
    Failure {
        kind,
        ..usage(message, hint)
    }
}

fn because(e: io::Error, path: &Path) -> Failure {
    let (kind, hint) = match e.kind() {
        io::ErrorKind::PermissionDenied | io::ErrorKind::ReadOnlyFilesystem => (
            ErrorKind::PermissionDenied,
            match cfg!(windows) {
                true => "open the terminal as administrator, and try again",
                false => "try sudo dsync update",
            },
        ),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded => (ErrorKind::DiskFull, ""),
        io::ErrorKind::InvalidData => (ErrorKind::Corrupt, ""),
        _ => (ErrorKind::Other, ""),
    };
    failure(kind, &format!("{}: {e}", path.display()), hint)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_versions() {
        let sorted = ["0.6.0", "0.6.1-rc.1", "0.6.1", "0.6.10", "0.10.0", "1.0.0"];
        assert!(sorted.is_sorted_by_key(|v| order(v).unwrap()));
        assert!(order(CURRENT).is_some());
        for wrong in [
            "",
            "1",
            "1.2",
            "1.2.3.4",
            "1.2.x",
            "+1.2.3",
            "1.2.3-",
            "1.2.3-../x",
        ] {
            assert_eq!(order(wrong), None, "{wrong}");
        }
    }
}
