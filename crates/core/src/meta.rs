//! What is kept of a file or directory besides its contents.
//!
//! Linux cannot change when a file was created and has no Windows attributes.
//! There, both are kept in an extended attribute, and come back when the file
//! is copied on to a system that has them.

use crate::error::Result;
use crate::wire::{Dec, Frame};
use std::fs::{self, File, Metadata};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// Windows attributes that are copied: read-only, hidden and system.
#[cfg(windows)]
const ATTRIBUTES: u32 = 1 | 2 | 4;

/// Times are nanoseconds since the Unix epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meta {
    pub mtime: i64,
    /// Creation time, 0 when unknown.
    pub btime: i64,
    /// Unix permission bits.
    pub mode: u32,
    /// Windows attributes, `None` if the file does not come from Windows.
    pub attributes: Option<u32>,
}

impl Meta {
    /// `m` belongs to `path`.
    pub fn read(path: &Path, m: &Metadata) -> Self {
        let mut meta = Self {
            mtime: m.modified().map(system_time_ns).unwrap_or(0),
            btime: m.created().map(system_time_ns).unwrap_or(0),
            mode: mode_of(m),
            attributes: attributes_of(m),
        };
        if let Some((btime, attributes)) = foreign::read(path) {
            if btime != 0 {
                meta.btime = btime;
            }
            meta.attributes = attributes;
        }
        meta
    }

    pub fn encode_attributes(&self, f: &mut Frame) {
        f.var(self.attributes.map_or(0, |a| u64::from(a) + 1));
    }

    pub fn decode_attributes(d: &mut Dec<'_>) -> Result<Option<u32>> {
        Ok(d.var()?.checked_sub(1).map(|a| a as u32))
    }

    /// Applies everything to a new or updated file or directory. `path` must not
    /// be a symlink. Fails only if the times cannot be set.
    pub fn apply(&self, path: &Path, file: Option<&File>, permissions: bool) -> Result<()> {
        // First, while the permissions still allow it.
        self.apply_foreign(path, permissions);
        let times = self.times();
        match file {
            Some(f) => f.set_times(times)?,
            None => open_for_times(path)?.set_times(times)?,
        }
        if permissions {
            self.apply_permissions(path);
        }
        Ok(())
    }

    /// Corrects what differs at a file whose contents and modification time
    /// are current. `local` belongs to `path`.
    pub fn correct(&self, path: &Path, local: &Metadata, permissions: bool) {
        let current = Self::read(path, local);
        if self.btime != 0 && (self.btime - current.btime).abs() >= 1_000 {
            let _ = self.apply(path, None, permissions);
            return;
        }
        if permissions {
            if self.attributes.is_some() && self.attributes != current.attributes {
                self.apply_foreign(path, true);
            }
            self.apply_permissions(path);
        }
    }

    fn times(&self) -> fs::FileTimes {
        let times = fs::FileTimes::new().set_modified(ns_to_system_time(self.mtime));
        #[cfg(windows)]
        if self.btime != 0 {
            use std::os::windows::fs::FileTimesExt;
            return times.set_created(ns_to_system_time(self.btime));
        }
        times
    }

    #[cfg(unix)]
    fn apply_permissions(&self, path: &Path) {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = fs::symlink_metadata(path) {
            if !meta.file_type().is_symlink() && mode_of(&meta) != self.mode {
                let _ = fs::set_permissions(path, fs::Permissions::from_mode(self.mode));
            }
        }
    }

    #[cfg(windows)]
    fn apply_permissions(&self, path: &Path) {
        use std::os::windows::fs::MetadataExt;
        let Some(attributes) = self.attributes else {
            return;
        };
        if let Ok(meta) = fs::symlink_metadata(path) {
            let old = meta.file_attributes();
            let new = old & !ATTRIBUTES | attributes & ATTRIBUTES;
            if new != old {
                set_attributes(path, new);
            }
        }
    }

    #[cfg(not(any(unix, windows)))]
    fn apply_permissions(&self, _path: &Path) {}

    fn apply_foreign(&self, path: &Path, permissions: bool) {
        foreign::write(path, self.btime, self.attributes.filter(|_| permissions));
    }
}

#[cfg(unix)]
fn open_for_times(path: &Path) -> std::io::Result<File> {
    File::open(path)
}

#[cfg(windows)]
fn open_for_times(path: &Path) -> std::io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_WRITE_ATTRIBUTES: u32 = 0x100;
    // Needed for directories.
    const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
    fs::OpenOptions::new()
        .access_mode(FILE_WRITE_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}

#[cfg(unix)]
fn attributes_of(_meta: &Metadata) -> Option<u32> {
    None
}

#[cfg(windows)]
fn attributes_of(meta: &Metadata) -> Option<u32> {
    use std::os::windows::fs::MetadataExt;
    // On directories, "read-only" only means that they look special.
    let mask = if meta.is_dir() {
        ATTRIBUTES & !1
    } else {
        ATTRIBUTES
    };
    Some(meta.file_attributes() & mask)
}

#[cfg(windows)]
fn set_attributes(path: &Path, attributes: u32) {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn SetFileAttributesW(name: *const u16, attributes: u32) -> i32;
    }
    // Makes paths longer than 260 characters work, like the standard library.
    let path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut name: Vec<u16> = path.as_os_str().encode_wide().collect();
    if name.len() >= 240 && !name.starts_with(&[b'\\' as u16; 2]) {
        name.splice(0..0, r"\\?\".encode_utf16());
    }
    name.push(0);
    // SAFETY: `name` is a string that ends with a zero.
    unsafe {
        SetFileAttributesW(name.as_ptr(), attributes);
    }
}

/// Lets a file be replaced or deleted that Windows protects as read-only.
pub fn unprotect(path: &Path) -> bool {
    match fs::symlink_metadata(path) {
        Ok(meta) if cfg!(windows) && meta.permissions().readonly() => {
            let mut permissions = meta.permissions();
            #[allow(clippy::permissions_set_readonly_false)]
            permissions.set_readonly(false);
            fs::set_permissions(path, permissions).is_ok()
        }
        _ => false,
    }
}

/// The extended attribute: creation time and Windows attributes as text.
#[cfg(target_os = "linux")]
mod foreign {
    use std::ffi::{CStr, CString};
    use std::os::unix::ffi::OsStrExt;
    use std::path::Path;

    const NAME: &CStr = c"user.dsync.meta";

    pub fn read(path: &Path) -> Option<(i64, Option<u32>)> {
        let path = CString::new(path.as_os_str().as_bytes()).ok()?;
        let mut buf = [0u8; 64];
        // SAFETY: both strings end with a zero, and `buf` has the length given.
        let n = unsafe {
            libc::lgetxattr(
                path.as_ptr(),
                NAME.as_ptr(),
                buf.as_mut_ptr().cast(),
                buf.len(),
            )
        };
        let text = std::str::from_utf8(buf.get(..usize::try_from(n).ok()?)?).ok()?;
        let mut parts = text.split(' ');
        let btime = parts.next()?.parse().ok()?;
        Some((btime, parts.next().and_then(|a| a.parse().ok())))
    }

    pub fn write(path: &Path, btime: i64, attributes: Option<u32>) {
        if btime == 0 && attributes.is_none() {
            return;
        }
        let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
            return;
        };
        let mut text = btime.to_string();
        if let Some(a) = attributes {
            text.push_str(&format!(" {a}"));
        }
        // Not every file system can keep it, which is no reason to fail.
        // SAFETY: both strings end with a zero, and `text` has the length given.
        unsafe {
            libc::lsetxattr(
                path.as_ptr(),
                NAME.as_ptr(),
                text.as_ptr().cast(),
                text.len(),
                0,
            );
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod foreign {
    use std::path::Path;

    pub fn read(_path: &Path) -> Option<(i64, Option<u32>)> {
        None
    }

    pub fn write(_path: &Path, _btime: i64, _attributes: Option<u32>) {}
}

pub fn system_time_ns(t: SystemTime) -> i64 {
    match t.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

pub fn ns_to_system_time(ns: i64) -> SystemTime {
    if ns >= 0 {
        UNIX_EPOCH + std::time::Duration::from_nanos(ns as u64)
    } else {
        UNIX_EPOCH - std::time::Duration::from_nanos(ns.unsigned_abs())
    }
}

#[cfg(unix)]
fn mode_of(meta: &Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o7777
}

#[cfg(not(unix))]
fn mode_of(meta: &Metadata) -> u32 {
    match (meta.is_dir(), meta.permissions().readonly()) {
        (true, _) => 0o755,
        (false, true) => 0o444,
        (false, false) => 0o644,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn everything_comes_back() {
        let dir = std::env::temp_dir().join(format!("dsync-meta-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("file");
        fs::write(&path, "x").unwrap();
        let meta = Meta {
            mtime: 1_500_000_000_123_456_700,
            btime: 1_400_000_000_765_432_100,
            mode: if cfg!(unix) { 0o640 } else { 0o644 },
            attributes: Some(2),
        };
        meta.apply(&path, None, true).unwrap();
        let read = |p: &Path| Meta::read(p, &fs::symlink_metadata(p).unwrap());
        // A file system without extended attributes loses some of it.
        if cfg!(windows) || foreign::read(&path).is_some() {
            assert_eq!(read(&path), meta);
            let other = Meta {
                btime: 1_300_000_000_000_000_000,
                ..meta
            };
            other.correct(&path, &fs::symlink_metadata(&path).unwrap(), true);
            assert_eq!(read(&path), other);
            meta.apply(&dir, None, false).unwrap();
            assert_eq!(read(&dir).btime, meta.btime);
        }
        assert_eq!(read(&path).mtime, meta.mtime);
        fs::remove_dir_all(dir).unwrap();
    }
}
