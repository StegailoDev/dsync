//! Source tree walking, path mapping and exclude patterns.

use crate::error::{Context, Result};
use crate::proto::{Entry, Kind};
use crate::{bail, err};
use std::fs::{self, Metadata};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

/// Result of scanning a source path.
pub struct SourceTree {
    /// Directory that relative entry paths are resolved against.
    pub base: PathBuf,
    pub entries: Vec<Entry>,
    /// The source is a single regular file (`entries` has exactly one item).
    pub single_file: bool,
    pub warnings: Vec<String>,
    /// How many of the warnings are read errors, which leave the listing
    /// incomplete. Deleting by an incomplete listing would destroy data.
    pub read_errors: u64,
}

/// `true` when the user-supplied path ends with a separator (rsync semantics:
/// `src/` means "the contents of src", `src` means "src itself").
pub fn has_trailing_separator(path: &str) -> bool {
    path.ends_with('/') || (cfg!(windows) && path.ends_with('\\'))
}

pub fn scan_source(path: &str, excludes: &Excludes) -> Result<SourceTree> {
    let trailing = has_trailing_separator(path);
    let root = PathBuf::from(if path.is_empty() { "." } else { path });
    let meta = fs::metadata(&root).with_ctx(|| format!("cannot read source {}", root.display()))?;
    if meta.is_file() {
        let name = root
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| err!("source file name is not valid UTF-8: {}", root.display()))?
            .to_string();
        let base = root.parent().map(Path::to_path_buf).unwrap_or_default();
        let entry = entry_from_meta(Kind::File, name, &meta, String::new());
        return Ok(SourceTree {
            base,
            entries: vec![entry],
            single_file: true,
            warnings: Vec::new(),
            read_errors: 0,
        });
    }
    if !meta.is_dir() {
        bail!(
            "source is neither a file nor a directory: {}",
            root.display()
        );
    }
    let mut entries = Vec::new();
    let mut warnings = Vec::new();
    let mut read_errors = 0;
    let (base, prefix) = if trailing || is_dot_path(&root) {
        (root.clone(), String::new())
    } else {
        let name = fs::canonicalize(&root)
            .ok()
            .and_then(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_string))
            .ok_or_else(|| err!("cannot determine source directory name: {}", root.display()))?;
        entries.push(entry_from_meta(
            Kind::Dir,
            name.clone(),
            &meta,
            String::new(),
        ));
        (
            root.parent().map(Path::to_path_buf).unwrap_or_default(),
            name,
        )
    };
    let walk_root = if prefix.is_empty() {
        base.clone()
    } else {
        base.join(&prefix)
    };
    walk(
        &walk_root,
        &prefix,
        excludes,
        &mut entries,
        &mut warnings,
        &mut read_errors,
    );
    Ok(SourceTree {
        base,
        entries,
        single_file: false,
        warnings,
        read_errors,
    })
}

fn is_dot_path(p: &Path) -> bool {
    p.components().all(|c| matches!(c, Component::CurDir))
}

fn walk(
    dir: &Path,
    prefix: &str,
    excludes: &Excludes,
    out: &mut Vec<Entry>,
    warnings: &mut Vec<String>,
    read_errors: &mut u64,
) {
    let mut stack = vec![(dir.to_path_buf(), prefix.to_string())];
    while let Some((dir, prefix)) = stack.pop() {
        let read = match fs::read_dir(&dir) {
            Ok(r) => r,
            Err(e) => {
                warnings.push(format!("cannot read directory {}: {e}", dir.display()));
                *read_errors += 1;
                continue;
            }
        };
        let mut items = Vec::new();
        for item in read {
            match item {
                Ok(item) => items.push(item),
                Err(e) => {
                    warnings.push(format!("cannot list {}: {e}", dir.display()));
                    *read_errors += 1;
                }
            }
        }
        items.sort_by_key(|i| i.file_name());
        let mut subdirs = Vec::new();
        for item in items {
            let Some(name) = item.file_name().to_str().map(str::to_string) else {
                warnings.push(format!("skipping non-UTF-8 name in {}", dir.display()));
                *read_errors += 1;
                continue;
            };
            let rel = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}/{name}")
            };
            let meta = match fs::symlink_metadata(item.path()) {
                Ok(m) => m,
                Err(e) => {
                    warnings.push(format!("cannot stat {rel}: {e}"));
                    *read_errors += 1;
                    continue;
                }
            };
            let ft = meta.file_type();
            let is_dir = ft.is_dir();
            if excludes.matches(&rel, &name, is_dir) {
                continue;
            }
            if ft.is_symlink() {
                if cfg!(windows) {
                    warnings.push(format!("skipping symlink/junction {rel}"));
                    continue;
                }
                match fs::read_link(item.path()) {
                    Ok(target) => match target.to_str() {
                        Some(t) => {
                            out.push(entry_from_meta(Kind::Symlink, rel, &meta, t.to_string()))
                        }
                        None => warnings.push(format!("skipping symlink {rel}: target not UTF-8")),
                    },
                    Err(e) => {
                        warnings.push(format!("cannot read symlink {rel}: {e}"));
                        *read_errors += 1;
                    }
                }
            } else if is_dir {
                out.push(entry_from_meta(
                    Kind::Dir,
                    rel.clone(),
                    &meta,
                    String::new(),
                ));
                subdirs.push((item.path(), rel));
            } else if ft.is_file() {
                out.push(entry_from_meta(Kind::File, rel, &meta, String::new()));
            } else {
                warnings.push(format!("skipping special file {rel}"));
            }
        }
        // Reverse so the stack pops directories in sorted order.
        stack.extend(subdirs.into_iter().rev());
    }
}

pub fn entry_from_meta(kind: Kind, path: String, meta: &Metadata, link: String) -> Entry {
    Entry {
        kind,
        path,
        size: if kind == Kind::File { meta.len() } else { 0 },
        mtime: meta.modified().map(system_time_ns).unwrap_or(0),
        btime: meta.created().map(system_time_ns).unwrap_or(0),
        mode: mode_of(meta),
        link,
    }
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
pub fn mode_of(meta: &Metadata) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o7777
}

#[cfg(not(unix))]
pub fn mode_of(meta: &Metadata) -> u32 {
    match (meta.is_dir(), meta.permissions().readonly()) {
        (true, _) => 0o755,
        (false, true) => 0o444,
        (false, false) => 0o644,
    }
}

/// Validates a relative wire path and joins it under `root`. Rejects absolute
/// paths, `..`, drive prefixes and empty components.
pub fn join_safe(root: &Path, rel: &str) -> Result<PathBuf> {
    if rel.is_empty() {
        bail!("empty path");
    }
    let mut out = root.to_path_buf();
    for part in rel.split('/') {
        if part.is_empty() || part == "." || part == ".." || part.contains('\0') {
            bail!("unsafe path from peer: {rel:?}");
        }
        if cfg!(windows) && (part.contains('\\') || part.contains(':')) {
            bail!("unsafe path from peer: {rel:?}");
        }
        out.push(part);
    }
    Ok(out)
}

/// Glob-style exclude patterns (rsync-like subset):
/// `*` matches within one path component, `**` matches across components,
/// `?` matches one character, a trailing `/` matches directories only, and a
/// pattern without `/` matches the entry's name at any depth.
#[derive(Clone, Debug, Default)]
pub struct Excludes {
    patterns: Vec<(String, bool, bool)>, // (pattern, dir_only, anchored_to_path)
}

impl Excludes {
    pub fn new(patterns: &[String]) -> Self {
        let patterns = patterns
            .iter()
            .filter(|p| !p.is_empty())
            .map(|p| {
                let dir_only = p.ends_with('/');
                let p = p.trim_end_matches('/');
                let anchored = p.contains('/');
                (p.trim_start_matches('/').to_string(), dir_only, anchored)
            })
            .collect();
        Self { patterns }
    }

    pub fn matches(&self, rel: &str, name: &str, is_dir: bool) -> bool {
        self.patterns.iter().any(|(p, dir_only, anchored)| {
            (!dir_only || is_dir)
                && glob(p.as_bytes(), if *anchored { rel } else { name }.as_bytes())
        })
    }
}

fn glob(p: &[u8], s: &[u8]) -> bool {
    if p.is_empty() {
        return s.is_empty();
    }
    if p.starts_with(b"**") {
        let rest = p[2..].strip_prefix(b"/").unwrap_or(&p[2..]);
        return (0..=s.len()).any(|i| glob(rest, &s[i..]));
    }
    match p[0] {
        b'*' => {
            let mut i = 0;
            loop {
                if glob(&p[1..], &s[i..]) {
                    return true;
                }
                if i == s.len() || s[i] == b'/' {
                    return false;
                }
                i += 1;
            }
        }
        b'?' => !s.is_empty() && s[0] != b'/' && glob(&p[1..], &s[1..]),
        c => !s.is_empty() && s[0] == c && glob(&p[1..], &s[1..]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_rules() {
        let ex = Excludes::new(&["*.tmp".into(), "build/".into(), "docs/**/draft?.md".into()]);
        assert!(ex.matches("a/b/c.tmp", "c.tmp", false));
        assert!(!ex.matches("a/b/c.tmpx", "c.tmpx", false));
        assert!(ex.matches("x/build", "build", true));
        assert!(!ex.matches("x/build", "build", false));
        assert!(ex.matches("docs/a/b/draft1.md", "draft1.md", false));
        assert!(ex.matches("docs/draft2.md", "draft2.md", false));
        assert!(!ex.matches("docs/a/draft10.md", "draft10.md", false));
    }

    #[test]
    fn unsafe_paths_are_rejected() {
        let root = Path::new("root");
        assert!(join_safe(root, "a/b.txt").is_ok());
        for bad in ["", "../x", "a/../b", "/abs", "a//b", "./a"] {
            assert!(join_safe(root, bad).is_err(), "{bad}");
        }
    }
}
