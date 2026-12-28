//! Source tree walking and path mapping.

use crate::error::{Error, Result};
use crate::filter::Filter;
use crate::meta::Meta;
use crate::partial::is_temporary;
use crate::proto::{Entry, Kind};
use crate::{ErrorKind, bail, err, misuse};
use std::fs::{self, Metadata};
use std::path::{Component, Path, PathBuf};

/// Result of scanning a source path.
pub struct SourceTree {
    /// Directory that relative entry paths are resolved against.
    pub base: PathBuf,
    pub entries: Vec<Entry>,
    /// The source is a single regular file (`entries` has exactly one item).
    pub single_file: bool,
    /// Name of the directory if it is copied itself, not only its contents.
    pub top: Option<String>,
    pub warnings: Vec<String>,
    /// How many of the warnings are read errors, which leave the listing
    /// incomplete. Deleting by an incomplete listing would destroy data.
    pub read_errors: u64,
    /// Files that are not copied because of their name or time.
    pub ignored: u64,
}

/// `true` when the user-supplied path ends with a separator (rsync semantics:
/// `src/` means "the contents of src", `src` means "src itself").
pub fn has_trailing_separator(path: &str) -> bool {
    path.ends_with('/') || (cfg!(windows) && path.ends_with('\\'))
}

pub fn scan_source(path: &str, filter: &Filter) -> Result<SourceTree> {
    let trailing = has_trailing_separator(path);
    let root = PathBuf::from(if path.is_empty() { "." } else { path });
    let meta = fs::metadata(&root).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            err!("there is no file or directory {}", root.display()).of(ErrorKind::NotFound)
        }
        _ => Error::from(e).context(format!("cannot read {}", root.display())),
    })?;
    if meta.is_file() {
        let name = root
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| err!("source file name is not valid UTF-8: {}", root.display()))?
            .to_string();
        let base = root.parent().map(Path::to_path_buf).unwrap_or_default();
        let entry = entry_from_meta(Kind::File, name, &root, &meta, String::new());
        // Whoever names a file wants it, whatever the patterns say.
        let wanted = filter.wants(&entry.meta);
        return Ok(SourceTree {
            base,
            entries: if wanted { vec![entry] } else { Vec::new() },
            single_file: true,
            top: None,
            warnings: Vec::new(),
            read_errors: 0,
            ignored: u64::from(!wanted),
        });
    }
    if !meta.is_dir() {
        misuse!(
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
            &root,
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
    let ignored = walk(
        &walk_root,
        &prefix,
        filter,
        &mut entries,
        &mut warnings,
        &mut read_errors,
    );
    Ok(SourceTree {
        base,
        entries,
        single_file: false,
        top: (!prefix.is_empty()).then_some(prefix),
        warnings,
        read_errors,
        ignored,
    })
}

fn is_dot_path(p: &Path) -> bool {
    p.components().all(|c| matches!(c, Component::CurDir))
}

/// Returns how many files are not copied because of their name or time.
pub fn walk(
    dir: &Path,
    prefix: &str,
    filter: &Filter,
    out: &mut Vec<Entry>,
    warnings: &mut Vec<String>,
    read_errors: &mut u64,
) -> u64 {
    let mut ignored = 0;
    let mut add = |out: &mut Vec<Entry>, entry: Entry| {
        if filter.wants(&entry.meta) {
            out.push(entry);
            return;
        }
        ignored += 1;
        if filter.lists_ignored {
            out.push(Entry {
                kind: Kind::Ignored,
                size: 0,
                link: String::new(),
                ..entry
            });
        }
    };
    let mut excluded = 0;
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
            if is_temporary(&name) {
                continue;
            }
            let rel = if prefix.is_empty() {
                name.clone()
            } else {
                format!("{prefix}/{name}")
            };
            let path = item.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(m) => m,
                Err(e) => {
                    warnings.push(format!("cannot stat {rel}: {e}"));
                    *read_errors += 1;
                    continue;
                }
            };
            let ft = meta.file_type();
            let is_dir = ft.is_dir();
            if filter.excludes(&rel, is_dir) {
                excluded += u64::from(!is_dir);
                continue;
            }
            if ft.is_symlink() {
                if cfg!(windows) {
                    warnings.push(format!("skipping symlink/junction {rel}"));
                    continue;
                }
                match fs::read_link(&path) {
                    Ok(target) => match target.to_str() {
                        Some(t) => {
                            let link = t.to_string();
                            add(out, entry_from_meta(Kind::Symlink, rel, &path, &meta, link));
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
                    &path,
                    &meta,
                    String::new(),
                ));
                subdirs.push((path, rel));
            } else if ft.is_file() {
                let entry = entry_from_meta(Kind::File, rel, &path, &meta, String::new());
                add(out, entry);
            } else {
                warnings.push(format!("skipping special file {rel}"));
            }
        }
        // Reverse so the stack pops directories in sorted order.
        stack.extend(subdirs.into_iter().rev());
    }
    ignored + excluded
}

/// `meta` belongs to the file `at`.
pub fn entry_from_meta(
    kind: Kind,
    path: String,
    at: &Path,
    meta: &Metadata,
    link: String,
) -> Entry {
    Entry {
        kind,
        path,
        size: if kind == Kind::File { meta.len() } else { 0 },
        meta: Meta::read(at, meta),
        link,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsafe_paths_are_rejected() {
        let root = Path::new("root");
        assert!(join_safe(root, "a/b.txt").is_ok());
        for bad in ["", "../x", "a/../b", "/abs", "a//b", "./a"] {
            assert!(join_safe(root, bad).is_err(), "{bad}");
        }
    }
}
