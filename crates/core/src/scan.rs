//! Source tree walking and path mapping.

use crate::error::{Error, Result};
use crate::filter::Filter;
use crate::meta::Meta;
use crate::partial::is_temporary;
use crate::proto::{Entry, Kind};
use crate::select::{self, Selection};
use crate::stats::Failed;
use crate::tasks;
use crate::{ErrorKind, bail, err, misuse};
use std::collections::HashSet;
use std::fs::{self, Metadata};
use std::io::ErrorKind::{NotADirectory, NotFound};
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
    /// What could not be read. There are warnings about all of it, but the listing
    /// is incomplete, and deleting by it would destroy data.
    pub failed: Vec<Failed>,
    /// Files that are not copied because of their name or time.
    pub ignored: u64,
}

/// `true` when the user-supplied path ends with a separator (rsync semantics:
/// `src/` means "the contents of src", `src` means "src itself").
pub fn has_trailing_separator(path: &str) -> bool {
    path.ends_with('/') || (cfg!(windows) && path.ends_with('\\'))
}

/// With `selection`, `path` has to be a directory, and stands for its contents.
pub fn scan_source(
    path: &str,
    filter: &Filter,
    selection: Option<&Selection>,
) -> Result<SourceTree> {
    let trailing = has_trailing_separator(path);
    let root = PathBuf::from(if path.is_empty() { "." } else { path });
    let meta = fs::metadata(&root).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            err!("there is no file or directory {}", root.display()).of(ErrorKind::NotFound)
        }
        _ => Error::from(e).context(format!("cannot read {}", root.display())),
    })?;
    if let Some(selection) = selection {
        if !meta.is_dir() {
            misuse!("--files-from needs a directory as the source");
        }
        return scan_selected(root, selection, filter);
    }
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
            failed: Vec::new(),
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
    let mut failed = Vec::new();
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
        &mut failed,
    );
    // Otherwise it is not complete.
    tasks::check()?;
    Ok(SourceTree {
        base,
        entries,
        single_file: false,
        top: (!prefix.is_empty()).then_some(prefix),
        warnings,
        failed,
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
    failed: &mut Vec<Failed>,
) -> u64 {
    let mut walk = Walk {
        filter,
        out,
        warnings,
        failed,
        ignored: 0,
    };
    walk.dir(dir.to_path_buf(), prefix.to_string());
    walk.ignored
}

struct Walk<'a> {
    filter: &'a Filter,
    out: &'a mut Vec<Entry>,
    warnings: &'a mut Vec<String>,
    failed: &'a mut Vec<Failed>,
    ignored: u64,
}

impl Walk<'_> {
    fn fail(&mut self, rel: &str, text: String, e: impl Into<Error>) {
        self.warnings.push(text);
        self.failed.push(Failed::new(rel, &e.into()));
    }

    fn add(&mut self, entry: Entry) {
        if self.filter.wants(&entry.meta) {
            self.out.push(entry);
            return;
        }
        self.ignored += 1;
        if self.filter.lists_ignored {
            self.out.push(Entry {
                kind: Kind::Ignored,
                size: 0,
                link: String::new(),
                ..entry
            });
        }
    }

    /// Adds everything in a directory.
    fn dir(&mut self, dir: PathBuf, prefix: String) {
        let mut stack = vec![(dir, prefix)];
        while let Some((dir, prefix)) = stack.pop() {
            if tasks::check().is_err() {
                break;
            }
            let read = match fs::read_dir(&dir) {
                Ok(r) => r,
                Err(e) => {
                    let text = format!("cannot read directory {}: {e}", dir.display());
                    self.fail(&prefix, text, e);
                    continue;
                }
            };
            let mut items = Vec::new();
            for item in read {
                match item {
                    Ok(item) => items.push(item),
                    Err(e) => {
                        let text = format!("cannot list {}: {e}", dir.display());
                        self.fail(&prefix, text, e);
                    }
                }
            }
            items.sort_by_key(|i| i.file_name());
            let mut subdirs = Vec::new();
            for item in items {
                let below = |name: &str| match prefix.as_str() {
                    "" => name.to_string(),
                    _ => format!("{prefix}/{name}"),
                };
                let name = item.file_name();
                let Some(name) = name.to_str() else {
                    let text = format!("skipping non-UTF-8 name in {}", dir.display());
                    let rel = below(&name.to_string_lossy());
                    self.fail(&rel, text, err!("its name is not UTF-8"));
                    continue;
                };
                if is_temporary(name) {
                    continue;
                }
                subdirs.extend(self.item(item.path(), below(name)));
            }
            // Reverse so the stack pops directories in sorted order.
            stack.extend(subdirs.into_iter().rev());
        }
    }

    /// Adds one thing. Returns it if it is a directory, so what is in it is missing.
    fn item(&mut self, path: PathBuf, rel: String) -> Option<(PathBuf, String)> {
        let meta = match fs::symlink_metadata(&path) {
            Ok(m) => m,
            Err(e) => {
                self.fail(&rel, format!("cannot stat {rel}: {e}"), e);
                return None;
            }
        };
        let ft = meta.file_type();
        let is_dir = ft.is_dir();
        if self.filter.excludes(&rel, is_dir) {
            self.ignored += u64::from(!is_dir);
            return None;
        }
        if ft.is_symlink() {
            if cfg!(windows) {
                let text = format!("skipping symlink/junction {rel}");
                self.warnings.push(text);
                return None;
            }
            match fs::read_link(&path) {
                Ok(target) => match target.to_str() {
                    Some(t) => {
                        let link = t.to_string();
                        self.add(entry_from_meta(Kind::Symlink, rel, &path, &meta, link));
                    }
                    None => {
                        let text = format!("skipping symlink {rel}: target not UTF-8");
                        self.warnings.push(text);
                    }
                },
                Err(e) => self.fail(&rel, format!("cannot read symlink {rel}: {e}"), e),
            }
        } else if is_dir {
            let kind = Kind::Dir;
            let entry = entry_from_meta(kind, rel.clone(), &path, &meta, String::new());
            self.out.push(entry);
            return Some((path, rel));
        } else if ft.is_file() {
            let entry = entry_from_meta(Kind::File, rel, &path, &meta, String::new());
            self.add(entry);
        } else {
            let text = format!("skipping special file {rel}");
            self.warnings.push(text);
        }
        None
    }

    /// Adds something that the user has named, and the directories it is in.
    fn named(&mut self, base: &Path, rel: &str, known: &mut HashSet<String>) -> Result<()> {
        if rel.is_empty() {
            self.dir(base.to_path_buf(), String::new());
            return Ok(());
        }
        let path = join_safe(base, rel)?;
        let missing = |e: std::io::Error| match e.kind() {
            NotFound | NotADirectory => select::nothing_there(),
            _ => e.into(),
        };
        // This comes first so that nothing is copied for one that is not there.
        fs::symlink_metadata(&path).map_err(missing)?;
        let mut dirs = Vec::new();
        for (at, _) in rel.match_indices('/') {
            let dir = &rel[..at];
            let path = join_safe(base, dir)?;
            let meta = fs::symlink_metadata(&path).map_err(missing)?;
            if !meta.is_dir() {
                return Err(err!("{dir} is a link").of(ErrorKind::Conflict));
            }
            if self.filter.excludes(dir, true) {
                self.ignored += 1;
                return Ok(());
            }
            let entry = || entry_from_meta(Kind::Dir, dir.into(), &path, &meta, String::new());
            if !known.contains(dir) {
                dirs.push(entry());
            }
        }
        known.extend(dirs.iter().map(|dir| dir.path.clone()));
        self.out.extend(dirs);
        if let Some((path, rel)) = self.item(path, rel.to_string()) {
            self.dir(path, rel);
        }
        Ok(())
    }
}

/// Reads only what the user has named.
fn scan_selected(base: PathBuf, selection: &Selection, filter: &Filter) -> Result<SourceTree> {
    let mut tree = SourceTree {
        base,
        entries: Vec::new(),
        single_file: false,
        top: None,
        warnings: Vec::new(),
        failed: Vec::new(),
        ignored: 0,
    };
    let mut walk = Walk {
        filter,
        out: &mut tree.entries,
        warnings: &mut tree.warnings,
        failed: &mut tree.failed,
        ignored: 0,
    };
    let mut known = HashSet::new();
    for rel in selection.paths() {
        tasks::check()?;
        if let Err(e) = walk.named(&tree.base, rel, &mut known) {
            walk.fail(rel, format!("{rel}: {e}"), e);
        }
    }
    tree.ignored = walk.ignored;
    tasks::check()?;
    Ok(tree)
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
