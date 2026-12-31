//! The files and directories that the user has named, if they do not want all.

use crate::error::Result;
use crate::proto::Options;
use crate::scan::join_safe;
use crate::session::{Config, Location};
use crate::{ErrorKind, err, misuse};
use std::collections::BTreeSet;
use std::path::Path;

/// Bytes in all names together, which a server gets at once.
const MOST: usize = 16 << 20;

#[derive(Clone, Debug)]
pub struct Selection {
    /// None of them is inside of another one. Everything if one is empty.
    paths: BTreeSet<String>,
}

/// Reads a list with one path in each line.
pub fn read_list(from: &str) -> Result<Vec<String>> {
    let data = match from {
        "-" => std::io::read_to_string(std::io::stdin()),
        path => std::fs::read_to_string(path),
    };
    let data = data.map_err(|e| crate::error::Error::from(e).context(from))?;
    let data = data.strip_prefix('\u{feff}').unwrap_or(&data);
    let lines = data.lines().filter(|line| !line.is_empty());
    Ok(lines.map(String::from).collect())
}

/// Fails if a selection does not go together with the rest.
pub fn check(src: &Location, cfg: &Config) -> Result<()> {
    let Some(selection) = Selection::new(&cfg.options)? else {
        return Ok(());
    };
    if cfg.options.delete {
        misuse!("--delete does not go together with --files-from");
    }
    if cfg.two_way {
        misuse!("--two-way does not go together with --files-from");
    }
    if matches!(src, Location::Web(url) if !url.starts_with("ftp:")) {
        misuse!("--files-from does not work with web servers");
    }
    if selection.paths.iter().map(|p| p.len() + 4).sum::<usize>() > MOST {
        misuse!("the list of files is too long");
    }
    Ok(())
}

impl Selection {
    pub fn new(options: &Options) -> Result<Option<Self>> {
        let Some(files) = &options.files else {
            return Ok(None);
        };
        let mut all = BTreeSet::new();
        for file in files {
            let path = match cfg!(windows) {
                true => file.replace('\\', "/"),
                false => file.clone(),
            };
            let parts = path.split('/').filter(|part| !matches!(*part, "" | "."));
            let path = parts.collect::<Vec<_>>().join("/");
            if !path.is_empty() && join_safe(Path::new(""), &path).is_err() {
                return Err(err!("not a path below the source: {file}").of(ErrorKind::Usage));
            }
            all.insert(path);
        }
        let is_inside = |path: &String| {
            !path.is_empty() && all.contains("")
                || path
                    .match_indices('/')
                    .any(|(at, _)| all.contains(&path[..at]))
        };
        let paths = all.iter().filter(|path| !is_inside(path));
        Ok(Some(Self {
            paths: paths.cloned().collect(),
        }))
    }

    pub fn paths(&self) -> impl Iterator<Item = &String> {
        self.paths.iter()
    }

    /// The path that something belongs to.
    pub fn find(&self, rel: &str) -> Option<&str> {
        let rel = rel.trim_end_matches('/');
        let ends = rel.match_indices('/').map(|(at, _)| at);
        let mut names = [0].into_iter().chain(ends).chain([rel.len()]);
        names.find_map(|end| self.paths.get(&rel[..end]).map(String::as_str))
    }

    /// Whether one of the paths is below a directory.
    pub fn is_below(&self, dir: &str) -> bool {
        let start = format!("{dir}/");
        let next = self.paths.range(start.clone()..).next();
        next.is_some_and(|path| path.starts_with(&start))
    }

    /// Those that none of `found` belongs to.
    pub fn missing(&self, found: &BTreeSet<String>) -> Vec<String> {
        let paths = self.paths.iter().filter(|path| !path.is_empty());
        paths.filter(|p| !found.contains(*p)).cloned().collect()
    }
}

/// The error for a path at which there is nothing.
pub fn nothing_there() -> crate::error::Error {
    err!("there is no such file or directory").of(ErrorKind::NotFound)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(files: &[&str]) -> Result<Selection> {
        let options = Options {
            files: Some(files.iter().map(|f| f.to_string()).collect()),
            ..Options::default()
        };
        Ok(Selection::new(&options)?.unwrap())
    }

    #[test]
    fn finds_what_was_named() {
        let s = selection(&["/a/b", "./c", "c/d", "a-b/x", "a/b/", "é"]).unwrap();
        assert_eq!(s.paths().collect::<Vec<_>>(), ["a-b/x", "a/b", "c", "é"]);
        assert_eq!(s.find("a/b"), Some("a/b"));
        assert_eq!(s.find("a/b/c/"), Some("a/b"));
        assert_eq!(s.find("a/bc"), None);
        assert_eq!(s.find("a"), None);
        assert!(s.is_below("a") && s.is_below("a-b"));
        assert!(!s.is_below("a/b") && !s.is_below("c") && !s.is_below(""));
        let found = ["a/b", "c"].map(String::from).into();
        assert_eq!(s.missing(&found), ["a-b/x", "é"]);

        let all = selection(&["a", "."]).unwrap();
        assert_eq!(all.paths().collect::<Vec<_>>(), [""]);
        assert_eq!(all.find("x/y"), Some(""));
        assert!(all.missing(&BTreeSet::new()).is_empty());
        assert_eq!(selection(&[]).unwrap().find("x"), None);
        assert!(selection(&["a/../b"]).is_err());
    }
}
