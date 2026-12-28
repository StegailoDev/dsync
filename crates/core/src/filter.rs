//! Which files are left alone: by path, and by time.

use crate::error::{Context, Result};
use crate::meta::{Meta, system_time_ns};
use crate::proto::{FileTime, Options};
use regex_lite::Regex;

/// What the user does not want to have copied. Whatever it is at the
/// destination, it is not deleted there either.
#[derive(Clone, Debug, Default)]
pub struct Filter {
    globs: Vec<Glob>,
    regexes: Vec<Regex>,
    /// Nanoseconds since the Unix epoch. Files from this time on are copied.
    since: Option<i64>,
    /// Files from this time on are not.
    before: Option<i64>,
    time: FileTime,
    /// Whoever deletes needs to know which files there are but are not copied.
    pub lists_ignored: bool,
}

/// `*` matches within one path component, `**` matches across components, `?`
/// matches one character, a trailing `/` matches directories only, and a pattern
/// without `/` matches the entry's name at any depth.
#[derive(Clone, Debug)]
struct Glob {
    pattern: String,
    dir_only: bool,
    /// Matches the path, not the name.
    anchored: bool,
}

impl Filter {
    pub fn new(options: &Options) -> Result<Self> {
        let globs = options.excludes.iter().filter(|p| !p.is_empty()).map(|p| {
            let path = p.trim_end_matches('/');
            Glob {
                pattern: path.trim_start_matches('/').to_string(),
                dir_only: p.ends_with('/'),
                anchored: path.contains('/'),
            }
        });
        let regexes = options.exclude_regexes.iter().map(|r| regex(r));
        Ok(Self {
            globs: globs.collect(),
            regexes: regexes.collect::<Result<_>>()?,
            since: options.since.map(system_time_ns),
            before: options.before.map(system_time_ns),
            time: options.time,
            lists_ignored: options.delete,
        })
    }

    /// Whether something and all that is in it is left alone because of its path.
    /// Whoever lists the files asks before going into a directory.
    pub fn excludes(&self, rel: &str, is_dir: bool) -> bool {
        let name = rel.rsplit('/').next().unwrap_or(rel);
        let glob = self.globs.iter().any(|g| {
            let text = if g.anchored { rel } else { name };
            (!g.dir_only || is_dir) && glob(g.pattern.as_bytes(), text.as_bytes())
        });
        // So that `^build/` finds the directory, not only every file in it.
        let dir = || format!("{rel}/");
        glob || self
            .regexes
            .iter()
            .any(|r| r.is_match(rel) || is_dir && r.is_match(&dir()))
    }

    /// The same for something whose directories nobody has asked about.
    pub fn excludes_below(&self, rel: &str) -> bool {
        let path = rel.trim_end_matches('/');
        let mut dirs = path.match_indices('/').map(|(at, _)| &path[..at]);
        dirs.any(|dir| self.excludes(dir, true)) || self.excludes(path, rel.ends_with('/'))
    }

    pub fn has_times(&self) -> bool {
        self.since.is_some() || self.before.is_some()
    }

    /// Whether the time of a file is right.
    pub fn wants(&self, meta: &Meta) -> bool {
        let created = match meta.btime {
            0 => meta.mtime,
            btime => btime,
        };
        self.wants_time(match self.time {
            FileTime::Either => meta.mtime.max(created),
            FileTime::Modified => meta.mtime,
            FileTime::Created => created,
        })
    }

    /// The same for one that only has this time. At a destination, files were
    /// created when they were copied, which says nothing.
    pub fn wants_time(&self, time: i64) -> bool {
        self.since.is_none_or(|since| time >= since)
            && self.before.is_none_or(|before| time < before)
    }

    /// Whether everything older than this is too old.
    pub fn is_too_old(&self, time: i64) -> bool {
        self.since.is_some_and(|since| time < since)
    }

    /// Whether files in a directory may be left alone.
    pub fn is_empty(&self) -> bool {
        self.globs.is_empty() && self.regexes.is_empty() && !self.has_times()
    }
}

pub fn regex(pattern: &str) -> Result<Regex> {
    Regex::new(pattern).with_ctx(|| format!("not a regular expression: {pattern}"))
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
    use crate::meta::ns_to_system_time;

    #[test]
    fn paths() {
        let excludes = ["*.tmp", "build/", "docs/**/draft?.md"];
        let options = Options {
            excludes: excludes.map(String::from).to_vec(),
            exclude_regexes: vec![r"^logs?/".into(), r"-\d{4}\.csv$".into()],
            ..Options::default()
        };
        let filter = Filter::new(&options).unwrap();
        for (path, is_dir, expected) in [
            ("a/b/c.tmp", false, true),
            ("a/b/c.tmpx", false, false),
            ("x/build", true, true),
            ("x/build", false, false),
            ("docs/a/b/draft1.md", false, true),
            ("docs/draft2.md", false, true),
            ("docs/a/draft10.md", false, false),
            ("log", true, true),
            ("log", false, false),
            ("a/logs", true, false),
            ("a/b-2026.csv", false, true),
            ("a/b-226.csv", false, false),
        ] {
            assert_eq!(filter.excludes(path, is_dir), expected, "{path}");
        }
        assert!(filter.excludes_below("logs/a/b"));
        assert!(filter.excludes_below("x/build/"));
        assert!(!filter.excludes_below("x/build"));
        let options = Options {
            exclude_regexes: vec!["(".into()],
            ..Options::default()
        };
        assert!(Filter::new(&options).is_err());
    }

    #[test]
    fn times() {
        let wants = |since: Option<i64>, before: Option<i64>, time, mtime, btime| {
            let options = Options {
                since: since.map(ns_to_system_time),
                before: before.map(ns_to_system_time),
                time,
                ..Options::default()
            };
            let meta = Meta {
                mtime,
                btime,
                ..Meta::default()
            };
            Filter::new(&options).unwrap().wants(&meta)
        };
        use FileTime::*;
        // Not if it was created or modified since then.
        assert!(wants(None, Some(100), Either, 99, 98));
        assert!(!wants(None, Some(100), Either, 100, 98));
        assert!(!wants(None, Some(100), Either, 50, 100));
        assert!(wants(None, Some(100), Modified, 50, 100));
        assert!(!wants(None, Some(100), Created, 50, 100));
        // Only if it was.
        assert!(wants(Some(100), None, Either, 50, 100));
        assert!(wants(Some(100), None, Either, 100, 50));
        assert!(!wants(Some(100), None, Either, 99, 99));
        assert!(!wants(Some(100), None, Modified, 50, 100));
        // Not every file tells when it was created.
        assert!(wants(Some(100), Some(200), Created, 100, 0));
        assert!(!wants(Some(100), Some(200), Either, 200, 0));
    }
}
