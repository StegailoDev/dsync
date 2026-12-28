//! What both sides had in common, and what to do about the differences since.

use super::index::Sig;
use crate::error::Result;
use crate::partial::Temp;
use crate::proto::Kind;
use crate::session::{Prefer, cache_dir};
use crate::wire::{Dec, Frame};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

const MAGIC: &[u8] = b"DSYNCWT1";

/// The same entry as it is on each side.
pub type Both = [Sig; 2];

/// What is the same on both sides, by path.
pub struct Synced {
    path: PathBuf,
    /// The sides are stored in the same order whichever comes first.
    swapped: bool,
    pub entries: HashMap<String, Both>,
}

impl Synced {
    pub fn load(places: [&str; 2]) -> Self {
        let swapped = places[0] > places[1];
        let mut sorted = places;
        sorted.sort();
        let name = crate::web::cache_name(&sorted.join("\n"));
        let path = cache_dir().join("watch").join(name);
        let entries = fs::read(&path).ok().and_then(|data| decode(&data).ok());
        let mut entries = entries.unwrap_or_default();
        if swapped {
            entries.values_mut().for_each(|both| both.reverse());
        }
        Self {
            path,
            swapped,
            entries,
        }
    }

    pub fn save(&self) -> Result<()> {
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        let temp = Temp::new(&self.path)?;
        temp.file()
            .write_all(&encode(&self.entries, self.swapped))?;
        temp.install(&self.path)
    }
}

pub fn encode_sig(sig: &Sig, f: &mut Frame) {
    f.u8(sig.kind as u8).var(u64::from(sig.mode));
    match sig.kind {
        Kind::File => f.var(sig.size).i64(sig.mtime),
        Kind::Dir | Kind::Ignored => f,
        Kind::Symlink => f.str(&sig.link),
    };
}

pub fn decode_sig(d: &mut Dec<'_>) -> Result<Sig> {
    let mut sig = Sig {
        kind: Kind::from_u8(d.u8()?)?,
        mode: d.var()? as u32,
        size: 0,
        mtime: 0,
        link: String::new(),
    };
    match sig.kind {
        Kind::File => (sig.size, sig.mtime) = (d.var()?, d.i64()?),
        Kind::Dir | Kind::Ignored => {}
        Kind::Symlink => sig.link = d.str()?.to_string(),
    }
    Ok(sig)
}

fn encode(entries: &HashMap<String, Both>, swapped: bool) -> Vec<u8> {
    let mut f = Frame::with_capacity(0, entries.len() * 64);
    f.raw(MAGIC).var(entries.len() as u64);
    for (path, both) in entries {
        f.str(path);
        encode_sig(&both[usize::from(swapped)], &mut f);
        encode_sig(&both[usize::from(!swapped)], &mut f);
    }
    // Without what every frame starts with.
    std::mem::take(f.vec_mut()).split_off(5)
}

fn decode(data: &[u8]) -> Result<HashMap<String, Both>> {
    let mut d = Dec::new(data);
    if d.raw(MAGIC.len())? != MAGIC {
        crate::bail!("another format");
    }
    let mut entries = HashMap::new();
    for _ in 0..d.var()? {
        let path = d.str()?.to_string();
        entries.insert(path, [decode_sig(&mut d)?, decode_sig(&mut d)?]);
    }
    Ok(entries)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Nothing,
    /// Gone from both sides.
    Forget,
    /// Both sides are the same.
    Same,
    /// From this side to the other one.
    Copy(usize),
    /// On this side.
    Delete(usize),
    /// Files of the same size, which may have the same contents.
    Compare,
    /// Both sides have changed.
    Conflict,
}

/// How differences are treated.
#[derive(Clone, Copy, Debug)]
pub struct Rules {
    pub two_way: bool,
    pub delete: bool,
    pub prefer: Option<Prefer>,
    /// Which side is the source.
    pub src: usize,
}

impl Rules {
    pub fn action(&self, now: [Option<&Sig>; 2], last: Option<&Both>) -> Action {
        if !self.two_way {
            return self.one_way(now, last);
        }
        let unchanged = |side: usize| last.is_some_and(|l| now[side] == Some(&l[side]));
        match now {
            [None, None] => Action::Forget,
            [Some(a), Some(b)] => match (unchanged(0), unchanged(1)) {
                (true, true) => Action::Nothing,
                (true, false) if last.is_some() => Action::Copy(1),
                (false, true) if last.is_some() => Action::Copy(0),
                _ if a.same_as(b) => Action::Same,
                _ if a.kind == Kind::File && b.kind == Kind::File && a.size == b.size => {
                    Action::Compare
                }
                _ => Action::Conflict,
            },
            // It was on both sides, so it has been deleted on one of them. If it
            // has changed since, the change counts more.
            [Some(_), None] if unchanged(0) => Action::Delete(0),
            [None, Some(_)] if unchanged(1) => Action::Delete(1),
            [Some(_), None] => Action::Copy(0),
            [None, Some(_)] => Action::Copy(1),
        }
    }

    /// The same as copying again and again.
    fn one_way(&self, now: [Option<&Sig>; 2], last: Option<&Both>) -> Action {
        let (src, dst) = (self.src, 1 - self.src);
        match (now[src], now[dst]) {
            (None, None) => Action::Forget,
            (Some(a), Some(b)) => match last {
                Some(l) if l[src] == *a && l[dst] == *b => Action::Nothing,
                // Its permissions may have changed.
                Some(l) if l[src] != *a => Action::Copy(src),
                _ if a.same_as(b) => Action::Same,
                _ => Action::Copy(src),
            },
            (Some(_), None) => Action::Copy(src),
            (None, Some(_)) if self.delete => Action::Delete(dst),
            (None, Some(_)) => Action::Nothing,
        }
    }

    /// Which side wins if both have changed.
    pub fn winner(&self, now: [&Sig; 2]) -> Option<usize> {
        match self.prefer? {
            Prefer::Src => Some(self.src),
            Prefer::Dst => Some(1 - self.src),
            Prefer::Newer if now[0].mtime == now[1].mtime => None,
            // Only files have one that means something.
            Prefer::Newer if now.iter().any(|s| s.kind != Kind::File) => None,
            Prefer::Newer => Some(usize::from(now[1].mtime > now[0].mtime)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Action::*;
    use super::*;

    fn file(size: u64, mtime: i64) -> Sig {
        Sig {
            kind: Kind::File,
            size,
            mtime,
            mode: 0o644,
            link: String::new(),
        }
    }

    #[test]
    fn stores_entries() {
        let link = Sig {
            kind: Kind::Symlink,
            link: "../ы".into(),
            ..file(0, 0)
        };
        let mut entries = HashMap::new();
        entries.insert("я/1".to_string(), [file(5, -7), file(5, 8)]);
        entries.insert("l".to_string(), [link.clone(), link]);
        assert_eq!(decode(&encode(&entries, false)).unwrap(), entries);
        let swapped = decode(&encode(&entries, true)).unwrap();
        assert_eq!(swapped["я/1"], [file(5, 8), file(5, -7)]);
        assert!(decode(b"nothing at all").is_err());
    }

    #[test]
    fn two_way() {
        let rules = Rules {
            two_way: true,
            delete: false,
            prefer: None,
            src: 0,
        };
        let (a, b) = (file(1, 1_000_000), file(1, 1_000_100));
        let last = [a.clone(), b.clone()];
        let last = Some(&last);
        let new = file(2, 9_000_000);
        let act = |a: Option<&Sig>, b: Option<&Sig>, last| rules.action([a, b], last);
        assert_eq!(act(Some(&a), Some(&b), last), Nothing);
        assert_eq!(act(Some(&a), Some(&b), None), Same);
        assert_eq!(act(Some(&new), Some(&b), last), Copy(0));
        assert_eq!(act(Some(&a), Some(&new), last), Copy(1));
        assert_eq!(act(Some(&new), None, last), Copy(0));
        assert_eq!(act(None, Some(&new), last), Copy(1));
        assert_eq!(act(None, Some(&b), last), Delete(1));
        assert_eq!(act(Some(&a), None, last), Delete(0));
        assert_eq!(act(Some(&a), None, None), Copy(0));
        assert_eq!(act(None, None, last), Forget);
        assert_eq!(act(Some(&new), Some(&file(3, 1)), last), Conflict);
        assert_eq!(act(Some(&new), Some(&file(2, 1)), last), Compare);
        assert_eq!(act(Some(&new), Some(&new), last), Same);
        let newer = Rules {
            prefer: Some(Prefer::Newer),
            ..rules
        };
        assert_eq!(newer.winner([&a, &new]), Some(1));
        assert_eq!(newer.winner([&a, &a]), None);
        assert_eq!(rules.winner([&a, &new]), None);
        let src = Rules {
            prefer: Some(Prefer::Src),
            src: 1,
            ..rules
        };
        assert_eq!(src.winner([&new, &a]), Some(1));
    }

    #[test]
    fn one_way() {
        let rules = Rules {
            two_way: false,
            delete: false,
            prefer: None,
            src: 1,
        };
        let (a, b) = (file(1, 1_000_000), file(1, 1_000_100));
        let last = [a.clone(), b.clone()];
        let last = Some(&last);
        let new = file(2, 9_000_000);
        assert_eq!(rules.action([Some(&a), Some(&b)], last), Nothing);
        assert_eq!(rules.action([Some(&new), Some(&b)], last), Copy(1));
        assert_eq!(rules.action([Some(&a), Some(&new)], None), Copy(1));
        assert_eq!(rules.action([None, Some(&b)], last), Copy(1));
        assert_eq!(rules.action([Some(&a), None], last), Nothing);
        let rules = Rules {
            delete: true,
            ..rules
        };
        assert_eq!(rules.action([Some(&a), None], None), Delete(0));
    }
}
