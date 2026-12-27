//! What two places in S3 had in common after they were last synchronized, and
//! what to do about the differences since.

use super::known::name;
use crate::error::Result;
use crate::partial::Temp;
use crate::session::{Prefer, cache_dir};
use crate::wire::{Dec, Frame};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

const MAGIC: &[u8] = b"DSYNCPR1";

/// The `ETag`s of an object on both sides.
pub type Tags = [String; 2];

pub struct Pair {
    path: PathBuf,
    /// The sides are stored in the same order whichever comes first.
    swapped: bool,
    /// Pairs of objects with the same contents, by path.
    pub synced: HashMap<String, Tags>,
}

impl Pair {
    pub fn load(places: [&str; 2]) -> Self {
        let swapped = places[0] > places[1];
        let mut sorted = places;
        sorted.sort();
        let path = cache_dir().join("pairs").join(name(&sorted.join("\n")));
        let synced = fs::read(&path).ok().and_then(|data| decode(&data).ok());
        let mut pair = Self {
            path,
            swapped,
            synced: synced.unwrap_or_default(),
        };
        pair.swap();
        pair
    }

    fn swap(&mut self) {
        if self.swapped {
            self.synced.values_mut().for_each(|tags| tags.reverse());
        }
    }

    pub fn save(mut self) -> Result<()> {
        self.swap();
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        let temp = Temp::new(&self.path)?;
        temp.file().write_all(&encode(&self.synced))?;
        temp.install(&self.path)
    }
}

fn encode(synced: &HashMap<String, Tags>) -> Vec<u8> {
    let mut f = Frame::new(0);
    f.raw(MAGIC).var(synced.len() as u64);
    for (path, [a, b]) in synced {
        f.str(path).str(a).str(b);
    }
    std::mem::take(f.vec_mut())
}

fn decode(data: &[u8]) -> Result<HashMap<String, Tags>> {
    // In front is what every frame has.
    let start = data.windows(MAGIC.len()).position(|w| w == MAGIC);
    let start = start.ok_or_else(|| crate::err!("another format"))?;
    let mut d = Dec::new(&data[start + MAGIC.len()..]);
    let mut synced = HashMap::new();
    for _ in 0..d.var()? {
        let path = d.str()?.to_string();
        synced.insert(path, [d.str()?.to_string(), d.str()?.to_string()]);
    }
    Ok(synced)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    /// Both sides are the same, or are meant to differ.
    Nothing,
    /// From this side to the other one.
    Copy(usize),
    /// On this side.
    Delete(usize),
    /// Whether the contents differ has to be found out.
    Compare,
    /// Both sides have changed.
    Conflict,
}

/// How differences are treated.
#[derive(Clone, Copy, Debug, Default)]
pub struct Rules {
    pub two_way: bool,
    pub delete: bool,
    pub ignore_existing: bool,
    pub prefer: Option<Prefer>,
}

impl Rules {
    /// What to do about a path, from the `ETag`s of what there is.
    pub fn action(&self, now: [Option<&str>; 2], last: Option<&Tags>) -> Action {
        let unchanged = |side: usize| last.is_some_and(|l| now[side] == Some(&l[side][..]));
        match now {
            [Some(_), Some(_)] if unchanged(0) && unchanged(1) => Action::Nothing,
            [Some(_), Some(_)] if self.ignore_existing => Action::Nothing,
            [Some(_), Some(_)] => Action::Compare,
            // It was on both sides, so it has been deleted on one of them. If it
            // has changed since, the change counts more.
            [Some(_), None] if self.two_way && unchanged(0) => Action::Delete(0),
            [None, Some(_)] if self.two_way && unchanged(1) => Action::Delete(1),
            [Some(_), None] => Action::Copy(0),
            [None, Some(_)] if self.two_way => Action::Copy(1),
            [None, Some(_)] if self.delete => Action::Delete(1),
            [None, _] => Action::Nothing,
        }
    }

    /// What to do about objects with different contents.
    pub fn different(&self, now: [&str; 2], last: Option<&Tags>, modified: [i64; 2]) -> Action {
        if !self.two_way {
            return Action::Copy(0);
        }
        if let Some(last) = last {
            if now[0] == last[0] {
                return Action::Copy(1);
            }
            if now[1] == last[1] {
                return Action::Copy(0);
            }
        }
        match self.prefer {
            None => Action::Conflict,
            Some(Prefer::Src) => Action::Copy(0),
            Some(Prefer::Dst) => Action::Copy(1),
            Some(Prefer::Newer) if modified[0] == modified[1] => Action::Conflict,
            Some(Prefer::Newer) => Action::Copy(usize::from(modified[1] > modified[0])),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Action::*;
    use super::*;

    #[test]
    fn stores_pairs() {
        let mut synced = HashMap::new();
        synced.insert("я/1".to_string(), ["a".to_string(), "b-2".to_string()]);
        assert_eq!(decode(&encode(&synced)).unwrap(), synced);
        assert!(decode(b"nothing").is_err());
    }

    #[test]
    fn one_way() {
        let last = ["a".to_string(), "b".to_string()];
        let rules = Rules::default();
        assert_eq!(rules.action([Some("a"), None], Some(&last)), Copy(0));
        assert_eq!(rules.action([None, Some("b")], Some(&last)), Nothing);
        assert_eq!(rules.action([Some("a"), Some("b")], Some(&last)), Nothing);
        assert_eq!(rules.action([Some("a"), Some("c")], Some(&last)), Compare);
        assert_eq!(rules.different(["a", "c"], Some(&last), [0, 1]), Copy(0));
        let rules = Rules {
            delete: true,
            ignore_existing: true,
            ..rules
        };
        assert_eq!(rules.action([None, Some("b")], None), Delete(1));
        assert_eq!(rules.action([Some("a"), Some("c")], None), Nothing);
    }

    #[test]
    fn two_way() {
        let last = ["a".to_string(), "b".to_string()];
        let last = Some(&last);
        let rules = Rules {
            two_way: true,
            ..Rules::default()
        };
        // New on one side.
        assert_eq!(rules.action([Some("a"), None], None), Copy(0));
        assert_eq!(rules.action([None, Some("b")], None), Copy(1));
        // Deleted on the other side, and changed on this one.
        assert_eq!(rules.action([Some("a"), None], last), Delete(0));
        assert_eq!(rules.action([None, Some("b")], last), Delete(1));
        assert_eq!(rules.action([Some("a2"), None], last), Copy(0));
        assert_eq!(rules.action([None, Some("b2")], last), Copy(1));
        // Changed on one side, on both, and never seen before.
        assert_eq!(rules.action([Some("a2"), Some("b")], last), Compare);
        assert_eq!(rules.different(["a2", "b"], last, [0, 9]), Copy(0));
        assert_eq!(rules.different(["a", "b2"], last, [9, 0]), Copy(1));
        assert_eq!(rules.different(["a2", "b2"], last, [0, 9]), Conflict);
        assert_eq!(rules.different(["a", "b"], None, [0, 9]), Conflict);
        let prefer = |prefer| Rules {
            prefer: Some(prefer),
            ..rules
        };
        let newer = prefer(Prefer::Newer);
        assert_eq!(newer.different(["a2", "b2"], last, [0, 9]), Copy(1));
        assert_eq!(newer.different(["a2", "b2"], last, [5, 5]), Conflict);
        let src = prefer(Prefer::Src);
        assert_eq!(src.different(["a2", "b2"], last, [0, 9]), Copy(0));
    }
}
