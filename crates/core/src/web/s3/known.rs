//! What is known about objects, kept between runs.
//!
//! All of it can also be asked from the storage, except for the hashes of
//! parts. So it does not matter if a file is lost.

use super::Known;
use crate::error::Result;
use crate::meta::Meta;
use crate::partial::{Lock, Temp, is_in_use, lock, open_locked};
use crate::session::cache_dir;
use crate::wire::{Dec, Frame, hex};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: &[u8] = b"DSYNCS32";

pub struct Cache {
    path: PathBuf,
    /// By key, with the `ETag`.
    entries: HashMap<String, (String, Known)>,
    changed: bool,
}

/// Name for a file that belongs to something.
pub fn name(what: &str) -> String {
    hex(&blake3::hash(what.as_bytes()).as_bytes()[..16])
}

impl Cache {
    /// `scope` is what the listing is about.
    pub fn load(scope: &str) -> Self {
        let path = cache_dir().join("s3").join(name(scope));
        let entries = fs::read(&path).ok().and_then(|data| decode(&data).ok());
        Self {
            path,
            entries: entries.unwrap_or_default(),
            changed: false,
        }
    }

    pub fn get(&self, key: &str, etag: &str) -> Option<&Known> {
        let (known, value) = self.entries.get(key)?;
        (known == etag && !etag.is_empty()).then_some(value)
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.keys()
    }

    pub fn put(&mut self, key: &str, etag: &str, known: Known) {
        self.changed = true;
        self.entries.insert(key.into(), (etag.into(), known));
    }

    /// Forgets what is no longer there.
    pub fn retain(&mut self, exists: impl Fn(&str) -> bool) {
        let before = self.entries.len();
        self.entries.retain(|key, _| exists(key));
        self.changed |= self.entries.len() != before;
    }

    pub fn save(&self) -> Result<()> {
        if !self.changed {
            return Ok(());
        }
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        let temp = Temp::new(&self.path)?;
        temp.file().write_all(&encode(&self.entries))?;
        temp.install(&self.path)
    }
}

fn encode(entries: &HashMap<String, (String, Known)>) -> Vec<u8> {
    let mut f = Frame::new(0);
    f.raw(MAGIC).var(entries.len() as u64);
    for (key, (etag, known)) in entries {
        f.str(key).str(etag);
        f.u8(known.meta.is_some().into());
        if let Some(meta) = &known.meta {
            f.i64(meta.mtime).i64(meta.btime).var(meta.mode.into());
            f.var(meta.attributes.map_or(0, |a| u64::from(a) + 1));
        }
        f.bytes(known.hash.as_ref().map_or(&[], |h| &h[..]));
        f.var(known.parts.len() as u64);
        for part in &known.parts {
            f.raw(part);
        }
        f.str(&known.blocks);
    }
    std::mem::take(f.vec_mut())
}

fn decode(data: &[u8]) -> Result<HashMap<String, (String, Known)>> {
    // In front is what every frame has.
    let start = data.windows(MAGIC.len()).position(|w| w == MAGIC);
    let start = start.ok_or_else(|| crate::err!("another format"))?;
    let mut d = Dec::new(&data[start + MAGIC.len()..]);
    let mut entries = HashMap::new();
    for _ in 0..d.var()? {
        let (key, etag) = (d.str()?.to_string(), d.str()?.to_string());
        let mut known = Known::default();
        if d.u8()? == 1 {
            known.meta = Some(Meta {
                mtime: d.i64()?,
                btime: d.i64()?,
                mode: d.var()? as u32,
                attributes: d.var()?.checked_sub(1).map(|a| a as u32),
            });
        }
        known.hash = d.bytes()?.try_into().ok();
        for _ in 0..d.var()? {
            known.parts.push(d.hash32()?);
        }
        known.blocks = d.str()?.to_string();
        entries.insert(key, (etag, known));
    }
    Ok(entries)
}

/// An upload in parts that was started. Remembered so that it can go on after
/// an interruption, and so that it can be found if it does not.
pub struct Started {
    path: PathBuf,
    /// Locked, and open as long as someone works on the upload.
    file: Option<File>,
    /// `BUCKET/KEY`
    place: String,
    pub upload: Option<(String, [u8; 32])>,
}

impl Started {
    pub fn load(bucket: &str, key: &str) -> Self {
        let place = format!("{bucket}/{key}");
        let path = uploads().join(name(&place));
        // Someone else may be at work on it. Then this one is not remembered.
        let file = open_locked(&path, false).ok();
        let record = file.as_ref().and_then(|file| Record::read(file).ok()?);
        Self {
            path,
            file,
            place,
            upload: record.map(|r| (r.id, r.hash)),
        }
    }

    pub fn save(&mut self, id: &str, hash: [u8; 32]) -> Result<()> {
        fs::create_dir_all(uploads())?;
        let mut file = match self.file.take() {
            Some(file) => file,
            None => match open_locked(&self.path, true) {
                Err(e) if is_in_use(&e) => return Ok(()),
                file => file?,
            },
        };
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        // Versions before 0.6 only know the second line.
        file.write_all(format!("{}\n{} {id}", self.place, hex(&hash)).as_bytes())?;
        self.file = Some(file);
        self.upload = Some((id.into(), hash));
        Ok(())
    }

    pub fn forget(&mut self) {
        self.upload = None;
        if let Some(file) = self.file.take() {
            forget(file, &self.path);
        }
    }
}

fn uploads() -> PathBuf {
    cache_dir().join("uploads")
}

/// Deletes a file that is locked.
fn forget(file: File, path: &Path) {
    // Windows deletes only closed files.
    let mut file = Some(file);
    if cfg!(windows) {
        file = None;
    }
    let _ = fs::remove_file(path);
    drop(file);
}

/// What is remembered of an upload.
pub struct Record {
    /// `None` if a version before 0.6 has started it.
    pub place: Option<String>,
    pub id: String,
    hash: [u8; 32],
}

impl Record {
    fn read(mut file: &File) -> Result<Option<Self>> {
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        Ok(Self::parse(&text))
    }

    fn parse(text: &str) -> Option<Self> {
        let (place, line) = match text.rsplit_once('\n') {
            Some((place, line)) => (Some(place.to_string()), line),
            None => (None, text),
        };
        let (hash, id) = line.split_once(' ')?;
        Some(Self {
            place,
            id: id.to_string(),
            hash: crate::wire::unhex(hash).ok()?.try_into().ok()?,
        })
    }
}

/// The record of an upload that nobody works on any more. It stays locked.
pub struct Dead {
    pub record: Record,
    file: File,
    path: PathBuf,
}

impl Dead {
    pub fn forget(self) {
        forget(self.file, &self.path);
    }
}

/// All records of uploads that were interrupted.
pub fn interrupted() -> Vec<Dead> {
    let Ok(files) = fs::read_dir(uploads()) else {
        return Vec::new();
    };
    let dead = files.flatten().filter_map(|item| {
        let path = item.path();
        let file = open_locked(&path, false).ok()?;
        let record = Record::read(&file).ok()??;
        let is_certain = lock(&file) == Lock::Ours;
        is_certain.then_some(Dead { record, file, path })
    });
    dead.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_everything() {
        let known = Known {
            meta: Some(Meta {
                mtime: -1,
                btime: 0,
                mode: 0o600,
                attributes: Some(0),
            }),
            hash: Some([1; 32]),
            parts: vec![[2; 32], [3; 32]],
            blocks: "1AAAA".into(),
        };
        let mut entries = HashMap::new();
        entries.insert("a".to_string(), ("x".to_string(), known));
        entries.insert("b".to_string(), ("y".to_string(), Known::default()));
        assert_eq!(decode(&encode(&entries)).unwrap(), entries);
        assert!(decode(b"nothing").is_err());
    }

    #[test]
    fn records_of_uploads() {
        let hash = "07".repeat(32);
        let new = Record::parse(&format!("aws b/a b\nc\n{hash} id")).unwrap();
        assert_eq!(new.place.as_deref(), Some("aws b/a b\nc"));
        assert_eq!((new.id.as_str(), new.hash), ("id", [7; 32]));
        let old = Record::parse(&format!("{hash} id")).unwrap();
        assert!(old.place.is_none() && old.id == "id");
        assert!(Record::parse("aws b/x").is_none());
    }
}
