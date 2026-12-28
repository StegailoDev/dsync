//! What is known about objects, kept between runs.
//!
//! All of it can also be asked from the storage, except for the hashes of
//! parts. So it does not matter if a file is lost.

use super::Known;
use crate::error::Result;
use crate::meta::Meta;
use crate::partial::Temp;
use crate::session::cache_dir;
use crate::wire::{Dec, Frame, hex};
use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::PathBuf;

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
/// an interruption.
pub struct Started {
    path: PathBuf,
    pub upload: Option<(String, [u8; 32])>,
}

impl Started {
    pub fn load(bucket: &str, key: &str) -> Self {
        let file = name(&format!("{bucket}/{key}"));
        let path = cache_dir().join("uploads").join(file);
        let read = || {
            let text = fs::read_to_string(&path).ok()?;
            let (hash, id) = text.split_once(' ')?;
            let hash = crate::wire::unhex(hash).ok()?.try_into().ok()?;
            Some((id.to_string(), hash))
        };
        let upload = read();
        Self { path, upload }
    }

    pub fn save(&mut self, id: &str, hash: [u8; 32]) -> Result<()> {
        if let Some(dir) = self.path.parent() {
            fs::create_dir_all(dir)?;
        }
        fs::write(&self.path, format!("{} {id}", hex(&hash)))?;
        self.upload = Some((id.into(), hash));
        Ok(())
    }

    pub fn forget(&mut self) {
        if self.upload.take().is_some() {
            let _ = fs::remove_file(&self.path);
        }
    }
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
}
