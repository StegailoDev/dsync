//! Checksums that others publish for their files.

use crate::chunk::read_full;
use crate::error::Result;
use crate::wire::{hex, unhex};
use crate::{ErrorKind, bail, err};
use md5::Digest as _;
use std::io::Read;

/// The checksum a file should have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Digest {
    algorithm: Algorithm,
    value: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Algorithm {
    Md5,
    Sha1,
    Sha256,
    Sha512,
    Blake3,
}

enum Hasher {
    Md5(md5::Md5),
    Ring(ring::digest::Context),
    Blake3(Box<blake3::Hasher>),
}

impl Digest {
    /// Reads `sha256:HEX` and the like. The name may be left out where the
    /// length tells it.
    pub fn parse(s: &str) -> Result<Self> {
        let (name, value) = match s.split_once([':', '=']) {
            Some((name, value)) => (Some(name), value),
            None => (None, s),
        };
        let expected = "expected md5, sha1, sha256, sha512 or blake3, then : and the hex digits";
        let value = unhex(value).map_err(|_| err!("{expected}"))?;
        let name = name.map(|n| n.to_ascii_lowercase().replace('-', ""));
        let algorithm = match (name.as_deref(), value.len()) {
            (Some("md5") | None, 16) => Algorithm::Md5,
            (Some("sha1") | None, 20) => Algorithm::Sha1,
            (Some("sha256") | None, 32) => Algorithm::Sha256,
            (Some("sha512") | None, 64) => Algorithm::Sha512,
            (Some("blake3"), 32) => Algorithm::Blake3,
            _ => bail!("{expected}"),
        };
        Ok(Self { algorithm, value })
    }

    pub fn blake3(value: [u8; 32]) -> Self {
        Self {
            algorithm: Algorithm::Blake3,
            value: value.to_vec(),
        }
    }

    /// Fails if the contents have another checksum.
    pub fn check(&self, mut contents: impl Read) -> Result<()> {
        let mut hasher = match self.algorithm {
            Algorithm::Md5 => Hasher::Md5(md5::Md5::new()),
            Algorithm::Sha1 => ring_hasher(&ring::digest::SHA1_FOR_LEGACY_USE_ONLY),
            Algorithm::Sha256 => ring_hasher(&ring::digest::SHA256),
            Algorithm::Sha512 => ring_hasher(&ring::digest::SHA512),
            Algorithm::Blake3 => Hasher::Blake3(Box::default()),
        };
        let mut buf = vec![0; 1 << 20];
        loop {
            let n = read_full(&mut contents, &mut buf)?;
            if n == 0 {
                break;
            }
            match &mut hasher {
                Hasher::Md5(h) => h.update(&buf[..n]),
                Hasher::Ring(h) => h.update(&buf[..n]),
                Hasher::Blake3(h) => {
                    h.update(&buf[..n]);
                }
            }
        }
        let value = match hasher {
            Hasher::Md5(h) => h.finalize().to_vec(),
            Hasher::Ring(h) => h.finish().as_ref().to_vec(),
            Hasher::Blake3(h) => h.finalize().as_bytes().to_vec(),
        };
        if value != self.value {
            return Err(err!(
                "the checksum is {}, expected {}",
                hex(&value),
                hex(&self.value)
            )
            .of(ErrorKind::Corrupt));
        }
        Ok(())
    }
}

/// For the `Content-MD5` header.
pub fn md5_base64(data: &[u8]) -> String {
    super::http::base64(&md5::Md5::digest(data))
}

fn ring_hasher(algorithm: &'static ring::digest::Algorithm) -> Hasher {
    Hasher::Ring(ring::digest::Context::new(algorithm))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_the_usual_ones() {
        for good in [
            "md5:900150983cd24fb0d6963f7d28e17f72",
            "a9993e364706816aba3e25717850c26c9cd0d89d",
            "SHA-256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "sha512=ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
            "blake3:6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85",
        ] {
            let digest = Digest::parse(good).unwrap();
            digest.check(&b"abc"[..]).unwrap();
            assert!(digest.check(&b"abd"[..]).is_err());
        }
        for bad in ["sha256:00", "crc32:00000000", "zz"] {
            assert!(Digest::parse(bad).is_err(), "{bad}");
        }
    }
}
