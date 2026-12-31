//! A client for plain FTP.

use super::fetch::{Item, Pool};
use super::http::{Client, SILENCE, Url, decode, parse_compact};
use super::s3::split_target;
use super::source::{Failure, Source};
use super::tree::{Remote, Tree};
use crate::error::{Context, Error, Result};
use crate::meta::{self, Meta};
use crate::select::{self, Selection};
use crate::session::Config;
use crate::stats::Stats;
use crate::tasks;
use crate::{ErrorKind, bail, err, misuse};
use bytes::{Bytes, BytesMut};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, SystemTime};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

/// Questions sent at once.
const BATCH: usize = 50;
/// How long a server may take to notice that nobody wants the rest.
const ABORT: Duration = Duration::from_secs(5);

/// A control connection, logged in.
pub struct Ftp {
    control: BufReader<TcpStream>,
    /// Where relative paths start.
    home: String,
    epsv: bool,
    mlsd: bool,
}

/// The last line of an answer.
struct Reply {
    code: u16,
    text: String,
}

impl Reply {
    fn is_good(&self) -> bool {
        (100..400).contains(&self.code)
    }

    fn error(&self) -> Error {
        let e = err!("the server answered {} {}", self.code, self.text);
        match self.code {
            530 => e
                .of(ErrorKind::Authentication)
                .hint("it wants a valid login: --user NAME:PASSWORD"),
            550 => e.of(ErrorKind::NotFound),
            _ => e,
        }
    }

    fn check(self) -> Result<Self> {
        match self.is_good() {
            true => Ok(self),
            false => Err(self.error()),
        }
    }
}

/// Something in a directory.
struct Entry {
    name: String,
    is_dir: bool,
    size: u64,
    mtime: Option<i64>,
}

impl Ftp {
    pub async fn connect(client: &Client, url: &Url) -> Result<Self> {
        let login = async {
            let stream = client.tcp(&url.host, url.port).await?;
            let mut ftp = Self {
                control: BufReader::new(stream),
                home: String::new(),
                epsv: true,
                mlsd: true,
            };
            ftp.reply().await?.check()?;
            let anonymous = ("anonymous".to_string(), "dsync@".to_string());
            let (name, password) = url.user.clone().unwrap_or(anonymous);
            let reply = ftp.command(&format!("USER {name}")).await?.check()?;
            if reply.code == 331 {
                ftp.command(&format!("PASS {password}")).await?.check()?;
            }
            ftp.send("TYPE I\r\nOPTS UTF8 ON\r\nPWD\r\n").await?;
            ftp.reply().await?.check()?;
            ftp.reply().await?;
            let pwd = ftp.reply().await?;
            // 257 "/home/me" is the current directory
            let home = pwd.text.split('"').nth(1).unwrap_or("/");
            ftp.home = home.trim_end_matches('/').to_string();
            Ok(ftp)
        };
        tokio::time::timeout(SILENCE, login)
            .await
            .map_err(|_| err!("timed out"))
            .and_then(|r| r)
            .with_ctx(|| format!("cannot connect to {}", url.authority()))
            .map_err(|e| match e.parts() {
                (msg, ErrorKind::Other, hint) => {
                    let e = Error::new(msg).of(ErrorKind::Connection);
                    hint.into_iter().fold(e, Error::hint)
                }
                (msg, kind, hint) => hint.into_iter().fold(Error::new(msg).of(kind), Error::hint),
            })
    }

    /// The path a URL means on the server.
    fn path(&self, url: &Url) -> String {
        let path = decode(url.path.strip_prefix('/').unwrap_or(&url.path));
        match path.starts_with('/') {
            true => path,
            false => format!("{}/{path}", self.home),
        }
    }

    async fn send(&mut self, lines: &str) -> Result<()> {
        self.control.get_mut().write_all(lines.as_bytes()).await?;
        Ok(())
    }

    async fn command(&mut self, line: &str) -> Result<Reply> {
        self.send(&command(line)?).await?;
        self.reply().await
    }

    async fn reply(&mut self) -> Result<Reply> {
        let mut first = None;
        loop {
            let mut line = Vec::new();
            let read = self.control.read_until(b'\n', &mut line);
            let n = tokio::time::timeout(SILENCE, read)
                .await
                .map_err(|_| err!("the server does not answer"))??;
            if n == 0 {
                bail!("the server closed the connection");
            }
            let line = String::from_utf8_lossy(&line).trim_end().to_string();
            let code = line.get(..3).and_then(|c| c.parse::<u16>().ok());
            // 123-The first of several lines, the last one is 123 with a space.
            let more = line.as_bytes().get(3) == Some(&b'-');
            match (code, first) {
                (Some(code), None) if more => first = Some(code),
                (Some(code), None) => return Ok(reply(code, &line)),
                (Some(code), Some(f)) if code == f && !more => return Ok(reply(code, &line)),
                (None, None) => bail!("this is not an FTP server"),
                _ => {}
            }
        }
    }

    /// Opens a connection for data and sends commands that make use of it.
    async fn data(&mut self, commands: &[String]) -> Result<TcpStream, Failure> {
        let port = self.passive().await.map_err(Failure::Connection)?;
        let peer = self.control.get_ref().peer_addr();
        let mut address = peer.map_err(|e| Failure::Connection(e.into()))?;
        address.set_port(port);
        let connect = tokio::time::timeout(SILENCE, TcpStream::connect(address));
        let lines = commands
            .iter()
            .map(|c| command(c))
            .collect::<Result<String>>();
        self.send(&lines.map_err(Failure::File)?)
            .await
            .map_err(Failure::Connection)?;
        let stream = connect
            .await
            .map_err(|_| Failure::Connection(err!("timed out")))?
            .map_err(|e| Failure::Connection(e.into()))?;
        for _ in commands {
            let reply = self.reply().await.map_err(Failure::Connection)?;
            if !reply.is_good() {
                let e = reply.error();
                return Err(match reply.code {
                    400..500 | 530 => Failure::Connection(e),
                    _ => Failure::File(e),
                });
            }
        }
        Ok(stream)
    }

    async fn passive(&mut self) -> Result<u16> {
        if self.epsv {
            let reply = self.command("EPSV").await?;
            // 229 Entering Extended Passive Mode (|||6446|)
            let port = reply.text.split('|').nth(3).and_then(|p| p.parse().ok());
            if let Some(port) = port.filter(|_| reply.code == 229) {
                return Ok(port);
            }
            self.epsv = false;
        }
        let reply = self.command("PASV").await?.check()?;
        // 227 Entering Passive Mode (192,168,1,2,25,46). Behind NAT, the address
        // is often wrong.
        let numbers = reply.text.rsplit('(').next().unwrap_or_default();
        let mut last = numbers.split(')').next().unwrap_or_default().rsplit(',');
        let mut next = || last.next().and_then(|n| n.trim().parse::<u8>().ok());
        match (next(), next()) {
            (Some(low), Some(high)) => Ok(u16::from_be_bytes([high, low])),
            _ => Err(reply.error()),
        }
    }

    pub async fn open(&mut self, path: &str, from: u64, len: u64) -> Result<Data, Failure> {
        let mut commands = vec![format!("RETR {path}")];
        if from > 0 {
            commands.insert(0, format!("REST {from}"));
        }
        let stream = self.data(&commands).await?;
        Ok(Data { stream, left: len })
    }

    /// The data connection was closed. Returns whether this one is still good.
    pub async fn finish(&mut self) -> bool {
        let reply = tokio::time::timeout(ABORT, self.reply()).await;
        // An error usually tells that the data connection was closed early.
        matches!(reply, Ok(Ok(reply)) if reply.code != 421)
    }

    async fn list(&mut self, path: &str) -> Result<Vec<Entry>> {
        self.command(&format!("CWD {path}/")).await?.check()?;
        if self.mlsd {
            match self.lines("MLSD").await {
                Ok(lines) => return Ok(lines.iter().filter_map(|l| mlsd_entry(l)).collect()),
                Err(Failure::Connection(e)) => return Err(e),
                Err(Failure::File(_)) => self.mlsd = false,
            }
        }
        let lines = match self.lines("LIST -a").await {
            Ok(lines) => lines,
            Err(Failure::Connection(e) | Failure::File(e)) => return Err(e),
        };
        let mut entries: Vec<_> = lines.iter().filter_map(|l| list_entry(l)).collect();
        // The dates in lists are not exact and in an unknown time zone.
        for batch in entries.chunks_mut(BATCH) {
            let ask = batch.iter().map(|e| command(&format!("MDTM {}", e.name)));
            let ask = ask.collect::<Result<String>>()?;
            self.send(&ask).await?;
            for entry in batch {
                let reply = self.reply().await?;
                entry.mtime = Some(&reply)
                    .filter(|r| r.code == 213)
                    .and_then(|r| parse_compact(&r.text));
            }
        }
        Ok(entries)
    }

    async fn lines(&mut self, command: &str) -> Result<Vec<String>, Failure> {
        let stream = self.data(&[command.to_string()]).await?;
        let mut data = Data {
            stream,
            left: 256 << 20,
        };
        let mut all = Vec::new();
        let next = |data: Result<Option<Bytes>>| data.map_err(Failure::Connection);
        while let Some(piece) = next(data.next().await)? {
            all.extend_from_slice(&piece);
        }
        drop(data);
        let reply = self.reply().await.map_err(Failure::Connection)?;
        if !reply.is_good() {
            return Err(Failure::Connection(reply.error()));
        }
        let text = String::from_utf8_lossy(&all);
        Ok(text.lines().map(str::to_string).collect())
    }

    /// Size and time of a file, `None` if it is none.
    pub async fn stat(&mut self, path: &str) -> Result<Option<(u64, Option<i64>)>> {
        let ask = [format!("SIZE {path}"), format!("MDTM {path}")];
        let ask = ask.iter().map(|c| command(c)).collect::<Result<String>>()?;
        self.send(&ask).await?;
        let (size, time) = (self.reply().await?, self.reply().await?);
        if size.code != 213 {
            return Ok(None);
        }
        let size = size.text.trim().parse()?;
        Ok(Some((size, parse_compact(&time.text))))
    }
}

fn reply(code: u16, line: &str) -> Reply {
    let text = line.get(4..).unwrap_or_default().to_string();
    Reply { code, text }
}

/// Names come from users and servers, and must not be able to add commands.
fn command(line: &str) -> Result<String> {
    if line.contains(['\r', '\n', '\0']) {
        bail!("line breaks in names are not supported");
    }
    Ok(format!("{line}\r\n"))
}

pub struct Data {
    stream: TcpStream,
    left: u64,
}

impl Data {
    /// `None` after what was asked for.
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        if self.left == 0 {
            return Ok(None);
        }
        let mut buf = BytesMut::with_capacity(256 << 10);
        let n = tokio::time::timeout(SILENCE, self.stream.read_buf(&mut buf))
            .await
            .map_err(|_| err!("no data for {} s", SILENCE.as_secs()))??;
        if n == 0 {
            return Ok(None);
        }
        // The server does not know where to stop.
        buf.truncate(self.left.min(n as u64) as usize);
        self.left -= buf.len() as u64;
        Ok(Some(buf.freeze()))
    }
}

/// `type=file;size=1024;modify=20240131120000; name`
fn mlsd_entry(line: &str) -> Option<Entry> {
    let (facts, name) = line.split_once(' ')?;
    let fact = |key: &str| {
        facts.split(';').find_map(|f| {
            let (k, v) = f.split_once('=')?;
            k.eq_ignore_ascii_case(key).then_some(v)
        })
    };
    let kind = fact("type")?.to_ascii_lowercase();
    let is_dir = kind == "dir";
    (is_dir || kind == "file").then(|| Entry {
        name: name.to_string(),
        is_dir,
        size: fact("size").and_then(|s| s.parse().ok()).unwrap_or(0),
        mtime: fact("modify").and_then(parse_compact),
    })
}

/// `-rw-r--r-- 1 me us 1024 Jan 31 12:00 name` or `01-31-24 12:00PM 1024 name`
fn list_entry(line: &str) -> Option<Entry> {
    let unix = line.starts_with(['-', 'd']);
    let mut rest = line;
    let mut fields = Vec::new();
    for _ in 0..if unix { 8 } else { 3 } {
        let (field, after) = rest.trim_start().split_once(' ')?;
        fields.push(field);
        rest = after;
    }
    let (is_dir, size) = match unix {
        true => (line.starts_with('d'), fields[4]),
        false => (fields[2] == "<DIR>", fields[2]),
    };
    if !unix && !line.starts_with(|c: char| c.is_ascii_digit()) {
        return None;
    }
    let name = if unix { rest } else { rest.trim_start() };
    let size = if is_dir { 0 } else { size.parse().ok()? };
    (!name.is_empty() && name != "." && name != "..").then(|| Entry {
        name: name.to_string(),
        is_dir,
        size,
        mtime: None,
    })
}

/// Downloads a file or a directory.
pub async fn download(url: &Url, dst: &str, cfg: &Config, stats: &Arc<Stats>) -> Result<usize> {
    let client = Client::default();
    let mut ftp = Ftp::connect(&client, url).await?;
    let trailing = url.path.ends_with('/');
    let path = ftp.path(url).trim_end_matches('/').to_string();
    let source = Source::ftp(client, url.clone());
    let pool = Pool::new(source, stats.clone(), cfg, false);
    // In these, the path is what the server calls it.
    let at = |path: String| Url {
        path,
        ..url.clone()
    };
    let meta = |mtime: Option<i64>| Meta {
        mtime: mtime.unwrap_or_else(|| meta::system_time_ns(SystemTime::now())),
        ..Meta::default()
    };
    let remote = |rel: String, path: String, size: u64, mtime: Option<i64>| Remote {
        rel,
        size,
        meta: meta(mtime),
        precision: mtime.map_or(0, |_| 1_000_000_000),
        url: at(path),
        validator: None,
        digest: None,
        key: None,
        late: false,
        known: None,
    };
    let count = cfg.requests(super::CONNECTIONS);
    let single = match trailing {
        true => None,
        false => ftp.stat(&path).await?,
    };
    let selection = Selection::new(&cfg.options)?;
    if selection.is_some() && single.is_some() {
        misuse!("--files-from needs a directory as the source");
    }
    let name = path.rsplit('/').next().unwrap_or_default().to_string();
    if let Some((size, mtime)) = single {
        let target = PathBuf::from(if dst.is_empty() { "." } else { dst });
        let (target, name) = split_target(dst, target, &name)?;
        // Other files in the directory have nothing to do with this one.
        let mut only = cfg.clone();
        only.options.delete = false;
        only.options.excludes.clear();
        only.options.exclude_regexes.clear();
        let mut tree = Tree::new(&target, &only, stats.clone(), pool.clone())?;
        let mut file = remote(name, path, size, mtime);
        file.digest = cfg.digest.clone();
        tree.file(file);
        stats.list_done.store(true, Relaxed);
        pool.close();
        pool.source().reuse(ftp);
        pool.run(count.min(Pool::useful(size)), None).await?;
        tree.finish(true);
        return Ok(pool.peak());
    }

    let root = PathBuf::from(if dst.is_empty() { "." } else { dst });
    let mut tree = Tree::new(&root, cfg, stats.clone(), pool.clone())?;
    let loading = {
        let pool = pool.clone();
        tasks::spawn(async move { pool.run(count, None).await })
    };
    let mut listed = true;
    let mut dirs = vec![(path.clone(), String::new())];
    if !trailing && !name.is_empty() && selection.is_none() {
        dirs[0].1 = name.clone();
    }
    let mut first = true;
    let mut found = BTreeSet::new();
    while let Some((dir, rel)) = dirs.pop() {
        let entries = match ftp.list(&dir).await {
            Ok(entries) => entries,
            Err(e) if first => {
                loading.abort();
                return Err(e).with_ctx(|| format!("cannot read {}", url.path));
            }
            Err(e) => {
                let text = format!("cannot read directory {rel}: {e}");
                stats.fail_as(&cfg.events, &rel, &e, &text);
                listed = false;
                if ftp.command("NOOP").await.is_err() {
                    let Source::Ftp { client, .. } = pool.source() else {
                        break;
                    };
                    match Ftp::connect(client, url).await {
                        Ok(again) => ftp = again,
                        Err(_) => break,
                    }
                }
                continue;
            }
        };
        if first && !rel.is_empty() {
            tree.dir(&rel, None);
        }
        first = false;
        let below = |parent: &str, name: &str| match parent {
            "" => name.to_string(),
            _ => format!("{parent}/{name}"),
        };
        tokio::task::block_in_place(|| {
            for entry in entries {
                let rel = below(&rel, &entry.name);
                let path = format!("{dir}/{}", entry.name);
                if let Some(selection) = &selection {
                    let of = selection.find(&rel);
                    if of.is_none() && !(entry.is_dir && selection.is_below(&rel)) {
                        continue;
                    }
                    found.extend(of.map(String::from));
                }
                if tree.is_excluded(&rel, entry.is_dir) {
                    continue;
                }
                if entry.is_dir {
                    tree.dir(&rel, entry.mtime.map(|t| meta(Some(t))));
                    dirs.push((path, rel));
                } else {
                    tree.file(remote(rel, path, entry.size, entry.mtime));
                }
            }
        });
    }
    for path in selection.iter().flat_map(|s| s.missing(&found)) {
        stats.fail(&cfg.events, &path, &select::nothing_there());
    }
    stats.list_done.store(true, Relaxed);
    pool.source().reuse(ftp);
    pool.close();
    loading.await??;
    tree.finish(listed);
    Ok(pool.peak())
}

/// Used by [`Source`].
pub async fn open(ftp: &mut Ftp, item: &Item, from: u64, to: u64) -> Result<Data, Failure> {
    ftp.open(&item.url.path, from, to - from).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists() {
        let e = mlsd_entry("Type=file;Size=12;Modify=19941106084937.123; a b; c").unwrap();
        assert_eq!((e.name.as_str(), e.size, e.is_dir), ("a b; c", 12, false));
        assert_eq!(e.mtime, Some(784_111_777_000_000_000));
        assert!(mlsd_entry("type=cdir; .").is_none());
        let e = list_entry("drwxr-xr-x   2 1000  1000     4096 Jan 31 12:00 my  dir").unwrap();
        assert_eq!((e.name.as_str(), e.is_dir), ("my  dir", true));
        let e = list_entry("-rw-r--r-- 1 me us 5000000000 Jan 31  2023  x").unwrap();
        assert_eq!((e.name.as_str(), e.size), (" x", 5_000_000_000));
        let e = list_entry("01-31-24  12:00PM       <DIR>          a b").unwrap();
        assert_eq!((e.name.as_str(), e.is_dir), ("a b", true));
        for other in ["total 12", "lrwxrwxrwx 1 a b 3 Jan 1 00:00 x -> y", ""] {
            assert!(list_entry(other).is_none(), "{other}");
        }
        assert!(command("DELE a\r\nDELE b").is_err());
    }
}
