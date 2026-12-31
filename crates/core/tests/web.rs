//! Downloads from a small web server that can misbehave.

use dsync::{Config, ErrorKind, Event, Events, Report};
use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dsync-web-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn arg(&self, rel: &str) -> String {
        format!("{}/{rel}", self.0.display())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn noise(len: usize) -> Vec<u8> {
    let mut x = 7u64;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

struct Site {
    data: Vec<u8>,
    ranges: bool,
    /// The header `Authorization` must have this value.
    login: Option<&'static str>,
    /// Does not tell how long the file is.
    chunked: bool,
    etag: Mutex<String>,
    /// More connections than this get a 503.
    limit: usize,
    /// Every connection breaks after this many bytes.
    breaks_after: usize,
    /// The connection with this number stops sending after a while.
    stalls: usize,
    /// Pause after every 64 KiB.
    pause: Duration,
    /// Closes the connection after every answer.
    closes: bool,
    open: AtomicUsize,
    total: AtomicUsize,
    peak: AtomicUsize,
    sent: AtomicUsize,
}

impl Site {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data,
            ranges: true,
            login: None,
            chunked: false,
            etag: Mutex::new("\"one\"".into()),
            limit: usize::MAX,
            breaks_after: usize::MAX,
            stalls: usize::MAX,
            pause: Duration::ZERO,
            closes: false,
            open: AtomicUsize::new(0),
            total: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            sent: AtomicUsize::new(0),
        }
    }

    fn start(self) -> (Arc<Self>, String) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/files/big%20file.bin?key=1",
            listener.local_addr().unwrap()
        );
        let site = Arc::new(self);
        let server = site.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let site = server.clone();
                std::thread::spawn(move || {
                    let number = site.total.fetch_add(1, SeqCst);
                    let open = site.open.fetch_add(1, SeqCst) + 1;
                    site.peak.fetch_max(open, SeqCst);
                    let _ = site.serve(stream, number, open);
                    site.open.fetch_sub(1, SeqCst);
                });
            }
        });
        (site, url)
    }

    fn serve(&self, stream: TcpStream, number: usize, open: usize) -> std::io::Result<()> {
        let mut out = stream.try_clone()?;
        let mut lines = BufReader::new(stream).lines();
        let mut budget = self.breaks_after;
        loop {
            let Some(first) = lines.next() else {
                return Ok(());
            };
            let first = first?;
            let mut headers = HashMap::new();
            for line in lines.by_ref() {
                let line = line?;
                let Some((name, value)) = line.split_once(": ") else {
                    break;
                };
                headers.insert(name.to_ascii_lowercase(), value.to_string());
            }
            if open > self.limit {
                write!(out, "HTTP/1.1 503 Busy\r\ncontent-length: 0\r\n\r\n")?;
                continue;
            }
            if self.login.is_some() && headers.get("authorization").map(|v| &v[..]) != self.login {
                write!(out, "HTTP/1.1 401 No\r\ncontent-length: 0\r\n\r\n")?;
                continue;
            }
            let etag = self.etag.lock().unwrap().clone();
            let size = self.data.len();
            let mut dates = String::new();
            if self.closes {
                dates += "connection: close\r\n";
            }
            dates += &format!(
                "etag: {etag}\r\nlast-modified: Sun, 06 Nov 1994 08:49:37 GMT\r\naccept-ranges: bytes\r\n"
            );
            if first.contains("/redirect ") {
                write!(
                    out,
                    "HTTP/1.1 302 Found\r\nlocation: /files/moved.bin\r\ncontent-length: 0\r\n\r\n"
                )?;
                continue;
            }
            if first.contains("/missing ") {
                write!(out, "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n")?;
                continue;
            }
            let range = headers
                .get("range")
                .filter(|_| self.ranges && headers.get("if-range").is_none_or(|e| *e == etag));
            let (from, to) = match range {
                Some(_) if size == 0 => {
                    write!(out, "HTTP/1.1 416 No\r\ncontent-length: 0\r\n\r\n")?;
                    continue;
                }
                Some(range) => {
                    let (from, to) = range
                        .strip_prefix("bytes=")
                        .unwrap()
                        .split_once('-')
                        .unwrap();
                    let from: usize = from.parse().unwrap();
                    let to = to.parse().map_or(size, |to: usize| to + 1).min(size);
                    dates += &format!("content-range: bytes {from}-{}/{size}\r\n", to - 1);
                    (from, to)
                }
                None => (0, size),
            };
            let status = if range.is_some() {
                "206 Partial Content"
            } else {
                "200 OK"
            };
            if self.chunked {
                write!(
                    out,
                    "HTTP/1.1 {status}\r\n{dates}transfer-encoding: chunked\r\n\r\n"
                )?;
            } else {
                write!(
                    out,
                    "HTTP/1.1 {status}\r\n{dates}content-length: {}\r\n\r\n",
                    to - from
                )?;
            }
            for (i, piece) in self.data[from..to].chunks(64 << 10).enumerate() {
                if budget < piece.len() {
                    return Ok(());
                }
                if number == self.stalls && i == 4 {
                    std::thread::sleep(Duration::from_secs(20));
                }
                budget -= piece.len();
                if self.chunked {
                    write!(out, "{:x}\r\n", piece.len())?;
                }
                out.write_all(piece)?;
                if self.chunked {
                    write!(out, "\r\n")?;
                }
                self.sent.fetch_add(piece.len(), SeqCst);
                std::thread::sleep(self.pause);
            }
            if self.chunked {
                write!(out, "0\r\n\r\n")?;
            }
            if self.closes {
                return Ok(());
            }
        }
    }
}

fn config() -> (Config, Arc<Mutex<Vec<String>>>) {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = log.clone();
    let mut cfg = Config::default();
    cfg.events = Events::new(move |event| {
        if let Event::Warning(s) = event {
            sink.lock().unwrap().push(s.to_string());
        }
    });
    (cfg, log)
}

/// Downloads into `dir/` and compares.
#[track_caller]
fn fetch(site: &Site, url: &str, t: &TempDir, cfg: &Config) -> Report {
    let report = dsync::sync(url, &t.arg("in/"), cfg).unwrap();
    assert_eq!(report.errors(), 0);
    assert!(fs::read(t.arg("in/big file.bin")).unwrap() == site.data);
    assert_eq!(fs::read_dir(t.arg("in")).unwrap().count(), 1);
    report
}

#[test]
fn uses_several_connections_once() {
    let t = TempDir::new("several");
    let mut site = Site::new(noise((40 << 20) + 5));
    site.pause = Duration::from_millis(5);
    let (site, url) = site.start();
    let (cfg, _) = config();
    let r = fetch(&site, &url, &t, &cfg);
    assert_eq!(r.connections, 10);
    // Some may still be closing.
    assert!((10..20).contains(&site.peak.load(SeqCst)));
    assert_eq!(r.receiver.literal_bytes, site.data.len() as u64);
    let modified = fs::metadata(t.arg("in/big file.bin"))
        .unwrap()
        .modified()
        .unwrap();
    let since = modified.duration_since(std::time::UNIX_EPOCH).unwrap();
    assert_eq!(since.as_secs(), 784_111_777);
    // It is there already.
    let r = fetch(&site, &url, &t, &cfg);
    assert_eq!(
        (r.receiver.files_unchanged, r.receiver.literal_bytes),
        (1, 0)
    );
}

#[test]
fn survives_bad_servers() {
    let data = noise(24 << 20);
    let site = || Site::new(data.clone());
    let limited = Site {
        limit: 3,
        pause: Duration::from_millis(2),
        ..site()
    };
    let fragile = Site {
        breaks_after: 3 << 20,
        ..site()
    };
    let stalling = Site {
        stalls: 4,
        ..site()
    };
    let simple = Site {
        ranges: false,
        ..site()
    };
    let chunked = Site {
        chunked: true,
        ranges: false,
        ..site()
    };
    let closing = Site {
        closes: true,
        ..site()
    };
    let empty = Site::new(Vec::new());
    let all = [
        ("limited", limited),
        ("fragile", fragile),
        ("stalling", stalling),
        ("simple", simple),
        ("chunked", chunked),
        ("empty", empty),
        ("closing", closing),
    ];
    std::thread::scope(|s| {
        for (name, site) in all {
            s.spawn(move || {
                let t = TempDir::new(name);
                let (site, url) = site.start();
                let start = Instant::now();
                let r = fetch(&site, &url, &t, &config().0);
                assert_eq!(r.receiver.literal_bytes, site.data.len() as u64, "{name}");
                assert!(start.elapsed() < Duration::from_secs(12), "{name}");
            });
        }
    });
}

#[test]
fn continues_unless_the_file_changed() {
    let t = TempDir::new("continues");
    let site = Site {
        breaks_after: 5 << 19,
        ..Site::new(noise(32 << 20))
    };
    let (site, url) = site.start();
    let (mut cfg, _) = config();
    cfg.set("retries", "0").unwrap();
    cfg.set("connections", "4").unwrap();
    let mut last = 0;
    let mut attempts = 0;
    loop {
        attempts += 1;
        assert!(attempts < 30);
        let r = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap();
        assert!(r.receiver.matched_bytes >= last);
        last = r.receiver.matched_bytes;
        if r.errors() == 0 {
            break;
        }
    }
    assert!(last > 0 && attempts > 1);
    assert!(fs::read(t.arg("in/big file.bin")).unwrap() == site.data);

    // Another version of the file must not be mixed with the old one.
    fs::remove_file(t.arg("in/big file.bin")).unwrap();
    assert_eq!(dsync::sync(&url, &t.arg("in/"), &cfg).unwrap().errors(), 1);
    *site.etag.lock().unwrap() = "\"two\"".into();
    let r = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap();
    assert_eq!(r.receiver.matched_bytes, 0);
}

/// Nothing stays, neither after an error nor when it is cancelled.
#[test]
fn leaves_nothing_without_continuing() {
    let t = TempDir::new("leaves");
    let site = Site {
        breaks_after: 5 << 19,
        ..Site::new(noise(32 << 20))
    };
    let (_, url) = site.start();
    let (mut cfg, _) = config();
    cfg.set("retries", "0").unwrap();
    cfg.set("resume", "false").unwrap();
    let left = || fs::read_dir(t.arg("in")).map_or(0, |dir| dir.count());
    let r = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap();
    assert_eq!((r.errors(), left()), (1, 0));
    assert_eq!(r.failed[0].path, "big file.bin");
    assert_eq!(r.failed[0].kind, ErrorKind::Connection, "{:?}", r.failed);

    let slow = Site {
        pause: Duration::from_millis(20),
        ..Site::new(noise(32 << 20))
    };
    let (_, url) = slow.start();
    let cancel = cfg.cancel.clone();
    let to = t.arg("in/");
    let transfer = std::thread::spawn(move || dsync::sync(&url, &to, &cfg));
    while left() == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    std::thread::sleep(Duration::from_millis(300));
    cancel.cancel();
    let e = transfer.join().unwrap().unwrap_err();
    assert_eq!((e.kind(), left()), (ErrorKind::Cancelled, 0));
}

/// On every connection, and in place of what is in the URL.
#[test]
fn logs_in_to_web_servers() {
    let t = TempDir::new("web-login");
    for (option, value, wrong, header) in [
        ("user", "me:pass:word", "me:pass", "Basic bWU6cGFzczp3b3Jk"),
        ("bearer", "abc.def-1", "abc", "Bearer abc.def-1"),
    ] {
        let mut site = Site::new(noise(40 << 20));
        site.login = Some(header);
        site.pause = Duration::from_millis(5);
        let (site, url) = site.start();
        let url = url.replace("http://", "http://someone:else@");
        for value in [None, Some(wrong)] {
            let (mut cfg, _) = config();
            if let Some(value) = value {
                cfg.set(option, value).unwrap();
            }
            let e = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap_err();
            assert_eq!(e.kind(), ErrorKind::Authentication, "{e}");
            assert!(e.hint().unwrap().contains("--bearer"));
        }
        let (mut cfg, _) = config();
        cfg.set(option, value).unwrap();
        let shown = format!("{cfg:?}");
        assert!(!shown.contains("pass:word") && !shown.contains("abc.def"));
        site.peak.store(0, SeqCst);
        let r = fetch(&site, &url, &t, &cfg);
        assert_eq!(r.receiver.files_transferred, 1);
        assert!(site.peak.load(SeqCst) > 1);
        fs::remove_dir_all(t.arg("in")).unwrap();
    }
    let (mut cfg, _) = config();
    let e = cfg.set("user", "topsecret").unwrap_err();
    assert!(!e.to_string().contains("topsecret"), "{e}");
    cfg.set("bearer", "x").unwrap();
    for (place, hint) in [
        ("dsync://127.0.0.1:1/x", "--token"),
        ("s3://bucket/x", "--s3-access-key"),
        ("ftp://127.0.0.1:1/x", ""),
    ] {
        let e = dsync::sync(place, &t.arg("in"), &cfg).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Usage, "{e}");
        assert!(e.hint().unwrap_or_default().contains(hint), "{e:?}");
    }
}

#[test]
fn looks_at_the_time_of_a_link() {
    let t = TempDir::new("when");
    // From 1994.
    let (site, url) = Site::new(noise(1 << 20)).start();
    let (mut cfg, _) = config();
    cfg.set("since", "2000-01-01").unwrap();
    let r = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap();
    let counts = |r: &Report| (r.receiver.files_transferred, r.sender.files_ignored);
    assert_eq!(counts(&r), (0, 1));
    assert!(!fs::exists(t.arg("in/big file.bin")).unwrap());
    cfg.set("since", "1990-01-01").unwrap();
    assert_eq!(counts(&fetch(&site, &url, &t, &cfg)), (1, 0));
}

#[test]
fn names_checksums_and_errors() {
    let t = TempDir::new("names");
    let (site, url) = Site::new(noise(3 << 20)).start();
    let base = url.split("/files/").next().unwrap();
    let hash = blake3::hash(&site.data).to_hex();

    let (mut cfg, log) = config();
    cfg.set("digest", &format!("blake3:{hash}")).unwrap();
    let r = dsync::sync(&format!("{base}/redirect"), &t.arg("as.bin"), &cfg).unwrap();
    assert_eq!(r.errors(), 0);
    assert!(fs::read(t.arg("as.bin")).unwrap() == site.data);

    cfg.set("digest", &format!("blake3:{}", "00".repeat(32)))
        .unwrap();
    let r = dsync::sync(&url, &t.arg("bad.bin"), &cfg).unwrap();
    assert_eq!(r.errors(), 1);
    assert!(log.lock().unwrap()[0].contains("the checksum is"));
    assert_eq!(fs::read_dir(t.arg("")).unwrap().count(), 1);

    let e = dsync::sync(&format!("{base}/missing"), &t.arg(""), &config().0).unwrap_err();
    assert!(e.to_string().contains("404"), "{e}");
    assert_eq!(e.kind(), ErrorKind::NotFound);
    assert!(dsync::sync(&t.arg("as.bin"), &url, &config().0).is_err());
}

/// An FTP server with these files. It knows `MLSD` or only `LIST`.
struct FtpSite {
    files: Vec<(&'static str, Vec<u8>)>,
    mlsd: bool,
    /// How long it takes to check a password.
    login: Duration,
    /// More connections than this are refused.
    limit: usize,
    open: AtomicUsize,
}

impl FtpSite {
    fn start(self) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ftp://me:se%20cret@{}", listener.local_addr().unwrap());
        let site = Arc::new(self);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let site = site.clone();
                std::thread::spawn(move || {
                    let open = site.open.fetch_add(1, SeqCst) + 1;
                    let _ = site.serve(stream, open);
                    site.open.fetch_sub(1, SeqCst);
                });
            }
        });
        url
    }

    /// Lines for the entries of a directory.
    fn list(&self, dir: &str) -> String {
        let mut out = String::new();
        let mut dirs = std::collections::BTreeSet::new();
        for (path, data) in &self.files {
            let Some(rest) = path.strip_prefix(dir) else {
                continue;
            };
            match (rest.split_once('/'), self.mlsd) {
                (Some((sub, _)), _) => {
                    dirs.insert(sub);
                }
                (None, true) => {
                    out += &format!(
                        "type=file;size={};modify=20240102030405; {rest}\r\n",
                        data.len()
                    );
                }
                (None, false) => {
                    out += &format!("-rw-r--r-- 1 me us {} Jan 02 2024 {rest}\r\n", data.len());
                }
            }
        }
        for sub in dirs {
            out += &match self.mlsd {
                true => format!("type=dir;modify=20240102030405; {sub}\r\n"),
                false => format!("drwxr-xr-x 2 me us 4096 Jan 02 2024 {sub}\r\n"),
            };
        }
        out
    }

    fn serve(&self, stream: TcpStream, open: usize) -> std::io::Result<()> {
        let mut out = stream.try_clone()?;
        if open > self.limit {
            return write!(out, "421 Too many connections\r\n");
        }
        write!(out, "220-Hello\r\n220 there\r\n")?;
        let (mut dir, mut from) = (String::new(), 0);
        let mut data: Option<TcpListener> = None;
        for line in BufReader::new(stream).lines() {
            let line = line?;
            let (command, arg) = line.split_once(' ').unwrap_or((&line, ""));
            let path = match arg.strip_prefix('/') {
                Some(path) => path.to_string(),
                None => format!("{dir}{arg}"),
            };
            let file = self.files.iter().find(|(p, _)| *p == path).map(|(_, d)| d);
            match (command, file) {
                ("USER", _) => write!(out, "331 Password?\r\n")?,
                ("PASS", _) if arg != "se cret" => write!(out, "530 No\r\n")?,
                ("PWD", _) => write!(out, "257 \"/home\" is it\r\n")?,
                ("CWD", _) if self.files.iter().all(|(p, _)| !p.starts_with(&path)) => {
                    write!(out, "550 No\r\n")?;
                }
                ("CWD", _) => {
                    dir = path;
                    write!(out, "250 OK\r\n")?;
                }
                ("EPSV", _) if self.mlsd => {
                    let listener = TcpListener::bind("127.0.0.1:0")?;
                    write!(out, "229 Use (|||{}|)\r\n", listener.local_addr()?.port())?;
                    data = Some(listener);
                }
                ("PASV", _) => {
                    let listener = TcpListener::bind("127.0.0.1:0")?;
                    let port = listener.local_addr()?.port();
                    write!(out, "227 Use (10,0,0,1,{},{})\r\n", port >> 8, port & 255)?;
                    data = Some(listener);
                }
                ("REST", _) => {
                    from = arg.parse().unwrap();
                    write!(out, "350 OK\r\n")?;
                }
                ("SIZE", Some(d)) => write!(out, "213 {}\r\n", d.len())?,
                ("MDTM", Some(_)) => write!(out, "213 20240102030405\r\n")?,
                ("SIZE" | "MDTM" | "RETR", None) => write!(out, "550 No\r\n")?,
                ("MLSD", _) if self.mlsd => {
                    self.send(&mut out, &data, self.list(&dir).as_bytes())?
                }
                ("LIST", _) => self.send(&mut out, &data, self.list(&dir).as_bytes())?,
                ("RETR", Some(d)) => {
                    self.send(&mut out, &data, &d[std::mem::take(&mut from)..])?;
                }
                ("PASS", _) => {
                    std::thread::sleep(self.login);
                    write!(out, "200 OK\r\n")?;
                }
                ("TYPE" | "OPTS" | "NOOP", _) => write!(out, "200 OK\r\n")?,
                _ => write!(out, "502 What?\r\n")?,
            }
        }
        Ok(())
    }

    fn send(
        &self,
        out: &mut TcpStream,
        data: &Option<TcpListener>,
        bytes: &[u8],
    ) -> std::io::Result<()> {
        let (mut to, _) = data.as_ref().unwrap().accept()?;
        write!(out, "150 Here it is\r\n")?;
        let sent = to.write_all(bytes);
        drop(to);
        match sent {
            Ok(()) => write!(out, "226 Done\r\n"),
            Err(_) => write!(out, "426 Broken\r\n"),
        }
    }
}

#[test]
fn keeps_and_waits_when_loading_from_the_web() {
    let t = TempDir::new("web-backup");
    let data = noise(6 << 20);
    let (mut cfg, _) = config();
    cfg.set("backup-dir", "old").unwrap();
    cfg.set("bwlimit", "4M").unwrap();
    // In one piece and in several.
    for ranges in [false, true] {
        let mut site = Site::new(data.clone());
        site.ranges = ranges;
        let (_site, url) = site.start();
        fs::create_dir_all(t.arg("in")).unwrap();
        fs::write(t.arg("in/big file.bin"), "before").unwrap();
        let r = dsync::sync(&url, &t.arg("in/"), &cfg).unwrap();
        assert_eq!(r.errors(), 0);
        let time = r.elapsed.as_secs_f64();
        // What arrives last has arrived when its turn comes.
        assert!((1.0..5.0).contains(&time), "{time}");
        assert!(fs::read(t.arg("in/big file.bin")).unwrap() == data);
        assert_eq!(fs::read(t.arg("in/old/big file.bin")).unwrap(), b"before");
        fs::remove_dir_all(t.arg("in")).unwrap();
    }
    let url = FtpSite {
        files: vec![("home/pub/a", b"new".to_vec())],
        mlsd: true,
        login: Duration::ZERO,
        limit: 100,
        open: AtomicUsize::new(0),
    }
    .start();
    fs::create_dir_all(t.arg("dst")).unwrap();
    fs::write(t.arg("dst/a"), "before").unwrap();
    fs::write(t.arg("dst/b"), "gone").unwrap();
    cfg.set("delete", "true").unwrap();
    for _ in 0..2 {
        let r = dsync::sync(&format!("{url}/pub/"), &t.arg("dst"), &cfg).unwrap();
        assert_eq!(r.errors(), 0);
    }
    assert_eq!(fs::read(t.arg("dst/old/a")).unwrap(), b"before");
    assert_eq!(fs::read(t.arg("dst/old/b")).unwrap(), b"gone");
}

#[test]
fn copies_directories_from_ftp() {
    let big = noise(20 << 20);
    for (mlsd, limit) in [(true, 100), (false, 3)] {
        let t = TempDir::new(&format!("ftp-{mlsd}"));
        let url = FtpSite {
            files: vec![
                ("home/top.txt", b"top".to_vec()),
                ("home/pub/big one.bin", big.clone()),
                ("home/pub/empty", Vec::new()),
                ("home/pub/sub/deep/a b", b"deep".to_vec()),
                ("home/pub/sub/skip.tmp", b"skip".to_vec()),
            ],
            mlsd,
            login: Duration::ZERO,
            limit,
            open: AtomicUsize::new(0),
        }
        .start();
        let (mut cfg, _) = config();
        cfg.set("exclude", "*.tmp").unwrap();
        cfg.set("delete", "true").unwrap();
        fs::create_dir_all(t.arg("dst/old")).unwrap();
        for again in [false, true] {
            let r = dsync::sync(&format!("{url}/pub/"), &t.arg("dst"), &cfg).unwrap();
            assert_eq!(r.errors(), 0);
            assert_eq!(r.receiver.files_unchanged, if again { 3 } else { 0 });
        }
        assert!(fs::read(t.arg("dst/big one.bin")).unwrap() == big);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p| fs::metadata(t.arg(p)).unwrap().permissions().mode();
            assert!(mode("dst/big one.bin") & 0o600 == 0o600 && mode("dst/sub") & 0o700 == 0o700);
        }
        assert_eq!(fs::read(t.arg("dst/sub/deep/a b")).unwrap(), b"deep");
        assert_eq!(fs::read_dir(t.arg("dst")).unwrap().count(), 3);
        assert_eq!(fs::read_dir(t.arg("dst/sub")).unwrap().count(), 1);

        let one = |from: &str, to: &str| dsync::sync(&format!("{url}/{from}"), &t.arg(to), &cfg);
        assert_eq!(one("pub", "whole/").unwrap().receiver.files_transferred, 3);
        assert!(fs::read(t.arg("whole/pub/big one.bin")).unwrap() == big);
        assert_eq!(one("pub/big%20one.bin", "renamed").unwrap().errors(), 0);
        assert!(fs::read(t.arg("renamed")).unwrap() == big);
        assert_eq!(one("%2Fhome/top.txt", "whole/").unwrap().errors(), 0);
        assert_eq!(fs::read(t.arg("whole/top.txt")).unwrap(), b"top");
        assert_eq!(
            one("missing", "whole/").unwrap_err().kind(),
            ErrorKind::NotFound
        );
        let wrong = url.replace("se%20cret", "wrong");
        let e = dsync::sync(&wrong, &t.arg("whole/"), &cfg).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Authentication, "{e}");
        let mut login = cfg.clone();
        login.set("user", "me:se cret").unwrap();
        let r = dsync::sync(&format!("{wrong}/top.txt"), &t.arg("login/"), &login);
        assert_eq!(r.unwrap().receiver.files_transferred, 1);

        // Everything there is from January 2024.
        for (option, copied) in [("before", 3), ("since", 0)] {
            let mut cfg = cfg.clone();
            cfg.set(option, "2025-01-01").unwrap();
            let r = dsync::sync(&format!("{url}/pub/"), &t.arg(option), &cfg).unwrap();
            assert_eq!((r.receiver.files_transferred, r.errors()), (copied, 0));
            // Two are left out by name or time, or all four.
            assert_eq!(r.sender.files_ignored, 4 - copied, "{option}");
        }
    }
}

/// The first connection does it all while the others still log in.
#[test]
fn does_not_wait_for_ftp_logins() {
    let t = TempDir::new("login");
    let big = noise(20 << 20);
    let login = Duration::from_secs(2);
    let site = FtpSite {
        files: vec![("home/big", big.clone())],
        mlsd: true,
        login,
        limit: 100,
        open: AtomicUsize::new(0),
    };
    let started = std::time::Instant::now();
    let file = t.arg("big");
    dsync::sync(&format!("{}/big", site.start()), &file, &config().0).unwrap();
    let time = started.elapsed();
    assert!(time < 2 * login, "{time:?}");
    assert!(fs::read(file).unwrap() == big);
}

/// Needs a storage: a bucket in `DSYNC_TEST_S3`, like `s3://name`, and the usual
/// `AWS_*` variables.
#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn copies_to_and_from_s3() {
    let t = TempDir::new("s3");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let place = format!("{place}/dsync-test-{}", std::process::id());
    let mut big = noise(40 << 20);
    fs::create_dir_all(t.arg("src/sub/empty")).unwrap();
    fs::write(t.arg("src/big.bin"), &big).unwrap();
    fs::write(t.arg("src/sub/a b+&%41;я.txt"), "odd").unwrap();
    fs::write(t.arg("src/zero"), "").unwrap();
    let (mut cfg, _) = config();
    cfg.set("delete", "true").unwrap();
    let run = |from: &str, to: &str| {
        let r = dsync::sync(from, to, &cfg).unwrap();
        assert_eq!(r.errors(), 0);
        r.receiver
    };
    let (src, dst, remote) = (t.arg("src/"), t.arg("dst"), format!("{place}/"));
    assert_eq!(run(&src, &remote).files_transferred, 3);
    assert_eq!(run(&src, &remote).files_unchanged, 3);
    assert_eq!(run(&remote, &dst).files_transferred, 3);
    assert_eq!(run(&remote, &dst).files_unchanged, 3);
    assert!(fs::read(t.arg("dst/big.bin")).unwrap() == big);
    assert_eq!(fs::read(t.arg("dst/sub/a b+&%41;я.txt")).unwrap(), b"odd");
    assert!(fs::metadata(t.arg("dst/sub/empty")).unwrap().is_dir());

    // Only the part that has changed is sent.
    big[20 << 20] ^= 1;
    fs::write(t.arg("src/big.bin"), &big).unwrap();
    fs::remove_file(t.arg("src/zero")).unwrap();
    let r = run(&src, &remote);
    assert_eq!((r.literal_bytes, r.matched_bytes), (8 << 20, 32 << 20));
    assert_eq!(r.files_deleted, 1);
    let r = run(&remote, &dst);
    assert_eq!(r.files_deleted, 1);
    assert_eq!((r.literal_bytes, r.matched_bytes), (1 << 20, 39 << 20));
    assert!(fs::read(t.arg("dst/big.bin")).unwrap() == big);

    // What has moved is found, too. New files are deleted afterwards.
    big.splice(9_000_000..9_000_000, *b"inserted");
    fs::write(t.arg("src/big.bin"), &big).unwrap();
    fs::create_dir_all(t.arg("src/many")).unwrap();
    for i in 0..1700 {
        fs::write(t.arg("src/many/") + &i.to_string(), "small").unwrap();
    }
    let r = run(&src, &remote);
    assert!(
        (1..=3 << 23).contains(&r.literal_bytes),
        "{}",
        r.literal_bytes
    );
    let r = run(&remote, &dst);
    assert!(
        (1..=4 << 20).contains(&r.literal_bytes),
        "{}",
        r.literal_bytes
    );
    assert!(fs::read(t.arg("dst/big.bin")).unwrap() == big);
    fs::remove_dir_all(t.arg("src/many")).unwrap();
    assert!(run(&src, &remote).files_deleted >= 1700);

    fs::remove_dir_all(t.arg("src")).unwrap();
    fs::create_dir_all(t.arg("src")).unwrap();
    assert!(run(&src, &remote).files_deleted >= 2);
}

/// More objects than one answer lists, in an order that is easy to get wrong, and
/// files of all the sizes that are treated differently.
#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn keeps_track_of_many_objects() {
    let t = TempDir::new("s3-many");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let remote = format!("{place}/dsync-many-{}/", std::process::id());
    let data = noise(20 << 20);
    let mut count = 0;
    for dir in ["a", "a-b", "a.b", "a/b", "a b", "z", "я"] {
        fs::create_dir_all(t.arg("src/") + dir).unwrap();
        for i in 0..450 {
            fs::write(t.arg("src/") + dir + &format!("/{i}.txt"), i.to_string()).unwrap();
            count += 1;
        }
    }
    for size in [
        0,
        1,
        256 << 10,
        (256 << 10) + 1,
        3 << 20,
        16 << 20,
        20 << 20,
    ] {
        fs::write(t.arg("src/a.") + &size.to_string(), &data[..size]).unwrap();
        count += 1;
    }
    let run = |from: &str, to: &str, delete: bool| {
        let (mut cfg, _) = config();
        cfg.set("delete", &delete.to_string()).unwrap();
        let r = dsync::sync(from, to, &cfg).unwrap();
        assert_eq!(r.errors(), 0);
        let r = r.receiver;
        assert_eq!(r.files, r.files_transferred + r.files_unchanged);
        (r.files_transferred, r.files_unchanged, r.files_deleted)
    };
    let (src, dst) = (t.arg("src/"), t.arg("dst/"));
    assert_eq!(run(&src, &remote, false), (count, 0, 0));
    assert_eq!(run(&src, &remote, true), (0, count, 0));
    assert_eq!(run(&remote, &dst, false), (count, 0, 0));
    assert_eq!(run(&remote, &dst, true), (0, count, 0));
    for i in (0..450).step_by(50) {
        fs::remove_file(t.arg(&format!("src/a-b/{i}.txt"))).unwrap();
        fs::write(t.arg(&format!("src/a/{i}.new")), "new").unwrap();
    }
    assert_eq!(run(&src, &remote, true), (9, count - 9, 9));
    assert_eq!(run(&remote, &dst, true), (9, count - 9, 9));
    let other = remote.replace("-many-", "-many-copy-");
    assert_eq!(run(&remote, &other, false), (count, 0, 0));
    let again = t.arg("again/");
    assert_eq!(run(&other, &again, false), (count, 0, 0));
    for size in [
        0,
        1,
        256 << 10,
        (256 << 10) + 1,
        3 << 20,
        16 << 20,
        20 << 20,
    ] {
        let name = format!("a.{size}");
        assert!(fs::read(again.clone() + &name).unwrap() == data[..size]);
    }
    fs::remove_dir_all(&src).unwrap();
    fs::create_dir_all(&src).unwrap();
    for place in [&remote, &other] {
        assert_eq!(run(&src, place, true), (0, 0, count));
    }
}

/// With the times of the files, whether or not they are known already.
#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn lists_and_removes_files_in_s3() {
    let t = TempDir::new("s3-files");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let place = format!("{place}/dsync-files-{}", std::process::id());
    fs::create_dir_all(t.arg("src/sub/empty")).unwrap();
    let time = |i: u64| std::time::UNIX_EPOCH + Duration::from_secs(1_600_000_000 + i);
    let names = ["a &%41+b.tar", "b.tar", "sub/я.tar", "x.log"];
    for (i, name) in (0..).zip(names) {
        fs::write(t.arg("src/") + name, "x".repeat(i)).unwrap();
        let file = fs::File::options().append(true).open(t.arg("src/") + name);
        file.unwrap().set_modified(time(i as u64)).unwrap();
    }
    let (cfg, log) = config();
    // Not known from the upload, which is about another directory.
    dsync::sync(&t.arg("src"), &place, &cfg).unwrap();
    dsync::sync(&t.arg("src/"), &format!("{place}-other"), &cfg).unwrap();
    let copy = format!("{place}/src");
    for _ in 0..2 {
        let entries = dsync::list(&copy, &cfg).unwrap();
        assert_eq!(entries.len(), names.len());
        for (i, entry) in entries.iter().enumerate() {
            assert_eq!((&entry.path[..], entry.size), (names[i], i as u64));
            assert_eq!(entry.mtime, time(i as u64));
        }
    }
    let (mut some, _) = config();
    some.set("exclude", "sub/").unwrap();
    some.set("before", "2020-09-13T12:26:43Z").unwrap();
    let paths = |place: &str, cfg: &Config| -> Vec<String> {
        let entries = dsync::list(place, cfg).unwrap();
        entries.into_iter().map(|e| e.path).collect()
    };
    assert_eq!(paths(&copy, &some), names[..2]);

    some.set("dry-run", "true").unwrap();
    let r = dsync::remove(&copy, &names, &some).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (4, 0));
    let r = dsync::remove(&copy, &[names[0], names[2], "../x", ""], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (2, 2));
    assert_eq!(log.lock().unwrap().len(), 2);
    assert_eq!(paths(&copy, &cfg), [names[1], names[3]]);
    // Names that begin the same are another place.
    assert_eq!(paths(&format!("{place}-other"), &cfg), names);
    assert!(paths(&format!("{place}/none"), &cfg).is_empty());
    fs::remove_dir_all(t.arg("src")).unwrap();
    fs::create_dir_all(t.arg("src")).unwrap();
    let (mut delete, _) = config();
    delete.set("delete", "true").unwrap();
    for place in [&place, &format!("{place}-other")] {
        dsync::sync(&t.arg("src/"), place, &delete).unwrap();
        assert!(paths(place, &cfg).is_empty());
    }
}

/// Uploads that were interrupted, and those that must not be touched.
#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn removes_unfinished_uploads() {
    let t = TempDir::new("s3-clean");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let place = format!("{place}/dsync-clean-{}", std::process::id());
    let now = Duration::ZERO;
    fs::create_dir_all(t.arg("src")).unwrap();
    fs::write(t.arg("src/big"), noise(100 << 20)).unwrap();
    let clean = |cfg: &Config| dsync::clean(&place, now, cfg).unwrap();
    let interrupted = |resume: bool, change: &dyn Fn()| {
        let (mut cfg, _) = config();
        cfg.set("bwlimit", "30M").unwrap();
        cfg.set("resume", &resume.to_string()).unwrap();
        let cancel = cfg.cancel.clone();
        let (from, to) = (t.arg("src/"), place.clone());
        let transfer = std::thread::spawn(move || dsync::sync(&from, &to, &cfg));
        std::thread::sleep(Duration::from_millis(2500));
        change();
        cancel.cancel();
        let e = transfer.join().unwrap().unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Cancelled, "{e}");
    };
    let (cfg, _) = config();
    let mut dry_run = cfg.clone();
    dry_run.set("dry-run", "true").unwrap();

    // While it runs, it is in use.
    interrupted(true, &|| {
        let found = clean(&cfg);
        assert_eq!((found.removed.len(), found.in_use), (0, 1), "{found:?}");
    });
    let found = clean(&dry_run);
    assert_eq!(found.removed.len(), 1, "{found:?}");
    let leftover = &found.removed[0];
    assert_eq!(leftover.path, "big");
    assert!(leftover.size >= 4 << 20, "{leftover:?}");
    let new = dsync::clean(&place, Duration::from_secs(3600), &cfg).unwrap();
    assert_eq!((new.removed.len(), new.newer), (0, 1));
    let mut other = cfg.clone();
    other.set("exclude", "big").unwrap();
    assert_eq!(clean(&other), Default::default());
    // It can still be continued.
    let r = dsync::sync(&t.arg("src/"), &place, &cfg).unwrap();
    assert!(r.receiver.matched_bytes >= 4 << 20, "{r:?}");
    assert_eq!(clean(&dry_run), Default::default());
    dsync::remove(&place, &["big"], &cfg).unwrap();

    interrupted(true, &|| {});
    assert_eq!(clean(&cfg).removed.len(), 1);
    assert_eq!(clean(&cfg), Default::default());

    // Without continuing, there is nothing to remove.
    interrupted(false, &|| {});
    assert_eq!(clean(&dry_run), Default::default());
    let mut never = cfg.clone();
    never.set("resume", "false").unwrap();
    interrupted(true, &|| {});
    let r = dsync::sync(&t.arg("src/"), &place, &never).unwrap();
    assert_eq!((r.receiver.matched_bytes, r.errors()), (0, 0));
    assert_eq!(clean(&dry_run), Default::default());
    dsync::remove(&place, &["big"], &cfg).unwrap();
}

#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn copies_files_in_a_list_from_s3() {
    let t = TempDir::new("s3-list");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let place = format!("{place}/dsync-list-{}", std::process::id());
    fs::create_dir_all(t.arg("src/deep/er")).unwrap();
    let names = ["a", "a &%+я", "b", "deep/er/1", "deep/er/2", "deep/x"];
    for name in names {
        fs::write(t.arg("src/") + name, name).unwrap();
    }
    let (cfg, _) = config();
    dsync::sync(&t.arg("src/"), &place, &cfg).unwrap();
    let mut some = cfg.clone();
    let files = ["a &%+я", "deep/er/", "none"];
    some.options.files = Some(files.map(String::from).to_vec());
    let copy = format!("{place}-copy");
    for to in [t.arg("down"), copy.clone()] {
        let r = dsync::sync(&place, &to, &some).unwrap();
        assert_eq!((r.receiver.files_transferred, r.errors()), (3, 1), "{to}");
        assert_eq!(r.failed[0].path, "none");
        assert_eq!(r.failed[0].kind, ErrorKind::NotFound);
        let paths = dsync::list(&to, &cfg).unwrap().into_iter().map(|e| e.path);
        assert!(paths.eq(["a &%+я", "deep/er/1", "deep/er/2"]), "{to}");
        let r = dsync::sync(&place, &to, &some).unwrap();
        assert_eq!(r.receiver.files_unchanged, 3, "{to}");
    }
    for place in [&place, &copy] {
        dsync::remove(place, &names, &cfg).unwrap();
    }
}

#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn protects_what_is_in_s3() {
    let t = TempDir::new("s3-protect");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let test = format!("dsync-protect-{}", std::process::id());
    let place = |name: &str| format!("{place}/{test}/{name}/");
    let src = t.arg("src/");
    let write = |path: &str, data: &[u8]| {
        let path = src.clone() + path;
        fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        fs::write(path, data).unwrap();
    };
    let run = |from: &str, to: &str, options: &[(&str, &str)]| {
        let (mut cfg, _) = config();
        cfg.set("delete", "true").unwrap();
        for (name, value) in options {
            cfg.set(name, value).unwrap();
        }
        let r = dsync::sync(from, to, &cfg)?;
        let r = (
            r.receiver.files_transferred,
            r.receiver.files_deleted,
            r.errors(),
        );
        Ok::<_, dsync::Error>(r)
    };
    let mut big = noise(20 << 20);
    let old = big.clone();
    for (name, data) in [
        ("big", &big[..]),
        ("middle", &big[..3 << 20]),
        ("a/x", b"x"),
    ] {
        write(name, data);
    }
    write("a/y &я", b"y");
    let (up, copy) = (place("up"), place("copy"));
    assert_eq!(run(&src, &up, &[]).unwrap(), (4, 0, 0));
    assert_eq!(run(&up, &copy, &[]).unwrap(), (4, 0, 0));

    big[0] ^= 1;
    write("big", &big);
    write("middle", &big[..3 << 20]);
    fs::remove_dir_all(t.arg("src/a")).unwrap();
    // Everything else is done if that is too much, except in both directions.
    for dry_run in ["true", "false"] {
        let options = [
            ("max-delete", "1"),
            ("backup-dir", ".old"),
            ("dry-run", dry_run),
        ];
        assert_eq!(run(&src, &up, &options).unwrap(), (2, 0, 1));
    }
    let kept = [("backup-dir", ".old"), ("max-delete", "2")];
    assert_eq!(run(&src, &up, &kept).unwrap(), (0, 2, 0));
    let two_way = [
        ("two-way", "true"),
        ("max-delete", "1"),
        ("delete", "false"),
    ];
    // Too much on one side already.
    let both = |most| {
        [
            ("two-way", "true"),
            ("backup-dir", ".old"),
            ("max-delete", most),
        ]
    };
    let e = run(&up, &copy, &both("1")).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Conflict, "{e}");
    assert_eq!(run(&up, &copy, &both("2")).unwrap(), (2, 2, 0));
    let absolute = format!("/{test}/old/1");
    fs::create_dir_all(t.arg("check")).unwrap();
    let check = |kept: &str| {
        let _ = fs::remove_dir_all(t.arg("check"));
        assert_eq!(run(&place(kept), &t.arg("check"), &[]).unwrap().2, 0);
        assert!(fs::read(t.arg("check/big")).unwrap() == old);
        assert!(fs::read(t.arg("check/middle")).unwrap() == old[..3 << 20]);
        assert_eq!(fs::read(t.arg("check/a/x")).unwrap(), b"x");
        assert_eq!(fs::read(t.arg("check/a/y &я")).unwrap(), b"y");
    };
    check("up/.old");
    check("copy/.old");

    // From one place to the other.
    let other = place("other");
    assert_eq!(run(&t.arg("check/"), &other, &[]).unwrap(), (4, 0, 0));
    let first = place("first");
    assert_eq!(run(&src, &first, &[]).unwrap(), (2, 0, 0));
    let options = [("max-delete", "1"), ("backup-dir", &absolute[..])];
    assert_eq!(run(&first, &other, &options).unwrap(), (2, 0, 1));
    let options = [("max-delete", "2"), ("backup-dir", &absolute[..])];
    assert_eq!(run(&first, &other, &options).unwrap(), (0, 2, 0));
    check("old/1");
    let overlap = [("backup-dir", &format!("/{test}")[..])];
    for from in [&src, &first] {
        let e = run(from, &other, &overlap).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Usage, "{e}");
    }

    // Both directions: this deletes on the second side.
    assert_eq!(run(&first, &other, &two_way).unwrap(), (0, 0, 0));
    fs::remove_file(t.arg("src/middle")).unwrap();
    assert_eq!(run(&src, &first, &[]).unwrap(), (0, 1, 0));
    let none = [
        ("two-way", "true"),
        ("max-delete", "0"),
        ("delete", "false"),
    ];
    assert_eq!(
        run(&first, &other, &none).unwrap_err().kind(),
        ErrorKind::Conflict
    );
    let kept = [
        ("two-way", "true"),
        ("delete", "false"),
        ("backup-dir", ".old"),
    ];
    assert_eq!(run(&first, &other, &kept).unwrap(), (0, 1, 0));
    assert_eq!(run(&first, &other, &kept).unwrap(), (0, 0, 0));

    // Not too fast, whichever way it goes.
    let started = |from: &str, to: &str| {
        let start = Instant::now();
        assert_eq!(run(from, to, &[("bwlimit", "10M")]).unwrap().2, 0);
        start.elapsed().as_secs_f64()
    };
    let times = [
        started(&src, &place("slow")),
        started(&place("slow"), &t.arg("slow")),
    ];
    assert!(times.iter().all(|t| (1.7..8.0).contains(t)), "{times:?}");
    assert!(fs::read(t.arg("slow/big")).unwrap() == big);

    fs::remove_dir_all(&src).unwrap();
    fs::create_dir_all(&src).unwrap();
    for name in ["up", "copy", "other", "first", "old", "slow"] {
        run(&src, &place(name), &[]).unwrap();
    }
}

/// Like `copies_to_and_from_s3`. If `DSYNC_TEST_S3_SOURCE` is the name of a
/// profile, the first place is in the bucket `DSYNC_TEST_S3_SOURCE_PLACE` there.
/// By the time of the files, not that of the objects.
#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn filters_what_is_in_s3() {
    let t = TempDir::new("s3-filters");
    let place = std::env::var("DSYNC_TEST_S3").unwrap();
    let place = |name: &str| format!("{place}/dsync-filter-{}/{name}/", std::process::id());
    fs::create_dir_all(t.arg("src/sub")).unwrap();
    for path in ["old", "new", "sub/new", "sub/new.log"] {
        fs::write(t.arg("src/") + path, path).unwrap();
    }
    let year = Duration::from_secs(365 * 86400);
    let old = fs::File::options()
        .append(true)
        .open(t.arg("src/old"))
        .unwrap();
    old.set_modified(std::time::SystemTime::now() - year)
        .unwrap();
    drop(old);
    let run = |from: &str, to: &str, options: &[(&str, &str)]| {
        let (mut cfg, _) = config();
        cfg.set("time", "modified").unwrap();
        for (name, value) in options {
            cfg.set(name, value).unwrap();
        }
        let r = dsync::sync(from, to, &cfg).unwrap();
        assert_eq!(r.errors(), 0);
        (
            r.receiver.files_transferred,
            r.sender.files_ignored,
            r.receiver.files_deleted,
        )
    };
    let src = t.arg("src/");
    let (all, some, copy) = (place("all"), place("some"), place("copy"));
    let recent = [("since", "7d"), ("exclude-regex", r"\.log$")];
    let earlier = [("before", "7d")];
    // There, down, and from one place to another.
    assert_eq!(run(&src, &some, &recent), (2, 2, 0));
    assert_eq!(run(&src, &all, &[]), (4, 0, 0));
    assert_eq!(run(&all, &t.arg("new"), &recent), (2, 2, 0));
    assert!(!fs::exists(t.arg("new/old")).unwrap());
    assert_eq!(run(&all, &t.arg("old"), &earlier), (1, 3, 0));
    assert_eq!(fs::read(t.arg("old/old")).unwrap(), b"old");
    assert_eq!(run(&all, &copy, &earlier), (1, 3, 0));
    // The old one is the same on both sides by now, which comes first.
    assert_eq!(run(&all, &copy, &recent), (2, 1, 0));
    // What is left alone is not deleted, either.
    fs::remove_dir_all(t.arg("src")).unwrap();
    fs::create_dir_all(t.arg("src")).unwrap();
    let delete = ("delete", "true");
    let recent = [recent[0], recent[1], delete];
    assert_eq!(run(&src, &all, &recent).2, 2);
    assert_eq!(run(&all, &t.arg("rest"), &[]).0, 2);
    for place in [&all, &some, &copy] {
        run(&src, place, &[delete]);
    }
}

#[test]
#[ignore = "needs a storage in DSYNC_TEST_S3"]
fn syncs_between_places_in_s3() {
    let t = TempDir::new("s3-pair");
    let var = |name: &str| std::env::var(name).ok();
    let profile = var("DSYNC_TEST_S3_SOURCE");
    let b = var("DSYNC_TEST_S3").unwrap();
    let a = match &profile {
        Some(_) => var("DSYNC_TEST_S3_SOURCE_PLACE").unwrap(),
        None => b.clone(),
    };
    let test = format!("dsync-pair-{}", std::process::id());
    let places = [format!("{a}/{test}/a/"), format!("{b}/{test}/b/")];
    let local = [t.arg("a/"), t.arg("b/")];
    let set = |side: usize, path: &str, content: &[u8]| {
        let path = format!("{}{path}", local[side]);
        fs::create_dir_all(std::path::Path::new(&path).parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    };
    let remove = |side: usize, path: &str| fs::remove_file(t.arg(["a/", "b/"][side]) + path);
    let direct = |side: usize| {
        let (mut cfg, _) = config();
        cfg.set("delete", "true").unwrap();
        if let (0, Some(profile)) = (side, &profile) {
            cfg.set("s3-profile", profile).unwrap();
        }
        cfg
    };
    // Changes are made in the local copies first.
    let publish = |side: usize| {
        let r = dsync::sync(&local[side], &places[side], &direct(side)).unwrap();
        assert_eq!(r.errors(), 0);
    };
    let fetch = |side: usize| {
        let r = dsync::sync(&places[side], &local[side], &direct(side)).unwrap();
        assert_eq!(r.errors(), 0);
    };
    let run = |options: &[(&str, &str)]| {
        let (mut cfg, _) = config();
        for (name, value) in options {
            cfg.set(name, value).unwrap();
        }
        if let Some(profile) = &profile {
            cfg.set("s3-source-profile", profile).unwrap();
        }
        dsync::sync(&places[0], &places[1], &cfg)
    };
    let counts = |options: &[(&str, &str)]| {
        let r = run(options).unwrap().receiver;
        (r.files_transferred, r.files_deleted, r.errors)
    };
    let read = |side: usize, path: &str| fs::read(format!("{}{path}", local[side])).ok();
    let two_way = [("two-way", "true")];

    let big = noise(40 << 20);
    set(0, "big.bin", &big);
    set(0, "sub/a b+&%41;я.txt", b"odd");
    set(0, "zero", b"");
    set(0, "one", b"1");
    let old = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000_000);
    let file = fs::File::options().write(true).open(t.arg("a/one"));
    file.unwrap().set_modified(old).unwrap();
    publish(0);

    // In one direction.
    assert_eq!(counts(&[("dry-run", "true")]), (4, 0, 0));
    assert_eq!(counts(&[]), (4, 0, 0));
    assert_eq!(counts(&[]), (0, 0, 0));
    fs::create_dir_all(&local[1]).unwrap();
    fetch(1);
    assert!(read(1, "big.bin").unwrap() == big);
    assert_eq!(read(1, "sub/a b+&%41;я.txt").unwrap(), b"odd");
    let copy = fs::metadata(t.arg("b/one")).unwrap();
    assert_eq!(copy.modified().unwrap(), old);

    set(0, "one", b"changed");
    remove(0, "zero").unwrap();
    set(0, "new", b"new");
    publish(0);
    assert_eq!(counts(&[("ignore-existing", "true")]), (1, 0, 0));
    assert_eq!(counts(&[("delete", "true")]), (1, 1, 0));
    fetch(1);
    assert_eq!(read(1, "one").unwrap(), b"changed");
    assert_eq!(read(1, "zero"), None);

    // In both: a change, a deletion and something new on each side.
    assert_eq!(counts(&two_way), (0, 0, 0));
    set(0, "one", b"from a");
    set(0, "from a", b"a");
    remove(0, "new").unwrap();
    publish(0);
    set(1, "big.bin", b"no longer big");
    set(1, "from b", b"b");
    // An empty directory would become an object.
    fs::remove_dir_all(t.arg("b/sub")).unwrap();
    publish(1);
    let r = run(&two_way).unwrap();
    let n = &r.receiver;
    assert_eq!((n.files_transferred, n.files_deleted, n.errors), (4, 2, 0));
    assert_eq!(r.files_to_src, 2);
    assert_eq!(counts(&two_way), (0, 0, 0));
    for side in 0..2 {
        fetch(side);
        assert_eq!(read(side, "one").unwrap(), b"from a");
        assert_eq!(read(side, "big.bin").unwrap(), b"no longer big");
        assert_eq!(read(side, "from a").unwrap(), b"a");
        assert_eq!(read(side, "from b").unwrap(), b"b");
        assert_eq!(read(side, "new"), None);
        assert_eq!(read(side, "sub/a b+&%41;я.txt"), None);
    }

    // Changed on both sides. A change counts more than a deletion.
    set(0, "one", b"left");
    remove(0, "from b").unwrap();
    publish(0);
    set(1, "one", b"right");
    set(1, "from b", b"b, changed");
    publish(1);
    assert_eq!(counts(&two_way), (1, 0, 1));
    assert_eq!(counts(&two_way), (0, 0, 1));
    fetch(0);
    fetch(1);
    assert_eq!(read(0, "from b").unwrap(), b"b, changed");
    assert_eq!(read(0, "one").unwrap(), b"left");
    assert_eq!(read(1, "one").unwrap(), b"right");
    let prefer = [("two-way", "true"), ("prefer", "dst")];
    assert_eq!(counts(&prefer), (1, 0, 0));
    fetch(0);
    assert_eq!(read(0, "one").unwrap(), b"right");
    assert_eq!(counts(&two_way), (0, 0, 0));

    // Someone empties one side.
    for name in ["one", "from a", "from b", "big.bin"] {
        remove(0, name).unwrap();
    }
    publish(0);
    assert!(run(&two_way).unwrap_err().to_string().contains("empty"));
    let everything = [("two-way", "true"), ("delete", "true")];
    assert_eq!(counts(&everything), (0, 4, 0));
}

/// The main thread of a program has little space on Windows, and other programs
/// call the library from threads with even less.
#[test]
fn needs_little_stack() {
    let t = TempDir::new("stack");
    let (_site, url) = Site::new(noise(1000)).start();
    let file = t.arg("small");
    let work = move || dsync::sync(&url, &file, &config().0).map(drop);
    let thread = std::thread::Builder::new().stack_size(128 << 10);
    thread.spawn(work).unwrap().join().unwrap().unwrap();
}

/// `DSYNC_TEST_HTTP3` is the URL of a file of some MB on a server that speaks
/// HTTP/1.1, 2 and 3. `SSL_CERT_FILE` can name its certificate.
#[test]
#[ignore = "needs a server in DSYNC_TEST_HTTP3"]
fn speaks_all_versions_of_http() {
    let t = TempDir::new("http3");
    let url = std::env::var("DSYNC_TEST_HTTP3").unwrap();
    let mut files = Vec::new();
    for version in ["1.1", "2", "3"] {
        let (mut cfg, _) = config();
        cfg.set("http", version).unwrap();
        let file = t.arg(version);
        dsync::sync(&url, &file, &cfg).unwrap();
        files.push(fs::read(file).unwrap());
    }
    assert!(!files[0].is_empty() && files[0] == files[1] && files[0] == files[2]);
    let probe = dsync::probe(&url, None, &config().0).unwrap();
    assert_eq!(probe.routes.len(), 4);
    assert!(probe.routes.iter().all(|r| r.error.is_none()), "{probe:?}");
}
