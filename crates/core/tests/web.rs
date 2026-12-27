//! Downloads from a small web server that can misbehave.

use dsync::{Config, Event, Events, Report};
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
            chunked: false,
            etag: Mutex::new("\"one\"".into()),
            limit: usize::MAX,
            breaks_after: usize::MAX,
            stalls: usize::MAX,
            pause: Duration::ZERO,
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
            let etag = self.etag.lock().unwrap().clone();
            let size = self.data.len();
            let mut dates = format!(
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
    let empty = Site::new(Vec::new());
    let all = [
        ("limited", limited),
        ("fragile", fragile),
        ("stalling", stalling),
        ("simple", simple),
        ("chunked", chunked),
        ("empty", empty),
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
    assert!(dsync::sync(&t.arg("as.bin"), &url, &config().0).is_err());
}
