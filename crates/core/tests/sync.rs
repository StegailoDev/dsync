//! Whole transfers through the public API: local copies and a daemon.

use dsync::{Config, ErrorKind, Event, Events, ServeConfig};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, SystemTime};

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dsync-test-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("src/deep/er")).unwrap();
        Self(dir)
    }

    fn path(&self, rel: &str) -> PathBuf {
        self.0.join(rel)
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

/// Reproducible bytes that do not compress.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn recorder(cfg: &mut Config) -> Arc<Mutex<Vec<String>>> {
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = log.clone();
    cfg.events = Events::new(move |event| {
        let line = match event {
            Event::Warning(s) => format!("warning {s}"),
            Event::File(s) => format!("file {s}"),
            Event::Deleted(s) => format!("deleted {s}"),
            _ => return,
        };
        sink.lock().unwrap().push(line);
    });
    log
}

fn same(a: &Path, b: &Path) -> bool {
    fs::read(a).unwrap() == fs::read(b).unwrap()
}

#[test]
fn copies_then_sends_only_changes() {
    let t = TempDir::new("delta");
    let mut big = noise(20 << 20, 7);
    fs::write(t.path("src/big.bin"), &big).unwrap();
    fs::write(t.path("src/deep/er/small.csv"), "a,b\n".repeat(5000)).unwrap();
    fs::write(t.path("src/empty"), "").unwrap();

    let cfg = Config::default();
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (3, 0));
    for f in ["big.bin", "deep/er/small.csv", "empty"] {
        assert!(
            same(&t.path(&format!("src/{f}")), &t.path(&format!("dst/{f}"))),
            "{f}"
        );
    }

    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!(
        (r.receiver.files_transferred, r.receiver.files_unchanged),
        (0, 3)
    );

    let mut check = Config::default();
    check.options.checksum = true;
    let log = recorder(&mut check);
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &check).unwrap();
    assert_eq!(
        (r.receiver.files_transferred, r.sender.files_transferred),
        (0, 0)
    );
    assert_eq!(r.receiver.files_unchanged, 3);
    assert!(log.lock().unwrap().is_empty());

    // An insertion shifts everything after it, and still costs little.
    big.splice(5 << 20..5 << 20, *b"inserted");
    fs::write(t.path("src/big.bin"), &big).unwrap();
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!(r.receiver.files_transferred, 1);
    assert!(
        r.receiver.literal_bytes < 1 << 20,
        "{}",
        r.receiver.literal_bytes
    );
    assert!(same(&t.path("src/big.bin"), &t.path("dst/big.bin")));
}

/// Large files are scanned by several threads and copied ahead.
/// Windows can change creation times, so there the copy can be looked at.
#[cfg(windows)]
#[test]
fn keeps_creation_times_and_attributes() {
    use std::os::windows::fs::{FileTimesExt, MetadataExt, OpenOptionsExt};
    use std::time::{Duration, SystemTime};
    let t = TempDir::new("meta");
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_400_000_000);
    let set_created = |path: &Path, time: SystemTime| {
        let file = fs::OpenOptions::new()
            .access_mode(0x100)
            .custom_flags(0x0200_0000)
            .open(path)
            .unwrap();
        file.set_times(fs::FileTimes::new().set_created(time))
            .unwrap();
    };
    fs::write(t.path("src/plain"), "x").unwrap();
    const HIDDEN: u32 = 2;
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .attributes(HIDDEN)
        .open(t.path("src/hidden"))
        .unwrap();
    fs::write(t.path("src/locked"), "1").unwrap();
    let lock = |locked: bool| {
        let mut p = fs::metadata(t.path("src/locked")).unwrap().permissions();
        p.set_readonly(locked);
        fs::set_permissions(t.path("src/locked"), p).unwrap();
    };
    for name in ["src/plain", "src/deep", "src/locked"] {
        set_created(&t.path(name), old);
    }
    lock(true);

    let mut cfg = Config::default();
    cfg.options.delete = true;
    let sync = || dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    let copy = |name: &str| fs::metadata(t.path("dst").join(name)).unwrap();
    assert_eq!((sync().receiver.files_transferred, sync().errors()), (3, 0));
    for name in ["plain", "deep", "locked"] {
        assert_eq!(copy(name).created().unwrap(), old, "{name}");
    }
    assert_ne!(copy("hidden").file_attributes() & HIDDEN, 0);
    assert!(copy("locked").permissions().readonly());

    // Only the creation time differs.
    let new = old + Duration::from_secs(5);
    set_created(&t.path("src/plain"), new);
    assert_eq!(sync().receiver.files_transferred, 0);
    assert_eq!(copy("plain").created().unwrap(), new);

    // Read-only files are updated and deleted like others.
    lock(false);
    fs::write(t.path("src/locked"), "22").unwrap();
    lock(true);
    assert_eq!((sync().receiver.files_transferred, sync().errors()), (1, 0));
    assert_eq!(fs::read(t.path("dst/locked")).unwrap(), b"22");
    lock(false);
    fs::remove_file(t.path("src/locked")).unwrap();
    assert_eq!((sync().receiver.files_deleted, sync().errors()), (1, 0));
    assert!(!t.path("dst/locked").exists());
}

#[test]
fn changes_in_large_files() {
    let t = TempDir::new("large");
    let mut old = noise(200 << 20, 3);
    old[90 << 20..120 << 20].fill(0);
    type Edit = fn(&mut Vec<u8>);
    let edits: [(&str, Edit); 7] = [
        ("overwritten", |d| d[41 << 20..][..100_000].fill(1)),
        ("inserted", |d| {
            d.splice(1000..1000, *b"some new bytes");
        }),
        ("removed", |d| {
            d.drain(70 << 20..95 << 20);
        }),
        ("shorter", |d| d.truncate(150 << 20)),
        ("longer", |d| d.extend_from_within(..5_000_000)),
        ("moved", |d| d.rotate_left(60 << 20)),
        ("touched", |_| {}),
    ];
    fs::create_dir_all(t.path("dst")).unwrap();
    for (name, edit) in &edits {
        let mut new = old.clone();
        edit(&mut new);
        fs::write(t.path(&format!("dst/{name}")), &old).unwrap();
        fs::write(t.path(&format!("src/{name}")), &new).unwrap();
        let src = fs::File::options()
            .write(true)
            .open(t.path(&format!("src/{name}")))
            .unwrap();
        src.set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1 << 30))
            .unwrap();
    }
    // Small files must not hold up signatures that large ones wait for.
    fs::create_dir_all(t.path("src/small")).unwrap();
    for i in 0..50 {
        fs::write(t.path(&format!("src/small/{i}")), noise(100_000, i + 10)).unwrap();
    }
    let mut cfg = Config::default();
    cfg.options.jobs = 1;
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (57, 0));
    assert!(
        r.receiver.literal_bytes < 12 << 20,
        "{}",
        r.receiver.literal_bytes
    );
    for (name, _) in &edits {
        let (a, b) = (format!("src/{name}"), format!("dst/{name}"));
        assert!(same(&t.path(&a), &t.path(&b)), "{name}");
    }
    // No temporary files are left.
    let mut names: Vec<_> = fs::read_dir(t.path("dst"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.retain(|n| n != "deep" && n != "small" && !edits.iter().any(|(e, _)| e == n));
    assert_eq!(names, [""; 0]);

    // With `checksum` the same contents are recognized, whatever the times.
    cfg.options.checksum = true;
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (0, 0));
    assert_eq!(r.receiver.literal_bytes, 0);
}

#[test]
fn deletes_only_when_asked_and_not_in_a_dry_run() {
    let t = TempDir::new("delete");
    fs::write(t.path("src/keep"), "keep").unwrap();
    fs::create_dir_all(t.path("dst/old")).unwrap();
    fs::write(t.path("dst/old/file"), "old").unwrap();
    fs::write(t.path("dst/skip.tmp"), "excluded").unwrap();

    let mut cfg = Config::default();
    cfg.set("delete", "true").unwrap();
    cfg.set("exclude", "*.tmp").unwrap();
    cfg.set("dry-run", "true").unwrap();
    let log = recorder(&mut cfg);
    dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!(*log.lock().unwrap(), ["file keep", "deleted old"]);
    assert!(t.path("dst/old/file").exists() && !t.path("dst/keep").exists());

    cfg.set("dry-run", "false").unwrap();
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!(r.receiver.files_deleted, 1);
    assert!(!t.path("dst/old").exists() && t.path("dst/skip.tmp").exists());
}

/// Unreadable files fail on their own; everything else arrives, and nothing
/// is deleted on the word of an incomplete listing.
/// Files below `dir`, sorted.
fn files(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(d) = dirs.pop() {
        for item in fs::read_dir(d).unwrap().flatten() {
            match item.file_type().unwrap().is_dir() {
                true => dirs.push(item.path()),
                false => {
                    let path = item.path();
                    let rel = path.strip_prefix(dir).unwrap().to_str().unwrap();
                    out.push(rel.replace('\\', "/"));
                }
            }
        }
    }
    out.sort();
    out
}

/// Creates a file that was modified so many days ago.
fn aged(path: PathBuf, days: u64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, path.to_str().unwrap()).unwrap();
    let time = SystemTime::now() - Duration::from_secs(days * 86_400);
    let file = fs::File::options().write(true).open(path).unwrap();
    file.set_modified(time).unwrap();
}

#[test]
fn copies_only_files_with_the_right_time() {
    let t = TempDir::new("times");
    for (name, days) in [
        ("new", 0),
        ("week", 7),
        ("deep/year", 365),
        ("deep/er/day", 1),
    ] {
        aged(t.path(&format!("src/{name}")), days);
    }
    let run = |dst: &str, options: &[(&str, &str)]| {
        let mut cfg = Config::default();
        let log = recorder(&mut cfg);
        for (name, value) in options {
            cfg.set(name, value).unwrap();
        }
        let r = dsync::sync(&t.arg("src/"), &t.arg(dst), &cfg).unwrap();
        assert_eq!(r.errors(), 0, "{:?}", log.lock().unwrap());
        (files(&t.path(dst)), r.sender.files_ignored)
    };
    // They were all created just now.
    assert_eq!(run("a", &[("before", "1h")]), (vec![], 4));
    assert_eq!(run("a", &[("since", "1h")]).0.len(), 4);
    let old = run("b", &[("before", "3d"), ("time", "modified")]);
    assert_eq!(old, (vec!["deep/year".into(), "week".into()], 2));
    // Directories are there in any case.
    assert!(t.path("b/deep/er").is_dir());
    let both = [("since", "30d"), ("before", "3d"), ("time", "modified")];
    assert_eq!(run("c", &both), (vec!["week".into()], 3));

    // What is not copied is not deleted, and neither is what has another time.
    aged(t.path("d/new"), 30);
    aged(t.path("d/gone/old"), 30);
    aged(t.path("d/gone/new"), 0);
    aged(t.path("d/gone/all/new"), 0);
    let since = [("since", "3d"), ("time", "modified"), ("delete", "true")];
    let mut dry = since.to_vec();
    dry.push(("dry-run", "true"));
    let before = files(&t.path("d"));
    assert_eq!(run("d", &dry).0, before);
    assert_eq!(run("d", &since).0, ["deep/er/day", "gone/old", "new"]);
    assert!(!t.path("d/gone/all").exists());
    assert!(same(&t.path("src/new"), &t.path("d/new")));
    aged(t.path("d/week"), 1);
    assert_eq!(run("d", &since).0.len(), 4);

    // A single file, and one direction only.
    let mut cfg = Config::default();
    cfg.set("before", "1h").unwrap();
    let r = dsync::sync(&t.arg("src/new"), &t.arg("one"), &cfg).unwrap();
    assert_eq!((r.receiver.files, r.sender.files_ignored), (0, 1));
    assert!(!t.path("one").exists());
    cfg.set("two-way", "true").unwrap();
    assert!(dsync::sync(&t.arg("src/"), &t.arg("d"), &cfg).is_err());
}

#[test]
fn ignores_paths_and_regular_expressions() {
    let t = TempDir::new("ignore");
    for name in [
        "a.log",
        "keep.txt",
        "build/x",
        "deep/build/x",
        "deep/er/2026-01.csv",
        "deep/er/x.csv",
    ] {
        fs::create_dir_all(t.path("src").join(name).parent().unwrap()).unwrap();
        fs::write(t.path("src").join(name), name).unwrap();
    }
    let mut cfg = Config::default();
    cfg.set("exclude", "*.log").unwrap();
    cfg.set("exclude-regex", "^build/").unwrap();
    cfg.set("exclude-regex", r"/\d{4}-\d\d\.csv$").unwrap();
    cfg.set("delete", "true").unwrap();
    assert!(cfg.set("exclude-regex", "(").is_err());
    fs::create_dir_all(t.path("dst/old")).unwrap();
    fs::write(t.path("dst/old/mine.log"), "").unwrap();
    fs::write(t.path("dst/old/other"), "").unwrap();
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.errors(), r.sender.files_ignored), (0, 2));
    let left = ["deep/build/x", "deep/er/x.csv", "keep.txt", "old/mine.log"];
    assert_eq!(files(&t.path("dst")), left);
}

#[cfg(unix)]
#[test]
fn unreadable_sources_are_reported_and_not_deleted() {
    use std::os::unix::fs::PermissionsExt;
    let t = TempDir::new("unreadable");
    let chmod =
        |p: &str, mode| fs::set_permissions(t.path(p), fs::Permissions::from_mode(mode)).unwrap();
    fs::create_dir_all(t.path("src/locked")).unwrap();
    fs::write(t.path("src/locked/data"), "precious").unwrap();
    // Large enough to travel in segments.
    fs::write(t.path("src/big.bin"), noise(30 << 20, 3)).unwrap();
    for i in 0..50 {
        fs::write(t.path(&format!("src/f{i}")), noise(100_000, i)).unwrap();
    }
    fs::create_dir_all(t.path("dst/locked")).unwrap();
    fs::write(t.path("dst/locked/data"), "precious").unwrap();
    chmod("src/big.bin", 0);
    chmod("src/locked", 0);
    if fs::read(t.path("src/big.bin")).is_ok() {
        chmod("src/locked", 0o755);
        return; // root reads everything
    }

    let mut cfg = Config::default();
    cfg.options.delete = true;
    let log = recorder(&mut cfg);
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg);
    chmod("src/locked", 0o755);
    chmod("dst/locked", 0o755); // got the source's mode
    let r = r.unwrap();
    assert_eq!(r.errors(), 2, "{:?}", log.lock().unwrap());
    assert_eq!(r.receiver.files_transferred, 50);
    assert!((0..50).all(|i| same(&t.path(&format!("src/f{i}")), &t.path(&format!("dst/f{i}")))));
    assert!(t.path("dst/locked/data").exists());
    assert!(!t.path("dst/big.bin").exists());
}

#[test]
fn daemon_serves_both_directions_below_its_root() {
    let t = TempDir::new("daemon");
    fs::create_dir_all(t.path("root")).unwrap();
    let big = noise(40 << 20, 11);
    fs::write(t.path("src/big.bin"), &big).unwrap();
    fs::write(t.path("src/deep/er/x"), "x").unwrap();

    let (tx, rx) = mpsc::channel();
    let mut serve = ServeConfig::new(t.path("root"), "secret");
    serve.listen = "127.0.0.1:0".parse().unwrap();
    serve.cert_dir = t.path("cert");
    serve.events = Events::new(move |event| {
        if let Event::Info(s) = event {
            let _ = tx.send(s.to_string());
        }
    });
    std::thread::spawn(move || dsync::serve(serve));
    // "serving DIR on ADDRESS, fingerprint HEX"
    let line = rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
    let (head, fingerprint) = line.rsplit_once(", fingerprint ").unwrap();
    let url = format!("dsync://{}", head.rsplit_once(" on ").unwrap().1);

    let mut cfg = Config::default();
    cfg.set("fingerprint", fingerprint).unwrap();
    cfg.set("token", "wrong").unwrap();
    let e = dsync::sync(&t.arg("src/"), &format!("{url}/up"), &cfg).unwrap_err();
    assert!(e.to_string().contains("authentication failed"), "{e}");
    assert_eq!(e.kind(), ErrorKind::Authentication);
    assert!(e.hint().unwrap().contains("DSYNC_TOKEN"));

    cfg.set("token", "secret").unwrap();
    let r = dsync::sync(&t.arg("src/"), &format!("{url}/up"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (2, 0));
    assert!(same(&t.path("src/big.bin"), &t.path("root/up/big.bin")));

    let r = dsync::sync(&format!("{url}/up/"), &t.arg("down"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (2, 0));
    assert!(same(&t.path("src/big.bin"), &t.path("down/big.bin")));

    let e = dsync::sync(&format!("{url}/none"), &t.arg("down"), &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::NotFound);
    assert_eq!(
        e.to_string(),
        "127.0.0.1: there is no file or directory none"
    );

    // Deletions and dry runs on the server are visible to the client.
    fs::remove_file(t.path("src/deep/er/x")).unwrap();
    fs::write(t.path("src/new"), "new").unwrap();
    cfg.options.delete = true;
    cfg.options.dry_run = true;
    let log = recorder(&mut cfg);
    dsync::sync(&t.arg("src/"), &format!("{url}/up"), &cfg).unwrap();
    assert_eq!(*log.lock().unwrap(), ["file new", "deleted deep/er/x"]);

    for escape in ["../src", "up/../../src"] {
        assert!(
            dsync::sync(&format!("{url}/{escape}"), &t.arg("out"), &cfg).is_err(),
            "{escape}"
        );
    }
}

#[test]
fn something_in_the_way() {
    let t = TempDir::new("way");
    fs::write(t.path("src/a"), "a").unwrap();
    fs::write(t.path("src/b"), "b").unwrap();
    fs::create_dir_all(t.path("dst/a/x")).unwrap();
    let mut cfg = Config::default();
    let log = recorder(&mut cfg);
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (1, 1));
    let expected = "warning a: a directory is in the way (--delete allows it)";
    assert!(log.lock().unwrap().iter().any(|l| l == expected), "{log:?}");
    cfg.options.delete = true;
    let r = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap();
    assert_eq!((r.receiver.files_transferred, r.errors()), (1, 0));
    // Here nothing else can be done.
    fs::write(t.path("file"), "").unwrap();
    cfg.options.delete = false;
    fs::create_dir_all(t.path("src/dir")).unwrap();
    fs::write(t.path("dst/dir"), "").unwrap();
    let e = dsync::sync(&t.arg("src/"), &t.arg("dst"), &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Conflict, "{e}");
    assert_eq!(e.hint(), Some("--delete allows it"));
}

#[test]
fn options_by_name() {
    let mut cfg = Config::default();
    cfg.set("jobs", "3").unwrap();
    cfg.set("ssh", "ssh -p 2222 -i 'my key'").unwrap();
    cfg.set("port", "7000-7010").unwrap();
    assert_eq!(cfg.options.jobs, 3);
    assert_eq!(cfg.ssh, ["ssh", "-p", "2222", "-i", "my key"]);
    assert_eq!(cfg.ports, Some((7000, 7010)));
    for (name, value) in [
        ("jobs", "x"),
        ("delete", "maybe"),
        ("nope", "1"),
        ("compress-level", "99"),
        ("port", "9-1"),
    ] {
        assert!(cfg.set(name, value).is_err(), "{name}={value}");
    }
}
