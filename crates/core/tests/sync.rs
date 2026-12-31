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

/// Serves `root` with the token "secret". Returns the URL, and what a client needs.
fn daemon(t: &TempDir, read_only: bool) -> (String, Config) {
    let (tx, rx) = mpsc::channel();
    let mut serve = ServeConfig::new(t.path("root"), "secret");
    serve.read_only = read_only;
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
    cfg.set("token", "secret").unwrap();
    (url, cfg)
}

#[test]
fn daemon_serves_both_directions_below_its_root() {
    let t = TempDir::new("daemon");
    fs::create_dir_all(t.path("root")).unwrap();
    let big = noise(40 << 20, 11);
    fs::write(t.path("src/big.bin"), &big).unwrap();
    fs::write(t.path("src/deep/er/x"), "x").unwrap();

    let (url, mut cfg) = daemon(&t, false);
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

/// Lists and removes files in the copy of a directory at `place`, which is the
/// directory `local`.
fn look_after(place: &str, local: &Path, cfg: &Config) {
    let year = Duration::from_secs(365 * 86400);
    fs::create_dir_all(local.join("sub/empty")).unwrap();
    for (name, age) in [("a.tar", 3), ("b.tar", 2), ("sub/c я.tar", 1), ("x.log", 0)] {
        fs::write(local.join(name), name).unwrap();
        let file = fs::File::options().append(true).open(local.join(name));
        let time = SystemTime::UNIX_EPOCH + (50 - age) * year;
        file.unwrap().set_modified(time).unwrap();
    }
    let paths = |cfg: &Config| -> Vec<String> {
        let entries = dsync::list(place, cfg).unwrap();
        entries.into_iter().map(|e| e.path).collect()
    };
    let entries = dsync::list(place, cfg).unwrap();
    let found: Vec<_> = entries.iter().map(|e| (&e.path[..], e.size)).collect();
    let all = [
        ("a.tar", 5),
        ("b.tar", 5),
        ("sub/c я.tar", 12),
        ("x.log", 5),
    ];
    assert_eq!(found, all);
    assert_eq!(entries[1].mtime, SystemTime::UNIX_EPOCH + 48 * year);
    let mut some = cfg.clone();
    some.set("exclude", "*.log").unwrap();
    some.set("since", "2017-06-01").unwrap();
    assert_eq!(paths(&some), ["b.tar", "sub/c я.tar"]);

    let mut cfg = cfg.clone();
    let log = recorder(&mut cfg);
    cfg.options.dry_run = true;
    let r = dsync::remove(place, &["a.tar", "none"], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (1, 0));
    assert_eq!(paths(&cfg).len(), 4);
    cfg.options.dry_run = false;
    // The mirror of an empty directory would have nothing left.
    cfg.options.delete = true;
    let r = dsync::remove(place, &["a.tar", "none", "sub/c я.tar", "a.tar"], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (2, 0));
    let deleted = ["deleted a.tar", "deleted a.tar", "deleted sub/c я.tar"];
    assert_eq!(*log.lock().unwrap(), deleted);
    assert_eq!(paths(&cfg), ["b.tar", "x.log"]);
    assert!(local.join("sub").is_dir());

    // One that cannot be removed does not stop the others.
    let outside = local.parent().unwrap().join("outside");
    fs::write(&outside, "x").unwrap();
    log.lock().unwrap().clear();
    let r = dsync::remove(place, &["../outside", "sub", "", "x.log"], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (1, 3));
    assert!(log.lock().unwrap()[0].contains("cannot delete ../outside: "));
    assert!(outside.exists());
    assert_eq!(paths(&cfg), ["b.tar"]);
    let none: [&str; 0] = [];
    assert_eq!(dsync::remove(place, &none, &cfg).unwrap().errors(), 0);

    let missing = format!("{place}/none");
    let e = dsync::list(&missing, &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::NotFound, "{e}");
    let e = dsync::remove(&missing, &["x"], &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::NotFound, "{e}");
    let e = dsync::list(&format!("{place}/b.tar"), &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Conflict, "{e}");
}

#[test]
fn lists_and_removes_files() {
    let t = TempDir::new("files");
    look_after(&t.arg("local"), &t.path("local"), &Config::default());
    let e = dsync::list("https://example.org/", &Config::default()).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Usage);

    let (url, cfg) = daemon(&t, false);
    look_after(&format!("{url}/up"), &t.path("root/up"), &cfg);
    assert!(dsync::list(&format!("{url}/../src"), &cfg).is_err());
    // More than fits into one message.
    let name = |i: usize| format!("{i:05}{}", "x".repeat(150));
    fs::create_dir_all(t.path("root/many")).unwrap();
    let names: Vec<_> = (0..4000).map(name).collect();
    for name in &names {
        fs::write(t.path("root/many").join(name), "").unwrap();
    }
    let many = format!("{url}/many");
    let found = dsync::list(&many, &cfg).unwrap();
    assert!(found.iter().map(|e| &e.path).eq(&names));
    let r = dsync::remove(&many, &names[1..], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (3999, 0));
    assert_eq!(files(&t.path("root/many")), names[..1]);
}

#[test]
fn a_daemon_that_is_read_only_removes_nothing() {
    let t = TempDir::new("files-ro");
    fs::create_dir_all(t.path("root")).unwrap();
    fs::write(t.path("root/a"), "a").unwrap();
    let (url, cfg) = daemon(&t, true);
    assert_eq!(dsync::list(&url, &cfg).unwrap().len(), 1);
    let e = dsync::remove(&url, &["a"], &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::PermissionDenied, "{e}");
    assert!(t.path("root/a").exists());
}

/// Nothing outside of the directory is listed or removed through a link.
#[cfg(unix)]
#[test]
fn does_not_follow_links() {
    let t = TempDir::new("files-links");
    fs::write(t.path("src/deep/x"), "x").unwrap();
    fs::create_dir_all(t.path("dst")).unwrap();
    std::os::unix::fs::symlink(t.path("src"), t.path("dst/link")).unwrap();
    let cfg = Config::default();
    assert!(dsync::list(&t.arg("dst"), &cfg).unwrap().is_empty());
    let r = dsync::remove(&t.arg("dst"), &["link/deep/x"], &cfg).unwrap();
    assert_eq!((r.receiver.files_deleted, r.errors()), (0, 1));
    assert!(t.path("src/deep/x").exists());
    let r = dsync::remove(&t.arg("dst"), &["link"], &cfg).unwrap();
    assert_eq!(r.receiver.files_deleted, 1);
    assert!(t.path("src/deep/x").exists());
}

/// Runs with some options, given as name and value.
fn run(from: &str, to: &str, cfg: &Config, options: &[(&str, &str)]) -> dsync::Report {
    let mut cfg = cfg.clone();
    for (name, value) in options {
        cfg.set(name, value).unwrap();
    }
    dsync::sync(from, to, &cfg).unwrap()
}

/// Every transfer may replace or delete something in its own way: files that arrive
/// at once or in parts, a file for a directory, and the other way round.
fn keeps_old_versions(t: &TempDir, to: &str, dst: &str, dir: &str, kept: &str, cfg: &Config) {
    let _ = fs::remove_dir_all(t.path("src"));
    fs::create_dir_all(t.path("src/deep/er")).unwrap();
    let write = |path: &str, data: &[u8]| fs::write(t.path("src").join(path), data).unwrap();
    let mut big = noise(20 << 20, 3);
    write("big", &big);
    write("small", b"one");
    write("deep/er/x", b"x");
    write("deep/file", b"file");
    let options = [("delete", "true"), ("backup-dir", dir)];
    let r = run(&t.arg("src/"), to, cfg, &options);
    assert_eq!((r.receiver.files_transferred, r.errors()), (4, 0));
    assert!(!t.path(kept).exists());

    let old = big.clone();
    big[9 << 20] ^= 1;
    write("big", &big);
    write("small", b"two, longer");
    fs::remove_dir_all(t.path("src/deep/er")).unwrap();
    write("deep/er", b"now a file");
    fs::remove_file(t.path("src/deep/file")).unwrap();
    fs::create_dir(t.path("src/deep/file")).unwrap();
    let r = run(&t.arg("src/"), to, cfg, &options);
    assert_eq!((r.receiver.files_transferred, r.errors()), (3, 0));
    let read = |path: &str| fs::read(t.path(path)).unwrap();
    assert!(read(&format!("{kept}/big")) == old);
    assert_eq!(read(&format!("{kept}/small")), b"one");
    assert_eq!(read(&format!("{kept}/deep/er/x")), b"x");
    assert_eq!(read(&format!("{kept}/deep/file")), b"file");
    assert!(read(&format!("{dst}/big")) == big);
    assert_eq!(read(&format!("{dst}/deep/er")), b"now a file");

    // What is deleted joins them, and they stay.
    fs::remove_dir_all(t.path("src/deep")).unwrap();
    write("small", b"three");
    // There is something else with the same name.
    let r = run(&t.arg("src/"), to, cfg, &options);
    assert_eq!(r.errors(), 1);
    assert_eq!(read(&format!("{dst}/deep/er")), b"now a file");
    assert_eq!(read(&format!("{kept}/deep/er/x")), b"x");
    fs::remove_dir_all(t.path(&format!("{kept}/deep/er"))).unwrap();
    for _ in 0..2 {
        let r = run(&t.arg("src/"), to, cfg, &options);
        assert_eq!(r.errors(), 0);
    }
    assert!(!t.path(&format!("{dst}/deep")).exists());
    assert_eq!(
        files(&t.path(kept)),
        ["big", "deep/er", "deep/file", "small"]
    );
    assert_eq!(read(&format!("{kept}/small")), b"two, longer");
}

#[test]
fn keeps_what_is_replaced_and_deleted() {
    let t = TempDir::new("backup");
    let cfg = Config::default();
    let dst = t.arg("dst");
    keeps_old_versions(&t, &dst, "dst", ".old", "dst/.old", &cfg);
    let outside = t.arg("kept/1");
    keeps_old_versions(&t, &t.arg("dst2"), "dst2", &outside, "kept/1", &cfg);
    keeps_old_versions(&t, &t.arg("dst3"), "dst3", "../next", "next", &cfg);

    let mut cfg = Config::default();
    for bad in [dst.clone(), t.arg("dst/sub"), t.arg(""), "..".into()] {
        cfg.set("backup-dir", &bad).unwrap();
        let e = dsync::sync(&t.arg("src/"), &dst, &cfg).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Usage, "{bad}: {e}");
    }
    // One for each day.
    for (day, before) in [("1", "three"), ("2", "day 1"), ("3", "day 2")] {
        fs::write(t.path("src/small"), format!("day {day}")).unwrap();
        let dir = format!(".days/{day}");
        let options = [("backup-dir", &dir[..]), ("delete", "true")];
        let r = run(&t.arg("src/"), &t.arg("dst2"), &Config::default(), &options);
        assert_eq!((r.receiver.files_deleted, r.errors()), (0, 0));
        let kept = fs::read_to_string(t.path("dst2").join(dir).join("small"));
        assert_eq!(kept.unwrap(), before);
    }
    assert_eq!(
        files(&t.path("dst2/.days")),
        ["1/big", "1/small", "2/small", "3/small"]
    );

    // A single file.
    fs::write(t.path("src/small"), "four").unwrap();
    let options = [("backup-dir", ".old")];
    let one = |to: &str| {
        run(
            &t.arg("src/small"),
            &t.arg(to),
            &Config::default(),
            &options,
        )
    };
    assert_eq!(one("dst/small").receiver.files_transferred, 1);
    assert_eq!(fs::read(t.path("dst/.old/small")).unwrap(), b"three");

    // A directory for backups that would be deleted, if it were not there for that.
    fs::create_dir_all(t.path("dst/x")).unwrap();
    fs::write(t.path("dst/x/y"), "y").unwrap();
    let options = [("backup-dir", "x/old"), ("delete", "true")];
    let r = run(&t.arg("src/"), &dst, &Config::default(), &options);
    assert_eq!(r.errors(), 0);
    assert_eq!(fs::read(t.path("dst/x/old/x/y")).unwrap(), b"y");
    assert!(t.path("dst/x/old/.old/small").exists());
}

#[test]
fn a_daemon_keeps_old_versions_below_its_root() {
    let t = TempDir::new("backup-daemon");
    fs::create_dir_all(t.path("root")).unwrap();
    let (url, mut cfg) = daemon(&t, false);
    let to = |dir: &str| format!("{url}/{dir}");
    keeps_old_versions(&t, &to("a"), "root/a", ".old", "root/a/.old", &cfg);
    keeps_old_versions(&t, &to("b"), "root/b", "/old/b", "root/old/b", &cfg);
    for bad in ["../old", "/../old", "/b/old", "C:/old", "a/../../old"] {
        cfg.set("backup-dir", bad).unwrap();
        let result = dsync::sync(&t.arg("src/"), &to("b"), &cfg);
        assert!(result.is_err(), "{bad}");
    }
    // This one is on this side.
    fs::write(t.path("root/b/small"), "from there").unwrap();
    let options = [("backup-dir", "../here")];
    let r = run(&to("b/"), &t.arg("src"), &cfg, &options);
    assert_eq!(r.errors(), 0);
    assert_eq!(fs::read(t.path("here/small")).unwrap(), b"three");
}

#[test]
fn does_not_delete_more_than_allowed() {
    let t = TempDir::new("max");
    let mut cfg = Config::default();
    let log = recorder(&mut cfg);
    let make = || {
        let _ = fs::remove_dir_all(t.path("dst"));
        fs::create_dir_all(t.path("dst/dir/sub")).unwrap();
        for path in ["1", "dir/2", "dir/sub/3"] {
            fs::write(t.path("dst").join(path), "old").unwrap();
        }
    };
    fs::write(t.path("src/new"), "new").unwrap();
    let sync = |most: &str, dry_run: &str| {
        let options = [
            ("delete", "true"),
            ("max-delete", most),
            ("dry-run", dry_run),
        ];
        let r = run(&t.arg("src/"), &t.arg("dst"), &cfg, &options).receiver;
        (r.files_transferred, r.files_deleted, r.errors)
    };
    for most in ["0", "2"] {
        for dry_run in ["true", "false"] {
            make();
            log.lock().unwrap().clear();
            assert_eq!(sync(most, dry_run), (1, 0, 1));
            assert_eq!(files(&t.path("dst/dir")), ["2", "sub/3"]);
            assert_eq!(t.path("dst/new").exists(), dry_run == "false");
            let log = log.lock().unwrap();
            let expected = format!(
                "warning nothing was deleted: 3 files would be deleted, but --max-delete \
                 allows only {most} (dsync -n without --max-delete lists them)"
            );
            assert_eq!(*log, ["file new", &expected]);
        }
    }
    make();
    assert_eq!(sync("3", "true"), (1, 2, 0));
    assert_eq!(sync("3", "false"), (1, 2, 0));
    assert_eq!(files(&t.path("dst")), ["new"]);

    // What is in the way of something else counts, too.
    make();
    fs::write(t.path("src/dir"), "a file").unwrap();
    assert_eq!(sync("1", "false"), (1, 0, 2));
    assert_eq!(files(&t.path("dst/dir")), ["2", "sub/3"]);
    assert_eq!(sync("2", "false"), (1, 0, 1));
    assert_eq!(files(&t.path("dst")), ["1", "dir", "new"]);
}

/// In both directions, and with all connections together.
#[test]
fn is_not_faster_than_allowed() {
    let t = TempDir::new("limit");
    fs::create_dir_all(t.path("root")).unwrap();
    let (url, cfg) = daemon(&t, false);
    for i in 0..3 {
        fs::write(t.path(&format!("src/{i}")), noise(1 << 20, i + 1)).unwrap();
    }
    fs::write(t.path("src/big"), noise(17 << 20, 9)).unwrap();
    for (from, to) in [
        (t.arg("src/"), format!("{url}/up")),
        (format!("{url}/up/"), t.arg("down")),
        (t.arg("src/"), t.arg("local")),
    ] {
        let r = run(&from, &to, &cfg, &[("bwlimit", "10M")]);
        assert_eq!((r.receiver.files_transferred, r.errors()), (4, 0));
        let time = r.elapsed.as_secs_f64();
        assert!((1.8..6.0).contains(&time), "{to}: {time}");
    }
    assert!(same(&t.path("src/big"), &t.path("down/big")));
}

/// The hidden files in a directory.
fn hidden(dir: &Path) -> usize {
    let Ok(items) = fs::read_dir(dir) else {
        return 0;
    };
    let names = items.flatten().map(|i| i.file_name());
    names
        .filter(|n| n.to_string_lossy().starts_with('.'))
        .count()
}

/// Waits until something large has arrived in part.
fn wait_for_part(dir: &Path) {
    let has = |name: &str, least: u64| {
        let meta = fs::metadata(dir.join(name));
        meta.is_ok_and(|m| m.len() > least)
    };
    for _ in 0..2000 {
        if has(".big.dsync-log", 60) {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("nothing has arrived");
}

/// Whatever is cancelled has ended completely when the call returns, or soon after
/// its future was dropped. What stays can be continued, or removed.
#[test]
fn stops_and_cleans_up() {
    let t = TempDir::new("cancel");
    fs::create_dir_all(t.path("root")).unwrap();
    let (url, cfg) = daemon(&t, false);
    fs::write(t.path("src/big"), noise(60 << 20, 3)).unwrap();
    fs::write(t.path("src/small"), "small").unwrap();
    let ways = [
        (t.arg("src/"), t.arg("local"), t.path("local")),
        (t.arg("src/"), format!("{url}/up"), t.path("root/up")),
        (t.arg("src/"), t.arg("root/from"), t.path("root/from")),
        (format!("{url}/from/"), t.arg("down"), t.path("down")),
    ];
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    for (from, to, dir) in &ways {
        if from.contains("/from/") {
            // Something to load.
            dsync::sync(&t.arg("src/"), &t.arg("root/from"), &cfg).unwrap();
        }
        for (resume, drops) in [(false, false), (false, true), (true, false), (true, true)] {
            let again = cfg.clone();
            let mut cfg = cfg.clone();
            cfg.cancel = dsync::Cancel::new();
            cfg.set("bwlimit", "30M").unwrap();
            cfg.set("resume", &resume.to_string()).unwrap();
            let cancel = cfg.cancel.clone();
            let transfer = {
                let (from, to) = (from.clone(), to.clone());
                runtime.spawn(async move { dsync::sync_async(&from, &to, &cfg).await })
            };
            if resume {
                wait_for_part(dir);
            } else {
                while hidden(dir) == 0 {
                    std::thread::sleep(Duration::from_millis(5));
                }
                std::thread::sleep(Duration::from_millis(400));
            }
            let started = std::time::Instant::now();
            let is_remote = to.starts_with("dsync:");
            let expected = if resume { 2 } else { 0 };
            if drops {
                transfer.abort();
            } else {
                cancel.cancel();
                let e = runtime.block_on(transfer).unwrap().unwrap_err();
                assert_eq!(e.kind(), ErrorKind::Cancelled, "{e}");
                // The other side ends on its own.
                assert!(is_remote || hidden(dir) == expected, "{to} {resume}");
            }
            while hidden(dir) != expected {
                assert!(started.elapsed() < Duration::from_secs(5), "{to} {resume}");
                std::thread::sleep(Duration::from_millis(5));
            }
            let time = started.elapsed();
            assert!(time < Duration::from_secs(3), "{to} {resume}: {time:?}");
            assert!(!dir.join("big").exists());
            if resume && drops {
                let r = dsync::sync(from, to, &again).unwrap();
                let kept = r.receiver.matched_bytes;
                assert!(kept >= 4 << 20, "{to}: {kept}");
                assert!(same(&t.path("src/big"), &dir.join("big")));
                assert_eq!(hidden(dir), 0);
            }
            let _ = fs::remove_dir_all(dir);
        }
    }
    // It stays cancelled.
    let mut cfg = Config::default();
    cfg.cancel.clone().cancel();
    let e = dsync::sync(&t.arg("src/"), &t.arg("local"), &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Cancelled);
    assert!(dsync::list(&t.arg("src"), &cfg).is_err());
    cfg.cancel = dsync::Cancel::new();
    assert_eq!(dsync::list(&t.arg("src"), &cfg).unwrap().len(), 2);
}

/// Without continuing, nothing that is already there is used either.
#[test]
fn removes_what_is_left() {
    let t = TempDir::new("clean");
    fs::create_dir_all(t.path("root/up/sub")).unwrap();
    let (url, cfg) = daemon(&t, false);
    let day = Duration::from_secs(86400);
    for (place, dir) in [
        (t.arg("root/up"), t.path("root/up")),
        (format!("{url}/up"), t.path("root/up")),
    ] {
        let leave = || {
            for name in [".a.dsync-part", ".a.dsync-log", "sub/.b.7-1.dsync-tmp", "c"] {
                fs::write(dir.join(name), "12345").unwrap();
            }
        };
        leave();
        let mut cfg = cfg.clone();
        let log = recorder(&mut cfg);
        let new = dsync::clean(&place, day, &cfg).unwrap();
        assert_eq!((new.removed.len(), new.newer, new.in_use), (0, 2, 0));
        cfg.options.dry_run = true;
        let found = dsync::clean(&place, Duration::ZERO, &cfg).unwrap();
        assert_eq!(hidden(&dir) + hidden(&dir.join("sub")), 3);
        cfg.options.dry_run = false;
        let removed = dsync::clean(&place, Duration::ZERO, &cfg).unwrap();
        assert_eq!(found, removed);
        let names: Vec<_> = removed.removed.iter().map(|l| &l.path[..]).collect();
        assert_eq!(names, [".a.dsync-part", "sub/.b.7-1.dsync-tmp"]);
        assert!(removed.bytes() <= 15 && removed.failed.is_empty());
        assert_eq!(log.lock().unwrap().len(), 4);
        assert_eq!(files(&dir), ["c"]);
        assert!(
            removed
                .to_json()
                .contains("\"in_use\":0,\"newer\":0,\"failed\":[]}")
        );

        let e = dsync::clean(&format!("{place}/none"), day, &cfg).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::NotFound, "{e}");

        // It is also what a transfer does with its own.
        leave();
        fs::write(t.path("src/a"), noise(20 << 20, 5)).unwrap();
        cfg.set("resume", "false").unwrap();
        let r = dsync::sync(&t.arg("src/"), &place, &cfg).unwrap();
        assert_eq!((r.errors(), hidden(&dir)), (0, 0));
        fs::remove_file(dir.join("a")).unwrap();
        dsync::clean(&place, Duration::ZERO, &cfg).unwrap();
    }
    // Not while it is needed.
    let place = format!("{url}/up");
    let (from, to, mut slow) = (t.arg("src/"), place.clone(), cfg.clone());
    slow.set("bwlimit", "20M").unwrap();
    let transfer = std::thread::spawn(move || dsync::sync(&from, &to, &slow).unwrap());
    while hidden(&t.path("root/up")) == 0 {
        std::thread::sleep(Duration::from_millis(5));
    }
    for place in [&place, &t.arg("root/up")] {
        let found = dsync::clean(place, Duration::ZERO, &cfg).unwrap();
        assert_eq!((found.removed.len(), found.in_use), (0, 1), "{found:?}");
    }
    assert_eq!(transfer.join().unwrap().errors(), 0);
    assert!(same(&t.path("src/a"), &t.path("root/up/a")));

    let e = dsync::clean("https://example.org/", day, &cfg).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Usage);
}

#[test]
fn copies_only_the_files_in_a_list() {
    let t = TempDir::new("list");
    fs::create_dir_all(t.path("root")).unwrap();
    let (url, cfg) = daemon(&t, false);
    for name in [
        "a",
        "b",
        "deep/x",
        "deep/y",
        "deep/er/1",
        "deep/er/2",
        "deep/er/z.log",
    ] {
        fs::write(t.path("src").join(name), name).unwrap();
        fs::create_dir_all(t.path("root/src/deep/er")).unwrap();
        fs::write(t.path("root/src").join(name), name).unwrap();
    }
    let list = "a\r\n\n./deep/er/\ndeep/er/1\n/deep/x\nnone\ndeep/none/x\n";
    fs::write(t.path("list"), list).unwrap();
    for (from, to, dir) in [
        (t.arg("src"), t.arg("local"), t.path("local")),
        (t.arg("src/"), format!("{url}/up"), t.path("root/up")),
        (format!("{url}/src"), t.arg("down"), t.path("down")),
    ] {
        let mut cfg = cfg.clone();
        let log = recorder(&mut cfg);
        cfg.set("files-from", &t.arg("list")).unwrap();
        cfg.set("exclude", "*.log").unwrap();
        let r = dsync::sync(&from, &to, &cfg).unwrap();
        assert_eq!(files(&dir), ["a", "deep/er/1", "deep/er/2", "deep/x"]);
        assert_eq!((r.receiver.files_transferred, r.errors()), (4, 2));
        // One is ignored because of its name, and the others because nobody asked.
        assert_eq!(r.sender.files_ignored, 1);
        let mut failed: Vec<_> = r.failed.iter().map(|e| (&e.path[..], e.kind)).collect();
        failed.sort_by_key(|(path, _)| *path);
        let missing = ErrorKind::NotFound;
        assert_eq!(failed, [("deep/none/x", missing), ("none", missing)]);
        let json = r.to_json();
        assert!(
            json.contains("{\"path\":\"none\",\"code\":\"not_found\","),
            "{json}"
        );
        let log = log.lock().unwrap();
        let warnings = log.iter().filter(|l| l.starts_with("warning"));
        assert_eq!(warnings.count(), 2, "{log:?}");
    }
    let usage = |change: &dyn Fn(&mut Config), from: &str| {
        let mut cfg = Config::default();
        cfg.options.files = Some(vec!["a".into()]);
        change(&mut cfg);
        let e = dsync::sync(from, &t.arg("local"), &cfg).unwrap_err();
        assert_eq!(e.kind(), ErrorKind::Usage, "{e}");
    };
    usage(&|cfg| cfg.options.delete = true, &t.arg("src"));
    usage(&|cfg| cfg.two_way = true, &t.arg("src"));
    usage(
        &|cfg| cfg.options.files = Some(vec!["../a".into()]),
        &t.arg("src"),
    );
    usage(&|_| {}, &t.arg("src/a"));
    usage(&|_| {}, "https://example.org/a");
}

/// Each file with what is wrong with it, from both sides.
#[test]
fn tells_why_files_failed() {
    let t = TempDir::new("reasons");
    fs::create_dir_all(t.path("root/up/taken/by")).unwrap();
    fs::write(t.path("root/up/taken/by/files"), "x").unwrap();
    let (url, cfg) = daemon(&t, false);
    fs::write(t.path("src/taken"), "a file").unwrap();
    fs::write(t.path("src/ok"), "ok").unwrap();
    let up = format!("{url}/up");
    let r = dsync::sync(&t.arg("src/"), &up, &cfg).unwrap();
    assert_eq!((r.errors(), r.failed.len()), (1, 1));
    assert_eq!(r.failed[0].path, "taken");
    assert_eq!(r.failed[0].kind, ErrorKind::Conflict, "{:?}", r.failed);
    let local = t.arg("root/up");
    for place in [&up, &local] {
        let r = dsync::remove(place, &["taken", "ok2", "../x"], &cfg).unwrap();
        let failed: Vec<_> = r.failed.iter().map(|e| &e.path[..]).collect();
        assert_eq!(failed, ["taken", "../x"]);
        assert_eq!(r.failed[0].kind, ErrorKind::Conflict, "{:?}", r.failed);
    }
}
