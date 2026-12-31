//! Two directories that are kept the same, against a daemon.

use dsync::{Config, Event, Events, Prefer, Report, ServeConfig};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant, SystemTime};

struct Pair {
    dir: PathBuf,
    url: String,
    cfg: Config,
    log: Arc<Mutex<Vec<String>>>,
}

impl Pair {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dsync-watch-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("a")).unwrap();
        fs::create_dir_all(dir.join("srv/b")).unwrap();
        // SAFETY: every test sets the same value before it reads any.
        unsafe { std::env::set_var("DSYNC_CACHE_DIR", std::env::temp_dir().join("dsync-watch")) };
        let (tx, rx) = mpsc::channel();
        let mut serve = ServeConfig::new(dir.join("srv"), "secret");
        serve.listen = "127.0.0.1:0".parse().unwrap();
        serve.cert_dir = dir.join("cert");
        serve.events = Events::new(move |e| {
            if let Event::Info(text) = e {
                let _ = tx.send(text.to_string());
            }
        });
        std::thread::spawn(move || dsync::serve(serve).unwrap());
        let text = rx.recv().unwrap();
        let addr = text
            .split(" on ")
            .nth(1)
            .unwrap()
            .split(',')
            .next()
            .unwrap();
        let print = text.rsplit(' ').next().unwrap();
        let mut cfg = Config::default();
        cfg.two_way = true;
        cfg.token = Some("secret".into());
        cfg.fingerprint = Some(dsync::parse_fingerprint(print).unwrap());
        let log = Arc::new(Mutex::new(Vec::new()));
        let sink = log.clone();
        cfg.events = Events::new(move |e| {
            let line = match e {
                Event::Warning(s) => format!("warning {s}"),
                Event::File(s) => s.to_string(),
                Event::Deleted(s) => format!("deleted {s}"),
                Event::Watching { .. } => "watching".into(),
                _ => return,
            };
            sink.lock().unwrap().push(line);
        });
        Self {
            url: format!("dsync://{addr}/b"),
            dir,
            cfg,
            log,
        }
    }

    fn a(&self, path: &str) -> PathBuf {
        self.dir.join("a").join(path)
    }

    fn b(&self, path: &str) -> PathBuf {
        self.dir.join("srv/b").join(path)
    }

    fn sync(&self) -> dsync::Result<Report> {
        dsync::sync(self.a("").to_str().unwrap(), &self.url, &self.cfg)
    }

    /// What happened since the last time.
    fn log(&self) -> Vec<String> {
        let mut log = std::mem::take(&mut *self.log.lock().unwrap());
        log.sort();
        log
    }

    fn same(&self) -> bool {
        tree(&self.a("")) == tree(&self.b(""))
    }

    fn wait(&self, what: &str, done: impl Fn() -> bool) {
        let end = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < end, "{what}: {:?}", self.log());
            std::thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

type Contents = (Vec<u8>, SystemTime);

/// Everything in a directory. Only files have contents.
fn tree(root: &Path) -> Vec<(PathBuf, Option<Contents>)> {
    let mut found = Vec::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for item in fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = item.path();
            let rel = path.strip_prefix(root).unwrap().to_path_buf();
            if path.is_dir() {
                dirs.push(path);
                found.push((rel, None));
            } else if let (Ok(data), Ok(meta)) = (fs::read(&path), fs::metadata(&path)) {
                found.push((rel, Some((data, meta.modified().unwrap()))));
            }
        }
    }
    found.sort();
    found
}

fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed | 1;
    let next = |_| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 24) as u8
    };
    (0..len).map(next).collect()
}

fn set_time(path: &Path, seconds: u64) {
    let time = SystemTime::UNIX_EPOCH + Duration::from_secs(seconds);
    let file = fs::File::options().write(true).open(path).unwrap();
    file.set_modified(time).unwrap();
}

#[test]
fn synchronizes_both_ways() {
    let mut t = Pair::new("both");
    let big = noise(20 << 20, 5);
    fs::create_dir_all(t.a("x/y")).unwrap();
    fs::write(t.a("x/y/big"), &big).unwrap();
    fs::write(t.a("only-a"), "a").unwrap();
    fs::create_dir_all(t.b("z")).unwrap();
    fs::write(t.b("z/only-b"), "b").unwrap();
    // The same contents, but not the same time.
    fs::write(t.a("equal"), "same").unwrap();
    fs::write(t.b("equal"), "same").unwrap();
    set_time(&t.a("equal"), 1_000_000_000);

    t.cfg.options.dry_run = true;
    t.sync().unwrap();
    assert_eq!(
        t.log(),
        [
            "-> only-a",
            "-> x",
            "-> x/y",
            "-> x/y/big",
            "<- z",
            "<- z/only-b"
        ]
    );
    t.cfg.options.dry_run = false;
    assert!(!t.b("x").exists());

    let r = t.sync().unwrap();
    assert_eq!(
        (r.receiver.files_transferred, r.errors()),
        (3, 0),
        "{:?}",
        t.log()
    );
    assert_eq!(fs::read(t.b("x/y/big")).unwrap(), big);
    assert_eq!(fs::read(t.a("z/only-b")).unwrap(), b"b");
    let r = t.sync().unwrap();
    assert_eq!(
        (r.receiver.files_transferred, r.receiver.literal_bytes),
        (0, 0)
    );

    // Changes and deletions on both sides while nothing was running, and a file
    // that only has another name.
    t.log();
    fs::write(t.b("only-a"), "changed in b").unwrap();
    fs::remove_dir_all(t.b("z")).unwrap();
    fs::create_dir(t.a("new")).unwrap();
    fs::rename(t.a("x/y/big"), t.a("new/moved")).unwrap();
    fs::remove_dir_all(t.a("x")).unwrap();
    let r = t.sync().unwrap();
    assert_eq!(r.errors(), 0);
    assert!(
        r.receiver.literal_bytes < 100,
        "{}",
        r.receiver.literal_bytes
    );
    assert_eq!(fs::read(t.a("only-a")).unwrap(), b"changed in b");
    assert_eq!(fs::read(t.b("new/moved")).unwrap(), big);
    assert!(!t.a("z").exists() && !t.b("x").exists());
    let log = t.log();
    assert!(log.contains(&"-> x/y/big => new/moved".into()), "{log:?}");

    // Changed on both sides.
    fs::write(t.a("only-a"), "from a").unwrap();
    fs::write(t.b("only-a"), "from b, longer").unwrap();
    // Deleted on one side with a change inside.
    fs::remove_dir_all(t.b("new")).unwrap();
    fs::write(t.a("new/added"), "added").unwrap();
    let r = t.sync().unwrap();
    assert_eq!(r.errors(), 1, "{:?}", t.log());
    assert_eq!(fs::read(t.a("only-a")).unwrap(), b"from a");
    assert_eq!(fs::read(t.b("only-a")).unwrap(), b"from b, longer");
    assert_eq!(fs::read(t.b("new/added")).unwrap(), b"added");
    assert!(!t.a("new/moved").exists());
    t.cfg.prefer = Some(Prefer::Dst);
    assert_eq!(t.sync().unwrap().errors(), 0);
    assert_eq!(fs::read(t.a("only-a")).unwrap(), b"from b, longer");

    // A directory becomes a file, and the other way round.
    fs::remove_dir_all(t.a("new")).unwrap();
    fs::write(t.a("new"), "file").unwrap();
    fs::remove_file(t.a("equal")).unwrap();
    fs::create_dir(t.a("equal")).unwrap();
    fs::write(t.a("equal/1"), "1").unwrap();
    assert_eq!(t.sync().unwrap().errors(), 0, "{:?}", t.log());
    assert!(t.same());

    // An empty side is more likely a mistake.
    fs::remove_dir_all(t.b("")).unwrap();
    let e = t.sync().unwrap_err().to_string();
    assert!(e.contains("cannot read"), "{e}");
    fs::create_dir(t.b("")).unwrap();
    let e = t.sync().unwrap_err().to_string();
    assert!(e.contains("is gone"), "{e}");
    assert!(t.a("equal/1").exists());
    t.cfg.options.delete = true;
    t.sync().unwrap();
    assert!(t.same() && !t.a("equal").exists());
}

#[test]
fn watches() {
    let t = Pair::new("watch");
    fs::write(t.a("first"), "1").unwrap();
    let (src, url, cfg) = (t.a(""), t.url.clone(), t.cfg.clone());
    std::thread::spawn(move || dsync::watch(src.to_str().unwrap(), &url, &cfg));
    t.wait("start", || {
        t.log.lock().unwrap().contains(&"watching".into())
    });
    assert!(t.same());

    fs::write(t.a("from-a"), "a").unwrap();
    t.wait("new in a", || t.same());
    fs::create_dir_all(t.b("deep/er")).unwrap();
    fs::write(t.b("deep/er/from-b"), "b").unwrap();
    t.wait("new in b", || t.same());
    fs::write(t.a("deep/er/from-b"), "changed in a").unwrap();
    t.wait("changed in a", || t.same());
    let big = noise(9 << 20, 3);
    fs::write(t.b("big"), &big).unwrap();
    t.wait("large", || t.same());
    fs::rename(t.a("big"), t.a("deep/big")).unwrap();
    t.wait("moved", || t.same());
    fs::remove_dir_all(t.b("deep")).unwrap();
    t.wait("deleted", || t.same());
    assert!(!t.a("deep").exists());
    // Many at once, on both sides.
    for i in 0..300 {
        let (dir, other) = (t.a(&format!("m{}", i % 7)), t.b(&format!("n{}", i % 5)));
        fs::create_dir_all(&dir).unwrap();
        fs::create_dir_all(&other).unwrap();
        fs::write(dir.join(i.to_string()), i.to_string()).unwrap();
        fs::write(other.join(i.to_string()), i.to_string()).unwrap();
    }
    t.wait("many", || t.same() && tree(&t.a("")).len() == 614);
    let log = t.log();
    assert!(!log.iter().any(|l| l.starts_with("warning")), "{log:?}");
    // One file again and again.
    for i in 0..200 {
        fs::write(t.a("busy"), format!("{i}")).unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    t.wait("busy", || t.same());
    assert_eq!(fs::read(t.b("busy")).unwrap(), b"199");
    assert_eq!(fs::read(t.a("busy")).unwrap(), b"199");
}

/// What is changed the moment it has arrived is a change like any other.
#[test]
fn notices_changes_at_once() {
    let t = Pair::new("race");
    let (src, url, cfg) = (t.a(""), t.url.clone(), t.cfg.clone());
    std::thread::spawn(move || dsync::watch(src.to_str().unwrap(), &url, &cfg));
    t.wait("start", || t.log().iter().any(|l| l == "watching"));
    for i in 0..60 {
        let name = i.to_string();
        let (from, to) = match i % 2 {
            0 => (t.a(&name), t.b(&name)),
            _ => (t.b(&name), t.a(&name)),
        };
        fs::write(&from, "new").unwrap();
        let end = Instant::now() + Duration::from_secs(20);
        while !to.exists() {
            assert!(Instant::now() < end, "{name}: {:?}", t.log());
        }
        fs::write(&to, "changed at once").unwrap();
        t.wait(&name, || fs::read(&from).unwrap() == b"changed at once");
    }
}

#[test]
fn watches_one_direction() {
    let mut t = Pair::new("one");
    t.cfg.two_way = false;
    fs::write(t.a("1"), "1").unwrap();
    fs::write(t.b("other"), "b").unwrap();
    let (dst, url, cfg) = (t.a(""), t.url.clone(), t.cfg.clone());
    // From the remote side this time.
    std::thread::spawn(move || dsync::watch(&url, dst.to_str().unwrap(), &cfg));
    t.wait("start", || t.a("other").exists());
    fs::write(t.b("new"), "new").unwrap();
    t.wait("new", || t.a("new").exists());
    // What is changed here is replaced, and what is new stays here.
    fs::write(t.a("new"), "changed").unwrap();
    t.wait("replaced", || fs::read(t.a("new")).unwrap() == b"new");
    fs::remove_file(t.b("new")).unwrap();
    fs::write(t.b("last"), "last").unwrap();
    t.wait("last", || t.a("last").exists());
    assert!(t.a("new").exists() && t.a("1").exists() && !t.b("1").exists());
}

#[test]
fn keeps_old_versions_on_both_sides() {
    let mut t = Pair::new("backup");
    t.cfg.set("backup-dir", ".old").unwrap();
    for name in ["1", "2", "3", "4"] {
        fs::write(t.a(name), name).unwrap();
    }
    fs::create_dir_all(t.b("dir")).unwrap();
    fs::write(t.b("dir/5"), "5").unwrap();
    assert_eq!(t.sync().unwrap().errors(), 0);
    fs::write(t.a("1"), "changed in a").unwrap();
    fs::write(t.b("2"), "changed in b").unwrap();
    fs::remove_file(t.a("3")).unwrap();
    fs::remove_dir_all(t.b("dir")).unwrap();

    // Nothing is done if it is too much on one side.
    t.cfg.set("max-delete", "0").unwrap();
    for dry_run in [true, false] {
        t.cfg.options.dry_run = dry_run;
        let e = t.sync().unwrap_err();
        assert_eq!(e.kind(), dsync::ErrorKind::Conflict, "{e}");
        assert!(e.to_string().starts_with("1 files would"), "{e}");
    }
    assert_eq!(fs::read(t.b("1")).unwrap(), b"1");
    t.cfg.set("max-delete", "1").unwrap();
    assert_eq!(t.sync().unwrap().errors(), 0);
    let read = |path: PathBuf| fs::read_to_string(path).unwrap();
    assert_eq!(read(t.b(".old/1")), "1");
    assert_eq!(read(t.b(".old/3")), "3");
    assert_eq!(read(t.a(".old/2")), "2");
    assert_eq!(read(t.a(".old/dir/5")), "5");
    assert_eq!(read(t.a("2")), "changed in b");
    assert!(!t.a("dir").exists() && !t.b("3").exists());
    // Each side has its own.
    assert_eq!(t.sync().unwrap().receiver.files_transferred, 0);
    assert!(!t.a(".old/1").exists() && !t.b(".old/2").exists());

    t.cfg.set("backup-dir", "/old").unwrap();
    assert_eq!(t.sync().unwrap_err().kind(), dsync::ErrorKind::Usage);
}

#[test]
fn stops_watching_before_too_much_is_deleted() {
    let mut t = Pair::new("max");
    t.cfg.set("max-delete", "2").unwrap();
    for name in ["1", "2", "3", "4"] {
        fs::write(t.a(name), name).unwrap();
    }
    t.sync().unwrap();
    fs::remove_file(t.a("1")).unwrap();
    fs::remove_file(t.a("2")).unwrap();
    let (src, url, cfg) = (t.a(""), t.url.clone(), t.cfg.clone());
    let watching = std::thread::spawn(move || dsync::watch(src.to_str().unwrap(), &url, &cfg));
    t.wait("two", || !t.b("1").exists() && !t.b("2").exists());
    fs::write(t.a("5"), "5").unwrap();
    t.wait("5", || t.b("5").exists());
    // All at once.
    fs::create_dir(t.dir.join("out")).unwrap();
    fs::create_dir(t.a("dir")).unwrap();
    for name in ["6", "7", "8"] {
        fs::write(t.a("dir").join(name), name).unwrap();
    }
    t.wait("dir", || t.b("dir/8").exists() && t.b("dir/7").exists());
    fs::rename(t.a("dir"), t.dir.join("out/dir")).unwrap();
    let e = watching.join().unwrap().unwrap_err();
    assert!(e.to_string().starts_with("3 files would"), "{e}");
    assert!(t.b("dir/6").exists());
}
