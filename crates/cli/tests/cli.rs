//! The command itself, including transfers "over SSH" to this machine
//! through a stand-in for the ssh client.
#![cfg(unix)]

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

const DSYNC: &str = env!("CARGO_BIN_EXE_dsync");

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("dsync-cli-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("src/sub")).unwrap();
        // Runs the remote command locally: ssh [-G] [-o OPT]... HOST COMMAND
        fs::write(
            dir.join("ssh.sh"),
            "while :; do case $1 in -o) shift 2;; -G) echo hostname 127.0.0.1; exit;; *) break;; esac; done\n\
             shift; echo $$ >>\"$0.pids\"; exec sh -c \"exec $*\"\n",
        )
        .unwrap();
        Self(dir)
    }

    fn arg(&self, rel: &str) -> String {
        format!("{}/{rel}", self.0.display())
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(DSYNC);
        command
            .args(["--ssh", &format!("sh {}", self.arg("ssh.sh"))])
            .args(["--remote-dsync", DSYNC])
            .args(args);
        command
    }

    fn dsync(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).into_owned()
}

fn check(o: &Output) {
    assert!(
        o.status.success(),
        "{:?}\n{}",
        o.status,
        String::from_utf8_lossy(&o.stderr)
    );
}

fn roundtrip(transport: &str) {
    let t = TempDir::new(transport);
    // Enough data for extra connections and segments.
    let big: Vec<u8> = (0..40u32 << 18)
        .flat_map(|i| i.wrapping_mul(0x9e37_79b1).to_le_bytes())
        .collect();
    fs::write(t.0.join("src/big.bin"), &big).unwrap();
    fs::write(t.0.join("src/sub/a.txt"), "hello").unwrap();
    let remote = format!("me@test:{}", t.arg("remote"));

    // What a dry run would do is listed here, not on the server.
    let o = t.dsync(&["-n", "--transport", transport, &t.arg("src/"), &remote]);
    check(&o);
    assert_eq!(stdout(&o), "big.bin\nsub/a.txt\n");
    assert!(!t.0.join("remote").exists());

    let o = t.dsync(&["-v", "--transport", transport, &t.arg("src/"), &remote]);
    check(&o);
    assert!(fs::read(t.0.join("remote/big.bin")).unwrap() == big);

    let o = t.dsync(&[
        "--json",
        "--transport",
        transport,
        &format!("{remote}/"),
        &t.arg("back"),
    ]);
    check(&o);
    assert!(
        stdout(&o).contains("\"files_transferred\":2"),
        "{}",
        stdout(&o)
    );
    assert!(fs::read(t.0.join("back/big.bin")).unwrap() == big);

    fs::remove_file(t.0.join("src/sub/a.txt")).unwrap();
    let o = t.dsync(&[
        "-v",
        "--delete",
        "--transport",
        transport,
        &t.arg("src/"),
        &remote,
    ]);
    check(&o);
    assert!(String::from_utf8_lossy(&o.stderr).contains("deleting sub/a.txt"));
    assert!(!t.0.join("remote/sub/a.txt").exists());
}

#[test]
fn over_ssh_tunnel() {
    roundtrip("ssh");
}

#[test]
fn over_direct_udp() {
    roundtrip("direct");
}

#[test]
fn over_direct_tcp() {
    roundtrip("tcp");
}

#[test]
fn over_auto() {
    roundtrip("auto");
}

/// Interrupts an upload once the server has begun to write.
fn interrupt(transport: &str, stop_server: bool) {
    let t = TempDir::new(&format!("stop-{transport}-{stop_server}"));
    let big = fs::File::create(t.0.join("src/big.bin")).unwrap();
    big.set_len(4 << 30).unwrap();
    let mut client = t
        .command(&["--no-compress", "-j1", "--retries=0"])
        .args(["--transport", transport])
        .arg(t.arg("src/"))
        .arg(format!("me@test:{}", t.arg("remote")))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let files = || fs::read_dir(t.0.join("remote")).map_or(0, |d| d.count());
    let wait_for = |what: &str, done: &mut dyn FnMut() -> bool| {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(20), "{what}");
            std::thread::sleep(Duration::from_millis(20));
        }
    };
    // The directory for `sub` is there first, then the file and its log.
    wait_for("nothing was sent", &mut || files() == 3);
    if stop_server {
        let pids = fs::read_to_string(t.0.join("ssh.sh.pids")).unwrap();
        let server = pids.lines().next().unwrap();
        check(&Command::new("kill").arg(server).output().unwrap());
        wait_for("the client hangs", &mut || {
            client.try_wait().unwrap().is_some()
        });
        assert_eq!(client.wait().unwrap().code(), Some(1));
    } else {
        client.kill().unwrap();
        client.wait().unwrap();
        // What is complete can be used by the next attempt.
        wait_for("the server is left", &mut || !server_runs(&t));
        assert!([1, 3].contains(&files()));
    }
}

fn server_runs(t: &TempDir) -> bool {
    let pids = fs::read_to_string(t.0.join("ssh.sh.pids")).unwrap();
    pids.lines().any(|pid| {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|s| !s.contains(") Z "))
    })
}

/// Waits until some segments below `dir` are complete.
fn wait_for_segments(dir: &Path) {
    let start = Instant::now();
    let log = dir.join(".big.bin.dsync-log");
    while fs::metadata(&log).map_or(0, |m| m.len()) < 56 + 3 * 36 {
        assert!(start.elapsed() < Duration::from_secs(20), "nothing arrives");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn matched(o: &Output) -> u64 {
    let out = stdout(o);
    let (_, rest) = out.split_once("\"matched_bytes\":").expect("a report");
    rest.split_once(',').unwrap().0.parse().unwrap()
}

/// Interrupted transfers go on where they were, by themselves or started again.
#[test]
fn continues_large_files() {
    let t = TempDir::new("continue");
    let big: Vec<u8> = (0..100u32 << 18)
        .flat_map(|i| i.wrapping_mul(0x9e37_79b1).to_le_bytes())
        .collect();
    fs::write(t.0.join("src/big.bin"), &big).unwrap();
    let remote = format!("me@test:{}", t.arg("remote"));
    let ways = [
        (t.arg("src/"), remote.clone(), "remote"),
        (format!("{remote}/"), t.arg("back"), "back"),
    ];
    for (from, to, dir) in ways {
        let dir = t.0.join(dir);
        let args = [
            "--json",
            "--no-compress",
            "-j2",
            "--transport",
            "tcp",
            &from,
            &to,
        ];
        let start = || t.command(&args).stdout(Stdio::piped()).spawn().unwrap();
        for kill_client in [true, false] {
            let _ = fs::remove_dir_all(&dir);
            let _ = fs::remove_file(t.0.join("ssh.sh.pids"));
            let mut client = start();
            wait_for_segments(&dir);
            let output = if kill_client {
                client.kill().unwrap();
                client.wait().unwrap();
                while server_runs(&t) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                t.dsync(&args)
            } else {
                let pids = fs::read_to_string(t.0.join("ssh.sh.pids")).unwrap();
                let server = pids.lines().next().unwrap();
                check(&Command::new("kill").arg("-9").arg(server).output().unwrap());
                client.wait_with_output().unwrap()
            };
            check(&output);
            assert!(matched(&output) >= 3 * (8 << 20), "{}", stdout(&output));
            assert!(fs::read(dir.join("big.bin")).unwrap() == big);
            let left = fs::read_dir(&dir).unwrap().flatten();
            assert_eq!(left.filter(|f| f.path().is_file()).count(), 1);
        }
    }
}

#[test]
fn the_server_goes_away() {
    interrupt("ssh", true);
    interrupt("tcp", true);
    interrupt("direct", true);
}

#[test]
fn the_client_goes_away() {
    interrupt("ssh", false);
    interrupt("tcp", false);
    interrupt("direct", false);
}

/// Watches while the server is killed, and ends with Ctrl-C.
#[test]
fn watches_until_interrupted() {
    let t = TempDir::new("watch");
    let remote = format!("me@test:{}", t.arg("remote"));
    let mut client = t
        .command(&["watch", "--json", &t.arg("src"), &remote])
        .env("DSYNC_CACHE_DIR", t.arg("cache"))
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(client.stdout.take().unwrap()).lines();
    let there = |path: &str, contents: &str| {
        let end = Instant::now() + Duration::from_secs(20);
        while fs::read(t.0.join(path)).ok().as_deref() != Some(contents.as_bytes()) {
            assert!(Instant::now() < end, "{path}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    fs::write(t.0.join("src/a"), "a").unwrap();
    there("remote/a", "a");
    let pids = fs::read_to_string(t.0.join("ssh.sh.pids")).unwrap();
    let server = pids.lines().next().unwrap();
    check(&Command::new("kill").args(["-9", server]).output().unwrap());
    // Meanwhile, both sides change.
    fs::write(t.0.join("src/a"), "changed").unwrap();
    fs::write(t.0.join("remote/b"), "b").unwrap();
    there("remote/a", "changed");
    there("src/b", "b");
    // It tells so once that is done.
    assert!(lines.any(|l| l.unwrap().contains("\"to_src\":1")));
    let id = client.id().to_string();
    check(&Command::new("kill").args(["-INT", &id]).output().unwrap());
    assert!(client.wait().unwrap().success());
}

/// Measures all ways to a server, and nothing is left there.
#[test]
fn probes() {
    let t = TempDir::new("probe");
    fs::write(t.0.join("src/text"), "again and again\n".repeat(9999)).unwrap();
    let remote = format!("me@test:{}", t.arg("remote"));
    let o = t.dsync(&["probe", &t.arg("src"), &remote]);
    check(&o);
    let text = stdout(&o);
    for part in ["UDP", "TCP", "SSH", "upload", "fastest", "times less"] {
        assert!(text.contains(part), "{text}");
    }
    assert!(!text.contains("download"), "{text}");
    let o = t.dsync(&["probe", "--json", "--transport", "tcp", &remote]);
    check(&o);
    let text = stdout(&o);
    assert!(
        text.contains("\"fastest\":0") && !text.contains("SSH"),
        "{text}"
    );
    assert!(!t.0.join("remote").exists());
}

#[test]
fn exit_codes() {
    let t = TempDir::new("exit");
    assert_eq!(t.dsync(&["--version"]).status.code(), Some(0));
    assert_eq!(t.dsync(&["only-one"]).status.code(), Some(2));
    assert_eq!(t.dsync(&["--bogus", "a", "b"]).status.code(), Some(2));
    assert_eq!(
        t.dsync(&[&t.arg("missing"), &t.arg("dst")]).status.code(),
        Some(1)
    );
}

/// People get the error and a hint, programs one line of JSON.
#[test]
fn explains_errors() {
    let t = TempDir::new("errors");
    let missing = [&t.arg("missing"), &t.arg("dst")];
    let o = t.dsync(&[missing[0], missing[1]]);
    let text = String::from_utf8_lossy(&o.stderr).into_owned();
    let path = t.arg("missing");
    let expected = format!("dsync: error: there is no file or directory {path}\n");
    assert_eq!(text, expected);
    let o = t.dsync(&["--json", missing[0], missing[1]]);
    let expected = format!(
        "{{\"event\":\"error\",\"error\":{{\"code\":\"not_found\",\"message\":\"there is no \
         file or directory {path}\",\"hint\":null}}}}\n"
    );
    assert_eq!(stdout(&o), expected);
    assert!(o.stderr.is_empty());
    // The same from the other side.
    let o = t.dsync(&["--json", &format!("me@test:{path}"), &t.arg("dst")]);
    let text = stdout(&o);
    let expected = format!("\"message\":\"me@test: there is no file or directory {path}\"");
    assert!(
        text.contains("\"code\":\"not_found\"") && text.contains(&expected),
        "{text}"
    );
    let o = t.dsync(&["--remote-dsync", "/no/dsync", &t.arg("src"), "me@test:x"]);
    let text = String::from_utf8_lossy(&o.stderr);
    assert!(
        text.contains("cannot start `/no/dsync` on me@test") && text.contains("hint: "),
        "{text}"
    );
}

/// Both sides leave the same files alone, whichever of them reads the source.
#[test]
fn filters_over_ssh() {
    let t = TempDir::new("filters");
    for path in ["old.txt", "new.txt", "sub/new.log", "sub/new.txt"] {
        fs::write(t.0.join("src").join(path), path).unwrap();
    }
    let year = Duration::from_secs(365 * 86400);
    let age = |path: &str| {
        let file = fs::File::options()
            .append(true)
            .open(t.0.join(path))
            .unwrap();
        file.set_modified(std::time::SystemTime::now() - year)
            .unwrap();
    };
    age("src/old.txt");
    let remote = |dir: &str| format!("me@test:{}", t.arg(dir));
    let filters = [
        "--since",
        "7d",
        "--time",
        "modified",
        "--ignore-regex",
        r"\.log$",
    ];
    for (from, to, dir) in [
        (t.arg("src/"), remote("push"), "push"),
        (remote("src/"), t.arg("pull"), "pull"),
    ] {
        // These are only there, and one is as old as what is left alone.
        fs::create_dir_all(t.0.join(dir)).unwrap();
        for path in ["extra.txt", "extra.log", "extra-old.txt"] {
            fs::write(t.0.join(dir).join(path), "").unwrap();
        }
        age(&format!("{dir}/extra-old.txt"));
        let o = t
            .command(&["--json", "-v", "--delete"])
            .args(filters)
            .args([&from, &to])
            .output()
            .unwrap();
        check(&o);
        let text = stdout(&o);
        assert!(text.contains("\"files_ignored\":2,"), "{text}");
        assert!(
            text.contains("{\"event\":\"deleted\",\"path\":\"extra.txt\"}"),
            "{text}"
        );
        assert!(
            text.contains("{\"event\":\"file\",\"path\":\"sub/new.txt\"}"),
            "{text}"
        );
        let there = |path: &str| t.0.join(dir).join(path).exists();
        for path in ["new.txt", "sub/new.txt", "extra.log", "extra-old.txt"] {
            assert!(there(path), "{dir} {path}");
        }
        for path in ["old.txt", "sub/new.log", "extra.txt"] {
            assert!(!there(path), "{dir} {path}");
        }
    }
}

/// The configuration of the library for the same.
fn library(t: &TempDir, server: &str, transport: &str) -> dsync::Config {
    let mut cfg = dsync::Config::default();
    let ssh = format!("sh {}", t.arg("ssh.sh"));
    for (name, value) in [
        ("ssh", &ssh[..]),
        ("remote-dsync", server),
        ("transport", transport),
    ] {
        cfg.set(name, value).unwrap();
    }
    cfg
}

#[test]
fn lists_and_removes_over_ssh() {
    let t = TempDir::new("files");
    let remote = format!("me@test:{}", t.arg("src"));
    for transport in ["ssh", "direct", "tcp", "auto"] {
        let cfg = library(&t, DSYNC, transport);
        for name in ["a", "sub/b", "sub/c"] {
            fs::write(t.0.join("src").join(name), name).unwrap();
        }
        let paths = || -> Vec<String> {
            let entries = dsync::list(&remote, &cfg).unwrap();
            entries.into_iter().map(|e| e.path).collect()
        };
        assert_eq!(paths(), ["a", "sub/b", "sub/c"]);
        let r = dsync::remove(&remote, &["a", "sub/c", "none", "sub"], &cfg).unwrap();
        assert_eq!((r.receiver.files_deleted, r.errors()), (2, 1));
        assert_eq!(paths(), ["sub/b"]);
        let e = dsync::list(&format!("{remote}/none"), &cfg).unwrap_err();
        assert_eq!(e.kind(), dsync::ErrorKind::NotFound, "{e}");
    }
    assert!(!server_runs(&t));
}

/// What stays after both sides were killed.
#[test]
fn cleans_over_ssh() {
    let t = TempDir::new("clean");
    let big: Vec<u8> = (0..100u32 << 18)
        .flat_map(|i| i.wrapping_mul(0x9e37_79b1).to_le_bytes())
        .collect();
    fs::write(t.0.join("src/big.bin"), &big).unwrap();
    let remote = format!("me@test:{}", t.arg("remote"));
    let hidden = || {
        let items = fs::read_dir(t.0.join("remote")).unwrap().flatten();
        let names = items.map(|i| i.file_name().into_string().unwrap());
        names.filter(|n| n.starts_with('.')).count()
    };
    let start = |options: &[&str]| {
        let mut command = t.command(&["--no-compress", "--bwlimit", "40M", "--transport", "tcp"]);
        command.args(options).args([&t.arg("src/"), &remote]);
        command.spawn().unwrap()
    };
    let clean = |options: &[&str]| {
        let o = t.dsync(&[&["clean", "--json", &remote], options].concat());
        check(&o);
        stdout(&o)
    };
    let mut client = start(&[]);
    wait_for_segments(&t.0.join("remote"));
    let text = clean(&["--older-than", "0"]);
    assert!(
        text.contains("\"removed\":[],\"bytes\":0,\"in_use\":1"),
        "{text}"
    );
    // Nobody can clean up then.
    let pids = fs::read_to_string(t.0.join("ssh.sh.pids")).unwrap();
    let server = pids.lines().next().unwrap();
    check(&Command::new("kill").arg("-9").arg(server).output().unwrap());
    client.kill().unwrap();
    client.wait().unwrap();
    assert_eq!(hidden(), 2);
    let text = clean(&[]);
    assert!(text.contains("\"newer\":1"), "{text}");
    let text = clean(&["-n", "--older-than=0"]);
    assert!(text.contains("\"path\":\".big.bin.dsync-part\""), "{text}");
    assert_eq!(hidden(), 2);
    let o = t.dsync(&["clean", "-v", "--older-than=0s", &remote]);
    check(&o);
    let text = String::from_utf8_lossy(&o.stderr).into_owned();
    assert!(text.contains("deleting .big.bin.dsync-part"), "{text}");
    assert!(
        text.contains("1 file (") && text.contains(" removed"),
        "{text}"
    );
    assert_eq!(hidden(), 0);

    // With Ctrl-C, both sides clean up by themselves.
    for (options, left) in [(&["--no-resume"][..], 0), (&[], 2)] {
        let _ = fs::remove_file(t.0.join("ssh.sh.pids"));
        let mut client = start(options);
        match left {
            0 => std::thread::sleep(Duration::from_millis(1200)),
            _ => wait_for_segments(&t.0.join("remote")),
        }
        let pid = client.id().to_string();
        check(&Command::new("kill").args(["-INT", &pid]).output().unwrap());
        assert_eq!(client.wait().unwrap().code(), Some(130));
        while server_runs(&t) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(hidden(), left);
    }
    for args in [
        &["clean"][..],
        &["clean", "a", "b"],
        &["--older-than=1d", "a", "b"],
    ] {
        assert_eq!(t.dsync(args).status.code(), Some(2));
    }
}

/// From a file, and from the standard input.
#[test]
fn copies_a_list_over_ssh() {
    use std::io::Write;
    let t = TempDir::new("list");
    for name in ["a", "b", "sub/c"] {
        fs::write(t.0.join("src").join(name), name).unwrap();
    }
    let remote = format!("me@test:{}", t.arg("src"));
    let mut command = t.command(&["--json", "--files-from", "-", &remote, &t.arg("back")]);
    let mut child = command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(b"b\nsub\nnone\n").unwrap();
    drop(input);
    let o = child.wait_with_output().unwrap();
    assert_eq!(o.status.code(), Some(23));
    let text = stdout(&o);
    let failed = "\"failed\":[{\"path\":\"none\",\"code\":\"not_found\",";
    assert!(text.contains(failed), "{text}");
    assert!(t.0.join("back/b").exists() && t.0.join("back/sub/c").exists());
    assert!(!t.0.join("back/a").exists());
}

#[test]
fn protects_over_ssh() {
    let t = TempDir::new("protect");
    fs::create_dir_all(t.0.join("dst")).unwrap();
    let remote = format!("me@test:{}", t.arg("dst"));
    let sync = |version: &str, options: &[&str]| {
        fs::write(t.0.join("src/a"), version).unwrap();
        let mut command = t.command(options);
        let place = [t.arg("src/"), remote.clone()];
        command.arg("--delete").args(place).output().unwrap()
    };
    check(&sync("1", &[]));
    fs::write(t.0.join("dst/extra"), "").unwrap();
    let outside = t.arg("old");
    let o = sync("2.", &["--backup-dir", &outside, "--max-delete=0"]);
    assert_eq!(o.status.code(), Some(23));
    assert!(String::from_utf8_lossy(&o.stderr).contains("nothing was deleted: 1 files"));
    assert_eq!(fs::read(t.0.join("old/a")).unwrap(), b"1");
    check(&sync("3..", &["--backup-dir=.old", "--max-delete", "1"]));
    assert_eq!(fs::read(t.0.join("dst/.old/a")).unwrap(), b"2.");
    assert!(t.0.join("dst/.old/extra").exists() && !t.0.join("dst/extra").exists());
    let o = sync("4", &["--bwlimit", "1000"]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("needs a unit"));
}

/// Both sides of a transfer need not have the same version. `DSYNC_OLD` is an
/// older `dsync`, see checks.yml.
#[test]
#[ignore = "needs an older version in DSYNC_OLD"]
fn older_versions() {
    let old = std::env::var("DSYNC_OLD").expect("DSYNC_OLD");
    let t = TempDir::new("old");
    let mut big: Vec<u8> = (0..40u32 << 18)
        .flat_map(|i| i.wrapping_mul(0x9e37_79b1).to_le_bytes())
        .collect();
    fs::write(t.0.join("src/sub/a.txt"), "hello").unwrap();
    let source = |data: &[u8]| fs::write(t.0.join("src/big.bin"), data).unwrap();
    let remote = format!("me@test:{}", t.arg("remote"));
    // It cannot do everything, and says so.
    let version = Command::new(&old).arg("--version").output().unwrap();
    let is = |start: &str| stdout(&version).starts_with(start);
    if is("dsync 0.2.") {
        let options = ["watch", "--remote-dsync", &old];
        let mut watch = t.command(&options);
        let o = watch.args([&t.arg("src"), &remote]).output().unwrap();
        let text = String::from_utf8_lossy(&o.stderr);
        assert!(
            !o.status.success() && text.contains("0.3 or later"),
            "{text}"
        );
    }
    let old_server = ["--remote-dsync", &old, "--json"];
    let o = t
        .command(&old_server)
        .args(["--since", "7d", &t.arg("src"), &remote])
        .output()
        .unwrap();
    let text = stdout(&o);
    if is("dsync 0.2.") || is("dsync 0.3.") {
        assert!(
            text.contains("\"code\":\"incompatible\"") && text.contains("0.4 or later"),
            "{text}"
        );
    } else {
        check(&o);
    }
    if ["0.2.", "0.3.", "0.4.0", "0.4.1", "0.4.2"]
        .iter()
        .any(|v| is(&format!("dsync {v}")))
    {
        let cfg = library(&t, &old, "auto");
        fs::write(t.0.join("src/keep"), "").unwrap();
        let src = format!("me@test:{}", t.arg("src"));
        let listed = dsync::list(&src, &cfg).map(drop);
        let removed = dsync::remove(&src, &["keep"], &cfg).map(drop);
        for e in [listed.unwrap_err(), removed.unwrap_err()] {
            assert_eq!(e.kind(), dsync::ErrorKind::Incompatible, "{e}");
            assert!(e.to_string().contains("0.4.3 or later"), "{e}");
        }
        fs::remove_file(t.0.join("src/keep")).unwrap();
    }
    if ["0.2.", "0.3.", "0.4."]
        .iter()
        .any(|v| is(&format!("dsync {v}")))
    {
        let src = format!("me@test:{}", t.arg("src"));
        for (options, from, to) in [
            (["--backup-dir", ".old"], &t.arg("src"), &remote),
            (["--bwlimit", "10M"], &src, &t.arg("back")),
        ] {
            let mut command = t.command(&old_server);
            let text = stdout(&command.args(options).args([from, to]).output().unwrap());
            assert!(
                text.contains("\"code\":\"incompatible\"") && text.contains("0.5 or later"),
                "{text}"
            );
        }
        // This side can do these by itself.
        fs::create_dir_all(t.0.join("back/sub")).unwrap();
        fs::write(t.0.join("back/sub/a.txt"), "before").unwrap();
        for (options, from, to) in [
            (["--backup-dir", ".old"], format!("{src}/"), t.arg("back")),
            (["--bwlimit", "10M"], t.arg("src/"), remote.clone()),
        ] {
            let mut command = t.command(&old_server);
            check(&command.args(options).args([from, to]).output().unwrap());
        }
        assert_eq!(
            fs::read(t.0.join("back/.old/sub/a.txt")).unwrap(),
            b"before"
        );
    }
    if ["0.2.", "0.3.", "0.4.", "0.5."]
        .iter()
        .any(|v| is(&format!("dsync {v}")))
    {
        let mut cfg = library(&t, &old, "auto");
        let src = format!("me@test:{}", t.arg("src"));
        fs::create_dir_all(t.0.join("remote")).unwrap();
        let cleaned = dsync::clean(&remote, Duration::ZERO, &cfg).map(drop);
        cfg.options.files = Some(vec!["sub".into()]);
        let listed = dsync::sync(&src, &t.arg("back"), &cfg).map(drop);
        cfg.options.resume = false;
        let kept = dsync::sync(&t.arg("src"), &remote, &cfg).map(drop);
        for e in [cleaned.unwrap_err(), listed.unwrap_err(), kept.unwrap_err()] {
            assert_eq!(e.kind(), dsync::ErrorKind::Incompatible, "{e}");
            assert!(e.to_string().contains("0.6 or later"), "{e}");
        }
        // This side can do these by itself.
        cfg.options.resume = true;
        dsync::sync(&t.arg("src"), &remote, &cfg).unwrap();
        cfg.options.resume = false;
        cfg.options.files = None;
        dsync::sync(&src, &t.arg("back"), &cfg).unwrap();
    }
    // What it says about an error is passed on.
    let o = t
        .command(&old_server)
        .args([&format!("{remote}/missing"), &t.arg("back")])
        .output()
        .unwrap();
    let text = stdout(&o);
    let missing = ["does not exist", "there is no file or directory"];
    assert!(missing.iter().any(|m| text.contains(m)), "{text}");
    for (client, server) in [(DSYNC, old.as_str()), (&old, DSYNC)] {
        for transport in ["ssh", "direct", "tcp"] {
            let dir = t.arg("remote");
            let _ = fs::remove_dir_all(&dir);
            let _ = fs::remove_dir_all(t.0.join("back"));
            // New, unchanged and changed files, in both directions.
            for (step, transferred) in [2, 0, 1].into_iter().enumerate() {
                if step == 2 {
                    big[5 << 20] ^= 1;
                }
                if step != 1 {
                    source(&big);
                }
                for (from, to) in [
                    (t.arg("src/"), format!("me@test:{dir}")),
                    (format!("me@test:{dir}/"), t.arg("back")),
                ] {
                    let o = Command::new(client)
                        .args(["--ssh", &format!("sh {}", t.arg("ssh.sh"))])
                        .args(["--remote-dsync", server, "--json"])
                        .args(["--transport", transport, &from, &to])
                        .output()
                        .unwrap();
                    check(&o);
                    let expected = format!("\"files_transferred\":{transferred},");
                    assert!(stdout(&o).contains(&expected), "{step} {}", stdout(&o));
                }
                assert!(fs::read(t.0.join("back/big.bin")).unwrap() == big);
            }
            assert_eq!(fs::read(t.0.join("back/sub/a.txt")).unwrap(), b"hello");
        }
    }
}
