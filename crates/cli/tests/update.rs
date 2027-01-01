//! `dsync update`, from a small stand-in for the website.

use std::collections::HashMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::Duration;

const CURRENT: &str = env!("CARGO_PKG_VERSION");
const PROGRAM: &str = if cfg!(windows) { "dsync.exe" } else { "dsync" };
const TARGET: &str = if cfg!(windows) {
    "x86_64-pc-windows-msvc"
} else if cfg!(target_arch = "aarch64") {
    "aarch64-unknown-linux-musl"
} else {
    "x86_64-unknown-linux-musl"
};

/// Another version with a name of the same length.
fn newer() -> String {
    format!("9{}", &CURRENT[1..])
}

struct Installed {
    dir: PathBuf,
    url: String,
}

impl Installed {
    /// Puts this dsync into a directory, and `files` on a website.
    fn new(name: &str, files: HashMap<String, Vec<u8>>) -> Self {
        let dir = std::env::temp_dir().join(format!("dsync-up-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::copy(env!("CARGO_BIN_EXE_dsync"), dir.join(PROGRAM)).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let files = Arc::new(files);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let files = files.clone();
                std::thread::spawn(move || serve(stream, &files));
            }
        });
        Self { dir, url }
    }

    fn run(&self, args: &[&str]) -> Output {
        let mut command = Command::new(self.dir.join(PROGRAM));
        command.args(args).env("DSYNC_BASE_URL", &self.url);
        command.output().unwrap()
    }

    fn version(&self) -> String {
        let o = self.run(&["--version"]);
        String::from_utf8(o.stdout).unwrap().trim().to_string()
    }

    /// Nothing is left but the program, on Windows after a moment.
    fn is_clean(&self) -> bool {
        (0..50).any(|_| {
            std::thread::sleep(Duration::from_millis(100));
            fs::read_dir(&self.dir).unwrap().count() == 1
        })
    }
}

impl Drop for Installed {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn serve(stream: TcpStream, files: &HashMap<String, Vec<u8>>) -> std::io::Result<()> {
    let mut out = stream.try_clone()?;
    let mut lines = BufReader::new(stream).lines();
    while let Some(first) = lines.next() {
        let first = first?;
        while lines.next().transpose()?.is_some_and(|l| !l.is_empty()) {}
        let path = first.split(' ').nth(1).unwrap_or_default();
        let (status, data) = match files.get(path) {
            Some(data) => ("200 OK", &data[..]),
            None => ("404 Not Found", &b""[..]),
        };
        let length = data.len();
        write!(out, "HTTP/1.1 {status}\r\ncontent-length: {length}\r\n\r\n")?;
        if !first.starts_with("HEAD") {
            out.write_all(data)?;
        }
    }
    Ok(())
}

/// A release whose program says that it is `says`.
fn release(version: &str, says: &str) -> HashMap<String, Vec<u8>> {
    let mut program = fs::read(env!("CARGO_BIN_EXE_dsync")).unwrap();
    let old = format!("dsync {CURRENT}");
    let new = format!("dsync {says}");
    assert_eq!(old.len(), new.len());
    let mut at = 0;
    let mut found = 0;
    while let Some(i) = program[at..]
        .windows(old.len())
        .position(|w| w == old.as_bytes())
    {
        program[at + i..][..new.len()].copy_from_slice(new.as_bytes());
        at += i + new.len();
        found += 1;
    }
    assert!(found > 0);

    let name = format!("dsync-{version}-{TARGET}");
    let entries = [
        (format!("{name}/"), &b""[..]),
        (format!("{name}/LICENSE"), &b"Do what you want"[..]),
        (format!("{name}/{PROGRAM}"), &program[..]),
    ];
    let (archive, suffix) = match cfg!(windows) {
        true => (zip(&entries), "zip"),
        false => (tar(&entries), "tar.gz"),
    };
    let path = format!("/dl/v{version}/{name}.{suffix}");
    let sum = format!("{}  {name}.{suffix}\n", sha256(&archive));
    HashMap::from([
        ("/dl/latest".into(), format!("v{version}\n").into_bytes()),
        (format!("{path}.sha256"), sum.into_bytes()),
        (path, archive),
    ])
}

fn tar(entries: &[(String, &[u8])]) -> Vec<u8> {
    let mut tar = Vec::new();
    for (name, data) in entries {
        let mut header = [0; 512];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..135].copy_from_slice(format!("{:011o}", data.len()).as_bytes());
        tar.extend(header);
        tar.extend(*data);
        tar.resize(tar.len().next_multiple_of(512), 0);
    }
    tar.extend([0; 1024]);
    let mut out = vec![0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 3];
    out.extend(miniz_oxide::deflate::compress_to_vec(&tar, 1));
    // Checksum and size, which are not looked at.
    out.extend([0; 8]);
    out
}

fn zip(entries: &[(String, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    for (name, data) in entries {
        let packed = miniz_oxide::deflate::compress_to_vec(data, 1);
        out.extend(b"PK\x03\x04\x14\0\0\0\x08\0");
        out.extend([0; 8]);
        out.extend((packed.len() as u32).to_le_bytes());
        out.extend((data.len() as u32).to_le_bytes());
        out.extend((name.len() as u16).to_le_bytes());
        out.extend([0; 2]);
        out.extend(name.as_bytes());
        out.extend(packed);
    }
    out.extend(b"PK\x01\x02");
    out.extend([0; 42]);
    out
}

fn sha256(data: &[u8]) -> String {
    let hash = ring::digest::digest(&ring::digest::SHA256, data);
    hash.as_ref().iter().map(|b| format!("{b:02x}")).collect()
}

fn text(o: &Output) -> String {
    let (out, err) = (&o.stdout, &o.stderr);
    format!(
        "{}{}",
        String::from_utf8_lossy(out),
        String::from_utf8_lossy(err)
    )
}

#[test]
fn installs_a_newer_version() {
    let newer = newer();
    let t = Installed::new("newer", release(&newer, &newer));
    let o = t.run(&["update", "-n"]);
    assert!(o.status.success(), "{}", text(&o));
    let expected = format!("dsync {newer} is available, {CURRENT} is installed");
    assert!(text(&o).contains(&expected), "{}", text(&o));
    assert_eq!(t.version(), format!("dsync {CURRENT}"));

    // This may belong to another update that is running.
    let old = t.dir.join(".dsync-update-1-1");
    fs::create_dir(&old).unwrap();
    let o = t.run(&["--json", "update"]);
    assert!(o.status.success(), "{}", text(&o));
    let expected = format!(
        "{{\"event\":\"update\",\"installed\":\"{CURRENT}\",\"version\":\"{newer}\",\"updated\":true,"
    );
    assert!(text(&o).starts_with(&expected), "{}", text(&o));
    assert_eq!(t.version(), format!("dsync {newer}"));
    fs::remove_dir(&old).unwrap();
    assert!(t.is_clean());
}

#[test]
fn keeps_the_latest_version() {
    // Somebody may have built a version that is not released yet.
    for latest in [CURRENT, "0.0.1"] {
        let files = HashMap::from([("/dl/latest".into(), format!("v{latest}\n").into_bytes())]);
        let t = Installed::new(&format!("same-{latest}"), files);
        for args in [&["update"][..], &["update", CURRENT]] {
            let o = t.run(args);
            assert!(o.status.success(), "{}", text(&o));
            let expected = format!("dsync {CURRENT} is installed already");
            assert!(text(&o).contains(&expected), "{}", text(&o));
        }
        assert!(t.is_clean());
    }
}

#[test]
fn installs_a_chosen_version() {
    // Of the same length, and older if possible.
    let (rest, last) = CURRENT.split_at(CURRENT.len() - 1);
    let chosen = format!("{rest}{}", if last == "0" { "1" } else { "0" });
    let mut files = release(&chosen, &chosen);
    files.remove("/dl/latest");
    let t = Installed::new("chosen", files);
    let o = t.run(&["update", "7.7.7"]);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        text(&o).contains("there is no dsync 7.7.7 for"),
        "{}",
        text(&o)
    );
    let o = t.run(&["update", "latest"]);
    assert_eq!(o.status.code(), Some(2), "{}", text(&o));
    let o = t.run(&["update", &format!("v{chosen}")]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(t.version(), format!("dsync {chosen}"));
    assert!(t.is_clean());
}

/// The program that works stays.
#[test]
fn refuses_what_is_wrong() {
    let newer = newer();
    let mut damaged = release(&newer, &newer);
    let (_, archive) = damaged
        .iter_mut()
        .find(|(path, _)| path.ends_with("zip") || path.ends_with("gz"))
        .unwrap();
    let middle = archive.len() / 2;
    archive[middle] ^= 1;
    let mut portal = HashMap::new();
    portal.insert("/dl/latest".into(), b"<html>Log in</html>".to_vec());
    for (name, files, expected) in [
        ("damaged", damaged, "\"code\":\"corrupt\""),
        ("another", release(&newer, CURRENT), "does not work here"),
        ("portal", portal, "does not name a version"),
        ("nothing", HashMap::new(), "\"code\":\"not_found\""),
    ] {
        let t = Installed::new(name, files);
        let o = t.run(&["--json", "update"]);
        assert_eq!(o.status.code(), Some(1), "{}", text(&o));
        assert!(text(&o).contains(expected), "{}", text(&o));
        assert_eq!(t.version(), format!("dsync {CURRENT}"));
        assert!(t.is_clean(), "{name}");
    }
}

#[cfg(unix)]
#[test]
fn removes_what_a_crash_has_left() {
    let t = Installed::new("crash", release(CURRENT, CURRENT));
    let old = t.dir.join(".dsync-update-1-1");
    fs::create_dir(&old).unwrap();
    fs::write(old.join("archive"), "a part").unwrap();
    let before = std::time::SystemTime::now() - Duration::from_secs(7200);
    let dir = fs::File::open(&old).unwrap();
    dir.set_modified(before).unwrap();
    assert!(t.run(&["update", "-n"]).status.success());
    assert!(old.exists());
    assert!(t.run(&["update"]).status.success());
    assert!(t.is_clean());
}

#[cfg(unix)]
#[test]
fn keeps_mode_and_links() {
    use std::os::unix::fs::PermissionsExt;
    let newer = newer();
    let t = Installed::new("links", release(&newer, &newer));
    let program = t.dir.join(PROGRAM);
    fs::set_permissions(&program, fs::Permissions::from_mode(0o750)).unwrap();
    let links = Installed::new("links-to", HashMap::new());
    let link = links.dir.join("link");
    std::os::unix::fs::symlink(&program, &link).unwrap();
    let mut command = Command::new(&link);
    let o = command.arg("update").env("DSYNC_BASE_URL", &t.url);
    let o = o.output().unwrap();
    assert!(o.status.success(), "{}", text(&o));
    assert!(fs::symlink_metadata(&link).unwrap().is_symlink());
    assert_eq!(t.version(), format!("dsync {newer}"));
    let mode = fs::metadata(&program).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o750);
}
