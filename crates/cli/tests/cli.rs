//! The command itself, including transfers "over SSH" to this machine
//! through a stand-in for the ssh client.
#![cfg(unix)]

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};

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
             shift; exec sh -c \"$*\"\n",
        )
        .unwrap();
        Self(dir)
    }

    fn arg(&self, rel: &str) -> String {
        format!("{}/{rel}", self.0.display())
    }

    fn dsync(&self, args: &[&str]) -> Output {
        Command::new(DSYNC)
            .args([
                "--ssh",
                &format!("sh {}", self.arg("ssh.sh")),
                "--remote-dsync",
                DSYNC,
            ])
            .args(args)
            .output()
            .unwrap()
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
fn over_auto() {
    roundtrip("auto");
}

#[test]
fn exit_codes() {
    let t = TempDir::new("exit");
    assert_eq!(t.dsync(&["--version"]).status.code(), Some(0));
    assert_eq!(t.dsync(&["only-one"]).status.code(), Some(2));
    assert_eq!(t.dsync(&["--bogus", "a", "b"]).status.code(), Some(1));
    assert_eq!(
        t.dsync(&[&t.arg("missing"), &t.arg("dst")]).status.code(),
        Some(1)
    );
}
