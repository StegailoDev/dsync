//! Deterministic benchmark datasets.
//!
//!   cargo run --release --example gen_dataset -- video OUT.bin BYTES [SEED]
//!   cargo run --release --example gen_dataset -- csv OUT_DIR TOTAL_BYTES FILES [SEED]
//!
//! `video` writes incompressible bytes (like encoded media). `csv` writes
//! market-data style CSV files with log-normally distributed sizes into a
//! deep, irregular directory tree.

use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

struct Rng(u64, u64);

impl Rng {
    fn new(seed: u64) -> Self {
        let mut s = seed ^ 0x9e37_79b9_7f4a_7c15;
        let mut next = || {
            s = s.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = s;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        Rng(next(), next())
    }
    fn u64(&mut self) -> u64 {
        // xorshift128+
        let mut s1 = self.0;
        let s0 = self.1;
        self.0 = s0;
        s1 ^= s1 << 23;
        self.1 = s1 ^ s0 ^ (s1 >> 17) ^ (s0 >> 26);
        self.1.wrapping_add(s0)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.u64() % n
    }
    fn f64(&mut self) -> f64 {
        (self.u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn normal(&mut self) -> f64 {
        let u1 = self.f64().max(1e-12);
        let u2 = self.f64();
        (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
    }
}

fn video(out: &Path, bytes: u64, seed: u64) -> std::io::Result<()> {
    if let Some(p) = out.parent() {
        fs::create_dir_all(p)?;
    }
    let mut rng = Rng::new(seed);
    let mut f = File::create(out)?;
    let mut buf = vec![0u8; 8 << 20];
    let mut left = bytes;
    while left > 0 {
        for chunk in buf.chunks_exact_mut(8) {
            chunk.copy_from_slice(&rng.u64().to_le_bytes());
        }
        let n = left.min(buf.len() as u64) as usize;
        f.write_all(&buf[..n])?;
        left -= n as u64;
    }
    Ok(())
}

const LEVELS: &[&[&str]] = &[
    &[
        "nyse", "nasdaq", "lse", "xetra", "tse", "hkex", "cme", "binance",
    ],
    &[
        "2019", "2020", "2021", "2022", "2023", "2024", "2025", "2026",
    ],
    &["q1", "q2", "q3", "q4"],
    &["desk-a", "desk-b", "desk-c", "desk-d", "desk-e", "desk-f"],
    &["momentum", "carry", "meanrev", "arb", "mm", "stat"],
    &["run-0", "run-1", "run-2", "run-3", "run-4"],
];
const SYMBOLS: &[&str] = &[
    "AAPL", "MSFT", "NVDA", "BTCUSD", "ETHUSD", "EURUSD", "ES", "NQ", "TSLA", "AMZN",
];
const VENUES: &[&str] = &["XNAS", "XNYS", "ARCX", "BATS", "IEXG", "EDGX"];

fn csv_tree(root: &Path, total: u64, files: usize, seed: u64) -> std::io::Result<()> {
    let mut rng = Rng::new(seed);
    // Log-normal sizes (sigma 1.0) scaled to the requested total.
    let raw: Vec<f64> = (0..files).map(|_| (rng.normal() * 1.0).exp()).collect();
    let sum: f64 = raw.iter().sum();
    let sizes: Vec<u64> = raw
        .iter()
        .map(|w| ((w / sum) * total as f64).max(4096.0) as u64)
        .collect();
    let mut used = std::collections::HashSet::new();
    for (i, size) in sizes.iter().enumerate() {
        let depth = 1 + rng.below(LEVELS.len() as u64) as usize;
        let mut dir = root.to_path_buf();
        for level in LEVELS.iter().take(depth) {
            dir.push(level[rng.below(level.len() as u64) as usize]);
        }
        let sym = SYMBOLS[rng.below(SYMBOLS.len() as u64) as usize];
        let mut path: PathBuf;
        let mut n = i;
        loop {
            path = dir.join(format!("{}-{:05}.csv", sym.to_lowercase(), n));
            if used.insert(path.clone()) {
                break;
            }
            n += files;
        }
        fs::create_dir_all(&dir)?;
        write_csv(&path, *size, sym, &mut rng)?;
    }
    Ok(())
}

fn write_csv(path: &Path, size: u64, sym: &str, rng: &mut Rng) -> std::io::Result<()> {
    let mut f = BufWriter::with_capacity(1 << 20, File::create(path)?);
    let header = b"ts,symbol,bid,ask,last,volume,side,venue,seq\n";
    f.write_all(header)?;
    let mut written = header.len() as u64;
    let mut ts: u64 = 1_700_000_000_000 + rng.below(50_000_000_000);
    let mut price: f64 = 20.0 + rng.f64() * 400.0;
    let mut seq: u64 = rng.below(1_000_000);
    let mut line = String::with_capacity(128);
    while written < size {
        use std::fmt::Write as _;
        ts += 1 + rng.below(250);
        price = (price * (1.0 + rng.normal() * 0.0004)).max(0.01);
        let spread = price * (0.0001 + rng.f64() * 0.0004);
        let volume = 1 + rng.below(5000);
        let side = if rng.below(2) == 0 { 'B' } else { 'S' };
        let venue = VENUES[rng.below(VENUES.len() as u64) as usize];
        seq += 1;
        line.clear();
        let _ = writeln!(
            line,
            "{ts},{sym},{:.4},{:.4},{:.4},{volume},{side},{venue},{seq}",
            price - spread / 2.0,
            price + spread / 2.0,
            price
        );
        f.write_all(line.as_bytes())?;
        written += line.len() as u64;
    }
    f.flush()
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let result = match args.first().map(String::as_str) {
        Some("video") if args.len() >= 3 => video(
            Path::new(&args[1]),
            args[2].parse().expect("bytes"),
            args.get(3).map_or(1, |s| s.parse().expect("seed")),
        ),
        Some("csv") if args.len() >= 4 => csv_tree(
            Path::new(&args[1]),
            args[2].parse().expect("total bytes"),
            args[3].parse().expect("files"),
            args.get(4).map_or(2, |s| s.parse().expect("seed")),
        ),
        _ => {
            eprintln!("usage: gen_dataset video OUT BYTES [SEED] | csv DIR TOTAL FILES [SEED]");
            std::process::exit(2);
        }
    };
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}
