//! Client process for docs/engine-2b/lab/window.py. Only talks to loopback
//! and writes to an anonymous temporary file. No trackers or public discovery.
use std::{
    env,
    io::{self, Write},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY};
use shardis_engine::{
    network::{Monitor, Network},
    pieces::{BLOCK_SIZE, Block},
    storage::Part,
    wire::{MemoryBudget, SwarmOptions, V1},
};

const PIECE: u32 = 1 << 20;
const BLOCKS: usize = (PIECE / BLOCK_SIZE) as usize;

// Build one piece hash at a time. The position tags distinguish every block.
fn hash(index: u32) -> [u8; 20] {
    let mut sha = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
    let mut block = [0x5a; BLOCK_SIZE as usize];
    block[..4].copy_from_slice(&index.to_be_bytes());
    for begin in (0..PIECE).step_by(BLOCK_SIZE as usize) {
        block[4..8].copy_from_slice(&begin.to_be_bytes());
        sha.update(&block);
    }
    sha.finish().as_ref().try_into().unwrap()
}

#[derive(Default)]
struct Sample {
    memory: MemoryBudget,
    blocks: usize,
    sent: AtomicUsize,
    accepted: AtomicUsize,
    peak: AtomicUsize,
    milestones: Vec<OnceLock<Instant>>,
    begin: OnceLock<Instant>,
    end: OnceLock<Instant>,
}

impl Monitor for Sample {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.memory)
    }

    fn requested(&self, len: u32) {
        assert_eq!(len, BLOCK_SIZE);
        let sent = self.sent.fetch_add(1, Relaxed) + 1;
        self.peak
            .fetch_max(sent - self.accepted.load(Relaxed), Relaxed);
    }

    fn downloaded(&self, block: Block) {
        assert_eq!(block.len, BLOCK_SIZE);
        let now = self.accepted.fetch_add(1, Relaxed) + 1;
        if now.is_multiple_of(BLOCKS) {
            self.milestones[now / BLOCKS - 1]
                .set(Instant::now())
                .unwrap();
        }
        if now == self.blocks / 2 {
            self.begin.set(Instant::now()).unwrap();
        }
        if now == 7 * self.blocks / 8 {
            self.end.set(Instant::now()).unwrap();
        }
    }
}

fn signal(line: &str) -> io::Result<()> {
    println!("{line}");
    io::stdout().flush()?;
    let mut input = String::new();
    if io::stdin().read_line(&mut input)? == 0 {
        return Err(io::ErrorKind::BrokenPipe.into());
    }
    Ok(())
}

fn main() -> io::Result<()> {
    let mut args = env::args().skip(1).peekable();
    let invalid = || io::Error::other("run via docs/engine-2b/lab/window.py");
    let stalled = if args.next_if(|s| s == "--stalled").is_some() {
        args.next()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|n| (1..=128).contains(n))
            .ok_or_else(invalid)?
    } else {
        0
    };
    let mib: u32 = args
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(invalid)?;
    let peers: Vec<_> = args
        .take(9)
        .map(|p| {
            let port = p
                .parse::<u16>()
                .ok()
                .filter(|&p| p > 0)
                .ok_or_else(invalid)?;
            Ok::<_, io::Error>(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
        })
        .collect::<Result<_, _>>()?;
    if !matches!(mib, 8 | 128 | 256)
        || !(1..=8).contains(&peers.len())
        || (stalled != 0 && (mib != 8 || peers.len() != 2))
    {
        return Err(invalid());
    }
    let hashes: Vec<_> = (0..mib).map(hash).collect();
    let len = u64::from(mib) * u64::from(PIECE);
    let torrent = V1::new([49; 20], len, PIECE, &hashes)?;
    let file = Part {
        file: tempfile::tempfile()?,
        len,
        selected: true,
    };
    let sample = Arc::new(Sample {
        blocks: mib as usize * BLOCKS,
        milestones: (0..mib).map(|_| OnceLock::new()).collect(),
        ..Default::default()
    });
    let options = SwarmOptions {
        timeout: Duration::from_secs(180),
        request_timeout: Duration::from_secs(if stalled == 0 { 15 } else { 25 }),
        network: Network {
            // Negotiate BEP 10 for the optional reqq limit. The fixture
            // never advertises ut_pex or supplies further contacts.
            pex: true,
            monitor: Some(sample.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    signal("ready")?;
    let start = Instant::now();
    let result = torrent.download_to_disk(&peers, vec![file], &options)?;
    let elapsed = start.elapsed();
    let stats = result.stats;
    if stats.hash_failures != 0
        || stats.reused_bytes != 0
        || stats.selected_bytes != len
        || stats.network_bytes < len
        || sample.accepted.load(Relaxed) != sample.blocks
        || !(0..mib).all(|piece| result.verified.has_piece(piece))
    {
        return Err(io::Error::other("incomplete or corrupt payload"));
    }
    let steady = *sample.end.get().unwrap() - *sample.begin.get().unwrap();
    // The alpha.31 build of this fixture substitutes the monitor counter
    // since SwarmStats did not yet report the number of active requests.
    // The stall fixture withholds exactly N replies. Only that mode
    // expects retries, which the Python seeds check block for block.
    let peak = stats.peak_requests;
    if sample.sent.load(Relaxed) != sample.blocks + stalled
        || (stalled == 0 && peak != sample.peak.load(Relaxed))
        || !(1..=2048).contains(&peak)
    {
        return Err(io::Error::other("request count mismatch or duplicate"));
    }
    let milestones = sample
        .milestones
        .iter()
        .map(|t| (*t.get().unwrap() - start).as_nanos().to_string())
        .collect::<Vec<_>>()
        .join(",");
    signal(&format!(
        "{} {} {} {} {} {} {milestones}",
        elapsed.as_nanos(),
        steady.as_nanos(),
        peak,
        sample.sent.load(Relaxed) - sample.blocks,
        stats.network_bytes - len,
        stats.peak_disk_jobs
    ))
}

#[test]
fn fixture_tags_distinguish_positions() {
    assert_ne!(hash(0), hash(1));
    // Same independently generated reference as the Python peer test.
    assert_eq!(
        data_encoding::HEXLOWER.encode(&hash(1)),
        "92d9be62a38d5d831aebdfa3df5c9f3eb1254739"
    );
}
