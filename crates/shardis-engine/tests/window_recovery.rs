//! Synthetic loopback recovery of one of three simultaneous Shardis downloads.
//! Run cargo test --locked --release -p shardis-engine --test window_recovery
//! with -- --ignored --nocapture. All three jobs share a single memory budget.
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    network::{Monitor, Network, Scope},
    pieces::{BLOCK_SIZE, Block},
    storage::Part,
    wire::{MemoryBudget, SwarmOptions, V1},
};
use std::{
    fs, io,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};
use tempfile::NamedTempFile;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener,
        tcp::{ReadHalf, WriteHalf},
    },
    sync::{Barrier, Notify, mpsc},
    time::{sleep_until, timeout},
};

const BLOCK: usize = BLOCK_SIZE as usize;
const MIB: usize = 1 << 20;
const LATENCY: Duration = Duration::from_millis(100);
const FAST: Duration = Duration::from_millis(4);
const SLOW: Duration = Duration::from_millis(80);
const BIN_MS: u64 = 250;
const PAIRS: usize = 4;

struct Session {
    memory: MemoryBudget,
    ready: Barrier,
    started: OnceLock<Instant>,
    released: OnceLock<Instant>,
    wake: Notify,
    connections: AtomicUsize,
}

struct Observer {
    session: Arc<Session>,
    requested: AtomicUsize,
    accepted: Mutex<Vec<Instant>>,
}

impl Monitor for Observer {
    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.session.memory)
    }

    fn peer_connected(&self, _: SocketAddr) {
        self.session.connections.fetch_add(1, Relaxed);
    }

    fn requested(&self, len: u32) {
        assert_eq!(len, BLOCK_SIZE);
        self.requested.fetch_add(1, Relaxed);
    }

    fn downloaded(&self, block: Block) {
        assert_eq!(block.len, BLOCK_SIZE);
        self.accepted.lock().unwrap().push(Instant::now());
    }
}

struct Transfer {
    accepted: Vec<Instant>,
    peak: usize,
}

fn download(
    session: Arc<Session>,
    address: SocketAddr,
    id: u8,
    data: &[u8],
) -> io::Result<Transfer> {
    let hashes: Vec<[u8; 20]> = data
        .as_chunks::<MIB>()
        .0
        .iter()
        .map(|piece| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, piece)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect();
    let len = data.len() as u64;
    let torrent = V1::new([id; 20], len, MIB as u32, &hashes)?;
    let output = NamedTempFile::new()?;
    let file = Part {
        file: output.reopen()?,
        len,
        selected: true,
    };
    let observer = Arc::new(Observer {
        session,
        requested: AtomicUsize::new(0),
        accepted: Mutex::new(Vec::with_capacity(data.len() / BLOCK)),
    });
    let options = SwarmOptions {
        timeout: Duration::from_secs(60),
        request_timeout: Duration::from_secs(25),
        network: Network {
            scope: Scope::Loopback,
            monitor: Some(observer.clone()),
            ..Default::default()
        },
        ..Default::default()
    };
    let result = torrent.download_to_disk(&[address], vec![file], &options)?;
    let stats = result.stats;
    assert_eq!(stats.addresses, [address]);
    assert_eq!(stats.reconnections, 0);
    assert_eq!(stats.hash_failures, 0);
    assert_eq!(stats.by_peer, [len]);
    assert_eq!(stats.network_bytes, len);
    assert_eq!(stats.selected_bytes, len);
    assert_eq!(stats.reused_bytes, 0);
    for piece in 0..hashes.len() as u32 {
        assert!(result.verified.has_piece(piece));
    }
    assert!(fs::read(output.path())? == data);
    let accepted = std::mem::take(&mut *observer.accepted.lock().unwrap());
    assert_eq!(accepted.len(), data.len() / BLOCK);
    assert_eq!(observer.requested.load(Relaxed), accepted.len());
    Ok(Transfer {
        accepted,
        peak: stats.peak_requests,
    })
}

type Request = (Instant, usize);

// Read independently of the sender. Each block's propagation delay starts
// when the REQUEST arrives, even if a previous response is still waiting.
async fn receive(
    mut reader: ReadHalf<'_>,
    bytes: usize,
    tx: mpsc::Sender<Request>,
) -> io::Result<()> {
    let mut seen = vec![false; bytes / BLOCK];
    let mut remaining = seen.len();
    while remaining > 0 {
        let n = reader.read_u32().await? as usize;
        let mut frame = [0; 13];
        assert!(n <= frame.len());
        reader.read_exact(&mut frame[..n]).await?;
        if n == 0 || matches!(frame[0], 2..=4) {
            continue;
        }
        assert_eq!((n, frame[0]), (13, 6));
        let index = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
        let begin = u32::from_be_bytes(frame[5..9].try_into().unwrap()) as usize;
        assert!(index < bytes / MIB && begin < MIB && begin.is_multiple_of(BLOCK));
        assert_eq!(frame[9..], BLOCK_SIZE.to_be_bytes());
        let offset = index * MIB + begin;
        assert!(!std::mem::replace(&mut seen[offset / BLOCK], true));
        remaining -= 1;
        tx.try_send((Instant::now(), offset)).unwrap();
    }
    Ok(())
}

async fn send(
    mut writer: WriteHalf<'_>,
    data: &[u8],
    mut requests: mpsc::Receiver<Request>,
    session: &Session,
    mut slow: bool,
) -> io::Result<usize> {
    let mut queued = 0;
    let mut packet = vec![0; BLOCK + 13];
    packet[..4].copy_from_slice(&(BLOCK_SIZE + 9).to_be_bytes());
    packet[4] = 7;
    let mut free = Instant::now();
    while let Some((received, offset)) = requests.recv().await {
        // Only the next reply owns a deadline. Interrupt even an ongoing
        // slow wait and reschedule pending replies without skipping propagation.
        loop {
            let interval = if slow { SLOW } else { FAST };
            let due = free.max(received + LATENCY) + interval;
            tokio::select! {
                biased;
                _ = session.wake.notified(), if slow => {
                    free = *session.released.get().unwrap();
                    slow = false;
                }
                _ = sleep_until(due.into()) => break,
            }
        }
        if session.released.get().is_some_and(|&at| received < at) {
            queued += 1;
        }
        packet[5..13].copy_from_slice(&data[offset..offset + 8]);
        packet[13..].copy_from_slice(&data[offset..offset + BLOCK]);
        writer.write_all(&packet).await?;
        // A late timer or a stalled write must not buy a subsequent burst.
        free = Instant::now();
    }
    Ok(queued)
}

async fn job(session: &Arc<Session>, id: u8, slow: bool) -> io::Result<(Transfer, usize)> {
    let pieces = if id == 3 { 8 } else { 1 };
    let mut bytes = vec![id; pieces * MIB];
    for (i, piece) in bytes.as_chunks_mut::<MIB>().0.iter_mut().enumerate() {
        for (j, block) in piece.as_chunks_mut::<BLOCK>().0.iter_mut().enumerate() {
            block[..4].copy_from_slice(&(i as u32).to_be_bytes());
            block[4..8].copy_from_slice(&(j as u32 * BLOCK_SIZE).to_be_bytes());
        }
    }
    let data = Arc::new(bytes);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let address = listener.local_addr()?;
    let local = session.clone();
    let expected = data.clone();
    let worker = tokio::task::spawn_blocking(move || download(local, address, id, &expected));
    let (mut peer, _) = listener.accept().await?;
    peer.set_nodelay(true)?;
    let mut hello = [0; 68];
    peer.read_exact(&mut hello).await?;
    assert_eq!(&hello[..20], b"\x13BitTorrent protocol");
    assert_eq!(hello[28..48], [id; 20]);
    hello[20..28].fill(0);
    hello[48..].fill(100 + id);
    peer.write_all(&hello).await?;
    let mask = if pieces == 1 { 0x80 } else { 0xff };
    peer.write_all(&[0, 0, 0, 2, 5, mask]).await?;
    session.ready.wait().await;
    session.started.get_or_init(Instant::now);
    peer.write_all(&[0, 0, 0, 1, 1]).await?;
    let exchange = async {
        let (reader, writer) = peer.split();
        let (tx, rx) = mpsc::channel(data.len() / BLOCK);
        let input = receive(reader, data.len(), tx);
        let output = send(writer, &data, rx, session, slow);
        let (_, queued) = tokio::try_join!(input, output)?;
        // Keep this TCP socket alive through the client's final verification.
        Ok::<_, io::Error>((worker.await??, queued))
    };
    tokio::select! {
        biased;
        _ = listener.accept() => panic!("a second connection was attempted"),
        result = exchange => result,
    }
}

struct Sample {
    connections: usize,
    release_ms: u128,
    peak: usize,
    queued: usize,
    steady_ns: u128,
    before: usize,
    bins: Vec<usize>,
    tail: usize,
}

// Half-open bins start exactly at release. The incomplete final bin is
// reported separately and cannot qualify as a sustained interval.
fn intervals(times: &[Instant], release: Instant) -> (usize, Vec<usize>, usize) {
    let width = Duration::from_millis(BIN_MS);
    let mut end = release + width;
    let before = times.partition_point(|&t| t < release);
    let mut cursor = before;
    let mut bins = Vec::new();
    while end <= *times.last().unwrap() {
        let count = times[cursor..].partition_point(|&t| t < end);
        bins.push(count);
        cursor += count;
        end += width;
    }
    (before, bins, times.len() - cursor)
}

async fn sample(slow: bool) -> io::Result<Sample> {
    let session = Arc::new(Session {
        memory: MemoryBudget::default(),
        ready: Barrier::new(3),
        started: OnceLock::new(),
        released: OnceLock::new(),
        wake: Notify::new(),
        connections: AtomicUsize::new(0),
    });
    let short = async {
        tokio::try_join!(job(&session, 1, false), job(&session, 2, false))?;
        let at = Instant::now();
        session.released.set(at).unwrap();
        session.wake.notify_one();
        Ok::<_, io::Error>(at)
    };
    let (release, (long, queued)) = tokio::try_join!(short, job(&session, 3, slow))?;
    let connections = session.connections.load(Relaxed);
    assert_eq!(connections, 3);
    let times = long.accepted;
    let (before, bins, tail) = intervals(&times, release);
    if slow {
        assert!(before > 0, "no response while throttled");
        assert!(queued > 0, "no pending response at release");
    }
    // Same steady interval as window_lab: 50% to 87.5% of the 8 MiB job.
    let begin = times[times.len() / 2 - 1];
    let end = times[7 * times.len() / 8 - 1];
    let steady_ns = (end - begin).as_nanos();
    assert!(steady_ns > 0);
    Ok(Sample {
        connections,
        release_ms: (release - *session.started.get().unwrap()).as_millis(),
        peak: long.peak,
        queued,
        steady_ns,
        before,
        bins,
        tail,
    })
}

fn threshold(control_ns: u128) -> usize {
    // At least 90% of the paired control's 3 MiB steady rate, rounded up
    // to whole blocks per observation interval.
    let units = (3 * MIB / BLOCK) as u128 * u128::from(BIN_MS) * 1_000_000;
    (units * 9).div_ceil(control_ns * 10) as usize
}

fn recovery(bins: &[usize], minimum: usize) -> Option<u64> {
    bins.windows(3)
        .position(|run| run.iter().all(|&count| count >= minimum))
        .map(|first| (first as u64 + 3) * BIN_MS)
}

fn json_ms(time: Option<u64>) -> String {
    time.map_or_else(|| "null".to_owned(), |ms| ms.to_string())
}

#[derive(Default)]
struct Series {
    rates: Vec<u64>,
    times: Vec<u64>,
}

impl Series {
    fn record(&mut self, pair: usize, slow: bool, sample: Sample, minimum: usize) {
        let rate = (3 * MIB as u128 * 8_000_000_000 / sample.steady_ns) as u64;
        let time = recovery(&sample.bins, minimum);
        self.rates.push(rate);
        self.times.extend(time);
        println!(
            "{{\"pair\":{pair},\"slow\":{slow},\"connections\":{},\"mib\":[1,1,8],\
             \"release_ms\":{},\"peak_requests\":{},\"pending_at_release\":{},\"steady_ns\":{},\
             \"steady_bps\":{rate},\"before_blocks\":{},\"blocks_per_250ms\":{:?},\
             \"tail_blocks\":{},\"min_blocks\":{minimum},\"recovery_ms\":{}}}",
            sample.connections,
            sample.release_ms,
            sample.peak,
            sample.queued,
            sample.steady_ns,
            sample.before,
            sample.bins,
            sample.tail,
            json_ms(time)
        );
    }

    fn summary(mut self, slow: bool) {
        fn median(values: &mut [u64]) -> u64 {
            values.sort_unstable();
            let n = values.len();
            values[(n - 1) / 2].midpoint(values[n / 2])
        }
        let reached = self.times.len();
        // Never silently exclude a censored run from the reported median.
        let time = (reached == PAIRS).then(|| median(&mut self.times));
        println!(
            "{{\"pairs\":{PAIRS},\"slow\":{slow},\"reached\":{reached},\
             \"median_steady_bps\":{},\"median_recovery_ms\":{}}}",
            median(&mut self.rates),
            json_ms(time)
        );
    }
}

#[tokio::test]
#[ignore = "four paired TCP measurements with three downloads on loopback"]
async fn measure_window_recovery() -> io::Result<()> {
    let mut controls = Series::default();
    let mut trials = Series::default();
    for pair in 1..=PAIRS {
        let slow_first = pair.is_multiple_of(2);
        let limit = Duration::from_secs(75);
        let first = timeout(limit, sample(slow_first)).await??;
        let second = timeout(limit, sample(!slow_first)).await??;
        let (control, slow) = if slow_first {
            (second, first)
        } else {
            (first, second)
        };
        let minimum = threshold(control.steady_ns);
        controls.record(pair, false, control, minimum);
        trials.record(pair, true, slow, minimum);
    }
    controls.summary(false);
    trials.summary(true);
    Ok(())
}

#[test]
fn incomplete_bins_and_short_bursts_do_not_count_as_recovery() {
    let start = Instant::now();
    let times = [0, 1, 250, 251, 500, 501, 508].map(|ms| start + Duration::from_millis(ms));
    let release = start + Duration::from_millis(1);
    assert_eq!(intervals(&times, release), (1, vec![2, 2], 2));
    let minimum = threshold(768_000_000);
    assert_eq!(minimum, 57);
    assert_eq!(recovery(&[57, 57, 56, 57, 57], minimum), None);
    assert_eq!(recovery(&[57, 57, 56, 57, 57, 57], minimum), Some(1500));
    assert_eq!(recovery(&[57; 3], minimum), Some(750));
}
