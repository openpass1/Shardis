//! Feed the real disk worker an already queued, deterministic prefix. TCP
//! scheduling should never decide whether a test exercises the joined path.
use super::*;
use crate::{
    metainfo::TorrentFile,
    pieces::{BLOCK_SIZE, Piece},
    wire::{MemoryBudget, SwarmOptions, net::Payload},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use std::{
    cell::RefCell,
    io::ErrorKind,
    sync::{Arc, atomic::Ordering},
};
use tokio::sync::Semaphore;

const BLOCK: usize = BLOCK_SIZE as usize;
const PIECE: usize = CAPACITY * BLOCK;
// The final block straddles the selected file, padding and unselected scratch.
const END: usize = PIECE + BLOCK + 1;
const LENGTH: usize = END + 1 + 35;

#[derive(Default, Clone, Copy, Eq, PartialEq)]
enum Mode {
    #[default]
    Joined,
    Plain,
    NoCache,
    FailedScratch,
    Stop,
    Corrupt,
}

struct Host {
    mode: Mode,
    options: SwarmOptions,
    slots: Arc<Semaphore>,
    data: RefCell<Vec<u8>>,
    writes: RefCell<Vec<(u32, u64, usize, usize)>>,
    reads: RefCell<Vec<usize>>,
}

fn address(id: u32, offset: u64) -> usize {
    match id {
        0 => offset as usize,
        2 => END + 1 + offset as usize,
        _ => panic!("unexpected file"),
    }
}

impl FileIo for Host {
    fn coalesce_writes(&self) -> bool {
        self.mode != Mode::Plain
    }
    fn validate_cached(&self) -> io::Result<()> {
        // Terminal guard for the late-sender tests. A missing scratch
        // failure must fail the assertion instead of blocking on recv().
        Err(ErrorKind::InvalidData.into())
    }
    fn read(&self, id: u32, offset: u64, dst: &mut [u8]) -> io::Result<()> {
        self.reads.borrow_mut().push(dst.len());
        let start = address(id, offset);
        dst.copy_from_slice(&self.data.borrow()[start..start + dst.len()]);
        Ok(())
    }
    fn write(&self, id: u32, offset: u64, data: &[u8]) -> io::Result<()> {
        self.writes
            .borrow_mut()
            .push((id, offset, data.len(), self.slots.available_permits()));
        if self.mode == Mode::FailedScratch && id == 2 {
            return Err(ErrorKind::StorageFull.into());
        }
        let start = address(id, offset);
        self.data.borrow_mut()[start..start + data.len()].copy_from_slice(data);
        if self.mode == Mode::Stop {
            self.options.stop.store(true, Ordering::Release);
        } else if self.mode == Mode::Corrupt {
            self.data.borrow_mut()[start] ^= 1;
        }
        Ok(())
    }
}

fn exercise(mode: Mode, order: &[usize]) -> io::Result<(Host, Vec<io::Result<Done>>)> {
    let mut data = (0..LENGTH).map(|i| (i % 251) as u8).collect::<Vec<_>>();
    data[END] = 0;
    let mut raw = format!(
        "d4:infod5:filesld6:lengthi{END}e4:pathl4:keepeed4:attr1:p6:lengthi1e4:pathl3:padeed6:lengthi35e4:pathl4:skipeee4:name4:test12:piece lengthi{PIECE}e6:pieces40:"
    ).into_bytes();
    for piece in data.chunks(PIECE) {
        raw.extend_from_slice(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    raw.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&raw)?;
    let layout = Layout::new(&torrent.info, &[(0, END as u64), (2, 35)], &[0])?;
    let meta = torrent.info.torrent()?;
    let host = Host {
        mode,
        options: SwarmOptions::default(),
        slots: Arc::new(Semaphore::new(CAPACITY)),
        data: RefCell::new(if mode == Mode::Corrupt {
            data.clone()
        } else {
            vec![0; LENGTH]
        }),
        writes: RefCell::default(),
        reads: RefCell::default(),
    };
    let (mut queue, worker) = channel();
    let mut tickets = Vec::new();
    for i in 0..2 {
        let size = meta.piece_len(i)?;
        let mut piece = Piece::new(1, i, size, size).unwrap();
        while let Some(ticket) = piece.request(7, 100) {
            tickets.push(ticket);
        }
    }
    let mut sent = Vec::new();
    for &slot in order {
        // A negative control between writes: no crossing a hash barrier.
        if slot == usize::MAX {
            let mut piece = Piece::new(1, 0, PIECE as u32, PIECE as u32).unwrap();
            queue.check(piece.recheck().unwrap())?;
            continue;
        }
        let req = tickets[slot];
        let start = meta.offset(req.block) as usize;
        let bytes = data[start..start + req.block.len as usize].to_vec();
        let permit = host.slots.clone().try_acquire_owned().unwrap();
        queue.write(req, Payload::for_test(bytes, permit))?;
        sent.push(req);
    }
    assert_eq!(queue.pending(), order.len());
    if mode == Mode::FailedScratch {
        queue.send(Job::Revalidate)?;
    }
    let Queue {
        jobs, mut reports, ..
    } = queue;
    let late = (mode == Mode::FailedScratch).then_some(jobs);
    let clock = Clock {
        options: &host.options,
        start: Instant::now(),
    };
    let mut cache = MemoryBudget::for_test(PIECE, 1).cache();
    if mode != Mode::NoCache {
        drop(cache.acquire(PIECE, || Ok(()))?);
    }
    let mut target = Target::Host {
        live: None,
        layout: &layout,
        io: &host,
        progress: Progress {
            have: vec![false; 2],
            file_progress: vec![0; 3],
            ..Default::default()
        },
        report: &mut |_| panic!("unverified data announced"),
    };
    worker.work(
        &clock,
        meta,
        &mut target,
        &mut Buffer::Disk(cache),
        WriteCost(5),
    );
    drop(worker.reports);
    assert_eq!(host.slots.available_permits(), CAPACITY);
    let mut results = Vec::new();
    while let Ok(done) = reports.try_recv() {
        if let Some(jobs) = &late
            && let Ok(Done::Written(req)) = &done
        {
            // Before seeing the queued failure the coordinator schedules
            // the completed piece's hash. Its send must still succeed.
            let mut piece = Piece::new(1, req.block.index, PIECE as u32, PIECE as u32).unwrap();
            assert!(jobs.try_send(Job::Check(piece.recheck().unwrap())).is_ok());
        }
        results.push(done);
    }
    if !matches!(mode, Mode::FailedScratch | Mode::Stop) {
        let written: Vec<_> = results
            .iter()
            .filter_map(|done| match done {
                Ok(Done::Written(ticket)) => Some(*ticket),
                Ok(Done::Checked(_, false)) => None,
                _ => panic!("unexpected disk completion"),
            })
            .collect();
        assert_eq!(written, sent);
        if mode != Mode::Corrupt {
            for ticket in sent {
                let at = meta.offset(ticket.block) as usize;
                let range = at..at + ticket.block.len as usize;
                assert_eq!(&host.data.borrow()[range.clone()], &data[range]);
            }
        }
    }
    Ok((host, results))
}

#[test]
fn isolated_stalls_do_not_turn_on_copying_and_fast_writes_turn_it_off_again() {
    let mut cost = WriteCost::default();
    let slow = Duration::from_micros(250);
    let fast = Duration::from_micros(249);
    for _ in 0..20 {
        cost.observe(slow);
        assert!(!cost.join());
        cost.observe(fast);
    }
    cost.observe(slow);
    cost.observe(slow);
    assert!(cost.join());
    for _ in 0..1_000 {
        cost.observe(slow);
    }
    for _ in 0..3 {
        cost.observe(fast);
        assert!(cost.join());
    }
    cost.observe(fast);
    assert!(!cost.join());
}

#[test]
fn one_host_write_keeps_sixteen_permits_and_returns_sixteen_tickets() -> io::Result<()> {
    let order: Vec<_> = (0..CAPACITY).collect();
    let (host, _) = exercise(Mode::Joined, &order)?;
    assert_eq!(*host.writes.borrow(), [(0, 0, PIECE, 0)]);
    for mode in [Mode::Plain, Mode::NoCache] {
        let (host, _) = exercise(mode, &order)?;
        assert_eq!(host.writes.borrow().len(), CAPACITY);
    }
    Ok(())
}

#[test]
fn gaps_pieces_and_file_spans_remain_in_order() -> io::Result<()> {
    let (host, _) = exercise(Mode::Joined, &[2, 3, 0, 14, 15, 16, 17])?;
    let ranges: Vec<_> = host
        .writes
        .borrow()
        .iter()
        .map(|&(id, at, len, _)| (id, at as usize, len))
        .collect();
    assert_eq!(
        ranges,
        [
            (0, 2 * BLOCK, 2 * BLOCK),
            (0, 0, BLOCK),
            (0, 14 * BLOCK, 2 * BLOCK),
            (0, PIECE, BLOCK + 1),
            (2, 0, 35),
        ]
    );
    Ok(())
}

#[test]
fn a_failed_span_or_stop_acknowledges_no_part_of_the_write() -> io::Result<()> {
    for (mode, reason, order) in [
        (Mode::FailedScratch, ErrorKind::StorageFull, [16, 17, 0]),
        (Mode::Stop, ErrorKind::Interrupted, [0, 1, 3]),
    ] {
        let (host, results) = exercise(mode, &order)?;
        assert!(matches!(results.as_slice(), [Err(e)] if e.kind() == reason));
        assert_eq!(
            host.writes.borrow().len(),
            if mode == Mode::Stop { 1 } else { 2 }
        );
    }
    Ok(())
}

#[test]
fn a_late_check_cannot_mask_the_following_storage_error() -> io::Result<()> {
    let (_, results) = exercise(Mode::FailedScratch, &[15, 16, 17])?;
    assert!(matches!(results.as_slice(), [Ok(Done::Written(_)), Err(e)]
        if e.kind() == ErrorKind::StorageFull));
    Ok(())
}

#[test]
fn hash_barrier_reads_storage_even_after_a_joined_write() -> io::Result<()> {
    let (host, results) = exercise(Mode::Corrupt, &[0, 1, usize::MAX, 2, 3])?;
    assert_eq!(*host.reads.borrow(), [PIECE]);
    assert_eq!(host.writes.borrow().len(), 2);
    assert!(matches!(results[2], Ok(Done::Checked(_, false))));
    Ok(())
}
