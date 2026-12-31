use super::super::{Done, FileIo, Layout, Progress, Queue, WriteCost, channel, scan};
use super::*;
use crate::{
    metainfo::TorrentFile,
    pieces::{BLOCK_SIZE, Piece},
    wire::{MemoryBudget, PieceLog, SwarmOptions, SwarmStats, net::Payload},
};
use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use std::{cell::RefCell, io::ErrorKind, sync::atomic::Ordering};

fn fixture(size: u32, count: usize) -> io::Result<TorrentFile> {
    let len = size as usize * count;
    let mut raw = format!(
        "d4:infod6:lengthi{len}e4:name1:x12:piece lengthi{size}e6:pieces{}:",
        count * 20,
    )
    .into_bytes();
    let hash = digest(&SHA1_FOR_LEGACY_USE_ONLY, &vec![7; size as usize]);
    for _ in 0..count {
        raw.extend(hash.as_ref());
    }
    raw.extend(b"ee");
    TorrentFile::parse(&raw)
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum Mode {
    #[default]
    Clean,
    Corrupt,
    Stop,
    Failed,
    FailedOnStop,
}

#[derive(Default)]
struct Host {
    mode: Mode,
    second_read_error: Option<ErrorKind>,
    options: SwarmOptions,
    events: RefCell<Vec<&'static str>>,
}

impl FileIo for Host {
    fn can_reuse_upload(&self, _: u32) -> bool {
        true
    }

    fn read(&self, _: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        self.events.borrow_mut().push("read");
        if offset != 0
            && let Some(error) = self.second_read_error
        {
            if self.mode == Mode::Stop {
                self.options.stop.store(true, Ordering::Release);
            }
            return Err(error.into());
        }
        buf.fill(7);
        if self.mode == Mode::Corrupt {
            buf[0] ^= 1;
        }
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        self.events.borrow_mut().push("write");
        if matches!(self.mode, Mode::Stop | Mode::FailedOnStop) {
            self.options.stop.store(true, Ordering::Release);
        }
        if matches!(self.mode, Mode::Failed | Mode::FailedOnStop) {
            return Err(ErrorKind::StorageFull.into());
        }
        Ok(())
    }
}

#[test]
fn independent_writes_overlap_without_reordering_tickets_or_publishing_on_stop() -> io::Result<()> {
    for mode in [
        Mode::Clean,
        Mode::Corrupt,
        Mode::Failed,
        Mode::Stop,
        Mode::FailedOnStop,
    ] {
        let torrent = fixture(LARGE, 2)?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, meta.length)], &[])?;
        let host = Host {
            mode,
            ..Host::default()
        };
        let clock = Clock {
            options: &host.options,
            start: Instant::now(),
        };
        let budget = MemoryBudget::for_test(2 * LARGE as usize, 1);
        let mut buffer = Buffer::Disk(budget.cache());
        let scratch = scratch(&buffer);
        let policy = Policy {
            slots: Semaphore::new(1),
            bytes_per_microsecond: 1,
        };
        let log = PieceLog::default();
        let mut target = Target::Host {
            live: Some(&log),
            layout: &layout,
            io: &host,
            progress: Progress {
                have: vec![false; 2],
                file_progress: vec![0],
                ..Default::default()
            },
            report: &mut |p| {
                assert_eq!(p.have, [true, false]);
                host.events.borrow_mut().push("checked");
            },
        };
        let (mut queue, disk) = channel();
        let check = Piece::new(1, 0, LARGE, LARGE).unwrap().recheck().unwrap();
        let req = Piece::new(1, 1, LARGE, LARGE)
            .unwrap()
            .request(1, 0)
            .unwrap();
        let block = budget.blocks.clone().try_acquire_owned().unwrap();
        queue.check(check)?;
        queue.write(req, Payload::for_test(vec![5; BLOCK_SIZE as usize], block))?;
        let Queue {
            jobs, mut reports, ..
        } = queue;
        drop(jobs);
        let exit = thread::scope(|scope| {
            let mut pipeline = Pipeline::new(scope, meta, scratch.as_ref());
            pipeline.policy = &policy;
            let exit = disk.process(
                &clock,
                meta,
                &mut target,
                &mut buffer,
                WriteCost::default(),
                &mut pipeline,
            );
            assert!(pipeline.worker.is_some());
            exit
        });
        assert_eq!(policy.slots.available_permits(), 1);
        assert_eq!(budget.blocks.available_permits(), 1);
        assert_eq!(log.contains(0), matches!(mode, Mode::Clean | Mode::Failed));
        // A successful hash of the read-back (even on the speculative
        // worker) can be transferred only after it becomes available.
        let mut peer = budget.cache();
        if mode == Mode::Clean {
            assert!(peer.take_download(&log, 0, LARGE as usize, || true));
            assert!(
                peer.acquire(LARGE as usize, || Ok(()))?
                    .iter()
                    .all(|&b| b == 7)
            );
        } else {
            assert!(!peer.take_download(&log, 0, LARGE as usize, || true));
        }
        let first = reports.try_recv().unwrap();
        if matches!(mode, Mode::Stop | Mode::FailedOnStop) {
            let expected = if mode == Mode::FailedOnStop {
                ErrorKind::StorageFull
            } else {
                ErrorKind::Interrupted
            };
            assert!(matches!(first, Err(e) if e.kind() == expected));
            // The coordinator may have observed Stop before this report.
            assert_eq!(
                exit.finish(Err(ErrorKind::Interrupted.into()))
                    .unwrap_err()
                    .kind(),
                expected
            );
        } else {
            assert!(
                matches!(first?, Done::Checked(c, ok) if c == check && ok == (mode != Mode::Corrupt))
            );
            let second = reports.try_recv().unwrap();
            if mode == Mode::Failed {
                assert!(matches!(second, Err(e) if e.kind() == ErrorKind::StorageFull));
            } else {
                assert!(matches!(second?, Done::Written(r) if r == req));
            }
        }
        assert!(reports.try_recv().is_err());
        let events = host.events.borrow();
        if matches!(mode, Mode::Clean | Mode::Failed) {
            assert_eq!(events.as_slice(), ["read", "write", "checked"]);
        } else {
            assert_eq!(events.as_slice(), ["read", "write"]);
        }
    }
    Ok(())
}

#[test]
fn small_slow_or_resource_constrained_checks_are_synchronous() -> io::Result<()> {
    for (size, copies, slots, bytes_per_microsecond) in [
        (LARGE, 1, 1, 1),
        (LARGE, 2, 0, 1),
        (BLOCK_SIZE, 2, 1, 1),
        (LARGE, 2, 1, u32::MAX),
    ] {
        let torrent = fixture(size, 2)?;
        let meta = torrent.info.torrent()?;
        let layout = Layout::new(&torrent.info, &[(0, meta.length)], &[])?;
        let host = Host::default();
        let clock = Clock {
            options: &host.options,
            start: Instant::now(),
        };
        let budget = MemoryBudget::for_test(copies * size as usize, 1);
        let mut buffer = Buffer::Disk(budget.cache());
        let scratch = scratch(&buffer);
        let policy = Policy {
            slots: Semaphore::new(slots),
            bytes_per_microsecond,
        };
        let mut target = Target::Host {
            live: None,
            layout: &layout,
            io: &host,
            progress: Progress::default(),
            report: &mut |_| unreachable!(),
        };
        let valid = thread::scope(|scope| {
            let mut pipeline = Pipeline::new(scope, meta, scratch.as_ref());
            pipeline.policy = &policy;
            pipeline.check(0, &mut target, &mut buffer, &clock, |_, _| unreachable!())
        })?;
        assert!(valid);
        assert_eq!(host.events.borrow().as_slice(), ["read"]);
    }
    Ok(())
}

#[test]
fn scan_preserves_progress_order_and_distinguishes_eof_from_io_failure() -> io::Result<()> {
    let torrent = fixture(LARGE, 2)?;
    let meta = torrent.info.torrent()?;
    let layout = Layout::new(&torrent.info, &[(0, meta.length)], &[])?;
    for (error, stop) in [
        (None, false),
        (Some(ErrorKind::UnexpectedEof), false),
        (Some(ErrorKind::PermissionDenied), false),
        (Some(ErrorKind::UnexpectedEof), true),
        (Some(ErrorKind::PermissionDenied), true),
    ] {
        let host = Host {
            mode: if stop { Mode::Stop } else { Mode::Clean },
            second_read_error: error,
            ..Host::default()
        };
        let clock = Clock {
            options: &host.options,
            start: Instant::now(),
        };
        let log = PieceLog::default();
        let mut progress = Vec::new();
        let mut target = Target::Host {
            live: Some(&log),
            layout: &layout,
            io: &host,
            progress: Progress {
                checking: true,
                have: vec![false; 2],
                file_progress: vec![0],
                ..Default::default()
            },
            report: &mut |p| progress.push((p.checked_bytes, p.verified_bytes, p.checking)),
        };
        let mut stats = SwarmStats::default();
        let result = scan(
            meta,
            &clock,
            &mut target,
            &mut Buffer::Disk(MemoryBudget::default().cache()),
            &mut stats,
        );
        assert_eq!(host.events.borrow().as_slice(), ["read", "read"]);
        if stop {
            let expected = if error == Some(ErrorKind::PermissionDenied) {
                ErrorKind::PermissionDenied
            } else {
                ErrorKind::Interrupted
            };
            assert!(matches!(result, Err(e) if e.kind() == expected));
            // A synchronous scan may have already published the first piece.
            assert_eq!(log.contains(0), !progress.is_empty());
            assert!(!log.contains(1));
            continue;
        }
        assert!(log.contains(0));
        assert_eq!(log.contains(1), error.is_none());
        let first = u64::from(LARGE);
        if error == Some(ErrorKind::PermissionDenied) {
            assert!(matches!(result, Err(e) if e.kind() == ErrorKind::PermissionDenied));
            assert_eq!(progress, [(first, first, true)]);
        } else {
            assert_eq!(result?.1, [true, error.is_none()]);
            let reused = if error.is_none() { meta.length } else { first };
            assert_eq!(stats.reused_bytes, reused);
            assert_eq!(
                progress,
                [
                    (first, first, true),
                    (meta.length, reused, true),
                    (meta.length, reused, false)
                ]
            );
        }
    }
    Ok(())
}

#[test]
fn scratch_cannot_steal_a_checked_buffer_or_double_borrow() -> io::Result<()> {
    let budget = MemoryBudget::for_test(2 * LARGE as usize, 1);
    let mut first = budget.cache();
    let mut second = budget.cache();
    let extra = first.scratch();
    first.acquire(LARGE as usize, || Ok(()))?.mark_verified(0);
    assert!(first.is_cached(0));
    assert!(!extra.is_cached(0));
    let bytes = extra.try_spare(LARGE as usize).unwrap();
    assert!(extra.try_spare(1).is_none());
    drop(bytes);
    second.acquire(LARGE as usize, || Ok(()))?.mark_verified(1);
    // The ordinary reader can evict an idle copy, the speculative one cannot.
    first.acquire(LARGE as usize, || Ok(()))?.mark_verified(0);
    assert!(extra.try_spare(LARGE as usize).is_none());
    assert!(first.is_cached(0) && second.is_cached(1));
    Ok(())
}

// Local A/B only. Hold metadata and cached file contents constant. A budget
// of one piece forces the identical scan down its synchronous path.
#[test]
#[ignore]
fn compare_cached_scan() -> io::Result<()> {
    use crate::storage::{Part, Storage};
    use std::io::Write;
    const MIB: usize = 1024 * 1024;
    // Linux compatibility CI includes ignored tests in debug mode.
    // Keep that smoke test small and collect the full series in release.
    let (mib, rounds) = if cfg!(debug_assertions) {
        (8, 2)
    } else {
        (64, 8)
    };
    for size in [LARGE, 4 * MIB as u32] {
        let count = mib * MIB / size as usize;
        let torrent = fixture(size, count)?;
        let meta = torrent.info.torrent()?;
        let mut file = tempfile::tempfile()?;
        let bytes = vec![7; size as usize];
        for _ in 0..count {
            file.write_all(&bytes)?;
        }
        let mut target = Target::Files(Storage::new(
            meta.length,
            vec![Part {
                len: meta.length,
                selected: true,
                file,
            }],
        )?);
        let options = SwarmOptions::default();
        let mut timings = [Vec::new(), Vec::new()];
        for round in 0..rounds {
            for i in [round % 2, 1 - round % 2] {
                let mut buffer =
                    Buffer::Disk(MemoryBudget::for_test((1 + i) * size as usize, 1).cache());
                let clock = Clock {
                    options: &options,
                    start: Instant::now(),
                };
                let (_, have) = scan(
                    meta,
                    &clock,
                    &mut target,
                    &mut buffer,
                    &mut SwarmStats::default(),
                )?;
                timings[i].push(clock.start.elapsed().as_micros());
                assert!(have.iter().all(|bit| *bit));
            }
        }
        eprintln!(
            "size={size}, slots={}, us={timings:?}",
            POLICY.slots.available_permits()
        );
    }
    Ok(())
}
