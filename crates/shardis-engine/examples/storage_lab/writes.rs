//! Full downloads to fresh files. Measure only receiver FileIo calls.
//! The seed and final comparison use independent regenerated data.
use std::{
    cell::Cell,
    io::{self, ErrorKind},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{pieces::BLOCK_SIZE, storage::FileIo};

use super::{Disk, Fixture, Job, MIB, Options, PIECE, TAIL, loopback::Seed, parallel, require};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Plain,
    Joined,
}

#[derive(Clone, Copy, Default)]
struct Counters {
    reads: u64,
    eof_reads: u64,
    read_bytes: u64,
    writes: u64,
    write_bytes: u64,
    nonseq_writes: u64,
    peer_bytes: u64,
}

// The disk thread is the sole caller. Seeks during verification do not
// affect the comparison between consecutive logical write ranges.
struct Receiver<'a> {
    disk: Disk<'a>,
    mode: Mode,
    delay: Duration,
    next_write: Cell<u64>,
    counts: Cell<Counters>,
}

impl FileIo for Receiver<'_> {
    fn coalesce_writes(&self) -> bool {
        self.mode == Mode::Joined
    }

    fn read(&self, id: u32, offset: u64, buf: &mut [u8]) -> io::Result<()> {
        let result = self.disk.read(id, offset, buf);
        let mut counts = self.counts.get();
        match &result {
            Ok(()) => {
                counts.reads += 1;
                counts.read_bytes += buf.len() as u64;
            }
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => counts.eof_reads += 1,
            Err(_) => {}
        }
        self.counts.set(counts);
        result
    }

    fn write(&self, id: u32, offset: u64, buf: &[u8]) -> io::Result<()> {
        if !self.delay.is_zero() {
            thread::sleep(self.delay);
        }
        self.disk.write(id, offset, buf)?;
        let mut counts = self.counts.get();
        counts.writes += 1;
        counts.write_bytes += buf.len() as u64;
        if self.next_write.replace(offset + buf.len() as u64) != offset {
            counts.nonseq_writes += 1;
        }
        self.counts.set(counts);
        Ok(())
    }
}

fn download(job: &Job, seed: Seed<'_>, mode: Mode, delay: Duration) -> io::Result<Counters> {
    let receiver = Receiver {
        disk: Disk(&job.file),
        mode,
        delay,
        next_write: Cell::new(0),
        counts: Cell::default(),
    };
    let stats = seed.download(&receiver, |_| Ok(()), |_| {})?;
    job.file.sync_all()?;

    let mut counts = receiver.counts.into_inner();
    counts.peer_bytes = stats.network_bytes;
    let len = job.fixture.info.length();
    let pieces = len.div_ceil(PIECE as u64);
    let blocks = len.div_ceil(u64::from(BLOCK_SIZE));
    require(
        stats.selected_bytes == len
            && stats.reused_bytes == 0
            && counts.peer_bytes == len
            && counts.reads == pieces
            && counts.eof_reads == pieces
            && counts.read_bytes == len
            && counts.write_bytes == len
            && (pieces..=blocks).contains(&counts.writes)
            && (mode == Mode::Joined || counts.writes == blocks),
        "неверные счётчики загрузки",
    )?;
    Ok(counts)
}

pub(super) fn measure(opts: &Options, mode: Mode) -> io::Result<String> {
    let len = opts.mib * MIB + TAIL as u64;
    let jobs = (0..opts.jobs)
        .map(|id| Job::create(&opts.dir, |_| Fixture::seed(id, len)))
        .collect::<io::Result<Vec<_>>>()?;
    let transfers = jobs
        .iter()
        .map(|job| Ok((job, Seed::check(&job.fixture)?)))
        .collect::<io::Result<Vec<_>>>()?;
    let delay = Duration::from_micros(opts.delay_us);

    let start = Instant::now();
    let results = parallel(transfers, |(job, seed)| download(job, seed, mode, delay))?;
    let wall_us = start.elapsed().as_micros();

    for job in jobs {
        job.verify_and_remove()?;
    }
    let mut sum = Counters::default();
    for counts in results {
        sum.reads += counts.reads;
        sum.eof_reads += counts.eof_reads;
        sum.read_bytes += counts.read_bytes;
        sum.writes += counts.writes;
        sum.write_bytes += counts.write_bytes;
        sum.nonseq_writes += counts.nonseq_writes;
        sum.peer_bytes += counts.peer_bytes;
    }
    let name = match mode {
        Mode::Plain => "plain",
        Mode::Joined => "joined",
    };
    let total_bytes = opts.jobs as u64 * len;
    Ok(format!(
        "writes mode={name} jobs={} mib={} delay_us={} piece_bytes={PIECE} total_bytes={total_bytes} wall_us={wall_us} \
         reads={} eof_reads={} read_bytes={} writes={} write_bytes={} nonseq_writes={} peer_bytes={} extra_bytes={}",
        opts.jobs,
        opts.mib,
        opts.delay_us,
        sum.reads,
        sum.eof_reads,
        sum.read_bytes,
        sum.writes,
        sum.write_bytes,
        sum.nonseq_writes,
        sum.peer_bytes,
        sum.peer_bytes - total_bytes,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn counts_successful_io_and_gaps_separately() -> io::Result<()> {
        let file = tempfile::tempfile()?;
        let receiver = Receiver {
            disk: Disk(&file),
            mode: Mode::Joined,
            delay: Duration::ZERO,
            next_write: Cell::new(0),
            counts: Cell::default(),
        };
        assert!(receiver.coalesce_writes());
        let mut buf = [0; 4];
        assert_eq!(
            receiver.read(0, 0, &mut buf).unwrap_err().kind(),
            ErrorKind::UnexpectedEof
        );
        receiver.write(0, 0, b"ab")?;
        receiver.read(0, 0, &mut buf[..1])?;
        receiver.write(0, 2, b"cd")?;
        receiver.write(0, 6, b"gh")?;
        receiver.write(0, 4, b"ef")?;
        receiver.read(0, 2, &mut buf)?;
        assert_eq!(&buf, b"cdef");
        assert!(receiver.read(1, 0, &mut buf).is_err());
        assert!(receiver.write(1, 0, &buf).is_err());
        let counts = receiver.counts.get();
        assert_eq!(
            (counts.reads, counts.eof_reads, counts.read_bytes),
            (2, 1, 5)
        );
        assert_eq!(
            (counts.writes, counts.nonseq_writes, counts.write_bytes),
            (4, 2, 8)
        );
        Ok(())
    }

    #[test]
    fn both_modes_check_full_loopback_downloads_and_clean_up() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let original = dir.path().join("part-keep");
        std::fs::write(&original, b"keep")?;
        for (mode, jobs, delay) in [("plain", "1", "0"), ("joined", "5", "1000")] {
            let args = [
                "--jobs",
                jobs,
                "--mib",
                "8",
                "--delay-us",
                delay,
                "--writes",
                mode,
            ];
            let mut opts = Options::parse(args.into_iter().map(OsString::from))?;
            opts.dir = dir.path().into();
            opts.mib = 1; // Keep unit tests smaller than the CLI benchmark.
            let n = opts.jobs as u64;
            let line = super::super::run(opts)?;
            let total = n * (MIB + TAIL as u64);
            assert!(line.starts_with(&format!(
                "writes mode={mode} jobs={jobs} mib=1 delay_us={delay} piece_bytes={PIECE} total_bytes={total} wall_us="
            )));
            assert_eq!(line.lines().count(), 1);
            assert!(line.contains(&format!(
                " reads={} eof_reads={} read_bytes={total} writes=",
                5 * n,
                5 * n
            )));
            assert!(line.contains(&format!(" write_bytes={total} nonseq_writes=")));
            assert!(line.ends_with(&format!(" peer_bytes={total} extra_bytes=0")));
            assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
            assert_eq!(std::fs::read(&original)?, b"keep");
        }
        Ok(())
    }
}
