//! One verified in-memory source per job. Only the receiver touches disk.
use std::{
    io::{self, ErrorKind},
    net::{Ipv4Addr, TcpListener},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};

use shardis_engine::{
    storage::FileIo,
    wire::{DiskVerified, Progress, SwarmStats},
};

use super::{Fixture, TIMEOUT, options, require};

pub(super) struct Seed<'a> {
    fixture: &'a Fixture,
    verified: DiskVerified<'a>,
}

impl<'a> Seed<'a> {
    pub(super) fn check(fixture: &'a Fixture) -> io::Result<Self> {
        let torrent = fixture.info.torrent()?;
        let source = torrent.check_storage(&fixture.layout, fixture, &options(), |_| {})?;
        require(
            source.stats.reused_bytes == fixture.info.length(),
            "неполный источник",
        )?;
        Ok(Self {
            fixture,
            verified: source.verified.with_upload_timeout(TIMEOUT)?,
        })
    }

    pub(super) fn download(
        self,
        disk: &dyn FileIo,
        reserve: impl FnMut(u32) -> io::Result<()> + Send,
        report: impl FnMut(&Progress),
    ) -> io::Result<SwarmStats> {
        let f = self.fixture;
        let torrent = f.info.torrent()?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let addr = listener.local_addr()?;
        listener.set_nonblocking(true)?;
        let stopped = AtomicBool::new(false);
        thread::scope(|scope| {
            let server = thread::Builder::new().spawn_scoped(scope, || {
                let start = Instant::now();
                while !stopped.load(Ordering::Acquire) && start.elapsed() < TIMEOUT {
                    match listener.accept() {
                        Ok((socket, remote)) if remote.ip().is_loopback() => {
                            socket.set_nonblocking(false)?;
                            return self.verified.serve_storage(socket, &f.layout, f, reserve);
                        }
                        Ok(_) => continue,
                        Err(e) if e.kind() == ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(2))
                        }
                        Err(e) => return Err(e),
                    }
                }
                Err(ErrorKind::TimedOut.into())
            })?;

            let result = torrent.download_storage(&[addr], &f.layout, disk, &options(), report);
            stopped.store(true, Ordering::Release);
            let sent = server
                .join()
                .map_err(|_| io::Error::other("источник остановлен"))?;
            let stats = result?.stats;
            require(
                sent? == stats.network_bytes && stats.hash_failures == 0,
                "неверные данные пира",
            )?;
            Ok(stats)
        })
    }
}
