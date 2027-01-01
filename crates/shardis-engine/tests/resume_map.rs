//! The first piece is entirely skipped. The second spans two scratch bytes,
//! one virtual padding byte and the selected file. The selected file ends
//! with seven bytes in a short third piece.
use std::{
    io::{self, ErrorKind, Write},
    net::{Ipv4Addr, Shutdown, TcpListener, TcpStream},
    sync::Mutex,
    time::Duration,
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use shardis_engine::{
    metainfo::TorrentFile,
    storage::{FileIo, Layout, ResumeMap},
    wire::{DiskVerified, LiveStorage, Progress, SwarmOptions, V1},
};

const P: usize = 16_384;
const FILES: &[(u32, u64)] = &[(0, (P + 2) as u64), (2, (P + 4) as u64)];
const COMPLETE: [bool; 3] = [false, true, true];
const TIMEOUT: Duration = Duration::from_secs(5);

fn hashes() -> Vec<[u8; 20]> {
    let mut payload = vec![b'x'; P + 2];
    payload.push(0);
    payload.resize(2 * P + 7, b'y');
    payload
        .chunks(P)
        .map(|part| {
            digest(&SHA1_FOR_LEGACY_USE_ONLY, part)
                .as_ref()
                .try_into()
                .unwrap()
        })
        .collect()
}

fn fixture() -> io::Result<(TorrentFile, Layout)> {
    let mut raw = concat!(
        "d4:infod5:filesl",
        "d6:lengthi16386e4:pathl4:skipee",
        "d4:attr1:p6:lengthi1e4:pathl3:padee",
        "d6:lengthi16388e4:pathl4:keepee",
        "e4:name6:resume12:piece lengthi16384e6:pieces60:",
    )
    .as_bytes()
    .to_vec();
    raw.extend(hashes().into_iter().flatten());
    raw.extend_from_slice(b"ee");
    let torrent = TorrentFile::parse(&raw)?;
    let layout = Layout::new(&torrent.info, FILES, &[2])?;
    Ok((torrent, layout))
}

struct Host {
    files: Mutex<[Vec<u8>; 3]>,
    map: Option<ResumeMap>,
    // Count physical calls and successfully read bytes, including scratch.
    reads: Mutex<(usize, usize)>,
    scans: Mutex<Vec<Option<u32>>>,
}

impl Host {
    fn new(map: Option<ResumeMap>) -> Self {
        Self {
            files: Mutex::new([vec![b'x'; P + 2], vec![], vec![b'y'; P + 4]]),
            map,
            reads: Mutex::default(),
            scans: Mutex::default(),
        }
    }

    fn take_reads(&self) -> (usize, usize) {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
}

impl FileIo for Host {
    fn scanned_piece(&self, restored_bytes: Option<u32>) {
        self.scans.lock().unwrap().push(restored_bytes);
    }

    fn resume_map(&self) -> Option<&ResumeMap> {
        self.map.as_ref()
    }

    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        assert_ne!(id, 1, "padding must not reach the host");
        let mut reads = self.reads.lock().unwrap();
        reads.0 += 1;
        let files = self.files.lock().unwrap();
        let bytes = files[id as usize]
            .get(at as usize..at as usize + buf.len())
            .ok_or(ErrorKind::UnexpectedEof)?;
        buf.copy_from_slice(bytes);
        reads.1 += bytes.len();
        Ok(())
    }

    fn write(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
        panic!("no download peers")
    }
}

#[test]
fn live_scan_skips_only_certified_reads_and_counts_only_selected_bytes() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let mut spans = Vec::new();
    let map = layout.resume_map(vec![false, true, false], |id, end| {
        spans.push((id, end));
        true
    });
    assert_eq!(spans, [(0, (P + 2) as u64), (2, (P - 3) as u64)]);
    assert_eq!(map.as_ref().unwrap().verified_count(), 1);
    let host = Host::new(map);
    let options = SwarmOptions::default();
    let meta = torrent.info.torrent()?;
    let live = LiveStorage::new(meta, &layout, &host, &options, TIMEOUT)?;
    let mut reports = Vec::new();
    let stats = live.download(&[], |p| reports.push(p.clone()))?;
    assert_eq!(host.take_reads(), (1, 7));
    assert_eq!(*host.scans.lock().unwrap(), [Some(P as u32 - 1), None]);
    assert_eq!(stats.network_bytes, 0);
    assert_eq!(stats.reused_bytes, (P + 4) as u64);
    assert_eq!(stats.selected_bytes, stats.reused_bytes);
    let first = &reports[0];
    assert!(first.checking);
    assert_eq!(first.have, [false, true, false]);
    assert_eq!(first.file_progress, [0, 0, (P - 3) as u64]);
    assert_eq!(first.checked_bytes, (P - 3) as u64);
    assert_eq!(first.verified_bytes, first.checked_bytes);
    assert_eq!(first.verified_piece_bytes, P as u64);
    let last = reports.last().unwrap();
    assert!(!last.checking);
    assert_eq!(last.have, COMPLETE);
    assert_eq!(last.file_progress, [0, 0, (P + 4) as u64]);
    assert_eq!(last.checked_bytes, stats.selected_bytes);
    assert_eq!(last.verified_bytes, stats.selected_bytes);
    assert_eq!(last.verified_piece_bytes, (P + 7) as u64);

    // Neither the ordinary host API nor a manual check can use the hint.
    meta.download_storage(&[], &layout, &host, &options, |_| {})?;
    assert_eq!(host.take_reads(), (3, P + 6));
    host.files.lock().unwrap()[0][P] ^= 1;
    let checked = meta.check_storage(&layout, &host, &options, |_| {})?;
    assert_eq!(host.take_reads(), (3, P + 6));
    assert_eq!(checked.stats.reused_bytes, 7);
    assert!(!checked.verified.has_piece(1));
    assert!(checked.verified.has_piece(2));
    Ok(())
}

#[test]
fn malformed_maps_and_missing_scratch_invalidate_the_whole_hint() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    for bits in [
        vec![false, true],
        vec![false, true, true, false],
        vec![false; 3],
        vec![true; 3], // includes the entirely unselected first piece
    ] {
        assert!(layout.resume_map(bits, |_, _| true).is_none());
    }
    // Missing scratch and a single missing byte both force a complete scan.
    for scratch in [0, P + 1] {
        let map = layout.resume_map(COMPLETE.to_vec(), |id, end| {
            id != 0 || end <= scratch as u64
        });
        assert!(map.is_none());
        let host = Host::new(map);
        host.files.lock().unwrap()[0].truncate(scratch);
        let options = SwarmOptions::default();
        let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
        let mut last = Progress::default();
        let error = live.download(&[], |p| last = p.clone()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
        assert_eq!(host.take_reads(), (2, 7));
        assert_eq!(last.have, [false, false, true]);
        assert_eq!(last.verified_bytes, 7);
    }
    Ok(())
}

#[test]
fn certified_prefix_does_not_authorize_the_unchecked_tail_of_the_same_file() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let host = Host::new(layout.resume_map(vec![false, true, false], |_, _| true));
    host.files.lock().unwrap()[2][P + 3] ^= 1;
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
    let mut last = Progress::default();
    let error = live.download(&[], |p| last = p.clone()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
    assert_eq!(host.take_reads(), (1, 7));
    assert_eq!(last.have, [false, true, false]);
    assert_eq!(last.verified_bytes, (P - 3) as u64);
    Ok(())
}

#[test]
fn changed_selection_reads_the_shared_piece_again() -> io::Result<()> {
    let (torrent, original) = fixture()?;
    let host = Host::new(original.resume_map(COMPLETE.to_vec(), |_, _| true));
    let layout = Layout::new(&torrent.info, FILES, &[0])?;
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
    let mut last = Progress::default();
    live.download(&[], |p| last = p.clone())?;
    assert_eq!(host.take_reads(), (3, 2 * P - 1));
    assert_eq!(last.have, [true, true, false]);
    assert_eq!(last.file_progress, [(P + 2) as u64, 0, 0]);
    Ok(())
}

#[test]
fn changed_geometry_or_hashes_force_a_scan_even_with_the_same_info_hash() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let host = Host::new(layout.resume_map(COMPLETE.to_vec(), |_, _| true));
    for size in [P, P + 1] {
        let mut hashes = hashes();
        if size == P {
            hashes[1][0] ^= 1;
        }
        let meta = V1::new(torrent.hash, torrent.info.length(), size as u32, &hashes)?;
        let options = SwarmOptions::default();
        let live = LiveStorage::new(meta, &layout, &host, &options, TIMEOUT)?;
        let mut last = Progress::default();
        let error = live.download(&[], |p| last = p.clone()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
        assert_eq!(host.take_reads(), (3, 2 * P + 6 - size));
        assert!(!last.have[1]);
        assert_eq!(last.have[2], size == P);
    }
    Ok(())
}

// Request just one selected byte. All messages fit in the loopback buffers.
fn request(hash: [u8; 20]) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut peer = TcpStream::connect_timeout(&listener.local_addr()?, TIMEOUT)?;
    let (server, _) = listener.accept()?;
    peer.set_write_timeout(Some(TIMEOUT))?;
    let mut hello = [0; 68];
    hello[..20].copy_from_slice(b"\x13BitTorrent protocol");
    hello[28..48].copy_from_slice(&hash);
    hello[48..].fill(42);
    peer.write_all(&hello)?;
    peer.write_all(&[0, 0, 0, 1, 2, 0, 0, 0, 13, 6])?;
    for field in [1u32, 3, 1] {
        peer.write_all(&field.to_be_bytes())?;
    }
    peer.shutdown(Shutdown::Write)?;
    Ok((peer, server))
}

#[test]
fn skipped_piece_is_published_only_after_scan_and_rehashed_for_upload() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let host = Host::new(layout.resume_map(COMPLETE.to_vec(), |_, _| true));
    let options = SwarmOptions::default();
    let live = LiveStorage::new(torrent.info.torrent()?, &layout, &host, &options, TIMEOUT)?;
    let (_peer, server) = request(torrent.hash)?;
    let early = live
        .serve(server, |_| panic!("premature upload"), |_| {})
        .unwrap_err();
    assert_eq!(early.kind(), ErrorKind::InvalidData);
    assert!(!DiskVerified::is_source_error(&early));
    live.download(&[], |_| {})?;
    assert_eq!(host.take_reads(), (0, 0));

    let (_peer, server) = request(torrent.hash)?;
    assert_eq!(live.serve(server, |_| Ok(()), |_| {})?, 1);
    assert_eq!(host.take_reads(), (2, P - 1));
    // A changed byte outside the requested range must prevent even the
    // bandwidth reservation on a fresh connection.
    host.files.lock().unwrap()[0][P] ^= 1;
    let (_peer, server) = request(torrent.hash)?;
    let error = live
        .serve(server, |_| panic!("untrusted upload"), |_| {})
        .unwrap_err();
    assert!(DiskVerified::is_source_error(&error));
    assert_eq!(error.kind(), ErrorKind::InvalidData);
    assert_eq!(host.take_reads(), (2, P - 1));
    Ok(())
}
#[test]
fn revoked_scratch_rereads_only_the_crossing_piece() -> io::Result<()> {
    let (torrent, layout) = fixture()?;
    let map = layout
        .resume_subset(COMPLETE.to_vec(), |id, _| id == 2)
        .unwrap();
    assert_eq!(map.verified_count(), 1);
    let host = Host::new(Some(map));
    let options = SwarmOptions::default();
    let meta = torrent.info.torrent()?;
    let live = LiveStorage::new(meta, &layout, &host, &options, TIMEOUT)?;
    let stats = live.download(&[], |_| {})?;
    // Two physical scratch bytes and P - 3 selected bytes. Padding is virtual.
    assert_eq!(host.take_reads(), (2, P - 1));
    assert_eq!(*host.scans.lock().unwrap(), [None, Some(7)]);
    assert_eq!(stats.network_bytes, 0);
    assert_eq!(stats.selected_bytes, stats.reused_bytes);
    assert!(
        layout
            .resume_subset(COMPLETE.to_vec(), |id, _| id == 0)
            .is_none()
    );
    assert!(layout.resume_subset(vec![true; 3], |_, _| true).is_none());
    Ok(())
}
