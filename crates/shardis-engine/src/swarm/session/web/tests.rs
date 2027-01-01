//! End-to-end host transfers against a scripted loopback HTTP server.

use std::{
    io::{self, BufRead, BufReader, ErrorKind, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use crate::{
    metainfo::TorrentFile,
    network::{Monitor, Network, Scope, WebSeedEvent, validate_web_seed},
    pieces::BLOCK_SIZE,
    storage::{FileIo, Layout},
    wire::{MemoryBudget, SwarmOptions, SwarmStats},
};

const LIMIT: Duration = Duration::from_secs(8);
const BLOCK: usize = BLOCK_SIZE as usize;

struct Host {
    url: String,
    budget: MemoryBudget,
    files: Mutex<Vec<Vec<u8>>>,
    charged: AtomicUsize,
    web_bytes: AtomicUsize,
    web_failures: AtomicUsize,
    web_attempts: AtomicUsize,
    failures: AtomicUsize,
    connected: AtomicUsize,
}

impl Host {
    fn new(url: String, files: Vec<Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            url,
            budget: MemoryBudget::for_test(BLOCK, 1),
            files: Mutex::new(files),
            charged: AtomicUsize::new(0),
            web_bytes: AtomicUsize::new(0),
            web_failures: AtomicUsize::new(0),
            web_attempts: AtomicUsize::new(0),
            failures: AtomicUsize::new(0),
            connected: AtomicUsize::new(0),
        })
    }

    fn options(self: &Arc<Self>) -> SwarmOptions {
        SwarmOptions {
            timeout: LIMIT,
            network: Network {
                pex: true,
                monitor: Some(self.clone()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn download(
        &self,
        torrent: &TorrentFile,
        options: &SwarmOptions,
        peers: &[SocketAddr],
        selected: &[u32],
    ) -> io::Result<SwarmStats> {
        let files = torrent
            .info
            .files()
            .iter()
            .enumerate()
            .filter(|(_, file)| !file.padding)
            .map(|(i, file)| (i as u32, file.len))
            .collect::<Vec<_>>();
        let layout = Layout::new(&torrent.info, &files, selected)?;
        let meta = torrent.info.torrent()?;
        let mut verified = 0;
        let result = meta.download_storage(peers, &layout, self, options, |p| {
            verified = p.verified_bytes;
        })?;
        assert_eq!(verified, layout.selected_bytes());
        assert_eq!(self.budget.blocks.available_permits(), 1);
        Ok(result.stats)
    }
}

impl Monitor for Host {
    fn web_seeds(&self) -> Vec<String> {
        vec![self.url.clone(), self.url.clone()]
    }

    fn web_seed_event(&self, event: WebSeedEvent) {
        let (counter, value) = match event {
            WebSeedEvent::Attempt => (&self.web_attempts, 1),
            WebSeedEvent::Failed => (&self.web_failures, 1),
            WebSeedEvent::Block(bytes) => (&self.web_bytes, bytes as usize),
        };
        counter.fetch_add(value, Ordering::Relaxed);
    }

    fn memory_budget(&self) -> Option<&MemoryBudget> {
        Some(&self.budget)
    }

    fn requested(&self, bytes: u32) {
        self.charged.fetch_add(bytes as usize, Ordering::Relaxed);
    }

    fn hash_failed(&self, _: u32) {
        self.failures.fetch_add(1, Ordering::Relaxed);
    }

    fn peer_connected(&self, _: SocketAddr) {
        self.connected.fetch_add(1, Ordering::Relaxed);
    }
}

impl FileIo for Host {
    fn read(&self, id: u32, at: u64, buf: &mut [u8]) -> io::Result<()> {
        let files = self.files.lock().unwrap();
        buf.copy_from_slice(&files[id as usize][at as usize..][..buf.len()]);
        Ok(())
    }

    fn write(&self, id: u32, at: u64, data: &[u8]) -> io::Result<()> {
        assert_eq!(self.budget.blocks.available_permits(), 0);
        let mut files = self.files.lock().unwrap();
        files[id as usize][at as usize..][..data.len()].copy_from_slice(data);
        Ok(())
    }
}

fn torrent(data: &[u8]) -> io::Result<TorrentFile> {
    let count = data.len().div_ceil(BLOCK);
    let mut raw = format!(
        "d4:infod6:lengthi{}e4:name1:x12:piece lengthi{BLOCK}e6:pieces{}:",
        data.len(),
        count * 20
    )
    .into_bytes();
    for piece in data.chunks(BLOCK) {
        raw.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, piece).as_ref());
    }
    raw.extend(b"ee");
    TorrentFile::parse(&raw)
}

fn listen() -> io::Result<TcpListener> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn accept(listener: &TcpListener) -> io::Result<TcpStream> {
    let start = Instant::now();
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_nonblocking(false)?;
                socket.set_read_timeout(Some(LIMIT))?;
                socket.set_write_timeout(Some(LIMIT))?;
                return Ok(socket);
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < LIMIT => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
}

fn request(listener: &TcpListener, path: &str) -> io::Result<(TcpStream, String)> {
    let mut socket = accept(listener)?;
    let mut lines = BufReader::new(&mut socket).lines();
    assert_eq!(lines.next().unwrap()?, format!("GET {path} HTTP/1.1"));
    let mut range = None;
    for line in lines {
        let line = line?.to_ascii_lowercase();
        if line.is_empty() {
            break;
        }
        if let Some(value) = line.strip_prefix("range: bytes=") {
            assert!(range.replace(value.to_owned()).is_none());
        }
    }
    Ok((socket, range.unwrap()))
}

fn reply(mut socket: TcpStream, range: &str, total: usize, data: &[u8]) -> io::Result<()> {
    write!(
        socket,
        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {range}/{total}\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        data.len()
    )?;
    socket.write_all(data)
}

#[test]
fn web_only_resume_charges_missing_ranges_and_verifies_before_publication() -> io::Result<()> {
    let data = vec![47; 2 * BLOCK + 37];
    let torrent = torrent(&data)?;
    let source = listen()?;
    let mut partial = data.clone();
    partial[BLOCK..].fill(0);
    let host = Host::new(
        format!("http://{}/file", source.local_addr()?),
        vec![partial],
    );
    let options = host.options();
    thread::scope(|scope| {
        let worker = scope.spawn(|| host.download(&torrent, &options, &[], &[]));
        let mut ranges = Vec::new();
        for _ in 0..2 {
            let (socket, range) = request(&source, "/file")?;
            let (start, end) = range.split_once('-').unwrap();
            let start: usize = start.parse().unwrap();
            let end: usize = end.parse().unwrap();
            ranges.push((start, end));
            reply(socket, &range, data.len(), &data[start..=end])?;
        }
        let stats = worker.join().unwrap()?;
        ranges.sort_unstable();
        assert_eq!(
            ranges,
            [(BLOCK, 2 * BLOCK - 1), (2 * BLOCK, data.len() - 1)]
        );
        assert_eq!(stats.network_bytes, (BLOCK + 37) as u64);
        assert_eq!(stats.reused_bytes, BLOCK as u64);
        assert_eq!(host.charged.load(Ordering::Relaxed), BLOCK + 37);
        assert_eq!(host.web_attempts.load(Ordering::Relaxed), 1);
        assert_eq!(host.web_bytes.load(Ordering::Relaxed), BLOCK + 37);
        assert_eq!(host.web_failures.load(Ordering::Relaxed), 0);
        assert_eq!(host.connected.load(Ordering::Relaxed), 0);
        assert_eq!(host.files.lock().unwrap()[0], data);
        Ok(())
    })
}

#[test]
fn selected_boundary_fetches_scratch_bytes_and_skips_padding() -> io::Result<()> {
    let mut raw = b"d4:infod5:filesld6:lengthi2e4:pathl3:a bee\
        d4:attr1:p6:lengthi1e4:pathl3:padee\
        d6:lengthi2e4:pathl4:100%eee4:name2:r#12:piece lengthi16384e6:pieces20:"
        .to_vec();
    raw.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"ab\0cd").as_ref());
    raw.extend(b"ee");
    let torrent = TorrentFile::parse(&raw)?;
    let source = listen()?;
    let host = Host::new(
        format!("http://{}/base/?key=a", source.local_addr()?),
        vec![vec![0; 2], Vec::new(), vec![0; 2]],
    );
    let options = host.options();
    thread::scope(|scope| {
        let worker = scope.spawn(|| host.download(&torrent, &options, &[], &[0]));
        for (file, data) in [("a%20b", b"ab"), ("100%25", b"cd")] {
            let (socket, range) = request(&source, &format!("/base/r%23/{file}?key=a"))?;
            assert_eq!(range, "0-1");
            reply(socket, &range, 2, data)?;
        }
        assert_eq!(worker.join().unwrap()?.selected_bytes, 2);
        let bytes = host.files.lock().unwrap();
        assert_eq!(bytes[0], b"ab");
        assert!(bytes[1].is_empty());
        assert_eq!(bytes[2], b"cd");
        Ok(())
    })
}

#[test]
fn rejects_bad_ranges_encodings_redirects_and_wrong_payload_hashes() -> io::Result<()> {
    let source = listen()?;
    let redirected = listen()?;
    let torrent = torrent(b"abc")?;
    for (n, headers) in [
        "206 Partial Content\r\nContent-Range: bytes 1-3/4".to_owned(),
        "206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nContent-Encoding: gzip".to_owned(),
        format!(
            "302 Found\r\nLocation: http://{}/trap",
            redirected.local_addr()?
        ),
        "206 Partial Content\r\nContent-Range: bytes 0-2/3".to_owned(),
    ]
    .into_iter()
    .enumerate()
    {
        let host = Host::new(
            format!("http://{}/?secret", source.local_addr()?),
            vec![vec![0; 3]],
        );
        let options = host.options();
        thread::scope(|scope| -> io::Result<()> {
            let worker = scope.spawn(|| host.download(&torrent, &options, &[], &[]));
            let (mut socket, range) = request(&source, "/x?secret")?;
            assert_eq!(range, "0-2");
            write!(
                socket,
                "HTTP/1.1 {headers}\r\nContent-Length: 3\r\nConnection: close\r\n\r\nbad"
            )?;
            drop(socket);
            let error = worker.join().unwrap().unwrap_err();
            assert!(!format!("{error:?}").contains("secret"));
            assert_eq!(host.failures.load(Ordering::Relaxed), usize::from(n == 3));
            assert_eq!(
                host.web_failures.load(Ordering::Relaxed),
                usize::from(n != 3)
            );
            if n != 3 {
                assert_eq!(host.files.lock().unwrap()[0], [0; 3]);
            }
            Ok(())
        })?;
    }
    assert_eq!(
        redirected.accept().unwrap_err().kind(),
        ErrorKind::WouldBlock
    );
    Ok(())
}

#[test]
fn an_http_error_returns_work_to_a_normal_bittorrent_peer() -> io::Result<()> {
    let source = listen()?;
    let listener = listen()?;
    let peers = [listener.local_addr()?];
    let torrent = torrent(b"abc")?;
    let seed = torrent.info.torrent()?.complete(b"abc".to_vec());
    let host = Host::new(
        format!("http://{}/file", source.local_addr()?),
        vec![vec![0; 3]],
    );
    let options = host.options();
    thread::scope(|scope| {
        let worker = scope.spawn(|| host.download(&torrent, &options, &peers, &[]));
        let peer = accept(&listener)?;
        let (mut socket, _) = request(&source, "/file")?;
        socket.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")?;
        drop(socket);
        assert_eq!(seed.serve_one(peer)?, 3);
        let stats = worker.join().unwrap()?;
        assert_eq!(stats.network_bytes, 3);
        assert_eq!(host.connected.load(Ordering::Relaxed), 1);
        assert_eq!(host.files.lock().unwrap()[0], b"abc");
        Ok(())
    })
}

#[test]
fn stop_interrupts_a_stalled_http_request() -> io::Result<()> {
    let source = listen()?;
    let torrent = torrent(b"abc")?;
    let host = Host::new(
        format!("http://{}/file", source.local_addr()?),
        vec![vec![0; 3]],
    );
    let options = host.options();
    thread::scope(|scope| {
        let worker = scope.spawn(|| host.download(&torrent, &options, &[], &[]));
        let (mut socket, _) = request(&source, "/file")?;
        options.stop.store(true, Ordering::Release);
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        match socket.read(&mut [0]) {
            Ok(0) => {}
            Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
            other => panic!("stalled request was not closed: {other:?}"),
        }
        let error = worker.join().unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Interrupted);
        Ok(())
    })
}

#[test]
fn scope_validation_and_private_torrents_prevent_network_disclosure() -> io::Result<()> {
    for input in [
        "http://127.0.0.1/secret",
        "http://[::1]/secret",
        "http://2130706433/secret",
        "https://192.168.10.1/secret",
        "https://intranet.local/secret",
        "https://secret@www.example.org/",
        "https://www.example.org/file#secret",
        "http:///www.example.org/secret",
        "https://www.example.org/%xxsecret",
        "ftp://www.example.org/secret",
    ] {
        let error = validate_web_seed(Scope::Public, input).unwrap_err();
        assert!(!format!("{error:?}").contains("secret"));
    }
    validate_web_seed(Scope::Public, "https://www.example.org/f?passkey=abc")?;
    let raw = b"d8:announce17:http://127.0.0.1/4:infod6:lengthi3e4:name1:x\
        12:piece lengthi16384e6:pieces20:123456789012345678907:privatei1eee";
    let private = TorrentFile::parse_for_session(raw, Scope::Loopback)?;
    let source = listen()?;
    let host = Host::new(
        format!("http://{}/file", source.local_addr()?),
        vec![vec![0; 3]],
    );
    let options = host.options();
    assert!(super::Pool::new(&private.info.torrent()?, &options.network).is_none());
    let public = torrent(b"abc")?;
    let layout = Layout::new(&public.info, &[(0, 3)], &[])?;
    let checked = public
        .info
        .torrent()?
        .check_storage(&layout, host.as_ref(), &options, |_| {})?;
    assert!(!checked.verified.has_piece(0));
    assert_eq!(source.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    Ok(())
}

#[test]
fn public_v2_and_hybrid_web_seeds_use_verified_file_paths_and_hashes() -> io::Result<()> {
    for hybrid in [false, true] {
        let source = listen()?;
        let url = format!("http://{}/dir/", source.local_addr()?);
        let mut bytes = b"d4:infod9:file treed1:xd0:d6:lengthi3e11:pieces root32:".to_vec();
        bytes.extend(digest(&ring::digest::SHA256, b"abc").as_ref());
        bytes.extend(b"eee");
        if hybrid {
            bytes.extend(b"6:lengthi3e");
        }
        bytes.extend(b"12:meta versioni2e4:name1:x12:piece lengthi16384e");
        if hybrid {
            bytes.extend(b"6:pieces20:");
            bytes.extend(digest(&SHA1_FOR_LEGACY_USE_ONLY, b"abc").as_ref());
        }
        bytes.extend(format!("e12:piece layersde8:url-list{}:{url}e", url.len()).bytes());
        let torrent = TorrentFile::parse_for_session(&bytes, Scope::Loopback)?;
        assert_eq!(torrent.info.is_hybrid(), hybrid);
        let mut urls = torrent.web_seeds(&bytes, Scope::Loopback)?;
        assert_eq!(urls, [url]);
        let host = Host::new(urls.pop().unwrap(), vec![vec![0; 3]]);
        let options = host.options();
        thread::scope(|scope| -> io::Result<()> {
            let worker = scope.spawn(|| host.download(&torrent, &options, &[], &[]));
            let (socket, range) = request(&source, "/dir/x")?;
            assert_eq!(range, "0-2");
            reply(socket, &range, 3, b"abc")?;
            assert_eq!(worker.join().unwrap()?.network_bytes, 3);
            assert_eq!(host.files.lock().unwrap()[0], b"abc");
            Ok(())
        })?;
    }
    Ok(())
}
