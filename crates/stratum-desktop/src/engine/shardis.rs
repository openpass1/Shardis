//! Experimental engine. The scheduler owns the transitions between a local
//! check, downloading and serving. No network activity during a local check.
#[cfg(test)]
mod active_seed;
#[cfg(test)]
mod concurrent;
mod discovery;
mod disk;
mod fast_resume;
pub(super) use fast_resume::Checkpoints;
#[cfg(test)]
mod inbound;
#[cfg(test)]
mod live_upload;
mod portmap;
#[cfg(test)]
mod private;
#[cfg(test)]
mod reconnect;
mod seed;
mod state;
#[cfg(test)]
mod sustained;

use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    num::NonZeroU32,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use shardis_engine::{
    magnet::Magnet,
    metainfo::TorrentFile,
    network::{Network, Scope, validate_web_seed},
    storage::Layout,
    tracker::Announce,
    wire::{LiveStorage, SwarmOptions},
};
use shardis_libtorrent::Storage;
use stratum_core::Torrent;

use super::{Peer, Phase, Snapshot};
use crate::{
    files,
    handles::Handles,
    metainfo::{self, Meta, Preview, Source},
};
use disk::Disk;
use state::{Limits, State};

pub(super) struct Session {
    pub scope: Scope,
    pub(super) next_policy: super::policy::Policy,
    first_port: u16,
    limits: Arc<Limits>,
    // Only stopped torrents need a snapshot, keyed by the torrent, not
    // the short-lived RunId. Never persist peer addresses in SQLite.
    quarantines: HashMap<String, state::Quarantine>,
    cleanup_at: Instant,
}

fn listen(scope: Scope) -> io::Result<TcpListener> {
    listen_from(scope, 0)
}

// Windows can exclude different port ranges for TCP and UDP. A run of
// adjacent ephemeral ports allocated for one protocol can all be forbidden
// for the other. Alternate which protocol asks the OS for the candidate.
#[cfg(test)]
fn loopback_listener() -> io::Result<TcpListener> {
    use std::io::ErrorKind::{AddrInUse, PermissionDenied};
    use std::net::UdpSocket;

    let local = (Ipv4Addr::LOCALHOST, 0);
    let bind_pair = |tcp_first: bool| {
        if tcp_first {
            let tcp = TcpListener::bind(local)?;
            let _probe = UdpSocket::bind(tcp.local_addr()?)?;
            Ok(tcp)
        } else {
            let probe = UdpSocket::bind(local)?;
            TcpListener::bind(probe.local_addr()?)
        }
    };
    // Only keep TCP. A test may occupy UDP before seeding.
    let mut retries = 511;
    let listener = loop {
        match bind_pair(retries & 1 == 0) {
            Ok(tcp) => break tcp,
            Err(e) if retries > 0 && matches!(e.kind(), AddrInUse | PermissionDenied) => {
                retries -= 1;
            }
            Err(e) => return Err(e),
        }
    };
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn listen_from(scope: Scope, first: u16) -> io::Result<TcpListener> {
    #[cfg(test)]
    if scope == Scope::Loopback && first == 0 {
        return loopback_listener();
    }
    let bind = match scope {
        Scope::Loopback => Ipv4Addr::LOCALHOST,
        Scope::Public => Ipv4Addr::UNSPECIFIED,
    };
    // Each active torrent owns its listener. Bound the search even when
    // a large queue or another application occupies the whole range.
    let mut ports = (first..=first.saturating_add(63)).chain([0]);
    let listener = loop {
        let port = ports.next().unwrap_or(0);
        match TcpListener::bind((bind, port)) {
            Ok(listener) => break listener,
            Err(e)
                if port != 0
                    && matches!(
                        e.kind(),
                        io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                    ) => {}
            Err(e) => return Err(e),
        }
    };
    listener.set_nonblocking(true)?;
    Ok(listener)
}

#[test]
fn configured_listener_uses_the_preferred_port_then_skips_busy_ports() -> io::Result<()> {
    let free = listen(Scope::Loopback)?.local_addr()?.port();
    let first = listen_from(Scope::Loopback, free)?;
    let second = listen_from(Scope::Loopback, free)?;
    assert_eq!(first.local_addr()?.port(), free);
    assert_ne!(second.local_addr()?.port(), free);
    drop(first);
    assert_eq!(
        listen_from(Scope::Loopback, free)?.local_addr()?.port(),
        free
    );
    Ok(())
}

struct Cancel {
    stop: Arc<AtomicBool>,
    discovery: Option<thread::Thread>,
}

impl Cancel {
    fn new(stop: &Arc<AtomicBool>) -> Self {
        Self {
            stop: stop.clone(),
            discovery: None,
        }
    }
}

impl Drop for Cancel {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = &self.discovery {
            // A pending unpark token also covers Stop between the final
            // flag check and park_timeout in the discovery loop.
            worker.unpark();
        }
    }
}

pub(super) async fn preview(
    scope: Scope,
    source: Source,
    search: Option<super::magnet::Search>,
    stop: Arc<AtomicBool>,
    progress: Box<dyn FnMut(shardis_engine::magnet::DiscoveryProgress) + Send>,
) -> Result<Preview> {
    // Dropping a Tokio blocking task only detaches the thread. Signal the
    // resolver explicitly when the add dialog or the application closes.
    let _guard = Cancel::new(&stop);
    tokio::task::spawn_blocking(move || {
        let preview = match source {
            Source::File(path) => metainfo::inspect_shardis_file(&path)?,
            Source::Magnet(uri) => {
                ensure!(
                    !stop.load(Ordering::Acquire),
                    crate::i18n::text("Поиск отменён")
                );
                let magnet = Magnet::parse_in(scope, &uri).map_err(|_| {
                    anyhow::anyhow!(crate::i18n::text(
                        "Некорректная magnet-ссылка, BTIH или BTMH"
                    ))
                })?;
                let only = metainfo::shardis_magnet_files(&uri)?;
                let timeout = Duration::from_secs(60);
                let (resolved, direct) = if let Some(search) = search {
                    let data = magnet
                        .resolve_after_consent(
                            &search.nodes,
                            timeout,
                            &stop,
                            &search.enabled,
                            progress,
                        )
                        .context(crate::i18n::text(
                            "Нет проверенных метаданных из DHT. Откройте .torrent",
                        ))?;
                    (data, Vec::new())
                } else {
                    ensure!(
                        magnet.has_sources(),
                        crate::i18n::text("Нужен трекер (tr) или пир (x.pe)")
                    );
                    let listener = listen(scope)?;
                    let port = listener.local_addr()?.port();
                    match magnet.resolve_with_hints(port, timeout, &stop, progress) {
                        Ok(data) => data,
                        Err(e) if shardis_engine::magnet::can_retry_public(&e) => {
                            return Err(
                                anyhow::Error::new(e).context(super::magnet::Exhausted(uri))
                            );
                        }
                        Err(e) => return Err(e.into()),
                    }
                };
                let bytes = TorrentFile::from_magnet(&resolved)?;
                let mut preview = metainfo::shardis_preview(bytes, resolved.peers, only)?;
                if !preview.meta.private && !stop.load(Ordering::Acquire) {
                    let parsed = reqwest::Url::parse(&uri)?;
                    preview.direct = direct;
                    for (key, value) in parsed.query_pairs() {
                        if key.eq_ignore_ascii_case("ws")
                            && preview.web_seeds.len() < 8
                            && let Ok(url) = validate_web_seed(scope, &value)
                            && !preview.web_seeds.iter().any(|u| u == url.as_str())
                        {
                            preview.web_seeds.push(url.to_string());
                        }
                    }
                }
                preview
            }
        };
        validated(
            &preview.meta,
            &preview.bytes,
            scope,
            metainfo::Admission::New,
        )?;
        Ok(preview)
    })
    .await?
}

/// The native storage journal and the wire engine must agree on every file
/// and on its original index, including gaps occupied by padding.
pub(super) fn validated(
    meta: &Meta,
    bytes: &[u8],
    scope: Scope,
    admission: metainfo::Admission<'_>,
) -> Result<TorrentFile> {
    metainfo::check_metadata_size(bytes, TorrentFile::MAX_BYTES as u64)?;
    let torrent = admission.parse(bytes, scope).map_err(|error| {
        let context = if meta.private {
            crate::i18n::text(
                "Для приватной раздачи Shardis нужен файл .torrent с корректным списком трекеров",
            )
        } else {
            crate::i18n::text("Для Shardis нужен корректный торрент v1, v2 или гибрид v1 и v2")
        };
        metainfo::shardis_parse_error(error, context)
    })?;
    let paths = torrent
        .info
        .files()
        .iter()
        .enumerate()
        .filter(|(_, f)| !f.padding);
    ensure!(
        data_encoding::HEXLOWER
            .encode(torrent.info.full_hash())
            .eq_ignore_ascii_case(&meta.key)
            && torrent.info.is_private() == meta.private
            && torrent.info.name() == meta.name
            && paths
                .map(|(i, f)| (i, f.path.join("/"), f.len))
                .eq(meta
                    .files
                    .iter()
                    .map(|f| (f.id as usize, f.name.clone(), f.size))),
        crate::i18n::text("Хеш или состав файлов не совпадает с метаданными Shardis")
    );
    torrent.info.torrent()?;
    Ok(torrent)
}

// Writable and imported files use separate sources of continuity evidence.
// Both storage types participate in the same shutdown barrier.
struct Opened {
    disk: Arc<dyn Storage>,
    handles: Handles,
    native: Option<Arc<files::Native>>,
    verified_import: std::collections::HashSet<u32>,
    import_proof: Option<files::original::ImportProof>,
}

impl Opened {
    fn open(
        t: &Torrent,
        meta: &Meta,
        previous: Option<&files::original::ImportProof>,
    ) -> Result<Self> {
        if t.original.is_some() {
            let original = if previous.is_some() {
                files::original::Original::open_with_proof(t, meta, previous)?
            } else {
                files::original::Original::open(t, meta)?
            };
            Ok(Self {
                verified_import: original.verified_import.clone(),
                import_proof: original.import_proof.clone(),
                disk: original.clone(),
                handles: original,
                native: None,
            })
        } else {
            let storage = files::before_shardis_start(t, meta)?;
            Ok(Self {
                disk: storage.clone(),
                handles: storage.clone(),
                native: Some(storage),
                verified_import: Default::default(),
                import_proof: None,
            })
        }
    }
}

impl Session {
    pub fn new(local: bool) -> Self {
        Self {
            scope: if local {
                Scope::Loopback
            } else {
                Scope::Public
            },
            first_port: 0,
            next_policy: Default::default(),
            limits: Arc::default(),
            quarantines: HashMap::new(),
            cleanup_at: Instant::now(),
        }
    }
    pub(super) fn ready_signal(&self) -> Arc<tokio::sync::Notify> {
        self.limits.ready.clone()
    }
    pub(super) fn remember_quarantine(&mut self, task: &Task) {
        // The worker has joined. Preserve the original Instant deadlines,
        // even if a queue retry or interrupted start happens immediately.
        let blocked = task.state.quarantine();
        if blocked.is_empty() {
            self.forget(&task.key);
        } else {
            self.quarantines.insert(task.key.clone(), blocked);
        }
    }
    pub(super) fn expire_quarantines(&mut self, now: Instant) {
        if self.quarantines.is_empty() || now < self.cleanup_at {
            return;
        }
        self.cleanup_at = now + Duration::from_secs(30);
        self.quarantines.retain(|_, blocked| {
            blocked.retain(|_, until| *until > now);
            !blocked.is_empty()
        });
    }
    pub(super) fn forget(&mut self, key: &str) {
        self.quarantines.remove(key);
    }
    #[cfg(test)]
    pub(super) fn use_test_node(&self, node: SocketAddr) {
        assert_eq!(self.scope, Scope::Loopback);
        assert!(node.ip().is_loopback());
        self.limits.test_node.set(node).unwrap();
    }
    #[cfg(test)]
    pub(super) fn dht_enabled(&self) -> bool {
        self.limits.dht_permission().load(Ordering::Acquire)
    }
    pub(super) fn set_ports(&mut self, port: u16, mapping: bool) {
        if self.scope == Scope::Public {
            self.first_port = if port >= 1024 { port } else { 0 };
            self.limits.map_ports.store(mapping, Ordering::Release);
        }
    }

    pub(super) fn set_dht(&self, enabled: bool) {
        self.limits.set_dht(enabled);
    }
    pub fn limits(&self, down: Option<NonZeroU32>, up: Option<NonZeroU32>) {
        self.limits.set(down, up);
    }
    pub fn start(
        &mut self,
        t: &Torrent,
        meta: &Meta,
        bytes: &[u8],
        peers: &[SocketAddr],
        checkpoint: Option<Vec<u8>>,
    ) -> Result<(Task, Handles)> {
        let scope = self.scope;
        let torrent = validated(meta, bytes, scope, metainfo::Admission::Queued(&t.key))?;
        let listener = listen_from(scope, self.first_port)?;
        #[cfg(test)]
        let address = listener.local_addr()?;
        let binding = fast_resume::Binding::new(t, bytes)?;
        let previous = checkpoint
            .as_deref()
            .filter(|_| t.original.is_some())
            .and_then(|data| binding.decode_import(data));
        let Opened {
            disk,
            handles,
            native,
            verified_import,
            import_proof,
        } = Opened::open(t, meta, previous.as_ref())?;
        let layout = if t.original.is_some() {
            Layout::original(&torrent.info, &disk.layout())?
        } else {
            Layout::new(&torrent.info, &disk.layout(), &t.files)?
        };
        let resume = match (checkpoint.as_deref(), native.as_deref()) {
            (Some(data), Some(storage)) => binding.restore(data, &layout, storage, &t.key),
            (_, None) if !verified_import.is_empty() => {
                let map = layout.verified_import(|id, _| verified_import.contains(&id));
                let reason = if map.is_none() {
                    "unconfirmed"
                } else if verified_import.len() == meta.files.len() {
                    "accepted"
                } else {
                    "partial"
                };
                crate::recheck::event(&t.key, "restore", reason, None, 0, None);
                map
            }
            (_, storage) => {
                let reason = if storage.is_none() {
                    "original"
                } else {
                    "no_map"
                };
                crate::recheck::event(&t.key, "restore", reason, None, 0, None);
                None
            }
        };
        let restored = resume.as_ref().map_or(0, |map| map.verified_count());
        let mut state = State::for_torrent(
            scope,
            self.limits.clone(),
            torrent.info.payload_length(),
            torrent.info.is_private(),
        );
        state.original = t.original.is_some();
        let policy = std::mem::take(&mut self.next_policy);
        state.rules = policy.rules;
        if !meta.private && !state.original {
            state.web_seeds = torrent.web_seeds(bytes, scope)?;
            for url in policy.web_seeds {
                if state.web_seeds.len() == 8 {
                    break;
                }
                if let Ok(url) = validate_web_seed(scope, &url)
                    && !state.web_seeds.iter().any(|u| u == url.as_str())
                {
                    state.web_seeds.push(url.to_string());
                }
            }
        }
        let state = Arc::new(state);
        if let Some(blocked) = self.quarantines.get(&t.key) {
            state.restore_quarantine(blocked);
        }
        state.extend(peers);
        let shared = state.clone();
        let scan = disk::ScanReport::new(t.key.clone());
        let stopping = Arc::new(AtomicBool::new(false));
        let requested = stopping.clone();
        let (tx, rx) = mpsc::channel();
        let join = thread::Builder::new()
            .name("shardis-transfer".into())
            .spawn(move || {
                let disk = Disk(disk, shared.stop.clone(), resume, scan);
                let result = run(scope, &torrent, listener, &layout, &disk, &shared, rx);
                disk.3.interrupted(requested.load(Ordering::Acquire));
                if let Err(e) = result
                    && !(e.kind() == io::ErrorKind::Interrupted
                        && requested.load(Ordering::Acquire))
                {
                    if shared.original {
                        shared.invalidate_source(crate::tr_format!(
                            "Не удалось раздать исходные файлы. {e}",
                            "Could not seed the source files. {e}"
                        ));
                    } else {
                        shared.fail(format!("Shardis · {e}"));
                    }
                }
            })?;
        // A failed spawn leaves the saved deadlines in the session.
        self.forget(&t.key);
        Ok((
            Task {
                key: t.key.clone(),
                storage: native,
                import_proof,
                binding,
                restored,
                stopping,
                state,
                tx,
                join: Mutex::new(Some(join)),
                #[cfg(test)]
                address,
            },
            handles,
        ))
    }
}

pub(super) struct Task {
    key: String,
    storage: Option<Arc<files::Native>>,
    import_proof: Option<files::original::ImportProof>,
    binding: fast_resume::Binding,
    pub(super) restored: usize,
    stopping: Arc<AtomicBool>,
    state: Arc<State>,
    tx: mpsc::Sender<()>,
    join: Mutex<Option<thread::JoinHandle<()>>>,
    #[cfg(test)]
    pub address: SocketAddr,
}

impl Task {
    pub(super) fn protect_seed(&self) -> Result<()> {
        if let Some(native) = &self.storage {
            native.protect_seed()?;
        }
        Ok(())
    }

    pub(super) fn finish_times(&self) -> Option<(Instant, Instant)> {
        let verified = *self.state.verified_at.get()?;
        Some((verified, *self.state.ready_at.get()?))
    }

    pub(super) fn failure(&self) -> Option<super::Failure> {
        self.state.failure()
    }

    pub(super) fn uploaded_bytes(&self) -> u64 {
        self.state.uploaded.load(Ordering::Relaxed)
    }

    pub(super) fn last_verified(&self) -> Option<u64> {
        self.state.last_verified()
    }

    pub fn snapshot(&self) -> Result<Snapshot> {
        // A terminated worker has already published its specific error.
        let finished = self
            .join
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|j| j.is_finished());
        let snapshot = self.state.snapshot()?;
        ensure!(!finished, crate::i18n::text("Передача Shardis прервана"));
        Ok(snapshot)
    }
    pub fn pieces(&self) -> Vec<bool> {
        self.state.pieces()
    }
    pub(super) fn allows_hint(&self, address: SocketAddr) -> bool {
        use shardis_engine::network::Monitor;
        self.state.allows_candidate(address)
    }
    pub(super) fn useful(&self) -> Vec<SocketAddr> {
        self.state.useful()
    }
    pub fn peers(&self) -> Vec<Peer> {
        self.state.connected()
    }
    pub fn report_activity(
        &self,
        queue: &mut stratum_core::Queue,
        now: u64,
        run: stratum_core::RunId,
    ) {
        let activity = self.state.take_activity();
        if activity.new_block {
            queue.note_activity(now, run);
        } else if !activity.rate_wait.is_zero() {
            queue.discount_rate_wait(now, run, activity.rate_wait);
        }
    }
    pub fn resume(&self) -> Result<()> {
        self.state.resume();
        if self.tx.send(()).is_err() {
            self.state.snapshot()?;
            anyhow::bail!(crate::i18n::text("Передача уже остановлена"));
        }
        Ok(())
    }
    // A disk failure sets stop before joining the discovery and upload
    // workers. Its error may only be available once the join completes.
    pub(super) fn cancel(&self) -> bool {
        self.stopping.store(true, Ordering::Release);
        let already_stopping = self.state.stop.swap(true, Ordering::AcqRel);
        let _ = self.tx.send(());
        already_stopping
    }
    pub async fn stop(&self) -> Result<()> {
        self.cancel();
        // Keep ownership across await. Cancelling stop must never detach
        // a worker that can still read or write the task's files.
        while self
            .join
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|t| !t.is_finished())
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if let Some(join) = self.join.lock().unwrap().take() {
            join.join().map_err(|_| {
                anyhow::anyhow!(crate::i18n::text("Поток Shardis аварийно завершился"))
            })?;
        }
        Ok(())
    }
}
impl Drop for Task {
    fn drop(&mut self) {
        self.cancel();
        if let Some(join) = self.join.get_mut().unwrap().take() {
            let _ = join.join();
        }
    }
}

// An upload worker can stop the task while this thread awaits the
// scheduler's acknowledgement. A socket failure is not a scheduler message.
fn wait_for_resume(rx: &mpsc::Receiver<()>, state: &State) -> bool {
    while !state.stopped() {
        match rx.recv_timeout(Duration::from_millis(50)) {
            Ok(()) => return !state.stopped(),
            Err(mpsc::RecvTimeoutError::Timeout) => continue,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                state.stop.store(true, Ordering::Release);
                break;
            }
        }
    }
    false
}

// Verify idle originals independently of both network reactors.
fn watch_original(disk: &Disk, state: &State) {
    let _closed = Cancel::new(&state.stop);
    while !state.stopped() {
        if let Err(e) = disk.0.validate_cached(&state.stop) {
            if !state.stopped() {
                state.invalidate_source(crate::tr_format!(
                    "Ошибка проверки исходных файлов. {e}",
                    "Could not verify the source files. {e}"
                ));
                state.stop.store(true, Ordering::Release);
            }
            return;
        }
        for _ in 0..60 {
            if state.stopped() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

fn run(
    scope: Scope,
    torrent: &TorrentFile,
    listener: TcpListener,
    layout: &Layout,
    disk: &Disk,
    state: &Arc<State>,
    rx: mpsc::Receiver<()>,
) -> io::Result<()> {
    let length = torrent.info.payload_length();
    let wire = torrent.info.torrent_with_metadata()?;
    let request = Announce::new(torrent.hash, listener.local_addr()?.port(), length)?;
    let options = SwarmOptions {
        // A slow but productive download may take weeks. Socket, request
        // and no-progress deadlines and the user's Stop remain in force.
        timeout: Duration::MAX,
        request_timeout: Duration::from_secs(25),
        stop: state.stop.clone(),
        network: Network {
            scope,
            transport: shardis_engine::network::PeerTransport::TcpThenUtp,
            pex: !torrent.info.is_private(),
            peer_id: Some(request.peer_id),
            monitor: Some(state.clone()),
        },
    };

    let transfer = LiveStorage::new(wire, layout, disk, &options, Duration::from_secs(86400))?;
    thread::scope(|threads| {
        // This guard is dropped before scope joins the discovery worker,
        // including on storage errors and panic paths.
        let mut cancel = Cancel::new(&state.stop);
        let discovery = thread::Builder::new()
            .name("shardis-discovery".into())
            .spawn_scoped(threads, move || {
                while !state.stopped() {
                    if state.started.load(Ordering::Acquire)
                        && (!state.private || state.connector.get().is_some())
                    {
                        discovery::discover(scope, torrent, request, state);
                        break;
                    }
                    thread::park_timeout(Duration::from_millis(25));
                }
            })?;
        cancel.discovery = Some(discovery.thread().clone());
        let uploads = thread::Builder::new()
            .name("shardis-listener".into())
            .spawn_scoped(threads, || {
                let _closed = Cancel::new(&state.stop);
                // Initial checks (including an already complete torrent) must
                // acquire the appropriate queue slot before any network I/O.
                while !state.stopped() {
                    if state.started.load(Ordering::Acquire) {
                        if let Err(e) = seed::serve(&listener, scope, &transfer, state) {
                            state.fail(crate::tr_format!(
                                "Shardis · Ошибка раздачи. {e}",
                                "Shardis · Seeding failed. {e}"
                            ));
                            state.stop.store(true, Ordering::Release);
                        }
                        return;
                    }
                    thread::sleep(Duration::from_millis(20));
                }
            })?;
        let mut checking = true;
        let mut scan_update = None::<Instant>;
        let report = |p: &shardis_engine::wire::Progress| {
            let checked = checking && !p.checking;
            let done = p.selected_bytes == p.verified_bytes;
            if checked {
                disk.3.finish(done);
            }
            if checked && state.original && (!done || p.verified_piece_bytes != length) {
                // No transition into the ordinary download workflow. Neither
                // discovery nor inbound handlers have been allowed to start.
                state.invalidate_source(
                    crate::i18n::text("Исходные файлы не прошли проверку. Докачка отключена.")
                        .into(),
                );
                state.stop.store(true, Ordering::Release);
                return;
            }
            if p.checking {
                if scan_update.is_none_or(|t| t.elapsed() >= Duration::from_millis(150)) {
                    state.progress(p);
                    scan_update = Some(Instant::now());
                }
            } else {
                // Pause payload reservations before the final HAVE becomes
                // visible. Existing connections survive the phase change.
                if done {
                    state.await_seed_permission();
                }
                // Commit every verified piece before announcing it. Only
                // the initial scan has a guaranteed final snapshot to flush.
                state.progress(p);
                state
                    .left
                    .store(length - p.verified_piece_bytes, Ordering::Release);
            }
            if checked && !done {
                // Hold the checked state on the same thread, acquiring
                // the scheduler's slot before any tracker or peer request.
                if !state.started.load(Ordering::Acquire) {
                    state.phase(Phase::Ready, false);
                    if !wait_for_resume(&rx, state) {
                        return;
                    }
                }
                state.wait_candidates(|| transfer.has_incoming_source());
            }
            checking = p.checking;
        };
        transfer.download_and_seed(&[], report, || {
            state.offer_seeding();
            if !wait_for_resume(&rx, state) {
                return Ok(false);
            }
            if state.original {
                thread::Builder::new()
                    .name("shardis-validate".into())
                    .spawn_scoped(threads, || watch_original(disk, state))?;
            }
            // No outbound seed dial or DHT publication before finalization.
            state.seed_ready.store(true, Ordering::Release);
            Ok(true)
        })?;
        uploads
            .join()
            .map_err(|_| io::Error::other(crate::i18n::text("Ошибка потока раздачи")))
    })
}

#[cfg(test)]
#[test]
fn v1_tasks_keep_original_metadata_and_report_geometry_when_switching_engines() -> Result<()> {
    use librqbit_sha1_wrapper::{ISha1, Sha1};

    // Use the ordinary v1 preview and cache writer, then the Shardis start
    // path. Only the metadata and an empty destination are created.
    for (length, piece, empty_tail, error) in [
        (7_400_000_000u64, 8_388_608u32, false, None),
        (5_100_000_000, 16_777_216, false, None),
        (16_777_216, 16_777_216, true, None),
        (5_100_000_000, 33_554_432, false, Some("33554432 байт")),
        (5_100_000_000, 65_536, false, Some("65536 частей")),
        (7_400_000_000, 65_536, false, Some("2 МиБ")),
    ] {
        let count = length.div_ceil(u64::from(piece)) as usize;
        let hashes = 20 * (count + usize::from(empty_tail));
        let mut raw =
            format!("d4:infod6:lengthi{length}e4:name1:x12:piece lengthi{piece}e6:pieces{hashes}:")
                .into_bytes();
        raw.resize(raw.len() + count * 20, 7);
        if empty_tail {
            raw.extend(Sha1::new().finish());
        }
        raw.extend(b"ee");
        let preview = metainfo::preview(raw.clone(), vec![], None)?;
        let home = tempfile::tempdir()?;
        let root = home.path();
        let cache = root.join("profile/torrents");
        let plan = files::Plan::new(&preview, &cache, root, vec![0], false, &Default::default())?;
        plan.reserve(&preview, &cache)?.committed = true;
        let (meta, bytes) = Meta::load(&plan.torrent)?;
        assert!(bytes == raw);
        let parsed = validated(&meta, &bytes, Scope::Loopback, metainfo::Admission::New);
        if let Some(reason) = error {
            let failure = parsed.err().unwrap().to_string();
            assert!(failure.contains(reason), "{failure}");
            let path = std::path::Path::new(&plan.torrent.source);
            assert_eq!(
                metainfo::inspect_shardis_file(path)
                    .err()
                    .unwrap()
                    .to_string(),
                failure
            );
        } else {
            let torrent = parsed?;
            assert_eq!(torrent.info.length(), length);
            assert_eq!(torrent.info.piece_size(), piece);
            assert_eq!(
                data_encoding::HEXLOWER.encode(&torrent.hash),
                preview.meta.key
            );
        }
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn a_source_error_during_transition_stops_the_scheduler_wait() {
    let state = State::new(Scope::Loopback, Arc::default(), 64);
    let (_tx, rx) = mpsc::channel();
    state.fail("original disk error".into());
    state.stop.store(true, Ordering::Release);
    state.fail("cancelled".into());
    assert!(!wait_for_resume(&rx, &state));
    assert_eq!(
        state.snapshot().err().unwrap().to_string(),
        "original disk error"
    );
}
