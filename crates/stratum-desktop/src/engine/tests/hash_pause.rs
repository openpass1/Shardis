//! Reproduce docs/engine-2b/lab/hash_pause.rs on loopback. A piece has left
//! the in-flight list, but its hash has not yet been committed to the map.
use super::*;
use crate::engine::resume::requeue_unverified;
use librqbit::{
    AddTorrent, AddTorrentOptions, ManagedTorrentShared, TorrentMetadata,
    storage::{
        BoxStorageFactory, StorageFactory, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
};
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering::SeqCst},
    mpsc,
};
use tokio::{sync::Notify, time::timeout};

const LIMIT: Duration = Duration::from_secs(15);

struct Gate {
    written: AtomicUsize,
    hashing: Notify,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}

#[derive(Clone)]
struct Factory(Arc<Gate>);
struct Storage(Box<dyn TorrentStorage>, Arc<Gate>);

impl StorageFactory for Factory {
    type Storage = Box<dyn TorrentStorage>;

    fn create(&self, s: &ManagedTorrentShared, m: &TorrentMetadata) -> Result<Self::Storage> {
        let disk = FilesystemStorageFactory::default().create(s, m)?;
        Ok(Box::new(Storage(Box::new(disk), self.0.clone())))
    }

    fn clone_box(&self) -> BoxStorageFactory {
        Box::new(self.clone())
    }
}

impl TorrentStorage for Storage {
    fn init(&mut self, s: &ManagedTorrentShared, m: &TorrentMetadata) -> Result<()> {
        self.0.init(s, m)
    }

    fn pread_exact(&self, id: usize, off: u64, buf: &mut [u8]) -> Result<()> {
        self.0.pread_exact(id, off, buf)?;
        if self.1.written.load(SeqCst) != 0
            && let Some(release) = self.1.release.lock().unwrap().take()
        {
            self.1.hashing.notify_one();
            release.recv_timeout(LIMIT)?;
        }
        Ok(())
    }

    fn pwrite_all(&self, id: usize, off: u64, buf: &[u8]) -> Result<()> {
        self.0.pwrite_all(id, off, buf)?;
        self.1.written.fetch_add(buf.len(), SeqCst);
        Ok(())
    }
    fn remove_file(&self, _: usize, _: &Path) -> Result<()> {
        anyhow::bail!("unexpected file deletion")
    }
    fn remove_directory_if_empty(&self, _: &Path) -> Result<()> {
        anyhow::bail!("unexpected directory deletion")
    }
    fn ensure_file_length(&self, id: usize, len: u64) -> Result<()> {
        self.0.ensure_file_length(id, len)
    }
    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Storage(self.0.take()?, self.1.clone())))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rqbit_resume_requeues_a_piece_paused_mid_hash() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = dir.path().join("out");
    fs::create_dir(&out)?;
    let path = dir.path().join("sample.bin");
    let bytes: Vec<_> = (0..24_601).map(|i| (i % 251) as u8).collect();
    fs::write(&path, &bytes)?;
    let seed = local(dir.path()).await?;
    let options = CreateTorrentOptions {
        piece_length: Some(32768),
        ..Default::default()
    };
    let (meta, source) = seed.create_and_serve_torrent(&path, options).await?;
    timeout(LIMIT, source.wait_until_completed()).await??;
    let (release, rx) = mpsc::channel();
    let gate = Arc::new(Gate {
        written: AtomicUsize::new(0),
        hashing: Notify::new(),
        release: Mutex::new(Some(rx)),
    });
    let session = local(&out).await?;
    let options = AddTorrentOptions {
        paused: true,
        overwrite: true,
        initial_peers: Some(vec![seed.listen_addr().unwrap()]),
        storage_factory: Some(Box::new(Factory(gate.clone()))),
        ..Default::default()
    };
    let torrent = AddTorrent::from_bytes(meta.as_bytes()?.to_vec());
    let handle = session
        .add_torrent(torrent, Some(options))
        .await?
        .into_handle()
        .context("missing receiver")?;
    timeout(LIMIT, handle.wait_until_initialized()).await??;
    session.unpause(&handle).await?;
    timeout(LIMIT, gate.hashing.notified()).await?;
    session.pause(&handle).await?;
    assert_eq!(gate.written.load(SeqCst), bytes.len());
    assert_eq!(handle.stats().progress_bytes, 0);
    release.send(())?;
    requeue_unverified(&session, &handle, &[]).await?;
    session.unpause(&handle).await?;
    timeout(LIMIT, handle.wait_until_completed()).await??;
    assert_eq!(gate.written.load(SeqCst), bytes.len() * 2);
    assert_eq!(handle.stats().progress_bytes, bytes.len() as u64);
    assert_eq!(fs::read(out.join("sample.bin"))?, bytes);
    session.stop().await;
    seed.stop().await;
    Ok(())
}
