//! A one-use cache, separate from the queue's provisional byte counters.
//! Never take a path from this record. The host has already rebuilt the
//! storage plan from the current torrent and its overwrite authorizations.
use std::collections::{HashMap, VecDeque};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use shardis_engine::storage::{Layout, ResumeMap};
use stratum_core::{EngineKind, Input, Queue, SessionOutcome, Torrent};

use crate::files::{FileProof, Native};

const ENTRY_LIMIT: usize = 4 * 1024 * 1024;
const TOTAL_LIMIT: usize = 32 * 1024 * 1024;
const FORMAT: &[u8] = b"shardis/verified-pieces/v1\0";

pub(in crate::engine) struct Checkpoints {
    enabled: bool,
    maps: HashMap<String, Vec<u8>>,
}

impl Checkpoints {
    pub fn new(queue: &mut Queue, shardis: bool) -> Self {
        let reason = match queue.previous_session() {
            SessionOutcome::Untracked => "previous_untracked",
            SessionOutcome::Clean => "previous_clean",
            SessionOutcome::Failed => "previous_failed",
            SessionOutcome::Interrupted => "previous_interrupted",
        };
        crate::recheck::event("", "startup", reason, None, 0, None);
        for entry in queue.entries() {
            let key = &entry.torrent().key;
            if queue.interrupted_writer(key) {
                crate::recheck::event(key, "startup", "interrupted_writer", None, 0, None);
            }
        }
        let mut maps = queue.take_shardis_checkpoints();
        let enabled = shardis && queue.settings().engine == EngineKind::Shardis;
        if !enabled {
            maps.clear();
        }
        Self { enabled, maps }
    }

    pub fn disable(&mut self) {
        self.enabled = false;
        self.maps.clear();
    }

    pub fn take(&mut self, key: &str) -> Option<Vec<u8>> {
        let imported = self.maps.remove(&Queue::import_checkpoint_key(key));
        self.maps.remove(key).or(imported)
    }

    /// A loss of power can bypass shutdown. Only after the last file
    /// has been flushed and released may a seed publish its verified map.
    pub fn persist_seed(&self, queue: &mut Queue, run: stratum_core::RunId, task: &super::Task) {
        if !self.enabled || task.failure().is_some() {
            return;
        }
        let have = task.pieces();
        let data = match (&task.import_proof, &task.storage) {
            (Some(proof), _)
                if !have.is_empty()
                    && !have.contains(&false)
                    && proof.iter().any(|entry| entry.2.is_some()) =>
            {
                task.binding.seal(proof)
            }
            (_, Some(storage)) if have.contains(&true) => storage
                .seed_proof()
                .and_then(|files| task.binding.encode(have, files)),
            _ => None,
        };
        let reason = match data {
            Some(data) if data.len() > ENTRY_LIMIT => "map_limit",
            Some(data) => match queue.save_seed_proof(run, &data) {
                Ok(true) => "seed_proof",
                Ok(false) => "seed_skipped",
                Err(_) => "write_error",
            },
            None => "seed_unavailable",
        };
        crate::recheck::event(&task.key, "save", reason, None, 0, None);
    }

    pub fn remember(&mut self, task: &super::Task) {
        let event = |reason| crate::recheck::event(&task.key, "checkpoint", reason, None, 0, None);
        if !self.enabled || task.failure().is_some() {
            event("disabled");
            return;
        }
        let Some(snapshot) = task.state.snapshot().ok() else {
            event("no_snapshot");
            return;
        };
        if snapshot.phase == super::Phase::Checking || snapshot.progress_bytes == 0 {
            event("no_verified_parts");
            return;
        }
        let have = task.pieces();
        let data = if let Some(proof) = &task.import_proof {
            if snapshot.finished
                && !have.is_empty()
                && !have.contains(&false)
                && proof.iter().any(|entry| entry.2.is_some())
            {
                task.binding.seal(proof)
            } else {
                None
            }
        } else if have.contains(&true) {
            task.storage
                .as_ref()
                .and_then(|s| s.seal_available(true))
                .and_then(|proof| task.binding.encode(have, proof))
        } else {
            None
        };
        self.cache(&task.key, task.import_proof.is_some(), data, "prepared");
    }

    fn cache(&mut self, key: &str, imported: bool, data: Option<Vec<u8>>, success: &'static str) {
        let map_key = if imported {
            Queue::import_checkpoint_key(key)
        } else {
            key.to_owned()
        };
        self.maps.remove(&map_key);
        let reason = match data {
            None => "unavailable",
            Some(data) if data.len() > ENTRY_LIMIT => "map_limit",
            Some(data)
                if self.maps.values().map(Vec::len).sum::<usize>() + data.len() > TOTAL_LIMIT =>
            {
                "queue_limit"
            }
            Some(data) => {
                self.maps.insert(map_key, data);
                success
            }
        };
        crate::recheck::event(key, "checkpoint", reason, None, 0, None);
    }

    /// A successful offline scan can supply the next start even when the
    /// user opted to leave the verified job stopped.
    pub fn audited(&mut self, t: &Torrent, audit: &mut crate::files::Audit) {
        let Some((digest, have, proof)) = audit.resume.take() else {
            return;
        };
        if self.enabled
            && t.original.is_none()
            && let Ok(binding) = Binding::for_digest(t, digest)
        {
            self.cache(&t.key, false, binding.encode(have, proof), "audit");
        }
    }

    pub fn save(
        &self,
        queue: &mut Queue,
        pending: &VecDeque<Input>,
        clean: bool,
    ) -> Result<(), stratum_core::Error> {
        let saved = queue.finish_session(
            crate::engine::now(),
            pending.iter().cloned(),
            &self.maps,
            clean,
        );
        for entry in queue.entries() {
            let key = &entry.torrent().key;
            let map_key = if entry.torrent().original.is_some() {
                Queue::import_checkpoint_key(key)
            } else {
                key.clone()
            };
            let reason = match &saved {
                Err(_) => "write_error",
                Ok(_) if !clean => "session_failed",
                Ok(_) if !self.enabled => "unsupported_or_disabled",
                Ok(keys) if keys.contains(&map_key) => "committed",
                Ok(_) if self.maps.contains_key(&map_key) => "skipped",
                Ok(_) => "unavailable",
            };
            crate::recheck::event(key, "save", reason, None, 0, None);
        }
        saved.map(drop)
    }
}

// Bind the exact original metainfo, file selection, destination and source.
// SHA-256 detects record damage. File continuity is checked independently,
// using the current handles, before ANY old bit may reach the engine.
pub(super) struct Binding([u8; 32]);

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    have: Vec<bool>,
    files: FileProof,
}

impl Binding {
    pub(super) fn new(t: &Torrent, metadata: &[u8]) -> anyhow::Result<Self> {
        Self::for_digest(t, Sha256::digest(metadata).into())
    }

    fn for_digest(t: &Torrent, digest: [u8; 32]) -> anyhow::Result<Self> {
        let mut hash = Sha256::new();
        hash.update(FORMAT);
        hash.update(digest);
        hash.update(serde_json::to_vec(t)?);
        Ok(Self(hash.finalize().into()))
    }

    fn checksum(&self, body: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(self.0)
            .chain_update(body)
            .finalize()
            .into()
    }

    fn encode(&self, have: Vec<bool>, files: FileProof) -> Option<Vec<u8>> {
        self.seal(&Record { have, files })
    }

    pub(super) fn decode_import(&self, data: &[u8]) -> Option<crate::files::original::ImportProof> {
        if !(32..=ENTRY_LIMIT).contains(&data.len()) {
            return None;
        }
        let (tag, body) = data.split_at(32);
        if tag != self.checksum(body) {
            return None;
        }
        serde_json::from_slice(body).ok()
    }

    fn seal(&self, record: &impl Serialize) -> Option<Vec<u8>> {
        let mut bytes = vec![0; 32];
        serde_json::to_writer(&mut bytes, record).ok()?;
        let (tag, body) = bytes.split_at_mut(32);
        tag.copy_from_slice(&self.checksum(body));
        Some(bytes)
    }

    pub(super) fn restore(
        &self,
        data: &[u8],
        layout: &Layout,
        storage: &Native,
        key: &str,
    ) -> Option<ResumeMap> {
        let event = |reason| crate::recheck::event(key, "restore", reason, None, 0, None);
        if !(32..=ENTRY_LIMIT).contains(&data.len()) {
            event("incompatible");
            return None;
        }
        let (tag, body) = data.split_at(32);
        if tag != self.checksum(body) {
            event("checksum_or_binding");
            return None;
        }
        let Ok(Record { have, files }) = serde_json::from_slice(body) else {
            event("incompatible");
            return None;
        };
        let Ok(confirmed) = storage.confirm(&files, true) else {
            event("layout_changed");
            return None;
        };
        let prior = have.iter().filter(|&&b| b).count();
        let map = layout.resume_subset(have, |id, end| {
            confirmed.contains(&id) && files.covers(id, end)
        });
        event(match &map {
            None => "unconfirmed",
            Some(m) if m.verified_count() < prior => "partial",
            Some(_) => "accepted",
        });
        map
    }
}
