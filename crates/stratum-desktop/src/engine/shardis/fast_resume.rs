//! A one-use cache, separate from the queue's provisional byte counters.
//! Never take a path from this record. The host has already rebuilt the
//! storage plan from the current torrent and its overwrite authorizations.
use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use shardis_engine::storage::{Layout, ResumeMap};
use stratum_core::{EngineKind, Queue, Torrent};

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
        self.maps.remove(key)
    }

    pub fn remember(&mut self, task: &super::Task) {
        if !self.enabled || task.failure().is_some() {
            return;
        }
        let Some(snapshot) = task.state.snapshot().ok() else {
            return;
        };
        if snapshot.phase == super::Phase::Checking || snapshot.progress_bytes == 0 {
            return;
        }
        let have = task.pieces();
        if have.contains(&true)
            && let Some(proof) = task.storage.as_ref().and_then(|s| s.seal())
            && let Some(data) = task.binding.encode(have, proof)
            && self.maps.values().map(Vec::len).sum::<usize>() + data.len() <= TOTAL_LIMIT
        {
            self.maps.insert(task.key.clone(), data);
        }
    }

    pub fn save(&self, queue: &mut Queue) -> Result<(), stratum_core::Error> {
        if self.enabled {
            queue.save_shardis_checkpoints(&self.maps)?;
        }
        Ok(())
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
        let mut hash = Sha256::new();
        hash.update(FORMAT);
        hash.update(Sha256::digest(metadata));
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
        let mut bytes = vec![0; 32];
        serde_json::to_writer(&mut bytes, &Record { have, files }).ok()?;
        if bytes.len() > ENTRY_LIMIT {
            return None;
        }
        let (tag, body) = bytes.split_at_mut(32);
        tag.copy_from_slice(&self.checksum(body));
        Some(bytes)
    }

    pub(super) fn restore(
        &self,
        data: &[u8],
        layout: &Layout,
        storage: &Native,
    ) -> Option<ResumeMap> {
        if data.len() > ENTRY_LIMIT {
            return None;
        }
        let (tag, body) = data.split_at_checked(32)?;
        if tag != self.checksum(body) {
            return None;
        }
        let Record { have, files } = serde_json::from_slice(body).ok()?;
        let map = layout.resume_map(have, |index, end| files.covers(index, end))?;
        storage.restore(&files).then_some(map)
    }
}
