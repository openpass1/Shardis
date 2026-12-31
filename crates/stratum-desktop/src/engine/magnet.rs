//! Only the desktop knows which hashes are already in the durable queue.
//! Keep this gate in front of every backend, including explicit tr and x.pe.
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use shardis_engine::{magnet::Magnet, network::Scope};
use stratum_core::EngineKind;

use super::{Engine, shardis};
use crate::metainfo::{Preview, Source, inspect_file};

/// A pending question, consumed only by the explicit confirmation command.
/// Never persist, clone or log it. In particular the URI may contain secrets.
pub struct PublicLookup {
    uri: String,
    hash: String,
    permission: Arc<AtomicBool>,
}

impl PublicLookup {
    pub fn hash(&self) -> &str {
        &self.hash
    }

    pub fn matches(&self, uri: &str) -> bool {
        self.uri == uri
    }
}

pub(super) struct Lookups {
    pub scope: Scope,
    permission: Arc<AtomicBool>,
    #[cfg(test)]
    pub nodes: Vec<SocketAddr>,
}

impl Lookups {
    pub(super) fn local() -> Self {
        Self {
            scope: Scope::Loopback,
            permission: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            nodes: Vec::new(),
        }
    }

    pub(super) fn set_enabled(&mut self, enabled: bool) {
        if !enabled {
            self.permission.store(false, Ordering::Release);
        } else if !self.permission.load(Ordering::Acquire) {
            self.permission = Arc::new(AtomicBool::new(true));
        }
    }
}

impl Drop for Lookups {
    fn drop(&mut self) {
        self.set_enabled(false);
    }
}

pub(super) struct Search {
    pub enabled: Arc<AtomicBool>,
    pub nodes: Vec<SocketAddr>,
}

impl Engine {
    // No DNS or socket creation. Use exactly the same parser as the resolver.
    // Recheck even when a .torrent was removed after the last application run.
    pub fn public_lookup(&self, source: &Source) -> Result<Option<PublicLookup>> {
        let Source::Magnet(uri) = source else {
            return Ok(None);
        };
        let magnet = Magnet::parse_in(self.lookups.scope, uri)
            .map_err(|_| anyhow::anyhow!("Некорректная magnet-ссылка или BTIH"))?;
        let hash = data_encoding::HEXLOWER.encode(&magnet.info_hash());
        self.check_identity(&hash, None, false)?;
        if magnet.has_sources() {
            return Ok(None);
        }
        ensure!(
            self.queue.settings().shardis_dht && self.lookups.permission.load(Ordering::Acquire),
            "Поиск в DHT выключен. Откройте .torrent или укажите трекер (tr) либо адрес пира (x.pe)"
        );
        Ok(Some(PublicLookup {
            uri: uri.clone(),
            hash,
            permission: self.lookups.permission.clone(),
        }))
    }

    pub fn preview(
        &self,
        source: Source,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        self.checked_preview(source, None)
    }

    pub fn preview_public(
        &self,
        lookup: PublicLookup,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        self.checked_preview(Source::Magnet(lookup.uri), Some(lookup.permission))
    }

    fn checked_preview(
        &self,
        source: Source,
        approval: Option<Arc<AtomicBool>>,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        // The user may have added this hash or switched DHT off while the
        // confirmation was visible. Consume the original URI and check again.
        let question = self.public_lookup(&source);
        let scope = self.lookups.scope;
        let engine = self.running_engine();
        #[cfg(test)]
        let nodes = self.lookups.nodes.clone();
        #[cfg(not(test))]
        let nodes = Vec::new();
        async move {
            let search = match (question?, approval) {
                (None, None) => None,
                (Some(q), Some(enabled)) if Arc::ptr_eq(&q.permission, &enabled) => {
                    Some(Search { enabled, nodes })
                }
                _ => anyhow::bail!(
                    "Для публичного поиска нужно разрешение. Можно указать трекер (tr) или адрес пира (x.pe)"
                ),
            };
            // list_only in librqbit can start DHT even for a magnet with tr.
            // Use the bounded Shardis resolver for all engines and retain
            // their individual admission checks.
            let preview = match source {
                Source::File(path) if engine != EngineKind::Shardis => inspect_file(&path)?,
                source => shardis::preview(scope, source, search).await?,
            };
            if engine == EngineKind::Libtorrent {
                shardis_libtorrent::validate(
                    &preview.bytes,
                    &preview.meta.key,
                    preview.meta.files.iter().map(|f| (f.id, f.size)).collect(),
                )
                .context("Для libtorrent нужен публичный торрент v1 без гибридной разметки")?;
            }
            Ok(preview)
        }
    }
}
