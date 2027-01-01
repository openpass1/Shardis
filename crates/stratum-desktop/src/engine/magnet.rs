//! Only the desktop knows which hashes are already in the durable queue.
//! Keep this gate in front of every backend, including explicit tr and x.pe.
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

use anyhow::{Context, Result, ensure};
use shardis_engine::{
    magnet::{DiscoveryProgress, Magnet},
    network::Scope,
};
use stratum_core::EngineKind;

use super::{Engine, shardis};
use crate::metainfo::{Preview, Source, inspect_file};

/// A single-use lookup for the exact link the user submitted in Add.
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
    pending: Mutex<Vec<Weak<AtomicBool>>>,
    permission: Arc<AtomicBool>,
    #[cfg(test)]
    pub nodes: Vec<SocketAddr>,
}

impl Lookups {
    pub(super) fn local() -> Self {
        Self {
            scope: Scope::Loopback,
            pending: Mutex::default(),
            permission: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            nodes: Vec::new(),
        }
    }

    // Explicit sources must remain usable with DHT disabled. Each preview
    // has a separate stop flag so cancelling one never cancels another.
    fn register(&self) -> Arc<AtomicBool> {
        let stop = Arc::new(AtomicBool::new(false));
        let mut pending = self.pending.lock().unwrap();
        pending.retain(|p| p.strong_count() > 0);
        pending.push(Arc::downgrade(&stop));
        stop
    }

    pub(super) fn revoke(&mut self) {
        for stop in self.pending.get_mut().unwrap().drain(..) {
            if let Some(stop) = stop.upgrade() {
                stop.store(true, Ordering::Release);
            }
        }
        self.set_enabled(false);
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
        self.revoke();
    }
}

// A failed file read, cancelled preview or rejected metadata must not
// produce a DHT prompt. Never format the source URI into an error.
pub(super) struct Exhausted(pub String);

impl std::fmt::Debug for Exhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::fmt::Display for Exhausted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(crate::i18n::text(
            "Не удалось получить метаданные от указанных источников",
        ))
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
        self.lookup_question(source, false)
    }

    pub fn retry_lookup(&self, error: &anyhow::Error) -> Option<(String, PublicLookup)> {
        let uri = &error.downcast_ref::<Exhausted>()?.0;
        let question = self.lookup_question(&Source::Magnet(uri.clone()), true);
        Some((uri.clone(), question.ok()??))
    }

    fn lookup_question(&self, source: &Source, fallback: bool) -> Result<Option<PublicLookup>> {
        let Source::Magnet(uri) = source else {
            return Ok(None);
        };
        let magnet = Magnet::parse_in(self.lookups.scope, uri).map_err(|_| {
            anyhow::anyhow!(crate::i18n::text(
                "Некорректная magnet-ссылка, BTIH или BTMH"
            ))
        })?;
        let v1 = magnet.v1_hash().map(|h| data_encoding::HEXLOWER.encode(&h));
        let hash = if let Some(v2) = magnet.v2_hash() {
            ensure!(
                self.running_engine() == EngineKind::Shardis,
                crate::i18n::text("Для magnet v2 и гибридных ссылок выберите движок Shardis")
            );
            data_encoding::HEXLOWER.encode(&v2)
        } else {
            data_encoding::HEXLOWER.encode(&magnet.info_hash())
        };
        self.check_identity(&hash, v1.as_deref(), false)?;
        if magnet.has_sources() && !fallback {
            return Ok(None);
        }
        ensure!(
            self.queue.settings().shardis_dht && self.lookups.permission.load(Ordering::Acquire),
            crate::i18n::text(
                "Поиск в DHT выключен. Откройте .torrent или укажите трекер (tr) либо адрес пира (x.pe)"
            )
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
        self.preview_with_progress(source, Box::new(|_| {}))
    }

    pub fn preview_with_progress(
        &self,
        source: Source,
        progress: Box<dyn FnMut(DiscoveryProgress) + Send>,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        self.checked_preview(source, None, progress)
    }

    pub fn preview_public(
        &self,
        lookup: PublicLookup,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        self.preview_public_with_progress(lookup, Box::new(|_| {}))
    }

    pub fn preview_public_with_progress(
        &self,
        lookup: PublicLookup,
        progress: Box<dyn FnMut(DiscoveryProgress) + Send>,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        self.checked_preview(
            Source::Magnet(lookup.uri),
            Some(lookup.permission),
            progress,
        )
    }

    fn checked_preview(
        &self,
        source: Source,
        approval: Option<Arc<AtomicBool>>,
        progress: Box<dyn FnMut(DiscoveryProgress) + Send>,
    ) -> impl Future<Output = Result<Preview>> + Send + 'static + use<> {
        // The user may have added this hash or switched DHT off while the
        // UI callback was pending. Consume the original URI and check again.
        let question = self.lookup_question(&source, approval.is_some());
        let stop = self.lookups.register();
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
                _ => anyhow::bail!(crate::i18n::text(
                    "Для публичного поиска нужно разрешение. Можно указать трекер (tr) или адрес пира (x.pe)"
                )),
            };
            // list_only in librqbit can start DHT even for a magnet with tr.
            // Use the bounded Shardis resolver for all engines and retain
            // their individual admission checks.
            let preview = match source {
                Source::File(path) if engine != EngineKind::Shardis => inspect_file(&path)?,
                source => shardis::preview(scope, source, search, stop, progress).await?,
            };
            if engine == EngineKind::Libtorrent {
                shardis_libtorrent::validate(
                    &preview.bytes,
                    &preview.meta.key,
                    preview.meta.files.iter().map(|f| (f.id, f.size)).collect(),
                )
                .context(crate::i18n::text(
                    "Для libtorrent нужен публичный торрент v1 без гибридной разметки",
                ))?;
            }
            Ok(preview)
        }
    }
}
