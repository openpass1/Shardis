//! BEP 19 as a download source. A bounded HTTP worker owns a normal picker
//! slot. Only the coordinator can charge bandwidth, write or publish a piece.

#[path = "web/http.rs"]
mod http;

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::{TryAcquireError, mpsc},
    task::JoinSet,
};
use url::Url;

use super::{Clock, Command, Event, Network, Peer, Session, V1};
use crate::{
    network::{Monitor, WebSeedEvent, http::web_seeds},
    pieces::Block,
    wire::{MemoryBudget, invalid, net::Payload, swarm::MAX_PEERS},
};
use http::{Files, Seed};

const ACTIVE: usize = 2;
type Events = mpsc::Sender<(usize, Event)>;

pub(in crate::wire::swarm) struct Pool {
    files: Arc<Files>,
    urls: Vec<Url>,
    next: usize,
    resolving: JoinSet<io::Result<Seed>>,
    stop: Arc<AtomicBool>,
    tokens: Vec<usize>,
}

impl Pool {
    pub(in crate::wire::swarm) fn new(meta: &V1<'_>, network: &Network) -> Option<Self> {
        if meta.private_scope.is_some() {
            return None;
        }
        let info = meta.web_info?;
        let urls = web_seeds(network.scope, network.monitor.as_ref()?.web_seeds());
        if urls.is_empty() {
            return None;
        }
        Some(Self {
            files: Arc::new(Files::new(info)),
            urls,
            next: 0,
            resolving: JoinSet::new(),
            stop: Arc::default(),
            tokens: Vec::new(),
        })
    }

    pub(super) fn restart(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.stop = Arc::default();
        self.resolving = JoinSet::new();
        self.tokens.clear();
        self.next = 0;
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

impl Session<'_> {
    /// DNS and certificate initialization must not stall active peer sockets.
    /// Keep a group alive while it has only unresolved HTTP candidates.
    pub(super) fn poll_web(&mut self, clock: &Clock<'_>, events: &Events) -> bool {
        let Some(pool) = &mut self.web else {
            return false;
        };
        let Some(monitor) = &self.network.monitor else {
            return false;
        };
        let timeout = clock.options.request_timeout.min(Duration::from_secs(30));
        pool.tokens.retain(|&token| {
            let peer = &self.peers[token % MAX_PEERS];
            !peer.closed && peer.token == token
        });
        while pool.tokens.len() + pool.resolving.len() < ACTIVE && pool.next < pool.urls.len() {
            let url = pool.urls[pool.next].clone();
            pool.next += 1;
            monitor.web_seed_event(WebSeedEvent::Attempt);
            let scope = self.network.scope;
            let stop = pool.stop.clone();
            pool.resolving
                .spawn_blocking(move || Seed::new(url, scope, timeout, &stop));
        }
        while !pool.resolving.is_empty() {
            let token = if self.peers.len() < MAX_PEERS {
                self.peers.len()
            } else if let Some(token) = self
                .peers
                .iter()
                .find(|p| p.closed && p.task.is_finished())
                .and_then(|p| p.token.checked_add(MAX_PEERS))
            {
                token
            } else {
                break;
            };
            let Some(result) = pool.resolving.try_join_next() else {
                break;
            };
            let Ok(Ok(seed)) = result else {
                monitor.web_seed_event(WebSeedEvent::Failed);
                continue;
            };
            if !monitor.allows_candidate(seed.address) {
                continue;
            }
            let address = seed.address;
            let id = token % MAX_PEERS;
            let (commands, rx) = mpsc::channel(8);
            let tx = events.clone();
            let files = pool.files.clone();
            let budget = monitor.memory_budget().cloned();
            let observer = monitor.clone();
            let task = tokio::spawn(async move {
                let worker = Worker {
                    token,
                    events: &tx,
                    observer: observer.as_ref(),
                    budget,
                };
                if let Err(error) = worker.run(seed, files, rx, timeout).await {
                    let _ = tx.send((token, Event::Closed(error))).await;
                }
            });
            // Like inbound feeds this source is not dialable via BitTorrent.
            // No peer_connected, PEX, redial or outgoing seed handoff.
            let mut peer = Peer::new(token, commands, task, true);
            peer.interested = true;
            if id == self.peers.len() {
                self.stats.addresses.push(address);
                self.stats.by_peer.push(0);
                self.peers.push(peer);
            } else {
                self.stats.addresses[id] = address;
                self.stats.by_peer[id] = 0;
                self.peers[id] = peer;
            }
            pool.tokens.push(token);
            self.changed = true;
        }
        !pool.resolving.is_empty() || pool.next < pool.urls.len()
    }
}

struct Worker<'a> {
    token: usize,
    events: &'a Events,
    observer: &'a dyn Monitor,
    budget: Option<MemoryBudget>,
}

impl Worker<'_> {
    async fn emit(&self, event: Event) -> io::Result<()> {
        self.events
            .send((self.token, event))
            .await
            .map_err(|_| io::ErrorKind::Interrupted.into())
    }

    async fn payload(&self, block: Block, data: &[u8]) -> io::Result<Payload> {
        let Some(memory) = &self.budget else {
            return Ok(Payload::copy(data, None));
        };
        let slots = &memory.blocks;
        let closed = || io::Error::other("block budget closed");
        let permit = match slots.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::NoPermits) => {
                self.emit(Event::WaitingForBuffer(block)).await?;
                slots.clone().acquire_owned().await.map_err(|_| closed())?
            }
            Err(TryAcquireError::Closed) => return Err(closed()),
        };
        Ok(Payload::copy(data, Some((memory, permit))))
    }

    async fn run(
        self,
        seed: Seed,
        files: Arc<Files>,
        mut commands: mpsc::Receiver<Command>,
        timeout: Duration,
    ) -> io::Result<()> {
        self.emit(Event::RequestLimit(1)).await?;
        self.emit(Event::Bitfield(vec![true; files.count])).await?;
        self.emit(Event::Unchoke).await?;
        'requests: while let Some(command) = commands.recv().await {
            let Command::Request(block) = command else {
                continue;
            };
            let get = tokio::time::timeout(timeout, seed.block(&files, block));
            tokio::pin!(get);
            let bytes = loop {
                tokio::select! {
                    result = &mut get => {
                        if !matches!(result, Ok(Ok(_))) {
                            self.observer.web_seed_event(WebSeedEvent::Failed);
                        }
                        break result??;
                    }
                    next = commands.recv() => match next {
                        None => return Ok(()),
                        Some(Command::Cancel(b)) if b == block => continue 'requests,
                        Some(Command::Request(_)) => return Err(invalid("web seed window exceeded")),
                        _ => {}
                    }
                }
            };
            let payload = self.payload(block, &bytes).await?;
            self.observer.web_seed_event(WebSeedEvent::Block(block.len));
            self.emit(Event::Block(block, payload)).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "web/tests.rs"]
mod tests;
