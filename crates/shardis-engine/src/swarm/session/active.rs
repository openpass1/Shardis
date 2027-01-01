//! A single-thread reactor can move between threads while it is not being
//! driven. Keep only the upload-capable sockets, never the picker or disk
//! queue. Stop, integrity checks and per-block quotas stay on the same host.
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

use tokio::{
    runtime::{Builder, Runtime},
    sync::mpsc,
    time::{self, MissedTickBehavior},
};

use super::super::SwarmOptions;
use super::{Event, NETWORK_QUEUE, Peer, Session, V1, net};
use crate::network::{self, Monitor, Network};

const SOCKETS: usize = 8;
const IDLE: Duration = Duration::from_secs(45);
const RETRY: Duration = Duration::from_secs(300);
const DIAL_INTERVAL: Duration = Duration::from_secs(2);

struct Receiver {
    peer: Peer,
    address: SocketAddr,
    received: u64,
    uploaded: u64,
    progress: Instant,
    missing: usize,
    _lease: Box<dyn Send>,
}

impl Receiver {
    fn event(&mut self, event: Event, have: &[bool]) {
        match event {
            Event::Connected(protocol) => {
                self.peer.connected = true;
                self.peer.protocol = protocol;
            }
            Event::Bitfield(map) => {
                self.missing = missing(have, &map);
                self.peer.have = map;
            }
            Event::Have(i) => {
                let index = i as usize;
                if self.peer.have.is_empty() {
                    self.peer.have.resize(have.len(), false);
                }
                if !std::mem::replace(&mut self.peer.have[index], true) && have[index] {
                    self.missing -= 1;
                }
            }
            // Never reopen the download side of a completed transfer.
            Event::Closed(_) | Event::Block(..) | Event::WaitingForBuffer(_) => {
                self.peer.closed = true;
            }
            _ => {}
        }
    }

    fn keep(&mut self, monitor: &dyn Monitor, network: &Network, meta: &V1<'_>) -> bool {
        if self.peer.closed
            || self.peer.task.is_finished()
            || self.missing == 0
            || !monitor.allows_candidate(self.address)
            || network
                .check_peer(meta.private_scope, self.address)
                .is_err()
        {
            return false;
        }
        let uploaded = monitor.seed_uploaded(self.address);
        if uploaded > self.uploaded {
            self.uploaded = uploaded;
            self.progress = Instant::now();
        }
        self.progress.elapsed() < IDLE
    }
}

fn missing(have: &[bool], remote: &[bool]) -> usize {
    have.iter()
        .enumerate()
        .filter(|&(i, &local)| local && remote.get(i) != Some(&true))
        .count()
}

pub(in crate::wire::swarm) struct Active {
    pub(in crate::wire::swarm) duplex: net::Duplex,
    pub(in crate::wire::swarm) runtime: Option<Runtime>,
    tx: mpsc::Sender<(usize, Event)>,
    rx: mpsc::Receiver<(usize, Event)>,
    receivers: Vec<Receiver>,
    recent: VecDeque<(SocketAddr, Instant)>,
    token: usize,
}

impl Active {
    pub(in crate::wire::swarm) fn new(duplex: net::Duplex) -> Self {
        let (tx, rx) = mpsc::channel(NETWORK_QUEUE);
        Self {
            duplex,
            runtime: None,
            tx,
            rx,
            receivers: Vec::new(),
            recent: VecDeque::new(),
            token: 0,
        }
    }

    fn remember(&mut self, address: SocketAddr) {
        if self.recent.len() == 256 {
            self.recent.pop_front();
        }
        self.recent.push_back((address, Instant::now()));
    }

    pub(super) async fn capture(
        &mut self,
        session: &mut Session<'_>,
        tx: mpsc::Sender<(usize, Event)>,
        rx: mpsc::Receiver<(usize, Event)>,
    ) {
        self.tx = tx;
        self.rx = rx;
        let monitor = session.network.monitor.as_deref().unwrap();
        let mut group: Vec<_> = session.peers.drain(..).enumerate().collect();
        // Keep productive sockets first if more peers than slots are available.
        group.sort_by_key(|(id, _)| {
            std::cmp::Reverse(monitor.seed_uploaded(session.stats.addresses[*id]))
        });
        for (id, mut peer) in group {
            self.token = self.token.max(peer.token);
            let address = session.stats.addresses[id];
            let needed = missing(session.have, &peer.have);
            if !peer.incoming {
                self.remember(address);
            }
            if !peer.incoming
                && peer.connected
                && !peer.closed
                && !peer.task.is_finished()
                && needed != 0
                && self.receivers.len() < SOCKETS
                && let Some(lease) = monitor.try_seed_socket(address, false)
            {
                peer.wanted = 0;
                self.receivers.push(Receiver {
                    address,
                    peer,
                    received: session.stats.by_peer[id],
                    uploaded: monitor.seed_uploaded(address),
                    progress: Instant::now(),
                    missing: needed,
                    _lease: lease,
                });
            } else {
                // Inbound sockets have a separate owner. Dropping their
                // download feeds restores local service on the listener.
                peer.task.abort();
                let _ = peer.task.await;
            }
        }
        self.publish(monitor);
    }

    fn publish(&self, monitor: &dyn Monitor) {
        let peers: Vec<_> = self
            .receivers
            .iter()
            .map(|r| network::Peer {
                address: r.address,
                connecting: !r.peer.connected,
                connected: r.peer.connected,
                seed: false,
                received: r.received,
            })
            .collect();
        monitor.peers(&peers);
    }

    fn dial(&mut self, meta: &V1<'_>, network: &Network, monitor: &dyn Monitor, verified: usize) {
        if self.receivers.len() >= SOCKETS || verified == 0 || monitor.uploads_full() {
            return;
        }
        self.recent.retain(|(_, at)| at.elapsed() < RETRY);
        let excluded: Vec<_> = self
            .recent
            .iter()
            .map(|&(a, _)| a)
            .chain(self.receivers.iter().map(|r| r.address))
            .collect();
        let offers = monitor.additional_candidates(&excluded, 1);
        let mut candidates = Vec::new();
        super::super::extend_candidates(meta, network, &mut candidates, offers, 1, &excluded);
        let Some(address) = candidates.pop() else {
            return;
        };
        let Some(token) = self.token.checked_add(1) else {
            return;
        };
        let Some(lease) = monitor.try_seed_socket(address, true) else {
            return;
        };
        self.token = token;
        self.remember(address);
        let (commands, task) = net::spawn_seed(
            token,
            address,
            meta,
            self.tx.clone(),
            network,
            self.duplex.clone(),
        );
        let mut peer = Peer::new(token, commands, task, false);
        peer.interested = false;
        self.receivers.push(Receiver {
            peer,
            address,
            received: 0,
            uploaded: 0,
            progress: Instant::now(),
            missing: verified,
            _lease: lease,
        });
    }

    pub(in crate::wire::swarm) fn serve(
        mut self,
        meta: &V1<'_>,
        options: &SwarmOptions,
        have: &[bool],
    ) -> io::Result<()> {
        // A ready seed started from disk has no previous network reactor.
        let runtime = match self.runtime.take() {
            Some(runtime) => runtime,
            None => Builder::new_current_thread().enable_all().build()?,
        };
        runtime.block_on(self.run(meta, options, have));
        Ok(())
    }

    async fn run(&mut self, meta: &V1<'_>, options: &SwarmOptions, have: &[bool]) {
        let network = &options.network;
        let monitor = network.monitor.as_deref().unwrap();
        let verified = have.iter().filter(|&&b| b).count();
        let mut poll = time::interval(Duration::from_millis(100));
        poll.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut dial = Instant::now() + DIAL_INTERVAL;
        let mut dirty = false;
        for r in &mut self.receivers {
            r.progress = Instant::now();
        }
        while !options.stop.load(Ordering::Acquire) {
            tokio::select! {
                biased;
                _ = poll.tick() => {
                    let before = self.receivers.len();
                    self.receivers.retain_mut(|r| {
                        if !r.keep(monitor, network, meta) {
                            r.peer.task.abort();
                            return false;
                        }
                        r.peer.sync_interest();
                        r.peer.catch_up(&self.duplex, verified);
                        true
                    });
                    dirty |= before != self.receivers.len();
                    if Instant::now() >= dial {
                        dial = Instant::now() + DIAL_INTERVAL;
                        let count = self.receivers.len();
                        self.dial(meta, network, monitor, verified);
                        dirty |= count != self.receivers.len();
                    }
                    if dirty {
                        self.publish(monitor);
                        dirty = false;
                    }
                }
                Some((token, event)) = self.rx.recv() => {
                    if let Some(r) = self.receivers.iter_mut().find(|r| r.peer.token == token) {
                        let connected = r.peer.connected;
                        r.event(event, have);
                        dirty |= connected != r.peer.connected;
                    }
                }
            }
        }
        for r in self.receivers.drain(..) {
            r.peer.task.abort();
            let _ = r.peer.task.await;
        }
        monitor.peers(&[]);
    }
}
