//! A single-thread reactor can move between threads while it is not being
//! driven. Keep only the upload-capable sockets, never the picker or disk
//! queue. Stop, integrity checks and per-block quotas stay on the same host.
use std::{
    collections::VecDeque,
    io,
    net::SocketAddr,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use tokio::{
    runtime::{Builder, Runtime},
    sync::mpsc,
    time::{self, MissedTickBehavior},
};

use super::super::SwarmOptions;
use super::{Command, Event, NETWORK_QUEUE, Peer, Session, V1, net};
use crate::network::{self, Monitor, Network};

const SOCKETS: usize = 8;
const IDLE: Duration = Duration::from_secs(45);
const RETRY: Duration = Duration::from_secs(300);
// Give a restarted peer a chance on a fresh port without letting a swarm
// with many advertised ports consume the per-client connection budget.
const IP_RETRY: Duration = Duration::from_secs(10);
const DIAL_INTERVAL: Duration = Duration::from_secs(2);
const LATE_BLOCKS: u8 = 8;

// After a shared slot denial, avoid synchronizing every busy seed to
// exactly the same two-second deadline. No stored permits or dial burst.
fn retry_delay() -> Duration {
    static OFFSET: AtomicU64 = AtomicU64::new(0);
    Duration::from_millis(300 + OFFSET.fetch_add(37, Ordering::Relaxed) % 101)
}

fn exchange(meta: &V1<'_>, network: &Network) -> bool {
    network.pex && meta.private_scope.is_none()
}

struct Receiver {
    peer: Peer,
    address: SocketAddr,
    received: u64,
    uploaded: u64,
    progress: Instant,
    missing: usize,
    late: u8,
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
            // A reply already in flight at CANCEL can arrive after the
            // handoff. Its buffer wait and payload count as one late block.
            // Drop it without touching the disk, counters or idle timer.
            Event::WaitingForBuffer(_) if self.late > 0 => {}
            Event::Block(..) if self.late > 0 => self.late -= 1,
            Event::Closed(_) | Event::Block(..) | Event::WaitingForBuffer(_) => {
                self.peer.closed = true;
                self.peer.task.abort();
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
    hints: Vec<SocketAddr>,
    prefer_pex: bool,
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
            hints: Vec::new(),
            prefer_pex: true,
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
                    late: LATE_BLOCKS,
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

    fn excluded(&self) -> Vec<SocketAddr> {
        self.recent
            .iter()
            .filter(|(_, when)| when.elapsed() < IP_RETRY)
            .map(|&(a, _)| a)
            .chain(self.receivers.iter().map(|r| r.address))
            .collect()
    }

    fn discover(&mut self, meta: &V1<'_>, network: &Network, mut offers: Vec<SocketAddr>) {
        if exchange(meta, network) {
            // The common admission gate keeps at most 32 hints, adding up
            // to eight per validated PEX message. Never forward a raw hint.
            // A new port can arrive just once. Queue it during IP backoff,
            // but never spend the limited slots on the same failed endpoint.
            offers.retain(|a| !self.recent.iter().any(|(old, _)| old == a));
            let live: Vec<_> = self.receivers.iter().map(|r| r.address).collect();
            super::super::extend_candidates(meta, network, &mut self.hints, offers, 8, &live);
        }
    }

    fn publish_pex(&self) {
        let peers: Vec<_> = self
            .receivers
            .iter()
            .filter(|r| r.peer.connected && !r.peer.closed && !r.peer.task.is_finished())
            .map(|r| r.address)
            .collect();
        for r in &self.receivers {
            if r.peer.connected && !r.peer.closed {
                // The socket's BEP 11 publisher applies its own address
                // filter and rate limit to each complete contact snapshot.
                let _ = r.peer.commands.try_send(Command::Peers(peers.clone()));
            }
        }
    }

    fn dial(
        &mut self,
        meta: &V1<'_>,
        network: &Network,
        monitor: &dyn Monitor,
        verified: usize,
    ) -> Duration {
        // One choked socket can compete for the next turn even when
        // all eight active senders are peers we dialled ourselves.
        let standby = monitor.upload_slots().is_some() && monitor.uploads_full();
        if self.receivers.len() >= SOCKETS + usize::from(standby)
            || verified == 0
            || (monitor.upload_slots().is_none() && monitor.uploads_full())
        {
            return DIAL_INTERVAL;
        }
        self.recent.retain(|(_, at)| at.elapsed() < RETRY);
        let excluded = self.excluded();
        self.hints.retain(|&addr| {
            exchange(meta, network)
                && network.check_peer(meta.private_scope, addr).is_ok()
                && monitor.allows_candidate(addr)
                && !self.recent.iter().any(|&(a, _)| a == addr)
        });
        let ready = self
            .hints
            .iter()
            .copied()
            .find(|&addr| !excluded.iter().any(|&a| network.scope.same_peer(a, addr)));
        // Alternate discovery sources, with a fallback if either is empty.
        let mut candidates = Vec::new();
        if !self.prefer_pex || ready.is_none() {
            let mut offers = monitor.additional_candidates(&excluded, 8);
            offers.retain(|addr| !self.recent.iter().any(|(a, _)| a == addr));
            super::super::extend_candidates(meta, network, &mut candidates, offers, 1, &excluded);
        }
        let via_pex = candidates.is_empty();
        let Some(address) = candidates.pop().or(ready) else {
            // Discovery may still be starting when permission is granted.
            return if self.receivers.is_empty() && self.recent.is_empty() {
                Duration::from_millis(250)
            } else {
                DIAL_INTERVAL
            };
        };
        let Some(token) = self.token.checked_add(1) else {
            return DIAL_INTERVAL;
        };
        self.prefer_pex = !via_pex;
        let Some(lease) = monitor.try_seed_socket(address, true) else {
            if via_pex {
                self.hints.rotate_left(1);
            }
            return retry_delay();
        };
        if via_pex {
            monitor.pex_added(1);
        }
        self.hints.retain(|&a| !network.scope.same_peer(a, address));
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
            late: 0,
            _lease: lease,
        });
        DIAL_INTERVAL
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
        let dial = time::sleep(if self.receivers.is_empty() {
            Duration::ZERO
        } else {
            DIAL_INTERVAL
        });
        tokio::pin!(dial);
        let mut refresh = Instant::now();
        let mut dirty = true;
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
                    if exchange(meta, network) && (dirty || Instant::now() >= refresh) {
                        self.publish_pex();
                        refresh = Instant::now() + Duration::from_secs(5);
                    }
                    if dirty {
                        self.publish(monitor);
                        dirty = false;
                    }
                }
                _ = &mut dial => {
                    let before = self.receivers.len();
                    let delay = self.dial(meta, network, monitor, verified);
                    dial.as_mut().reset(time::Instant::now() + delay);
                    dirty |= before != self.receivers.len();
                }
                Some((token, event)) = self.rx.recv() => {
                    let Some(r) = self.receivers.iter_mut().find(|r| r.peer.token == token)
                    else { continue };
                    if let Event::Peers(list) = event {
                        if r.peer.connected && !r.peer.closed {
                            self.discover(meta, network, list);
                        }
                    } else {
                        let connected = r.peer.connected;
                        r.event(event, have);
                        if !connected && r.peer.connected {
                            monitor.peer_connected(r.address);
                            dirty = true;
                        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{network::Scope, pieces::Block};

    #[tokio::test]
    async fn only_handed_off_sockets_may_discard_a_bounded_number_of_late_replies() {
        let block = Block {
            index: 0,
            begin: 0,
            len: 1,
        };
        let reply = || Event::Block(block, net::Payload::copy(&[42], None));
        for late in [0, LATE_BLOCKS] {
            let (commands, _) = mpsc::channel(1);
            let task = tokio::spawn(std::future::pending());
            let mut receiver = Receiver {
                peer: Peer::new(1, commands, task, false),
                address: SocketAddr::from(([127, 0, 0, 1], 1111)),
                received: 7,
                uploaded: 0,
                progress: Instant::now(),
                missing: 1,
                late,
                _lease: Box::new(()),
            };
            let before = receiver.progress;
            for _ in 0..late {
                receiver.event(Event::WaitingForBuffer(block), &[true]);
                receiver.event(reply(), &[true]);
                assert!(!receiver.peer.closed);
            }
            assert_eq!(receiver.received, 7);
            assert_eq!(receiver.progress, before);
            receiver.event(reply(), &[true]);
            assert!(receiver.peer.closed);
            assert!(receiver.peer.task.await.unwrap_err().is_cancelled());
        }
    }

    #[test]
    fn pex_queue_is_bounded_filtered_and_disabled_for_private_seeds() {
        let mut meta = V1::new([1; 20], 16384, 16384, &[[2; 20]]).unwrap();
        let mut network = Network::default();
        let (source, _) = net::Duplex::channel(Default::default(), 1, Default::default());
        let mut active = Active::new(source);
        let addr = |port| SocketAddr::from(([127, 0, 0, 1], port));
        active.discover(&meta, &network, vec![addr(1)]);
        assert!(active.hints.is_empty());
        network.pex = true;
        meta.private_scope = Some(Scope::Loopback);
        assert!(!exchange(&meta, &network));
        active.discover(&meta, &network, vec![addr(1)]);
        assert!(active.hints.is_empty());
        meta.private_scope = None;
        active.remember(addr(1));
        active.discover(&meta, &network, vec![addr(0), addr(1), addr(2), addr(2)]);
        assert_eq!(active.hints, [addr(2)]);
        for _ in 0..10 {
            let before = active.hints.len();
            active.discover(&meta, &network, (3..100).map(addr).collect());
            assert!(active.hints.len() <= before + 8);
        }
        assert_eq!(active.hints.len(), 32);

        network.scope = Scope::Public;
        let old = SocketAddr::from(([1, 1, 1, 1], 5000));
        let changed = SocketAddr::new(old.ip(), 6000);
        active.hints.clear();
        active.remember(old);
        active.discover(&meta, &network, vec![old, changed]);
        assert_eq!(active.hints, [changed]);
        assert!(active.excluded().contains(&old));
    }

    #[test]
    fn busy_seeds_retry_at_staggered_intervals() {
        let mut delays = [Duration::ZERO; 8];
        for delay in &mut delays {
            *delay = retry_delay();
            assert!((300..=400).contains(&delay.as_millis()));
        }
        assert!(delays.iter().any(|delay| *delay != delays[0]));
    }
}
