//! Optional IPv4 gateway mappings. A lease belongs to a listening socket,
//! never to metadata lookup, local verification or a queued torrent.
mod nat_pmp;
mod route;
#[cfg(test)]
mod tests;
mod upnp;

use std::{
    hash::{BuildHasher, RandomState},
    sync::OnceLock,
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{Semaphore, watch},
};

use route::Route;

const SECONDS: u32 = 120;
const RETRY: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Failure {
    NoWorker,
    NoGateway,
    NoReply,
    Invalid,
    Busy,
    Refused,
    OtherPort,
    Lifetime,
}

type Result<T> = std::result::Result<T, Failure>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    Pending,
    Upnp(u32),
    NatPmp(u32),
    Failed(Failure),
}

impl State {
    fn mapped(self) -> bool {
        matches!(self, Self::Upnp(_) | Self::NatPmp(_))
    }

    fn refresh(self) -> Duration {
        match self {
            Self::Upnp(s) | Self::NatPmp(s) => Duration::from_secs(u64::from(s) / 2),
            _ => RETRY,
        }
    }
}

#[derive(Clone, Copy)]
struct Report {
    tcp: State,
    udp: Option<State>,
}

impl Report {
    fn both(state: State, udp: bool) -> Self {
        Self {
            tcp: state,
            udp: udp.then_some(state),
        }
    }

    fn refresh(self) -> Duration {
        self.tcp
            .refresh()
            .min(self.udp.map_or(RETRY, State::refresh))
    }
}

// Dropping the sole receiver wakes the worker. No network round trip or
// thread join is ever required from the listener's teardown path.
pub(super) struct Lease(watch::Receiver<Report>);

impl Lease {
    pub(super) fn status_code(&self) -> &'static str {
        let report = *self.0.borrow();
        let tcp = report.tcp.mapped();
        let udp = report.udp.is_some_and(State::mapped);
        if report.tcp == State::Pending {
            "pending"
        } else if tcp && (report.udp.is_none() || udp) {
            "mapped"
        } else if tcp || udp {
            "partial"
        } else {
            "unavailable"
        }
    }
}

async fn admission<'a>(
    semaphore: &'a Semaphore,
    tx: &watch::Sender<Report>,
) -> Option<tokio::sync::SemaphorePermit<'a>> {
    tokio::select! {
        biased;
        _ = tx.closed() => None,
        permit = semaphore.acquire() => permit.ok(),
    }
}

pub(super) fn start(port: u16, udp: bool) -> Lease {
    // All torrents share one I/O thread. The listener's own runtime is torn
    // down on Stop and cannot be used to release the rule afterwards.
    static LEASES: Semaphore = Semaphore::const_new(32);
    static RUNTIME: OnceLock<Option<Runtime>> = OnceLock::new();
    let (tx, rx) = watch::channel(Report::both(State::Pending, udp));
    if port < 1024 {
        let _ = tx.send(Report::both(State::Failed(Failure::Refused), udp));
    } else if let Some(runtime) = RUNTIME.get_or_init(|| {
        Builder::new_multi_thread()
            .worker_threads(1)
            .thread_name("shardis-portmap")
            .enable_all()
            .build()
            .ok()
    }) {
        runtime.spawn(async move {
            // Waiting listeners do not contact the gateway. Dropping the
            // receiver removes the request from the semaphore's FIFO.
            let Some(_permit) = admission(&LEASES, &tx).await else {
                return;
            };
            if !tx.is_closed() {
                manage(port, udp, tx).await;
            }
        });
    } else {
        let _ = tx.send(Report::both(State::Failed(Failure::NoWorker), udp));
    }
    Lease(rx)
}

#[derive(Clone, Copy)]
enum Protocol {
    Tcp,
    Udp,
}

struct Binding {
    route: Route,
    port: u16,
    tag: String,
}

struct Gateway {
    binding: Binding,
    igd: Option<upnp::Service>,
}

impl Gateway {
    async fn map(
        &self,
        protocol: Protocol,
        tx: &watch::Sender<Report>,
        unused: &mut nat_pmp::UnusedGrants,
    ) -> State {
        if tx.is_closed() {
            return State::Failed(Failure::NoWorker);
        }
        let result = if let Some(igd) = &self.igd {
            // A conflict or a refusal must never trigger a second attempt
            // via a protocol which cannot inspect the existing rule.
            igd.renew(&self.binding, protocol, tx)
                .await
                .map(State::Upnp)
        } else {
            nat_pmp::renew(&self.binding, protocol, tx, unused)
                .await
                .map(State::NatPmp)
        };
        result.unwrap_or_else(State::Failed)
    }

    async fn release(&self, udp: bool) {
        if let Some(igd) = &self.igd
            && Route::current() == Some(self.binding.route)
        {
            igd.release(&self.binding, Protocol::Tcp).await;
            if udp {
                igd.release(&self.binding, Protocol::Udp).await;
            }
        }
        // NAT-PMP identifies a mapping only by source address, protocol
        // and private port. A delayed delete can close a reused socket.
        // Leave the lease to expire without sending lifetime zero.
    }
}

async fn refresh(
    gateway: &mut Option<Gateway>,
    unused: &mut nat_pmp::UnusedGrants,
    port: u16,
    udp: bool,
    tag: &str,
    tx: &watch::Sender<Report>,
) -> Result<Report> {
    let route = Route::current();
    if gateway.as_ref().map(|g| g.binding.route) != route {
        // Never contact the old router after a network change.
        *gateway = None;
    }
    let route = route.ok_or(Failure::NoGateway)?;
    if gateway.is_none() {
        let igd = tokio::select! {
            _ = tx.closed() => return Err(Failure::NoWorker),
            result = upnp::discover(route) => result?,
        };
        if Route::current() != Some(route) {
            return Err(Failure::NoGateway);
        }
        *gateway = Some(Gateway {
            binding: Binding {
                route,
                port,
                tag: tag.to_owned(),
            },
            igd,
        });
    }
    let active = gateway.as_ref().expect("initialized above");
    let tcp = active.map(Protocol::Tcp, tx, unused).await;
    let udp = if udp {
        Some(active.map(Protocol::Udp, tx, unused).await)
    } else {
        None
    };
    Ok(Report { tcp, udp })
}

async fn manage(port: u16, udp: bool, tx: watch::Sender<Report>) {
    static SLOTS: Semaphore = Semaphore::const_new(8);
    let mut gateway: Option<Gateway> = None;
    // Keep these per listener, even if a timeout on the other protocol
    // discards the cached gateway and triggers a new discovery.
    let mut unused = nat_pmp::UnusedGrants::default();
    // A unique description prevents a delayed cleanup from removing the
    // lease of another instance, even at the same address and port.
    let tag = format!("Shardis-{:016x}", RandomState::new().hash_one(port));
    loop {
        let permit = tokio::select! {
            biased;
            _ = tx.closed() => break,
            permit = SLOTS.acquire() => permit.expect("static semaphore"),
        };
        let report = refresh(&mut gateway, &mut unused, port, udp, &tag, &tx)
            .await
            .unwrap_or_else(|e| Report::both(State::Failed(e), udp));
        drop(permit);
        if tx.send(report).is_err() {
            break;
        }
        if matches!(report.tcp, State::Failed(Failure::NoReply))
            && !report.udp.is_some_and(State::mapped)
        {
            // Discover a new control URL after a router reboot or an
            // initially unanswered search. Keep the per-listener tag.
            gateway = None;
        }
        tokio::select! {
            _ = tx.closed() => break,
            _ = tokio::time::sleep(report.refresh()) => {}
        }
    }
    if let Some(gateway) = gateway {
        let _permit = SLOTS.acquire().await.expect("static semaphore");
        gateway.release(udp).await;
    }
}
