//! RFC 6886 section 3.3. The sender's address is the internal client.
//! Only mappings with the already announced external port are useful.
use std::time::{Duration, Instant};
use tokio::{net::UdpSocket, sync::watch, time::timeout};

use super::{Binding, Failure, Protocol, Report, Result, Route, SECONDS};

struct Grant {
    route: Route,
    received: Instant,
    lifetime: Duration,
    reason: Failure,
}

// An unusable success still opened a rule. Sending the same request again
// would extend it, even if only the other transport needs a renewal.
#[derive(Default)]
pub(super) struct UnusedGrants {
    tcp: Option<Grant>,
    udp: Option<Grant>,
}

impl UnusedGrants {
    pub(super) fn blocked(
        &self,
        route: Route,
        protocol: Protocol,
        now: Instant,
    ) -> Option<Failure> {
        let grant = match protocol {
            Protocol::Tcp => self.tcp.as_ref(),
            Protocol::Udp => self.udp.as_ref(),
        }?;
        (grant.route == route && now.saturating_duration_since(grant.received) < grant.lifetime)
            .then_some(grant.reason)
    }
}

pub(super) async fn renew(
    binding: &Binding,
    protocol: Protocol,
    tx: &watch::Sender<Report>,
    unused: &mut UnusedGrants,
) -> Result<u32> {
    exchange(binding, protocol, 5351, tx, unused).await
}

pub(super) async fn exchange(
    binding: &Binding,
    protocol: Protocol,
    service: u16,
    tx: &watch::Sender<Report>,
    unused: &mut UnusedGrants,
) -> Result<u32> {
    if let Some(reason) = unused.blocked(binding.route, protocol, Instant::now()) {
        return Err(reason);
    }
    let opcode = match protocol {
        Protocol::Tcp => 2,
        Protocol::Udp => 1,
    };
    let port = binding.port.to_be_bytes();
    let mut request = [0; 12];
    request[1] = opcode;
    request[4..6].copy_from_slice(&port);
    request[6..8].copy_from_slice(&port);
    request[8..].copy_from_slice(&SECONDS.to_be_bytes());

    let socket = UdpSocket::bind((binding.route.client, 0))
        .await
        .map_err(|_| Failure::NoGateway)?;
    // A connected UDP socket only receives replies from this gateway:5351.
    socket
        .connect((binding.route.router, service))
        .await
        .map_err(|_| Failure::NoGateway)?;
    let mut packet = [0; 17];
    for delay in [250, 500, 1000] {
        if tx.is_closed() {
            break;
        }
        socket.send(&request).await.map_err(|_| Failure::NoReply)?;
        let n = tokio::select! {
            _ = tx.closed() => break,
            reply = timeout(Duration::from_millis(delay), socket.recv(&mut packet)) => match reply {
                Ok(Ok(n)) => n,
                Ok(Err(_)) => return Err(Failure::NoReply),
                Err(_) => continue,
            }
        };
        if n != 16 || packet[0] != 0 || packet[1] != 128 + opcode || packet[8..10] != port {
            return Err(Failure::Invalid);
        }
        if packet[2..4] != [0, 0] {
            return Err(Failure::Refused);
        }
        let seconds = u32::from_be_bytes(packet[12..16].try_into().unwrap());
        let reason = if packet[10..12] != port {
            Failure::OtherPort
        } else if !(30..=SECONDS).contains(&seconds) {
            Failure::Lifetime
        } else {
            return Ok(seconds);
        };
        let grant = Grant {
            route: binding.route,
            received: Instant::now(),
            lifetime: Duration::from_secs(u64::from(seconds)),
            reason,
        };
        match protocol {
            Protocol::Tcp => unused.tcp = Some(grant),
            Protocol::Udp => unused.udp = Some(grant),
        }
        return Err(reason);
    }
    Err(Failure::NoReply)
}
