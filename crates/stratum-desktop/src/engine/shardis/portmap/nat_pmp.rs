//! RFC 6886 section 3.3. The sender's address is the internal client.
//! Only mappings with the already announced external port are useful.
use std::time::Duration;
use tokio::{net::UdpSocket, sync::watch, time::timeout};

use super::{Binding, Failure, Protocol, Report, Result, SECONDS};

pub(super) async fn renew(
    binding: &Binding,
    protocol: Protocol,
    tx: &watch::Sender<Report>,
) -> Result<u32> {
    exchange(binding, protocol, 5351, tx).await
}

pub(super) async fn exchange(
    binding: &Binding,
    protocol: Protocol,
    service: u16,
    tx: &watch::Sender<Report>,
) -> Result<u32> {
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
        if packet[10..12] != port {
            return Err(Failure::OtherPort);
        }
        let seconds = u32::from_be_bytes(packet[12..16].try_into().unwrap());
        return (30..=SECONDS)
            .contains(&seconds)
            .then_some(seconds)
            .ok_or(Failure::Lifetime);
    }
    Err(Failure::NoReply)
}
