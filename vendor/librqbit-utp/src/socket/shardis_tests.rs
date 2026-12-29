// Added by Shardis. Exercise the dispatcher without real UDP.
use super::*;
use crate::test_util::{ADDR_1, ADDR_2, transport::MockInterface};
use futures::FutureExt;

#[tokio::test]
async fn full_queue_drops_one_datagram_and_closed_queue_removes_only_its_stream() {
    let interface = MockInterface::new();
    let (_, mut dispatcher) = interface.create_socket_with_dispatcher(ADDR_1);
    let key = (ADDR_2, 17.into());
    let other = (ADDR_2, 18.into());
    let (tx, mut rx) = datagram_queue();
    let (second, mut reader) = datagram_queue();
    dispatcher.streams.insert(key, tx);
    dispatcher.streams.insert(other, second);
    let message = |id, n: u16| {
        UtpMessage::new_test(
            UtpHeader {
                htype: Type::ST_DATA,
                connection_id: id,
                seq_nr: n.into(),
                ..Default::default()
            },
            b"data",
        )
    };
    for n in 0..128 {
        dispatcher.on_recv(ADDR_2, message(key.1, n)).await.unwrap();
    }
    dispatcher
        .on_recv(ADDR_2, message(key.1, 128))
        .now_or_never()
        .expect("dispatcher waited on a full stream")
        .unwrap();
    assert_eq!(rx.len(), 128);
    dispatcher
        .on_recv(ADDR_2, message(other.1, 21))
        .await
        .unwrap();
    assert_eq!(reader.try_recv().unwrap(), message(other.1, 21));
    assert_eq!(rx.try_recv().unwrap(), message(key.1, 0));
    dispatcher
        .on_recv(ADDR_2, message(key.1, 129))
        .await
        .unwrap();
    for n in 1..128 {
        assert_eq!(rx.try_recv().unwrap(), message(key.1, n));
    }
    assert_eq!(rx.try_recv().unwrap(), message(key.1, 129));
    assert!(rx.is_empty());
    drop(rx);
    dispatcher
        .on_recv(ADDR_2, message(key.1, 130))
        .await
        .unwrap();
    assert!(!dispatcher.streams.contains_key(&key));
    assert!(dispatcher.streams.contains_key(&other));
}

#[tokio::test]
async fn only_complete_datagrams_up_to_2048_bytes_are_queued() {
    let interface = MockInterface::new();
    let (_, mut dispatcher) = interface.create_socket_with_dispatcher(ADDR_1);
    let (sender, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
    let (tx, mut rx) = datagram_queue();
    let header = UtpHeader {
        htype: Type::ST_DATA,
        connection_id: 17.into(),
        ..Default::default()
    };
    dispatcher
        .streams
        .insert((ADDR_2, header.connection_id), tx);
    let mut buffer = [0; 16384];
    let mut packet = vec![b'x'; buffer.len()];
    let prefix = header.serialize(&mut packet).unwrap();
    // A filled shorter receive buffer may also hold a truncated prefix.
    for (length, capacity) in [(2049, 16384), (16384, 16384), (1024, 1024)] {
        sender.transport.send(&packet[..length], ADDR_1).unwrap();
        dispatcher.run_once(&mut buffer[..capacity]).await.unwrap();
        assert!(rx.is_empty());
    }
    for length in [1472, 1488, 2048] {
        sender.transport.send(&packet[..length], ADDR_1).unwrap();
        dispatcher.run_once(&mut buffer).await.unwrap();
        assert_eq!(rx.try_recv().unwrap().payload(), &packet[prefix..length]);
    }
}

#[tokio::test]
async fn only_the_expected_syn_ack_address_ack_and_connection_id_finish_connect() {
    let interface = MockInterface::new();
    let (_, mut dispatcher) = interface.create_socket_with_dispatcher(ADDR_1);
    let (peer, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
    let (tx, mut response) = oneshot::channel();
    dispatcher
        .on_control(ControlRequest::ConnectRequest(
            ADDR_2,
            1,
            ConnectRequest::new(tx),
        ))
        .await;
    let mut buffer = [0; 128];
    let (n, from) = peer.transport.recv_from(&mut buffer).await.unwrap();
    let (syn, _) = UtpHeader::deserialize(&buffer[..n]).unwrap();
    assert_eq!(from, ADDR_1);
    assert_eq!(syn.htype, Type::ST_SYN);
    let ack = UtpHeader {
        htype: Type::ST_STATE,
        connection_id: syn.connection_id,
        ack_nr: syn.seq_nr,
        wnd_size: 65536,
        ..Default::default()
    };
    for (address, header) in [
        (ADDR_1, ack),
        (
            ADDR_2,
            UtpHeader {
                connection_id: ack.connection_id + 1,
                ..ack
            },
        ),
        (
            ADDR_2,
            UtpHeader {
                ack_nr: ack.ack_nr + 1,
                ..ack
            },
        ),
    ] {
        dispatcher
            .on_recv(address, UtpMessage::new_test(header, &[]))
            .await
            .unwrap();
        assert!(dispatcher.streams.is_empty());
        assert_eq!(dispatcher.connecting[&ADDR_2].len, 1);
        assert!(matches!(
            response.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
    }
    interface.env.increment_now(Duration::from_millis(5));
    dispatcher
        .on_recv(ADDR_2, UtpMessage::new_test(ack, &[]))
        .await
        .unwrap();
    assert!(dispatcher.connecting.is_empty());
    assert!(
        dispatcher
            .streams
            .contains_key(&(ADDR_2, syn.connection_id))
    );
    let stream = response.try_recv().unwrap().unwrap();
    assert_eq!(stream.remote_addr(), ADDR_2);
    // The timer could have fired just before the SYN-ACK was processed.
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 1))
        .await;
    assert!(
        peer.transport
            .recv_from(&mut buffer)
            .now_or_never()
            .is_none()
    );
}

#[tokio::test]
async fn lost_outgoing_syn_is_retried_with_the_original_identifiers() {
    let interface = MockInterface::new();
    let client = interface.create_socket(ADDR_1);
    let (peer, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
    let respond = async {
        let mut buffer = [0; 128];
        let (n, _) = peer.transport.recv_from(&mut buffer).await.unwrap();
        let (lost, _) = UtpHeader::deserialize(&buffer[..n]).unwrap();
        assert_eq!(lost.htype, Type::ST_SYN);
        interface.env.increment_now(Duration::from_secs(1));
        let (n, from) = peer.transport.recv_from(&mut buffer).await.unwrap();
        let (retry, _) = UtpHeader::deserialize(&buffer[..n]).unwrap();
        assert_eq!(from, ADDR_1);
        assert_eq!(
            retry,
            UtpHeader {
                timestamp_microseconds: 1_000_000,
                ..lost
            }
        );
        interface.env.increment_now(Duration::from_millis(40));
        let n = UtpHeader {
            htype: Type::ST_STATE,
            connection_id: retry.connection_id,
            ack_nr: retry.seq_nr,
            wnd_size: 65536,
            ..Default::default()
        }
        .serialize(&mut buffer)
        .unwrap();
        peer.transport.send(&buffer[..n], ADDR_1).unwrap();
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(client.connect(ADDR_2), respond)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap().remote_addr(), ADDR_2);
}

async fn start_dial(
    dispatcher: &mut crate::test_util::MockDispatcher,
    token: ConnectToken,
) -> oneshot::Receiver<crate::Result<UtpStream>> {
    let (tx, rx) = oneshot::channel();
    dispatcher
        .on_control(ControlRequest::ConnectRequest(
            ADDR_2,
            token,
            ConnectRequest::new(tx),
        ))
        .await;
    rx
}

#[tokio::test]
async fn per_address_limit_is_checked_before_sending_a_syn() {
    let interface = MockInterface::new();
    let (_, mut dispatcher) = interface.create_socket_with_dispatcher(ADDR_1);
    let (peer, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
    let mut pending = Vec::new();
    for token in 0..MAX_CONNECTING_PER_ADDR {
        pending.push(start_dial(&mut dispatcher, token as u64).await);
        peer.transport
            .recv_from(&mut [0; 128])
            .now_or_never()
            .unwrap()
            .unwrap();
    }
    let mut denied = start_dial(&mut dispatcher, 100).await;
    assert!(matches!(
        denied.try_recv(),
        Ok(Err(Error::TooManyActiveConnections))
    ));
    assert!(
        peer.transport
            .recv_from(&mut [0; 128])
            .now_or_never()
            .is_none()
    );
    assert_eq!(dispatcher.connecting[&ADDR_2].len, pending.len());
}

#[tokio::test]
async fn queued_retries_respect_cancellation_policy_and_the_one_retry_limit() {
    use std::sync::atomic::AtomicBool;
    let interface = MockInterface::new();
    let mut dispatcher = listener(&interface, 1);
    let (peer, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
    let sent = || {
        peer.transport
            .recv_from(&mut [0; 128])
            .now_or_never()
            .is_some()
    };
    let allowed = Arc::new(AtomicBool::new(true));
    let policy = allowed.clone();
    Arc::get_mut(&mut dispatcher.socket)
        .unwrap()
        .opts
        .accept_from = Some(AddressFilter::new(move |_| policy.load(Ordering::Acquire)));

    let _active = start_dial(&mut dispatcher, 1).await;
    assert!(sent());
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 1))
        .await;
    assert!(sent());
    let pending = &dispatcher.connecting[&ADDR_2];
    assert_eq!(pending.len, 1);
    assert!(
        pending
            .slots
            .iter()
            .flatten()
            .next()
            .unwrap()
            .first_syn
            .is_none()
    );
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 1))
        .await;
    assert!(!sent());
    dispatcher
        .on_control(ControlRequest::ConnectDropped(ADDR_2, 1))
        .await;
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 1))
        .await;
    assert!(!sent());

    let cancelled = start_dial(&mut dispatcher, 2).await;
    assert!(sent());
    drop(cancelled); // Drop notification still queued.
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 2))
        .await;
    assert!(!sent() && dispatcher.connecting.is_empty());

    let mut revoked = start_dial(&mut dispatcher, 3).await;
    assert!(sent());
    allowed.store(false, Ordering::Release);
    dispatcher
        .on_control(ControlRequest::RetrySyn(ADDR_2, 3))
        .await;
    assert!(!sent() && dispatcher.connecting.is_empty());
    assert!(
        matches!(revoked.try_recv(), Ok(Err(Error::ErrorSendingSyn(e))) if e.kind() == std::io::ErrorKind::PermissionDenied)
    );
}

fn listener(interface: &Arc<MockInterface>, max: usize) -> crate::test_util::MockDispatcher {
    let (_, mut listener) = interface.create_socket_with_dispatcher(ADDR_1);
    Arc::get_mut(&mut listener.socket).unwrap().opts = SocketOpts {
        accept_from: Some(AddressFilter::new(|addr| addr == ADDR_2)),
        max_live_vsocks: NonZeroUsize::new(max),
        ..Default::default()
    }
    .validate()
    .unwrap();
    listener
}

async fn syn(listener: &mut crate::test_util::MockDispatcher, remote: SocketAddr, id: u16) {
    let mut buffer = [0; 64];
    let len = UtpHeader {
        htype: Type::ST_SYN,
        connection_id: id.into(),
        ..Default::default()
    }
    .serialize(&mut buffer)
    .unwrap();
    listener
        .on_datagram(Ok((len, remote)), &buffer)
        .await
        .unwrap();
}

#[tokio::test]
async fn filtered_listener_checks_the_source_before_accepting_or_forwarding() {
    use std::io::ErrorKind;
    let interface = MockInterface::new();
    let mut listener = listener(&interface, 2);
    let (tx, mut accepted) = oneshot::channel();
    listener
        .socket
        .accept_requests
        .try_send(Acceptor::new(tx))
        .unwrap();

    syn(&mut listener, ADDR_1, 7).await;
    assert!(listener.streams.is_empty() && listener.accept_queue.syns.is_empty());
    assert!(matches!(
        accepted.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    // An acceptor waiting in rx is usable even before the next select.
    syn(&mut listener, ADDR_2, 7).await;
    let _starter = accepted.try_recv().unwrap();
    assert!(listener.streams.contains_key(&(ADDR_2, 8.into())));
    syn(&mut listener, ADDR_2, 7).await;
    assert!(listener.accept_queue.syns.is_empty());

    // Even an existing connection ID does not exempt a packet from filtering.
    let (blocked, denied) = datagram_queue();
    let (allowed, mut active) = datagram_queue();
    listener.streams.insert((ADDR_1, 13.into()), blocked);
    listener.streams.insert((ADDR_2, 13.into()), allowed);
    let mut packet = [0; 64];
    let len = UtpHeader {
        htype: Type::ST_DATA,
        connection_id: 13.into(),
        ..Default::default()
    }
    .serialize(&mut packet)
    .unwrap()
        + 1;
    listener
        .on_datagram(Ok((len, ADDR_1)), &packet)
        .await
        .unwrap();
    assert!(denied.is_empty());
    listener
        .on_datagram(Err(ErrorKind::ConnectionReset.into()), &[])
        .await
        .unwrap();
    listener
        .on_datagram(Ok((len, ADDR_2)), &packet)
        .await
        .unwrap();
    assert_eq!(active.try_recv().unwrap().payload(), &[0]);
    assert!(matches!(
        listener
            .on_datagram(Err(ErrorKind::PermissionDenied.into()), &[])
            .await,
        Err(Error::Recv(_))
    ));

    let (_, mut outgoing) = MockInterface::new().create_socket_with_dispatcher(ADDR_1);
    assert!(matches!(
        outgoing
            .on_datagram(Err(ErrorKind::ConnectionReset.into()), &[])
            .await,
        Err(Error::Recv(_))
    ));
}

#[tokio::test]
async fn syn_backlog_never_exceeds_free_slots_or_sends_resets() {
    for slots in [1, ACCEPT_QUEUE_MAX_SYNS + 1] {
        let interface = MockInterface::new();
        let mut listener = listener(&interface, slots);
        let (peer, _keep_open) = interface.create_socket_with_dispatcher(ADDR_2);
        // No accept() yet. Duplicate SYNs share a slot even at ID wraparound.
        syn(&mut listener, ADDR_2, u16::MAX).await;
        syn(&mut listener, ADDR_2, u16::MAX).await;
        assert_eq!(listener.accept_queue.syns.len(), 1);
        for id in 0..64 {
            syn(&mut listener, ADDR_2, id).await;
        }
        let count = slots.min(ACCEPT_QUEUE_MAX_SYNS);
        assert_eq!(listener.accept_queue.syns.len(), count);
        let (tx, mut accepted) = oneshot::channel();
        listener
            .socket
            .accept_requests
            .try_send(Acceptor::new(tx))
            .unwrap();
        listener.cleanup_accept_queue().unwrap();
        let _starter = accepted.try_recv().unwrap();
        assert_eq!(listener.accept_queue.syns.len(), count - 1);
        assert!(listener.streams.contains_key(&(ADDR_2, 0.into())));
        if slots == 1 {
            syn(&mut listener, ADDR_2, 72).await;
            assert!(listener.accept_queue.syns.is_empty());
        }
        let mut buffer = [0; 128];
        assert!(
            peer.transport
                .recv_from(&mut buffer)
                .now_or_never()
                .is_none()
        );
    }
}

#[tokio::test]
async fn failed_syn_ack_send_releases_only_that_stream() {
    let interface = MockInterface::new();
    let mut listener = listener(&interface, 1);
    let (tx, mut accepted) = oneshot::channel();
    listener
        .socket
        .accept_requests
        .try_send(Acceptor::new(tx))
        .unwrap();
    // Without a socket at ADDR_2 the mock transport fails the first send.
    syn(&mut listener, ADDR_2, 20).await;
    let _stream = accepted.try_recv().unwrap().start();
    let cleanup = tokio::time::timeout(Duration::from_secs(5), listener.control_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(cleanup, ControlRequest::Shutdown((ADDR_2, id)) if id == 21.into()));
    listener.on_control(cleanup).await;
    assert!(listener.streams.is_empty());

    let (tx, mut next) = oneshot::channel();
    listener
        .socket
        .accept_requests
        .try_send(Acceptor::new(tx))
        .unwrap();
    syn(&mut listener, ADDR_2, 22).await;
    assert!(next.try_recv().is_ok());
}

#[tokio::test]
async fn revoked_address_cannot_consume_an_acceptor_or_send_a_queued_reply() {
    use std::sync::atomic::AtomicBool;
    let interface = MockInterface::new();
    let mut listener = listener(&interface, 1);
    let allowed = Arc::new(AtomicBool::new(true));
    let policy = allowed.clone();
    Arc::get_mut(&mut listener.socket).unwrap().opts.accept_from =
        Some(AddressFilter::new(move |addr| {
            addr == ADDR_2 && policy.load(Ordering::Acquire)
        }));
    syn(&mut listener, ADDR_2, 17).await;
    assert_eq!(listener.accept_queue.syns.len(), 1);
    allowed.store(false, Ordering::Release);
    let (dial, mut response) = oneshot::channel();
    listener
        .on_control(ControlRequest::ConnectRequest(
            ADDR_2,
            1,
            ConnectRequest::new(dial),
        ))
        .await;
    assert!(
        matches!(response.try_recv(), Ok(Err(Error::ErrorSendingSyn(e))) if e.kind() == std::io::ErrorKind::PermissionDenied)
    );
    assert!(listener.connecting.is_empty());
    let (tx, mut accepted) = oneshot::channel();
    listener
        .socket
        .accept_requests
        .try_send(Acceptor::new(tx))
        .unwrap();
    listener.cleanup_accept_queue().unwrap();
    assert!(listener.streams.is_empty() && listener.accept_queue.syns.is_empty());
    assert!(matches!(
        accepted.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    for result in [
        listener.socket.try_poll_send_to(&mut cx, &[0; 20], ADDR_2),
        listener
            .socket
            .try_poll_send_to_vectored(&mut cx, &[], ADDR_2, 0),
    ] {
        assert_eq!(
            result.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    }
    allowed.store(true, Ordering::Release);
    syn(&mut listener, ADDR_2, 18).await;
    let _starter = accepted.try_recv().unwrap();
    assert!(listener.streams.contains_key(&(ADDR_2, 19.into())));
}
