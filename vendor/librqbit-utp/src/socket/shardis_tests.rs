// Added by Shardis. Exercise the dispatcher directly without timers or real UDP.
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
    assert_eq!(response.try_recv().unwrap().unwrap().remote_addr(), ADDR_2);
}
