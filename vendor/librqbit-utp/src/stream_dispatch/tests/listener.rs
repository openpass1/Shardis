// Added by Shardis. Exercise return-path confirmation with a virtual clock.
use super::*;
use tokio::io::AsyncWriteExt;

async fn unconfirmed() -> TestVsock {
    let mut t = make_test_vsock(
        SocketOpts {
            accept_from: Some(crate::AddressFilter::new(|_| true)),
            remote_inactivity_timeout: Some(Duration::from_secs(8)),
            ..Default::default()
        },
        true,
    );
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(ST_STATE, seq_nr = 101, ack_nr = 0)]
    );
    t
}

#[tokio::test]
async fn timeout_or_local_close_never_adds_a_reply_to_syn_ack() {
    let mut t = unconfirmed().await;
    t.env.increment_now(Duration::from_secs(1));
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();
    t.env.increment_now(Duration::from_secs(8));
    assert!(matches!(
        t.poll_once_assert_ready().await,
        Err(crate::Error::RemoteInactiveForTooLong)
    ));
    t.assert_sent_empty();

    let mut t = unconfirmed().await;
    drop(t.stream.take());
    t.poll_once_assert_ready().await.unwrap();
    t.assert_sent_empty();

    let mut t = unconfirmed().await;
    let (reader, writer) = t.stream.take().unwrap().split();
    drop(writer);
    t.poll_once_assert_pending().await;
    assert!(t.vsock.user_rx.is_flush_waker_registered());
    drop(reader);
    t.poll_once_assert_ready().await.unwrap();
    t.assert_sent_empty();

    let mut t = unconfirmed().await;
    t.vsock.rx.close();
    assert!(t.poll_once_assert_ready().await.is_err());
    t.assert_sent_empty();
}

#[tokio::test]
async fn invalid_ack_or_fin_cannot_elicit_a_reply_but_confirmed_data_can_retry() {
    let mut t = unconfirmed().await;
    t.stream
        .as_mut()
        .unwrap()
        .write_all(b"reply")
        .await
        .unwrap();
    t.send_data(1, 99, "bad");
    for htype in [ST_STATE, ST_FIN] {
        t.send_msg(
            UtpHeader {
                htype,
                seq_nr: 1.into(),
                ack_nr: 99.into(),
                wnd_size: 65536,
                ..Default::default()
            },
            "",
        );
    }
    t.env.increment_now(Duration::from_millis(500));
    t.poll_once_assert_pending().await;
    t.assert_sent_empty();
    assert!(t.vsock.awaiting_confirmation());

    t.send_data(1, 100, "hello");
    t.poll_once_assert_pending().await;
    assert_eq!(t.read_all_available().await.unwrap(), b"hello");
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(
            ST_DATA,
            seq_nr = 101,
            ack_nr = 1,
            payload = "reply"
        )]
    );
    t.env
        .increment_now(t.vsock.rtte.retransmission_timeout() + Duration::from_millis(1));
    t.poll_once_assert_pending().await;
    assert_eq!(
        t.take_sent(),
        vec![cmphead!(
            ST_DATA,
            seq_nr = 101,
            ack_nr = 1,
            payload = "reply"
        )]
    );
}
