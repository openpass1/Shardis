use super::*;

#[test]
fn an_incoming_source_releases_discovery_without_the_pool_lock() {
    let job = State::new(Scope::Loopback, Arc::default(), 64);
    job.wait_candidates(|| {
        assert!(job.pool.try_lock().unwrap().addresses.is_empty());
        true
    });
    job.stop.store(true, Ordering::Release);
    job.wait_candidates(|| panic!("polled a stopped listener"));
}

#[test]
fn a_duplex_incoming_socket_is_counted_once_and_retains_both_counters() {
    let job = State::new(Scope::Loopback, Arc::default(), 64);
    let address = SocketAddr::from(([127, 0, 0, 1], 8000));
    job.connect(address);
    job.sent(address, 11);
    let mut peer = network::Peer {
        address,
        connecting: true,
        connected: false,
        seed: false,
        received: 0,
    };
    job.peers(&[peer]);
    let pending = job.snapshot().unwrap();
    assert_eq!(pending.sources.unwrap().connecting, 0);
    assert_eq!((pending.peers, pending.seeds), (1, 0));
    peer.connecting = false;
    peer.connected = true;
    peer.received = 23;
    job.uploaded(address, 7);
    for seed in [false, true] {
        peer.seed = seed;
        job.peers(&[peer]);
        let snapshot = job.snapshot().unwrap();
        assert_eq!(
            (snapshot.peers, snapshot.seeds),
            (u32::from(!seed), u32::from(seed))
        );
        assert_eq!(snapshot.uploaded_bytes, 18);
        assert_eq!(snapshot.sources.unwrap().incoming, 1);
        let rows = snapshot.peer_rows.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].downloaded, rows[0].uploaded), (23, 18));
    }
    job.peers(&[]);
    let seen = job.connected();
    assert_eq!(seen.len(), 1);
    assert_eq!((seen[0].downloaded, seen[0].uploaded), (0, 11));
    job.disconnect(address);
    assert!(job.connected().is_empty());
}

#[test]
fn admission_is_bounded_per_job_and_per_session_and_releases_both_on_drop() {
    let limits = Arc::new(Limits::default());
    let jobs: Vec<_> = (0..6)
        .map(|_| State::new(Scope::Loopback, limits.clone(), 32))
        .collect();
    let mut workers = Vec::new();
    for job in &jobs[..5] {
        workers.extend((0..8).map(|_| job.try_upload().unwrap()));
        assert!(job.try_upload().is_none());
    }
    // A failed session-wide acquisition must not leak the local slot.
    for _ in 0..8 {
        assert!(jobs[5].try_upload().is_none());
    }
    workers.truncate(32);
    workers.extend((0..8).map(|_| jobs[5].try_upload().unwrap()));
    assert!(jobs[4].try_upload().is_none());
    let mut handshakes: Vec<_> = (0..8).map(|_| jobs[0].try_handshake().unwrap()).collect();
    assert!(jobs[0].try_handshake().is_none());
    handshakes.extend((0..8).map(|_| jobs[1].try_handshake().unwrap()));
    assert!(jobs[2].try_handshake().is_none());
    handshakes.pop();
    assert!(jobs[2].try_handshake().is_some());
    drop(workers);
    jobs[0].stop.store(true, Ordering::Release);
    assert!(jobs[0].try_upload().is_none());
    assert!(jobs[0].try_handshake().is_none());
    assert!(jobs[1].try_upload().is_some());
}

#[test]
fn reverse_uploads_update_one_outgoing_row_and_session_total_only_once() {
    let job = State::new(Scope::Loopback, Arc::default(), 64);
    assert!(job.duplex());
    let peer = network::Peer {
        address: SocketAddr::from(([127, 0, 0, 1], 8000)),
        connecting: false,
        connected: true,
        seed: false,
        received: 42,
    };
    let incoming = SocketAddr::from(([127, 0, 0, 1], 8001));
    job.connect(incoming);
    job.sent(incoming, 11);
    job.uploaded(peer.address, 7);
    job.peers(&[network::Peer {
        connecting: true,
        connected: false,
        ..peer
    }]);
    job.peers(&[peer]);
    job.uploaded(peer.address, 5);
    let snapshot = job.snapshot().unwrap();
    assert_eq!(snapshot.uploaded_bytes, 23);
    assert_eq!(snapshot.peers, 2);
    assert_eq!(snapshot.sources.unwrap().incoming, 1);
    let rows = snapshot.peer_rows.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!((rows[0].downloaded, rows[0].uploaded), (42, 12));
    assert_eq!((rows[1].downloaded, rows[1].uploaded), (0, 11));
    job.peers(&[]);
    job.peers(&[peer]);
    assert_eq!(job.connected()[0].uploaded, 0);
    assert_eq!(job.snapshot().unwrap().uploaded_bytes, 23);
}

#[test]
fn reverse_source_failure_preserves_the_reason_for_stopping() {
    let job = State::new(Scope::Loopback, Arc::default(), 64);
    job.upload_source_failed(io::ErrorKind::InvalidData.into());
    assert!(job.stopped());
    job.fail("cancelled".into());
    assert!(matches!(job.failure(), Some(Failure::Invalidated(_))));
}

#[test]
fn cold_read_budget_does_not_spend_network_credit_or_hold_its_lock_across_checks() {
    let limits = Arc::new(Limits::default());
    let job = State::new(Scope::Loopback, limits.clone(), 64);
    limits.set(None, NonZeroU32::new(1));
    limits.record_reservations();
    job.before_upload_read(1, &|| {
        assert!(limits.reads.try_lock().is_ok());
        assert!(limits.up.try_lock().is_ok());
        Ok(())
    })
    .unwrap();
    assert_eq!(
        job.read_service.load(Ordering::Relaxed),
        u64::from(BLOCK_SIZE)
    );
    assert_eq!(job.upload_service.load(Ordering::Relaxed), 0);
    let err = job
        .before_upload_read(BLOCK_SIZE, &|| Err(io::ErrorKind::TimedOut.into()))
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    assert!(limits.take_reservations()[1].is_empty());
    job.stop.store(true, Ordering::Release);
    assert_eq!(
        job.before_upload_read(BLOCK_SIZE, &|| Ok(()))
            .unwrap_err()
            .kind(),
        io::ErrorKind::Interrupted,
    );
}

#[test]
fn waiting_incoming_sockets_do_not_spend_active_upload_slots() {
    let limits = Arc::new(Limits::default());
    let jobs: Vec<_> = (0..5)
        .map(|_| State::new(Scope::Loopback, limits.clone(), 32))
        .collect();
    let mut handlers = Vec::new();
    for job in &jobs[..4] {
        handlers.extend((0..seed::MAX_HANDLERS).map(|_| job.try_handler().unwrap()));
        assert!(job.incoming_full());
        assert!(job.try_handler().is_none());
        assert!(!job.uploads_full());
    }
    while let Some(handler) = jobs[4].try_handler() {
        handlers.push(handler);
    }
    assert_eq!(handlers.len(), 41);
    assert!(jobs[4].incoming_full());
    assert!(!jobs[4].uploads_full());
    let active: Vec<_> = (0..8).map(|_| jobs[0].try_upload().unwrap()).collect();
    assert!(jobs[0].try_upload().is_none());
    drop(handlers);
    assert!(jobs[0].incoming_full());
    drop(active);
    assert!(!jobs[0].incoming_full());
}
