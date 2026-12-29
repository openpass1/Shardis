//! Two full initial windows have stalled. The third source is responsive.
use super::{
    LIMIT, NamedTempFile, Peer, Read, SIZE, UNCHOKE, Write, download_with_piece_size, io, mpsc,
    options, run,
};

fn range(peer: &mut Peer, message: u8) -> io::Result<usize> {
    let mut frame = [0; 17];
    peer.socket.read_exact(&mut frame)?;
    assert_eq!(frame[..9], [0, 0, 0, 13, message, 0, 0, 0, 0]);
    let begin = u32::from_be_bytes(frame[9..13].try_into().unwrap()) as usize;
    assert_eq!(frame[13..], (SIZE as u32).to_be_bytes());
    assert!(begin.is_multiple_of(SIZE) && begin < 16 * SIZE);
    Ok(begin / SIZE)
}

fn stalled(
    mut peer: Peer,
    start: usize,
    granted: mpsc::Sender<()>,
    cancelled: mpsc::Sender<()>,
) -> io::Result<()> {
    peer.advertise(0x80)?;
    peer.socket.write_all(UNCHOKE)?;
    let mut pending = Vec::new();
    for i in start..start + 8 {
        assert_eq!(range(&mut peer, 6)?, i);
        pending.push(i);
    }
    granted.send(()).map_err(io::Error::other)?;
    for _ in 0..8 {
        let block = range(&mut peer, 8)?;
        let pos = pending
            .iter()
            .position(|&i| i == block)
            .expect("one CANCEL per request");
        pending.swap_remove(pos);
    }
    cancelled.send(()).map_err(io::Error::other)?;
    peer.wait_closed()
}

#[test]
fn all_sixteen_stalled_blocks_can_reach_the_responsive_peer() -> io::Result<()> {
    let file = NamedTempFile::new()?;
    let data = vec![3; 16 * SIZE + 1];
    let (a, first) = mpsc::channel();
    let (b, second) = mpsc::channel();
    let (cancelled, acknowledgements) = mpsc::channel();
    let other = cancelled.clone();
    let stats = run(
        vec![
            Box::new(move |peer| stalled(peer, 0, a, cancelled)),
            Box::new(move |peer| {
                first.recv_timeout(LIMIT).map_err(io::Error::other)?;
                stalled(peer, 8, b, other)
            }),
            Box::new(move |mut peer| {
                peer.advertise(0x80)?;
                second.recv_timeout(LIMIT).map_err(io::Error::other)?;
                peer.socket.write_all(UNCHOKE)?;
                let mut seen = [false; 16];
                for _ in 0..16 {
                    let block = range(&mut peer, 6)?;
                    assert!(!std::mem::replace(&mut seen[block], true));
                    peer.block_at(0, block * SIZE, &[3; SIZE])?;
                }
                // Keep all sockets alive until both sets of cancellations
                // arrive. A timeout/reassignment cannot pass this barrier.
                for _ in 0..2 {
                    acknowledgements
                        .recv_timeout(LIMIT)
                        .map_err(io::Error::other)?;
                }
                peer.socket.write_all(&[0, 0, 0, 5, 4, 0, 0, 0, 1])?;
                peer.expect_range(6, 1, 0, 1)?;
                peer.block(1, &[3])?;
                peer.wait_closed()
            }),
        ],
        |peers| download_with_piece_size(peers, &data, &file, &options(), 16 * SIZE),
    )?;
    assert_eq!(stats.by_peer, [0, 0, data.len() as u64]);
    assert_eq!(stats.hash_failures, 0);
    Ok(())
}
