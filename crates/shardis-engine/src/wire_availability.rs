//! An append-only list of verified pieces for one download. Each incoming
//! peer owns its cursor and its advertised set. A slow socket never blocks
//! publication or another peer and needs no unbounded notification queue.

use std::{
    borrow::Cow,
    io::{self, Write},
    sync::{Arc, Mutex, Weak},
};

use super::{Connection, MAX_PIECES, codec, invalid};

const BATCH: usize = 1024;

#[derive(Debug, Default)]
struct Published {
    indices: Vec<u32>,
    bits: Vec<u8>,
    finished: bool,
    seeder: Option<super::super_seed::Seeder>,
    readers: Vec<Weak<codec::PieceSignal>>,
}

impl Published {
    fn notify(&mut self) {
        self.readers.retain(|reader| {
            let Some(signal) = reader.upgrade() else {
                return false;
            };
            signal.post();
            true
        });
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PieceLog(Arc<Mutex<Published>>);

impl PieceLog {
    pub(super) fn same_session(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(super) fn watch(&self, signal: &Arc<codec::PieceSignal>) {
        let mut published = self.0.lock().unwrap();
        if !published.finished {
            // Reconnects without any new pieces must not accumulate entries.
            published
                .readers
                .retain(|reader| reader.strong_count() != 0);
            published.readers.push(Arc::downgrade(signal));
        }
    }

    // Called only by the verifier, once per successful false -> true change.
    pub(crate) fn push(&self, index: u32) {
        let mut published = self.0.lock().unwrap();
        assert!(!published.finished && published.indices.len() < MAX_PIECES);
        assert!((index as usize) < MAX_PIECES);
        let byte = index as usize / 8;
        if byte >= published.bits.len() {
            published.bits.resize(byte + 1, 0);
        }
        published.bits[byte] |= 0x80 >> (index % 8);
        published.indices.push(index);
        published.notify();
    }

    // Never infer completion from a byte count or a single selected file.
    // Once finished, the checked map cannot gain or lose any pieces.
    pub(super) fn complete(&self, count: usize) -> bool {
        let published = self.0.lock().unwrap();
        published.finished
            && published.indices.len() == count
            && published
                .bits
                .iter()
                .map(|b| b.count_ones() as usize)
                .sum::<usize>()
                == count
    }

    pub(super) fn enable_super_seed(&self, count: usize) {
        if self.complete(count) {
            self.0.lock().unwrap().seeder = Some(super::super_seed::Seeder::new(count));
        }
    }

    pub(super) fn receiver(&self) -> Option<super::super_seed::Peer> {
        let seed = self.0.lock().unwrap().seeder.clone()?;
        Some(seed.join())
    }

    pub(super) fn verified_at(&self, pos: usize) -> Option<u32> {
        self.0.lock().unwrap().indices.get(pos).copied()
    }

    pub(super) fn contains(&self, index: u32) -> bool {
        self.0
            .lock()
            .unwrap()
            .bits
            .get(index as usize / 8)
            .is_some_and(|byte| byte & (0x80 >> (index % 8)) != 0)
    }

    pub(super) fn bitfield(&self, count: usize) -> Option<Vec<u8>> {
        let mut bits = self.0.lock().unwrap().bits.clone();
        if bits.is_empty() {
            return None;
        }
        bits.resize(count.div_ceil(8), 0);
        Some(codec::bitfield(&bits))
    }

    pub(crate) fn finish(&self) {
        let mut published = self.0.lock().unwrap();
        published.finished = true;
        published.notify();
        published.readers.clear();
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Availability<'a> {
    Fixed(&'a [bool]),
    Live(&'a PieceLog),
}

pub(super) struct Advertised<'a> {
    pub(super) have: Cow<'a, [bool]>,
    log: Option<&'a PieceLog>,
    cursor: usize,
    messages: Vec<u8>,
    recent: Option<u32>,
}

impl<'a> Availability<'a> {
    pub(super) fn start(self, count: usize) -> io::Result<Advertised<'a>> {
        let (have, log) = match self {
            Self::Fixed(bits) => (Cow::Borrowed(bits), None),
            Self::Live(log) => (Cow::Owned(vec![false; count]), Some(log)),
        };
        let mut state = Advertised {
            have,
            log,
            cursor: 0,
            messages: Vec::new(),
            recent: None,
        };
        // Take the initial bitfield and cursor under the same lock. Any
        // publication during the bitfield write will be a subsequent HAVE.
        state.collect(None)?;
        Ok(state)
    }
}

impl Advertised<'_> {
    pub(super) fn live(&self) -> bool {
        self.log.is_some()
    }

    // A peer may request a piece right after NOT_INTERESTED, even if our
    // last publication scan preceded its verification. Do not advance the
    // cursor here, as other notices in the same batch may still be needed.
    pub(super) fn available(&self, index: u32) -> bool {
        self.have[index as usize] || self.log.is_some_and(|log| log.contains(index))
    }

    // None builds our initial bitfield. Afterwards the remote's map filters
    // only notifications, never our own authorization to serve verified data.
    fn collect(&mut self, remote: Option<&[bool]>) -> io::Result<()> {
        let Some(log) = self.log else { return Ok(()) };
        let published = log.0.lock().unwrap();
        let pending = &published.indices[self.cursor..];
        // One bounded write per read attempt, even under constant publication.
        // Drain the tail on subsequent frames or idle ticks before retiring.
        let take = if remote.is_none() {
            pending.len()
        } else {
            pending.len().min(BATCH)
        };
        for &index in &pending[..take] {
            let bit = self
                .have
                .to_mut()
                .get_mut(index as usize)
                .ok_or_else(|| invalid("invalid verified piece index"))?;
            if !*bit
                && let Some(known) = remote
                && known.get(index as usize) != Some(&true)
            {
                codec::append_have(&mut self.messages, index);
                self.recent = Some(index);
            }
            *bit = true;
        }
        self.cursor += take;
        if published.finished && self.cursor == published.indices.len() {
            self.log = None;
        }
        Ok(())
    }

    pub(super) fn update(&mut self, peer: &mut Connection) -> io::Result<bool> {
        self.collect(Some(&peer.have))?;
        if !self.messages.is_empty() {
            if let Some(index) = self.recent.take() {
                peer.geometry.suggest_verified(index, &mut self.messages);
            }
            peer.write_all(&self.messages)?;
            self.messages.clear();
        }
        Ok(self.live())
    }
}

#[test]
fn first_live_have_suggests_one_verified_piece_only_after_fast_negotiation() -> io::Result<()> {
    use crate::{network::Network, wire::V1};
    use std::{
        io::Read,
        net::{TcpListener, TcpStream},
    };

    let spec = V1::new([2; 20], 32768, 16384, &[[1; 20]; 2])?;
    for fast in [false, true] {
        let log = PieceLog::default();
        let mut state = Availability::Live(&log).start(2)?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut client = TcpStream::connect(listener.local_addr()?)?;
        client.set_read_timeout(Some(codec::IDLE))?;
        let mut hello = codec::Geometry::from(&spec).handshake(Some([3; 20]))?;
        if fast {
            hello[27] |= codec::FAST;
        }
        client.write_all(&hello)?;
        let mut peer = Connection::accept(
            listener.accept()?.0,
            &spec,
            codec::IDLE,
            &Network::default(),
            None,
        )?;
        client.read_exact(&mut hello)?;
        peer.advertise(&state.have, true)?;
        for index in 0..2 {
            log.push(index);
            state.update(&mut peer)?;
        }
        peer.unchoke()?;
        let mut expected = if fast {
            vec![0, 0, 0, 1, 15]
        } else {
            codec::bitfield(&[0])
        };
        expected.extend(codec::have(0));
        if fast {
            expected.extend([0, 0, 0, 5, 13, 0, 0, 0, 0]);
        }
        expected.extend(codec::have(1));
        expected.extend([0, 0, 0, 1, 1]);
        let mut actual = vec![0; expected.len()];
        client.read_exact(&mut actual)?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
fn requests_check_publication_without_consuming_notifications() -> io::Result<()> {
    let log = PieceLog::default();
    let mut state = Availability::Live(&log).start(2)?;
    assert!(!state.available(1));
    log.push(1);
    assert!(state.available(1));
    assert!(!state.available(0));
    assert_eq!(state.cursor, 0);
    log.push(0);
    state.collect(Some(&[false, true]))?;
    assert_eq!(state.messages, codec::have(0));
    assert!(state.have.iter().all(|&bit| bit));
    Ok(())
}

#[test]
fn a_suppressed_batch_still_updates_local_availability_and_drains_the_tail() -> io::Result<()> {
    let log = PieceLog::default();
    let count = BATCH + 1;
    let mut state = Availability::Live(&log).start(count)?;
    for index in 0..count as u32 {
        log.push(index);
    }
    log.finish();
    let mut remote = vec![true; count];
    remote[BATCH] = false;
    state.collect(Some(&remote))?;
    assert!(state.live() && state.messages.is_empty());
    assert!(state.have[..BATCH].iter().all(|&bit| bit));
    assert!(!state.have[BATCH]);
    state.collect(Some(&remote))?;
    assert!(!state.live());
    assert_eq!(state.messages, codec::have(BATCH as u32));
    let reconnected = Availability::Live(&log).start(count)?;
    assert_eq!(state.have, reconnected.have);
    assert!(reconnected.have.iter().all(|&bit| bit));
    assert!(reconnected.messages.is_empty());
    Ok(())
}

#[test]
fn lagging_peer_drains_the_tail_after_the_download_finishes() -> io::Result<()> {
    let log = PieceLog::default();
    let count = BATCH + 2;
    log.push(0);
    let mut early = Availability::Live(&log).start(count)?;
    for index in 1..count as u32 {
        log.push(index);
    }
    log.finish();
    let late = Availability::Live(&log).start(count)?;
    assert!(late.have.iter().all(|&b| b));
    assert!(!late.live() && late.messages.is_empty());

    early.collect(Some(&[]))?;
    assert!(early.live() && !early.have[count - 1]);
    assert_eq!(early.messages.len(), BATCH * 9);
    assert_eq!(&early.messages[..9], codec::have(1));
    early.messages.clear();
    early.collect(Some(&[]))?;
    assert_eq!(early.messages, codec::have((count - 1) as u32));
    assert!(!early.live());
    assert_eq!(early.have, late.have);
    Ok(())
}
