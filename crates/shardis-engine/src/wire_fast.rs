//! BEP 6 state belongs to one negotiated connection. Incoming hints are
//! advisory, and grants made by us are always restricted to verified data.
use std::{io, net::IpAddr, time::Instant};

use ring::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};

use super::{Event, Geometry, frame, invalid};

pub(in crate::wire) const FAST: u8 = 0x04;
const GRANTS: usize = 10;
const MAX_HINTS: usize = 64;

#[derive(Default)]
pub(in crate::wire) struct Hints {
    pub(in crate::wire) allowed: Vec<u32>,
    pub(in crate::wire) suggested: Vec<u32>,
    burst: Option<(Instant, usize)>,
}

impl Hints {
    // Drop duplicate and excess hints before posting a scheduler event.
    // Count even ignored hints towards a bounded input burst.
    pub(in crate::wire) fn accept(&mut self, event: &Event<'_>) -> io::Result<bool> {
        let (set, index) = match *event {
            Event::AllowedFast(i) => (&mut self.allowed, i),
            Event::Suggest(i) => (&mut self.suggested, i),
            _ => return Ok(true),
        };
        let (since, frames) = self.burst.get_or_insert_with(|| (Instant::now(), 0));
        if since.elapsed().as_secs() > 0 {
            *since = Instant::now();
            *frames = 0;
        }
        *frames += 1;
        if *frames > 256 {
            return Err(invalid("excessive Fast Extension hints"));
        }
        if set.len() >= MAX_HINTS || set.contains(&index) {
            return Ok(false);
        }
        set.push(index);
        Ok(true)
    }
}

// BEP 6 reference algorithm. Mask IPv4 to /24. For IPv6 use a /64
// prefix, so changing only the host suffix yields the same set. Limit
// rehashing even when a tiny torrent produces many duplicate indices.
fn allowed_set(remote: IpAddr, hash: &[u8; 20], count: usize) -> Vec<u32> {
    let mut prefix = match remote {
        IpAddr::V4(ip) => (u32::from(ip) & 0xffff_ff00).to_be_bytes().to_vec(),
        IpAddr::V6(ip) => ip.octets()[..8].to_vec(),
    };
    prefix.extend_from_slice(hash);
    let mut seed = digest(&SHA1_FOR_LEGACY_USE_ONLY, &prefix);
    let mut result = Vec::with_capacity(GRANTS.min(count));
    for _ in 0..64 {
        for &word in seed.as_ref().as_chunks::<4>().0 {
            let index = u32::from_be_bytes(word) % count as u32;
            if !result.contains(&index) {
                result.push(index);
                if result.len() == GRANTS.min(count) {
                    return result;
                }
            }
        }
        seed = digest(&SHA1_FOR_LEGACY_USE_ONLY, seed.as_ref());
    }
    result
}

impl Geometry {
    pub(in crate::wire) fn requires_replies(&self) -> bool {
        self.fast || self.is_v2()
    }

    pub(in crate::wire) fn allowed_fast(&self, piece: u32) -> bool {
        self.granted.contains(&piece)
    }

    // The first newly verified piece is likely still cached. Announce
    // this hint only once per connection, immediately after its HAVE.
    pub(in crate::wire) fn suggest_verified(&mut self, index: u32, out: &mut Vec<u8>) {
        if std::mem::take(&mut self.suggest_next) {
            out.extend(frame(13, &[index], &[]));
        }
    }

    // Only the locally generated BITFIELD can supply bits. Do not select
    // replacements for missing indices; the remote's stable set must not
    // grow as our selection or verified inventory changes.
    pub(in crate::wire) fn initial_map(
        &mut self,
        bitfield: Option<Vec<u8>>,
        remote: IpAddr,
        super_seed: bool,
    ) -> Vec<u8> {
        self.suggest_next = self.fast && !super_seed;
        if !self.fast {
            return bitfield.unwrap_or_default();
        }
        self.granted.clear();
        let Some(map) = bitfield else {
            return frame(15, &[], &[]);
        };
        let bits = &map[5..];
        let count = bits.iter().map(|b| b.count_ones() as usize).sum::<usize>();
        if count == 0 {
            return frame(15, &[], &[]);
        }
        if !super_seed {
            self.granted = allowed_set(remote, &self.info_hash, self.count)
                .into_iter()
                .filter(|&i| bits[i as usize / 8] & (0x80 >> (i % 8)) != 0)
                .collect();
        }
        let mut output = if count == self.count {
            frame(14, &[], &[])
        } else {
            map
        };
        for &piece in &self.granted {
            output.extend(frame(17, &[piece], &[]));
        }
        output
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::{V1, codec};

    #[test]
    fn published_allowed_fast_vector_and_address_prefixes() {
        let set = |ip: &str| allowed_set(ip.parse().unwrap(), &[0xaa; 20], 1313);
        assert_eq!(
            set("80.4.4.200"),
            [1059, 431, 808, 1217, 287, 376, 1188, 353, 508, 1246]
        );
        assert_eq!(set("80.4.4.200"), set("80.4.4.1"));
        assert_eq!(set("2001:4860::1"), set("2001:4860::ffff"));
    }

    #[test]
    fn grants_require_negotiation_and_verified_local_data() -> io::Result<()> {
        let spec = V1::new([2; 20], 32768, 16384, &[[1; 20]; 2])?;
        let mut g = Geometry::from(&spec);
        let ip = "80.4.4.2".parse().unwrap();
        let map = || Some(codec::bitfield(&[0x40]));
        assert_eq!(g.initial_map(map(), ip, false), map().unwrap());
        let mut local = g.handshake(Some([3; 20]))?;
        let mut remote = g.handshake(Some([4; 20]))?;
        local[27] |= FAST;
        g.negotiate(&local, &remote, true)?;
        assert!(!g.fast);
        for id in [13, 14, 15, 16, 17] {
            let fields: &[u32] = match id {
                13 | 17 => &[1],
                16 => &[1, 0, 100],
                _ => &[],
            };
            assert!(g.decode(&mut true, &frame(id, fields, &[])[4..]).is_err());
        }
        remote[27] |= FAST;
        g.negotiate(&local, &remote, true)?;
        assert!(g.fast && g.requires_replies());
        assert_eq!(g.initial_map(None, ip, false), frame(15, &[], &[]));
        let sent = g.initial_map(map(), ip, false);
        assert_eq!(sent, [map().unwrap(), frame(17, &[1], &[])].concat());
        assert!(g.allowed_fast(1) && !g.allowed_fast(0));
        let mut hints = Vec::new();
        g.suggest_verified(0, &mut hints);
        g.suggest_verified(1, &mut hints);
        assert_eq!(hints, frame(13, &[0], &[]));
        assert_eq!(g.initial_map(map(), ip, true), map().unwrap());
        assert!(!g.allowed_fast(1));
        g.suggest_verified(1, &mut hints);
        assert_eq!(hints, frame(13, &[0], &[]));
        for all in [false, true] {
            let mut first = true;
            let id = if all { 14 } else { 15 };
            assert!(matches!(g.decode(&mut first, &[id])?, Event::Bitfield(m) if m == [all; 2]));
            assert!(g.decode(&mut first, &[id]).is_err());
            assert!(g.decode(&mut first, &[5, 0]).is_err());
            assert!(g.decode(&mut first, &[13, 0, 0, 0, 2]).is_err());
            assert!(g.decode(&mut first, &[17, 0, 0, 1]).is_err());
            assert!(g.decode(&mut first, &[16, 0]).is_err());
        }
        Ok(())
    }

    #[test]
    fn hint_sets_and_bursts_are_bounded_independently() -> io::Result<()> {
        let mut hints = Hints::default();
        for i in 0..128 {
            assert_eq!(hints.accept(&Event::AllowedFast(i))?, i < MAX_HINTS as u32);
            assert_eq!(hints.accept(&Event::Suggest(i))?, i < MAX_HINTS as u32);
        }
        assert!(hints.accept(&Event::Suggest(1)).is_err());
        assert_eq!(hints.allowed.len(), MAX_HINTS);
        assert_eq!(hints.suggested.len(), MAX_HINTS);
        Ok(())
    }
}
