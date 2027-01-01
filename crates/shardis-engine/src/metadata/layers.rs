//! Fetch BEP 52 piece layers on the authenticated BEP 9 connection.
//! All sizes and ranges derive from the validated layout, never the reply.

use std::{
    collections::BTreeMap,
    io::{self, ErrorKind},
};

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

use super::{Info, LayerPlan, Peer, invalid};

const REQUEST: u8 = 21;
const HASHES: u8 = 22;
const REJECT: u8 = 23;
const MAX_COUNT: usize = 512;
const HEADER: usize = 48;

pub(super) async fn fetch<S: AsyncRead + AsyncWrite + Unpin>(
    peer: &mut Peer<S>,
    plan: LayerPlan,
    buffer: &mut [u8],
    mut budget: usize,
) -> io::Result<Info> {
    let mut layers = BTreeMap::new();
    for (root, total) in plan.requests() {
        let mut layer = Vec::with_capacity(total * 32);
        let depth = total.next_power_of_two().ilog2();
        for index in (0..total).step_by(MAX_COUNT) {
            let real = (total - index).min(MAX_COUNT);
            let count = real.next_power_of_two().max(2);
            let siblings = (depth - count.ilog2()) as usize;
            let fields = [plan.level(), index as u32, count as u32, depth - 1];
            let mut request = [0; 5 + HEADER];
            request[..4].copy_from_slice(&((1 + HEADER) as u32).to_be_bytes());
            request[4] = REQUEST;
            request[5..37].copy_from_slice(&root);
            let (slots, _) = request[37..].as_chunks_mut::<4>();
            for (dst, field) in slots.iter_mut().zip(fields) {
                dst.copy_from_slice(&field.to_be_bytes());
            }
            peer.0.write_all(&request).await?;
            loop {
                budget = budget
                    .checked_sub(1)
                    .ok_or_else(|| invalid("too many messages during hash exchange"))?;
                let frame = peer.frame(buffer).await?.ok_or(ErrorKind::UnexpectedEof)?;
                let [kind @ (HASHES | REJECT), body @ ..] = frame else {
                    continue;
                };
                let bytes = body
                    .strip_prefix(&request[5..])
                    .ok_or_else(|| invalid("unrequested v2 hash range"))?;
                if *kind == REJECT {
                    if !bytes.is_empty() {
                        return Err(invalid("malformed hash rejection"));
                    }
                    return Err(io::Error::new(ErrorKind::NotFound, "v2 hashes rejected"));
                }
                if bytes.len() != (count + siblings) * 32 {
                    return Err(invalid("incorrect v2 hash response length"));
                }
                let (hashes, _) = bytes.as_chunks::<32>();
                let (hashes, proof) = hashes.split_at(count);
                plan.check_range(root, index, real, hashes, proof)?;
                layer.extend_from_slice(&bytes[..real * 32]);
                break;
            }
        }
        layers.insert(root, layer);
    }
    plan.finish(&layers)
}
