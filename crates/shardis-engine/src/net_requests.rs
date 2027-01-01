//! Coalesce only requests that the picker has already assigned to this peer.
//! Keep control messages in order and return to the duplex writer regularly.
use super::{Block, Command, Geometry, Policy, Receipts, codec, invalid};
use std::io;
use tokio::sync::mpsc;

pub(super) const REQUEST_BATCH: usize = 16;
const CAPACITY: usize = REQUEST_BATCH * codec::REQUEST_SIZE;

pub(super) struct RequestBatch {
    bytes: [u8; CAPACITY],
    len: usize,
}

impl Default for RequestBatch {
    fn default() -> Self {
        Self {
            bytes: [0; CAPACITY],
            len: 0,
        }
    }
}

impl RequestBatch {
    pub(super) fn is_full(&self) -> bool {
        self.len == CAPACITY
    }

    pub(super) fn push(
        &mut self,
        block: Block,
        geometry: &Geometry,
        pending: Option<&mut Receipts>,
    ) -> io::Result<()> {
        if self.is_full() {
            return Err(invalid("request batch is full"));
        }
        geometry.validate_block(block)?;
        if let Some(receipts) = pending {
            receipts.sent(block)?;
        }
        let frame = codec::request(geometry.protocol().on_wire(block));
        let end = self.len + frame.len();
        self.bytes[self.len..end].copy_from_slice(&frame);
        self.len = end;
        Ok(())
    }

    pub(super) fn take(&mut self) -> &[u8] {
        &self.bytes[..std::mem::take(&mut self.len)]
    }

    // The channel has no peek. Return the first non-REQUEST to the writer
    // for the next command slot, even if the sender closed in the meantime.
    pub(super) fn ready(
        &mut self,
        first: Block,
        geometry: &Geometry,
        commands: &mut mpsc::Receiver<Command>,
        policy: &Policy,
    ) -> io::Result<Option<Command>> {
        let mut pending = geometry
            .requires_replies()
            .then(|| policy.pending.lock().unwrap());
        let mut block = first;
        loop {
            self.push(block, geometry, pending.as_deref_mut())?;
            if self.is_full() {
                return Ok(None);
            }
            match commands.try_recv() {
                Ok(Command::Request(next)) => block = next,
                Ok(control) => return Ok(Some(control)),
                Err(_) => return Ok(None),
            }
        }
    }
}

#[cfg(test)]
#[path = "net_request_tests.rs"]
mod tests;
