//! Both receive paths borrow storage only after decoding the full frame.
//! The existing semaphore covers every payload until its final drop.
use super::{Arc, BLOCK_SIZE, MemoryBudget, Mutex};
use std::fmt;
use tokio::sync::OwnedSemaphorePermit;

const MAX_IDLE: usize = 32;

#[derive(Default)]
pub(super) struct Spares {
    buffers: Vec<Vec<u8>>,
    #[cfg(test)]
    stats: BlockStats,
    #[cfg(test)]
    no_reuse: bool,
}

impl fmt::Debug for Spares {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Spares")
            .field("idle", &self.buffers.len())
            .finish()
    }
}

// Bytes must be recycled or freed before the permit wakes another receiver.
// This order also applies when a queue closes or a write fails.
pub(in crate::wire) struct Payload {
    bytes: Vec<u8>,
    spares: Option<Arc<Mutex<Spares>>>,
    _permit: Option<OwnedSemaphorePermit>,
}

impl fmt::Debug for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Payload")
            .field("len", &self.bytes.len())
            .finish()
    }
}

impl Payload {
    pub(in crate::wire) fn copy(
        data: &[u8],
        slot: Option<(&MemoryBudget, OwnedSemaphorePermit)>,
    ) -> Self {
        let Some((budget, permit)) = slot else {
            return Self {
                bytes: data.to_vec(),
                spares: None,
                _permit: None,
            };
        };
        debug_assert!(data.len() <= BLOCK_SIZE as usize);
        debug_assert!(Arc::ptr_eq(&budget.blocks, permit.semaphore()));
        // Always consult the shared stack. Falling back to allocation on
        // contention could exceed the limit with idle buffers still cached.
        let mut idle = budget.spares.lock().unwrap();
        let spare = idle.buffers.pop();
        #[cfg(test)]
        idle.stats.take(spare.is_some(), data.len());
        drop(idle);

        let mut bytes = spare.unwrap_or_else(|| Vec::with_capacity(BLOCK_SIZE as usize));
        bytes.extend_from_slice(data);
        Self {
            bytes,
            spares: Some(budget.spares.clone()),
            _permit: Some(permit),
        }
    }

    pub(in crate::wire) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    #[cfg(test)]
    pub(in crate::wire) fn for_test(bytes: Vec<u8>, permit: OwnedSemaphorePermit) -> Self {
        Self {
            bytes,
            spares: None,
            _permit: Some(permit),
        }
    }
}

impl Drop for Payload {
    fn drop(&mut self) {
        if let Some(spares) = &self.spares {
            let mut idle = spares.lock().unwrap();
            #[cfg(test)]
            {
                idle.stats.returned += 1;
                if idle.no_reuse {
                    return;
                }
            }
            if idle.buffers.len() < MAX_IDLE {
                self.bytes.clear();
                idle.buffers.push(std::mem::take(&mut self.bytes));
            }
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::wire) struct BlockStats {
    pub allocations: usize,
    pub reused: usize,
    pub copied_bytes: usize,
    pub returned: usize,
    pub idle: usize,
    pub peak: usize,
}

#[cfg(test)]
impl BlockStats {
    fn take(&mut self, reused: bool, bytes: usize) {
        self.allocations += usize::from(!reused);
        self.reused += usize::from(reused);
        self.copied_bytes += bytes;
        self.peak = self
            .peak
            .max(self.allocations + self.reused - self.returned);
    }
}

#[cfg(test)]
impl MemoryBudget {
    pub(in crate::wire) fn without_block_reuse() -> Self {
        let budget = Self::default();
        budget.spares.lock().unwrap().no_reuse = true;
        budget
    }

    pub(in crate::wire) fn block_stats(&self) -> BlockStats {
        let idle = self.spares.lock().unwrap();
        BlockStats {
            idle: idle.buffers.len(),
            ..idle.stats
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturating_a_shared_budget_keeps_only_a_bounded_idle_stack() {
        let budget = MemoryBudget::default();
        let other = budget.clone();
        let full = [7; BLOCK_SIZE as usize];
        let slots = budget.blocks.available_permits();
        assert_eq!(slots * full.len(), 4 * 1024 * 1024);
        for round in 0..2 {
            let mut busy = Vec::new();
            for job in 0..slots {
                let owner = if job % 2 == 0 { &budget } else { &other };
                let permit = owner.blocks.clone().try_acquire_owned().unwrap();
                busy.push(Payload::copy(&full, Some((owner, permit))));
                assert!(busy.len() + budget.block_stats().idle <= slots);
            }
            assert!(other.blocks.clone().try_acquire_owned().is_err());
            assert_eq!(budget.block_stats().idle, 0);
            drop(busy);
            let stats = budget.block_stats();
            assert_eq!(stats.idle, MAX_IDLE);
            assert_eq!(stats.peak, slots);
            assert_eq!(stats.reused, round * MAX_IDLE);
            assert_eq!(stats.returned, stats.allocations + stats.reused);
            assert_eq!(budget.blocks.available_permits(), slots);
        }
    }
}
