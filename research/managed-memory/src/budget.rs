// SPDX-License-Identifier: Apache-2.0
//! Reference implementation for the exact-grant model. All payloads have one
//! private permit. There is no raw allocator or infallible grow interface.
use std::alloc::Layout;
use std::sync::{Arc, Mutex, MutexGuard};

use arrow_buffer::{Buffer, MutableBuffer, alloc::ALIGNMENT};
use bytes::Bytes;

/// This backend requests whole alignment units, including for short outputs.
pub const UNIT: usize = ALIGNMENT;

/// Admission failures are ordinary results. Only Backend means that an
/// allocation was attempted. Limit refusals never call the allocator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Denied {
    /// Unrepresentable byte count or layout.
    Size,
    /// The query cannot draw this many more bytes.
    Query,
    /// The node cannot draw this many more bytes.
    Node,
    /// The one-shot execution is no longer open.
    Closed,
    /// The fixed-share experiment allows a single level of delegation.
    NestedGrant,
    /// Injected or real backing allocation error after authorization.
    Backend,
}

#[derive(Default, Debug)]
struct Account {
    max: usize,
    held: usize,
    closed: bool,
}

#[derive(Debug)]
struct Ledger {
    cap: usize,
    slots: Box<[Account]>,
    totals: Stats,
    // A delegated ledger has one slot. Only child -> parent locks are taken.
    parent: Option<Permit>,
}

/// A consistent snapshot at one critical section. Live counts published blocks.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stats {
    /// Bytes authorized for attempts, direct blocks, and delegated capacity combined.
    pub held: usize,
    /// Largest authorization total so far.
    pub peak: usize,
    /// Directly published bytes, including finalizers still running. A delegated
    /// worker's live counter lives on its local ledger, not the root.
    pub live: usize,
    /// Largest published block total.
    pub live_peak: usize,
    /// Successful authorizations, including zero-size requests and grants.
    pub admitted: usize,
}

impl Ledger {
    fn new(cap: usize, limits: &[usize]) -> Self {
        Self {
            cap,
            slots: limits
                .iter()
                .map(|&max| Account {
                    max,
                    ..Default::default()
                })
                .collect(),
            totals: Stats::default(),
            parent: None,
        }
    }
    fn authorize(&mut self, q: usize, bytes: usize) -> Result<(), Denied> {
        let slot = &mut self.slots[q];
        if slot.closed {
            return Err(Denied::Closed);
        }
        if bytes > slot.max - slot.held {
            return Err(Denied::Query);
        }
        let t = &mut self.totals;
        if bytes > self.cap - t.held {
            return Err(Denied::Node);
        }
        slot.held += bytes;
        t.held += bytes;
        t.peak = t.peak.max(t.held);
        t.admitted = t.admitted.saturating_add(1);
        Ok(())
    }
    fn publish(&mut self, q: usize, bytes: usize) -> Result<(), Denied> {
        if self.slots[q].closed {
            return Err(Denied::Closed);
        }
        self.totals.live += bytes;
        self.totals.live_peak = self.totals.live_peak.max(self.totals.live);
        Ok(())
    }
    fn release(&mut self, q: usize, bytes: usize, published: bool) {
        self.slots[q].held -= bytes;
        self.totals.held -= bytes;
        if published {
            self.totals.live -= bytes;
        }
        if self.slots[q].closed {
            self.return_idle();
        }
    }
    fn close(&mut self, q: usize) {
        self.slots[q].closed = true;
        self.return_idle();
    }
    fn return_idle(&mut self) {
        // Workers cannot delegate, and the parent never locks a worker.
        // After retirement every remaining byte is in flight or owned.
        if let Some(grant) = &mut self.parent {
            let idle = grant.size - self.totals.held;
            grant.size -= idle;
            if idle != 0 {
                grant.heap.node.lock().release(grant.heap.q, idle, false);
            }
        }
    }
}

/// A fixed set of query accounts. Setup metadata is outside the payload budget.
/// The only way to create handles is to start the whole set once.
#[derive(Clone, Debug)]
pub struct Node(Arc<Mutex<Ledger>>);

impl Node {
    /// Establish the root and all query limits before the first grant.
    pub fn start(cap: usize, limits: &[usize]) -> (Self, Vec<Run>) {
        let node = Self(Arc::new(Mutex::new(Ledger::new(cap, limits))));
        let runs = (0..limits.len())
            .map(|q| {
                Run(Heap {
                    node: node.clone(),
                    q,
                })
            })
            .collect();
        (node, runs)
    }
    fn lock(&self) -> MutexGuard<'_, Ledger> {
        // No fallible operations, callbacks or user destructors under this lock.
        self.0.lock().unwrap()
    }
    /// Read all root counters together.
    pub fn stats(&self) -> Stats {
        self.lock().totals
    }
}

/// The root execution guard. Drop retires the query even if producers survive.
#[derive(Debug)]
pub struct Run(Heap);
impl Run {
    /// A non-owning capability with respect to execution lifetime. Cloning it
    /// keeps the ledger, but cannot keep the query open.
    pub fn heap(&self) -> Heap {
        self.0.clone()
    }

    /// Delegate fixed grants to independently cancellable workers. Admission is
    /// all-or-nothing. The original heap closes and the returned guards own the
    /// execution. Active workers cannot borrow unused bytes from a sibling.
    pub fn partition(self, shares: &[usize]) -> Result<Vec<Run>, Denied> {
        let total = shares
            .iter()
            .try_fold(0usize, |n, &share| n.checked_add(share))
            .ok_or(Denied::Size)?;
        let heap = self.heap();
        {
            let mut root = heap.node.lock();
            if root.parent.is_some() {
                return Err(Denied::NestedGrant);
            }
            root.authorize(heap.q, total)?;
            root.close(heap.q);
        }
        let mut balance = Permit {
            heap,
            size: total,
            published: false,
        };
        let mut workers = Vec::with_capacity(shares.len());
        for &size in shares {
            let mut local = Ledger::new(size, &[size]);
            let heap = balance.heap.clone();
            balance.size -= size;
            local.parent = Some(Permit {
                heap,
                size,
                published: false,
            });
            workers.push(Run(Heap {
                node: Node(Arc::new(Mutex::new(local))),
                q: 0,
            }));
        }
        Ok(workers)
    }
}
impl Drop for Run {
    fn drop(&mut self) {
        self.0.node.lock().close(self.0.q);
    }
}

/// An explicit query allocation context, safe to move between tasks.
#[derive(Clone, Debug)]
pub struct Heap {
    node: Node,
    q: usize,
}
impl Heap {
    pub(crate) fn local_peak(&self) -> usize {
        self.node.stats().peak
    }

    /// Includes allocation attempts that have passed admission.
    pub fn held(&self) -> usize {
        self.node.lock().slots[self.q].held
    }

    /// Cooperative stop check for already funded work.
    pub fn check_open(&self) -> Result<(), Denied> {
        if self.node.lock().slots[self.q].closed {
            Err(Denied::Closed)
        } else {
            Ok(())
        }
    }

    /// Allocate exactly one padded, zero-filled block. No waiting for memory.
    pub fn block(&self, len: usize) -> Result<Block, Denied> {
        self.with_backend(len, |size| {
            MutableBuffer::try_from_len_zeroed(size).map_err(|_| Denied::Backend)
        })
    }

    // Private injection point for fault and cancellation tests. The real
    // backend uses one Layout(size, ALIGNMENT) in pinned arrow-buffer 60.1.0.
    fn with_backend(
        &self,
        len: usize,
        backend: impl FnOnce(usize) -> Result<MutableBuffer, Denied>,
    ) -> Result<Block, Denied> {
        let size = len.checked_next_multiple_of(UNIT).ok_or(Denied::Size)?;
        Layout::from_size_align(size, UNIT).map_err(|_| Denied::Size)?;
        let heap = self.clone();
        heap.node.lock().authorize(heap.q, size)?;
        let mut permit = Permit {
            heap,
            size,
            published: false,
        };
        let data = backend(size)?;
        debug_assert_eq!(data.capacity(), size);
        self.node.lock().publish(self.q, size)?;
        permit.published = true;
        Ok(Block { data, permit, len })
    }
}

#[derive(Debug)]
struct Permit {
    heap: Heap,
    size: usize,
    published: bool,
}
impl Drop for Permit {
    fn drop(&mut self) {
        self.heap
            .node
            .lock()
            .release(self.heap.q, self.size, self.published);
    }
}

/// Fixed-capacity storage. Field drop order frees the backing before returning
/// the permit. No caller can detach it or grow the underlying MutableBuffer.
#[derive(Debug)]
pub struct Block {
    data: MutableBuffer,
    permit: Permit,
    len: usize,
}
impl Block {
    /// Full charge, including unused padding.
    pub fn charge(&self) -> usize {
        self.permit.size
    }

    /// Replacement may shrink or grow. Old bytes survive every refusal.
    pub fn try_replace(&mut self, new_len: usize) -> Result<(), Denied> {
        let mut next = self.permit.heap.block(new_len)?;
        let n = self.len.min(new_len);
        next.as_mut()[..n].copy_from_slice(&self.as_ref()[..n]);
        *self = next;
        Ok(())
    }

    pub(crate) fn words_mut(&mut self) -> &mut [i64] {
        &mut self.data.typed_data_mut::<i64>()[..self.len / 8]
    }
    pub(crate) fn words(&self) -> &[i64] {
        &self.data.typed_data::<i64>()[..self.len / 8]
    }
    pub(crate) fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
    }
    /// Share the backing owner with bytes and Arrow. No wrapper token can
    /// be lost when a consumer extracts an Arrow column.
    pub fn freeze(self) -> Buffer {
        Buffer::from(Bytes::from_owner(self))
    }
}
impl AsRef<[u8]> for Block {
    fn as_ref(&self) -> &[u8] {
        &self.data.as_slice()[..self.len]
    }
}
impl AsMut<[u8]> for Block {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.data.as_slice_mut()[..self.len]
    }
}

#[cfg(test)]
mod tests;
