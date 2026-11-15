// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Capacity ledger: node root → query grant → local lease.
//!
//! Charges lock lease → query. Pressure reclamation only try-locks leases,
//! while query retirement releases registry locks before waiting for a lease.
//! No ledger lock is held while calling the allocation backend.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use datafusion_common::managed_memory::{
    AllocationLedger, Denial, LedgerAllocator, ManagedBackend,
};
use parking_lot::Mutex;

use crate::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

/// Node-wide root of the managed ledger.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug)]
pub struct NodeMemoryManager {
    pub(super) inner: Arc<RootInner>,
}

#[derive(Debug)]
pub(super) struct RootInner {
    cap: usize,
    /// Sum of all query grants. Never exceeds `cap`.
    reserved: AtomicUsize,
    /// Sum of all live allocation charges. Never exceeds `reserved`.
    charged: AtomicUsize,
    backend: Arc<dyn ManagedBackend>,
    pool: Arc<dyn MemoryPool>,
    budget: MemoryReservation,
    queries: Mutex<Vec<Weak<QueryInner>>>,
    next_query_id: AtomicU64,
}

impl NodeMemoryManager {
    /// Uses `pool` as the shared budget for managed grants and legacy reservations.
    pub fn new(pool: Arc<dyn MemoryPool>, backend: Arc<dyn ManagedBackend>) -> Self {
        let cap = match pool.memory_limit() {
            MemoryLimit::Finite(cap) => cap,
            MemoryLimit::Infinite | MemoryLimit::Unknown => usize::MAX,
        };
        let budget = MemoryConsumer::new("ManagedMemory").register(&pool);
        Self {
            inner: Arc::new(RootInner {
                cap,
                reserved: AtomicUsize::new(0),
                charged: AtomicUsize::new(0),
                backend,
                pool,
                budget,
                queries: Mutex::new(Vec::new()),
                next_query_id: AtomicU64::new(0),
            }),
        }
    }

    /// Returns the parent pool's advertised limit, or `usize::MAX` if unspecified.
    pub fn cap(&self) -> usize {
        self.inner.cap()
    }

    /// Returns capacity held by managed grants, excluding legacy reservations.
    pub fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    pub fn charged(&self) -> usize {
        self.inner.charged()
    }

    /// Registers a query whose grant may never exceed `max` bytes.
    pub fn register_query(&self, max: usize) -> QueryMemoryContext {
        let inner = Arc::new(QueryInner {
            id: self.inner.next_query_id.fetch_add(1, Ordering::Relaxed),
            max,
            root: Arc::clone(&self.inner),
            state: Mutex::new(QueryState::default()),
            retiring: AtomicBool::new(false),
            retirement: Mutex::new(()),
            leases: Mutex::new(Vec::new()),
        });
        let mut queries = self.inner.queries.lock();
        if queries.len() == queries.capacity() {
            queries.retain(|query| query.strong_count() != 0);
        }
        queries.push(Arc::downgrade(&inner));
        QueryMemoryContext { inner }
    }
}

impl RootInner {
    pub(super) fn cap(&self) -> usize {
        self.cap
    }

    pub(super) fn reserved(&self) -> usize {
        self.reserved.load(Ordering::SeqCst)
    }

    pub(super) fn charged(&self) -> usize {
        self.charged.load(Ordering::SeqCst)
    }

    pub(super) fn pool(&self) -> &Arc<dyn MemoryPool> {
        &self.pool
    }

    pub(super) fn reclaim_idle(&self) {
        let live = {
            let mut queries = self.queries.lock();
            queries.retain(|query| query.strong_count() != 0);
            queries.iter().filter_map(Weak::upgrade).collect::<Vec<_>>()
        };
        for query in live {
            query.reclaim_idle();
        }
    }

    fn try_reserve(&self, query_id: u64, requested: usize) -> Result<(), Denial> {
        self.budget
            .try_grow(requested)
            .map_err(|_| Denial::PoolCapacityUnavailable {
                query_id,
                requested,
                reserved: self.pool.reserved(),
                cap: self.cap,
            })?;
        self.reserved.fetch_add(requested, Ordering::SeqCst);
        Ok(())
    }

    fn release(&self, bytes: usize) {
        self.reserved
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |reserved| {
                reserved.checked_sub(bytes)
            })
            .unwrap_or_else(|reserved| {
                panic!("root released {bytes} bytes but only {reserved} are reserved")
            });
        self.budget.shrink(bytes);
    }
}

/// A query's share of the node root.
///
/// Dropping it retires every lease and immediately returns idle capacity.
/// Capacity backing allocations returns only after those allocations are freed.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug)]
pub struct QueryMemoryContext {
    inner: Arc<QueryInner>,
}

#[derive(Debug)]
struct QueryInner {
    id: u64,
    max: usize,
    root: Arc<RootInner>,
    state: Mutex<QueryState>,
    retiring: AtomicBool,
    /// Serializes retirees so each returns only after idle grants are released.
    retirement: Mutex<()>,
    leases: Mutex<Vec<Weak<LeaseInner>>>,
}

#[derive(Debug, Default)]
struct QueryState {
    /// Bytes this query holds from the root; equals the sum of its leases' capacity.
    granted: usize,
}

impl QueryMemoryContext {
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    pub fn granted(&self) -> usize {
        self.inner.state.lock().granted
    }

    pub(super) fn root(&self) -> &Arc<RootInner> {
        &self.inner.root
    }

    /// Creates a lease that grows from this query in steps of at least
    /// `quantum` bytes, so most allocations touch only the lease.
    pub fn new_lease(&self, quantum: usize) -> LocalLease {
        let inner = Arc::new(LeaseInner {
            backend: Arc::clone(&self.inner.root.backend),
            query: Arc::clone(&self.inner),
            quantum,
            state: Mutex::new(LeaseState::default()),
        });
        let mut leases = self.inner.leases.lock();
        if !self.inner.retiring.load(Ordering::Acquire) {
            if leases.len() == leases.capacity() {
                leases.retain(|lease| lease.strong_count() != 0);
            }
            leases.push(Arc::downgrade(&inner));
        }
        LocalLease { inner }
    }

    pub(super) fn retire(&self) {
        let _retirement = self.inner.retirement.lock();
        {
            let _state = self.inner.state.lock();
            if self.inner.retiring.swap(true, Ordering::AcqRel) {
                return;
            }
        }
        let leases = std::mem::take(&mut *self.inner.leases.lock());
        for lease in leases {
            if let Some(lease) = lease.upgrade() {
                lease.retire();
            }
        }
    }
}

impl Drop for QueryMemoryContext {
    fn drop(&mut self) {
        self.retire();
    }
}

impl QueryInner {
    fn try_acquire(&self, requested: usize) -> Result<(), Denial> {
        let mut state = self.state.lock();
        if self.retiring.load(Ordering::Acquire) {
            return Err(Denial::QueryRetiring {
                query_id: self.id,
                requested,
            });
        }
        let granted = state
            .granted
            .checked_add(requested)
            .ok_or(Denial::SizeOverflow)?;
        if granted > self.max {
            return Err(Denial::QueryLimitExceeded {
                query_id: self.id,
                requested,
                granted: state.granted,
                max: self.max,
            });
        }
        self.root.try_reserve(self.id, requested)?;
        state.granted = granted;
        Ok(())
    }

    fn release(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut state = self.state.lock();
        state.granted = state.granted.checked_sub(bytes).unwrap_or_else(|| {
            panic!(
                "query {} released {bytes} bytes but only {} are granted",
                self.id, state.granted
            )
        });
        self.root.release(bytes);
    }

    fn reclaim_idle(&self) {
        self.leases.lock().retain(|lease| {
            let Some(lease) = lease.upgrade() else {
                return false;
            };
            if let Some(mut state) = lease.state.try_lock() {
                lease.release_idle_locked(&mut state);
            }
            true
        });
    }
}

impl Drop for QueryInner {
    fn drop(&mut self) {
        debug_assert_eq!(
            self.state.get_mut().granted,
            0,
            "query {} dropped while holding a grant",
            self.id
        );
    }
}

/// Capacity one execution partition draws from its query.
///
/// Allocations made through [`Self::allocator`] keep the lease's shared state
/// alive, so dropping this handle only returns idle capacity; capacity still
/// backing allocations returns as each one is freed.
///
/// Idle capacity may be reclaimed by another query or a legacy reservation
/// under pressure; live and in-flight allocations are never reclaimed.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug)]
pub struct LocalLease {
    inner: Arc<LeaseInner>,
}

#[derive(Debug)]
struct LeaseInner {
    query: Arc<QueryInner>,
    backend: Arc<dyn ManagedBackend>,
    quantum: usize,
    state: Mutex<LeaseState>,
}

#[derive(Debug, Default)]
struct LeaseState {
    capacity: usize,
    used: usize,
    /// Set when the handle or query retires; freed charges then return immediately.
    retiring: bool,
}

impl LocalLease {
    pub fn allocator(&self) -> LedgerAllocator {
        LedgerAllocator::new(Arc::clone(&self.inner) as Arc<dyn AllocationLedger>)
    }

    pub fn capacity(&self) -> usize {
        self.inner.state.lock().capacity
    }

    pub fn used(&self) -> usize {
        self.inner.state.lock().used
    }

    /// Returns idle capacity to the query, returning the number of bytes released.
    pub fn release_unused(&self) -> usize {
        self.inner.release_idle()
    }
}

impl Drop for LocalLease {
    fn drop(&mut self) {
        self.inner.retire();
    }
}

// SAFETY: `backend` is set at construction and never replaced.
unsafe impl AllocationLedger for LeaseInner {
    fn backend(&self) -> &dyn ManagedBackend {
        self.backend.as_ref()
    }

    /// Charges `bytes`, growing the lease from its query if needed.
    fn try_charge(&self, bytes: usize) -> Result<usize, Denial> {
        let mut state = self.state.lock();
        self.try_charge_locked(&mut state, bytes)
    }

    fn rollback(&self, bytes: usize, grown: usize) {
        let mut state = self.state.lock();
        self.uncharge_locked(&mut state, bytes);
        // Another allocation may have used part of `grown` meanwhile.
        let release = if state.retiring || self.query.retiring.load(Ordering::Acquire) {
            state.capacity - state.used
        } else {
            grown.min(state.capacity - state.used)
        };
        state.capacity -= release;
        self.query.release(release);
    }

    fn uncharge(&self, bytes: usize) {
        let mut state = self.state.lock();
        self.uncharge_locked(&mut state, bytes);
        if state.retiring || self.query.retiring.load(Ordering::Acquire) {
            self.release_idle_locked(&mut state);
        }
    }
}

impl LeaseInner {
    fn try_charge_locked(
        &self,
        state: &mut LeaseState,
        bytes: usize,
    ) -> Result<usize, Denial> {
        if self.query.retiring.load(Ordering::Acquire) {
            return Err(Denial::QueryRetiring {
                query_id: self.query.id,
                requested: bytes,
            });
        }
        let used = state.used.checked_add(bytes).ok_or(Denial::SizeOverflow)?;
        let mut grown = 0;
        if used > state.capacity {
            let deficit = used - state.capacity;
            let preferred = if state.retiring {
                deficit
            } else {
                deficit.max(self.quantum)
            };
            let acquired = match self.query.try_acquire(preferred) {
                Ok(()) => Ok(preferred),
                Err(_) if preferred > deficit => {
                    self.query.try_acquire(deficit).map(|()| deficit)
                }
                Err(denial) => Err(denial),
            };
            grown = match acquired {
                Ok(grown) => grown,
                // Only this query's idle capacity counts toward its own limit, so
                // a query-limit refusal must not take capacity from other queries.
                Err(Denial::QueryLimitExceeded { .. }) if deficit <= self.query.max => {
                    self.query.reclaim_idle();
                    self.query.try_acquire(deficit)?;
                    deficit
                }
                Err(Denial::PoolCapacityUnavailable { .. })
                    if deficit <= self.query.max =>
                {
                    self.query.root.reclaim_idle();
                    self.query.try_acquire(deficit)?;
                    deficit
                }
                Err(denial) => return Err(denial),
            };
            state.capacity += grown;
        }
        state.used = used;
        self.query.root.charged.fetch_add(bytes, Ordering::SeqCst);
        Ok(grown)
    }

    fn uncharge_locked(&self, state: &mut LeaseState, bytes: usize) {
        state.used = state.used.checked_sub(bytes).unwrap_or_else(|| {
            panic!(
                "lease uncharged {bytes} bytes but only {} are used",
                state.used
            )
        });
        self.query.root.charged.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn release_idle(&self) -> usize {
        let mut state = self.state.lock();
        self.release_idle_locked(&mut state)
    }

    fn release_idle_locked(&self, state: &mut LeaseState) -> usize {
        let idle = state.capacity - state.used;
        state.capacity -= idle;
        self.query.release(idle);
        idle
    }

    fn retire(&self) {
        let mut state = self.state.lock();
        state.retiring = true;
        self.release_idle_locked(&mut state);
    }
}

impl Drop for LeaseInner {
    fn drop(&mut self) {
        let state = self.state.get_mut();
        debug_assert_eq!(state.used, 0, "lease dropped with live allocations");
        self.query.release(state.capacity);
    }
}
