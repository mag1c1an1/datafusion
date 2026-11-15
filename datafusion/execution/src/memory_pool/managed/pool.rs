// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! [`MemoryPool`] view of the managed ledger.
//!
//! The managed ledger and the node's canonical [`MemoryPool`] share one
//! budget: the root holds a single managed-grant [`MemoryReservation`] in the
//! canonical pool, and every query grant is drawn from that reservation. This
//! module exposes that canonical pool through a [`MemoryPool`] so operators
//! configured with a `QueryMemoryContext` charge the same budget as every
//! other consumer on the node.
//!
//! The adapter owns no accounting of its own. Registration, growth, shrinking,
//! and reporting all forward to the canonical pool, so wrapping the same root
//! more than once can never charge the budget twice. The one addition is
//! fallible admission: when the canonical pool refuses a [`MemoryPool::try_grow`]
//! with [`DataFusionError::ResourcesExhausted`], idle managed lease capacity is
//! returned to the pool and the request is retried once.
//!
//! [`MemoryPool::grow`] keeps its infallible contract and may exceed the pool's
//! limit, exactly as it does on any other [`MemoryPool`] implementation.
//! Operators that can spill must use [`MemoryPool::try_grow`] so that admission
//! failure is reported and idle capacity can be reclaimed first.
//!
//! # Public Only for Internal Use:
//!
//! This is not a public API and is for internal use only; see [API policy] for details.
//!
//! [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
//! [`MemoryReservation`]: crate::memory_pool::MemoryReservation

use std::fmt::{self, Formatter};
use std::sync::Arc;

use datafusion_common::{DataFusionError, Result};

use super::ledger::{NodeMemoryManager, QueryMemoryContext, RootInner};
use crate::memory_pool::{MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation};

/// A [`MemoryPool`] that charges the managed ledger's canonical parent pool.
///
/// Every method forwards to the canonical pool; the adapter only exists so a
/// query's [`TaskContext`](crate::TaskContext) can reach the ledger to reclaim
/// idle leases when the pool is under pressure.
#[derive(Debug)]
struct ManagedMemoryPool {
    root: Arc<RootInner>,
}

impl ManagedMemoryPool {
    fn new(root: Arc<RootInner>) -> Self {
        Self { root }
    }
}

impl MemoryPool for ManagedMemoryPool {
    fn name(&self) -> &str {
        self.root.pool().name()
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.root.pool().register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.root.pool().unregister(consumer);
    }

    /// Infallibly grow the reservation in the canonical pool.
    ///
    /// This preserves [`MemoryPool::grow`]'s contract and may exceed the
    /// pool's limit; fallible admission is only available through
    /// [`MemoryPool::try_grow`].
    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        self.root.pool().grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.root.pool().shrink(reservation, shrink);
    }

    /// Try to grow the reservation, reclaiming idle managed capacity on
    /// pressure.
    ///
    /// When the canonical pool reports [`DataFusionError::ResourcesExhausted`],
    /// available idle lease capacity is returned to the pool and the request
    /// is retried once. Busy leases are skipped to avoid lock-order cycles;
    /// the caller must spill or error if the retry also fails.
    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        match self.root.pool().try_grow(reservation, additional) {
            Err(DataFusionError::ResourcesExhausted(_)) => {
                self.root.reclaim_idle();
                self.root.pool().try_grow(reservation, additional)
            }
            result => result,
        }
    }

    fn reserved(&self) -> usize {
        self.root.pool().reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.root.pool().memory_limit()
    }
}

impl fmt::Display for ManagedMemoryPool {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        // Keep pool names in error messages identical to the canonical pool.
        fmt::Display::fmt(&**self.root.pool(), f)
    }
}

impl NodeMemoryManager {
    /// Returns a [`MemoryPool`] view that charges this node's canonical pool.
    ///
    /// Operators configured with a `QueryMemoryContext` from this node should
    /// be given a runtime built with the returned pool, so legacy and managed
    /// accounting share one budget.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    #[doc(hidden)]
    pub fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        Arc::new(ManagedMemoryPool::new(Arc::clone(&self.inner)))
    }
}

impl QueryMemoryContext {
    /// Returns this query's [`MemoryPool`] view of the node's canonical pool.
    ///
    /// # Public Only for Internal Use:
    ///
    /// This is not a public API and is for internal use only; see [API policy] for details.
    ///
    /// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
    pub(crate) fn memory_pool(&self) -> Arc<dyn MemoryPool> {
        Arc::new(ManagedMemoryPool::new(Arc::clone(self.root())))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion_common::DataFusionError;
    use datafusion_common::managed_memory::{GlobalBackend, ManagedBackend, ManagedVec};

    use super::*;
    use crate::TaskContext;
    use crate::memory_pool::GreedyMemoryPool;
    use crate::runtime_env::RuntimeEnvBuilder;

    fn node_with_pool(limit: usize) -> (Arc<dyn MemoryPool>, NodeMemoryManager) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let backend: Arc<dyn ManagedBackend> = Arc::new(GlobalBackend);
        let node = NodeMemoryManager::new(Arc::clone(&pool), backend);
        (pool, node)
    }

    fn managed_reservation(query: &QueryMemoryContext) -> ManagedVec<u8> {
        ManagedVec::new_in(query.new_lease(0).allocator())
    }

    #[test]
    fn legacy_reservation_refuses_managed_and_is_reusable_after_release() {
        let (pool, node) = node_with_pool(4096);
        // Query admission is not the bottleneck here; the shared pool is.
        let query = node.register_query(usize::MAX);
        let mut managed = managed_reservation(&query);

        let legacy = MemoryConsumer::new("legacy").register(&query.memory_pool());
        legacy.try_grow(3000).unwrap();

        let err = managed.try_reserve_exact(2048).unwrap_err();
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "{err}"
        );
        assert_eq!(node.charged(), 0);
        assert_eq!(query.granted(), 0);

        // Freeing the legacy reservation returns the budget to the pool, so
        // the managed request can now be satisfied.
        drop(legacy);
        assert_eq!(pool.reserved(), 0);
        managed.try_reserve_exact(2048).unwrap();
        assert_eq!(node.charged(), 2048);
        assert_eq!(query.granted(), node.reserved());
        assert_eq!(pool.reserved(), node.reserved());
    }

    #[test]
    fn managed_reservation_refuses_legacy() {
        let (pool, node) = node_with_pool(4096);
        let query = node.register_query(usize::MAX);
        let mut managed = managed_reservation(&query);
        managed.try_reserve_exact(3000).unwrap();
        assert_eq!(pool.reserved(), 3000);

        let legacy = MemoryConsumer::new("legacy").register(&node.memory_pool());
        let err = legacy.try_grow(2048).unwrap_err();
        assert!(
            matches!(err, DataFusionError::ResourcesExhausted(_)),
            "{err}"
        );
        assert_eq!(legacy.size(), 0);
        // There is no idle managed capacity to reclaim: all of it is live.
        assert_eq!(pool.reserved(), 3000);

        drop(managed);
        assert_eq!(node.charged(), 0);
        // The lease is gone, so its idle capacity has returned to the pool.
        legacy.try_grow(2048).unwrap();
        assert_eq!(pool.reserved(), 2048);
        drop(legacy);
        assert_eq!(pool.reserved(), node.reserved());
    }

    #[test]
    fn legacy_pressure_reclaims_idle_managed_lease_capacity() {
        let (pool, node) = node_with_pool(4096);
        let query = node.register_query(usize::MAX);
        let lease = query.new_lease(1024);
        let mut managed = ManagedVec::<u8>::new_in(lease.allocator());

        managed.try_reserve_exact(100).unwrap();
        assert_eq!(pool.reserved(), 1024);

        let legacy = MemoryConsumer::new("legacy").register(&query.memory_pool());
        legacy.try_grow(3072).unwrap();
        assert_eq!(pool.reserved(), 4096);

        // The allocation is gone but its lease still holds 1024 idle bytes,
        // so this request only succeeds if the adapter reclaims them.
        drop(managed);
        assert_eq!(lease.capacity(), 1024);
        legacy.try_grow(1024).unwrap();

        assert_eq!(legacy.size(), 4096);
        assert_eq!(pool.reserved(), 4096);
        assert_eq!(lease.capacity(), 0);
        assert_eq!(node.reserved(), 0);
        assert_eq!(query.granted(), 0);

        drop(legacy);
        assert_eq!(pool.reserved(), 0);
    }

    #[test]
    fn task_context_uses_query_budget_regardless_of_builder_order() -> Result<()> {
        let (canonical, node) = node_with_pool(4096);
        let query = Arc::new(node.register_query(4096));
        let other: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(Arc::clone(&other))
                .build()?,
        );

        // `with_runtime` before `with_query_memory`.
        let context = TaskContext::default()
            .with_runtime(Arc::clone(&runtime))
            .with_query_memory(Arc::clone(&query));
        // 2048 fits the canonical pool but not the configured runtime pool.
        let reservation = MemoryConsumer::new("context").register(context.memory_pool());
        reservation.try_grow(2048).unwrap();
        assert_eq!(canonical.reserved(), 2048);
        assert_eq!(other.reserved(), 0);
        drop(reservation);

        // `with_query_memory` before `with_runtime`.
        let context = TaskContext::default()
            .with_query_memory(Arc::clone(&query))
            .with_runtime(runtime);
        let reservation = MemoryConsumer::new("context").register(context.memory_pool());
        reservation.try_grow(2048).unwrap();
        assert_eq!(canonical.reserved(), 2048);
        assert_eq!(other.reserved(), 0);
        assert!(matches!(
            context.memory_pool().memory_limit(),
            MemoryLimit::Finite(4096)
        ));
        drop(reservation);
        drop(query);
        assert_eq!(canonical.reserved(), 0);
        Ok(())
    }
}
