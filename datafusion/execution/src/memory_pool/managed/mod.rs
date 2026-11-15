// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Capacity ledger for allocation-owned memory accounting: capacity is
//! charged before a backing allocation exists and returned only after it is
//! deallocated.
//!
//! ```text
//! NodeMemoryManager        grants backed by the node's shared MemoryPool
//!   └─ QueryMemoryContext  managed-state hard maximum; grant drawn from the pool
//!        └─ LocalLease     per-partition capacity drawn from the query
//!             └─ LedgerAllocator  std::alloc::Allocator charging the lease
//!                  └─ ManagedVec<T>  Vec<T, LedgerAllocator>, fallible growth only
//! ```
//!
//! The allocation side ([`LedgerAllocator`], [`ManagedVec`]) lives in
//! [`datafusion_common::managed_memory`] so crates below this one can allocate
//! through it.
//!
//! Managed grants are backed by one reservation in the node's canonical
//! [`MemoryPool`](super::MemoryPool). Legacy reservations and managed grants
//! therefore compete for the same budget, without charging managed bytes again
//! in each operator's reservation. Query maxima limit managed grants; the
//! parent pool's policy governs total tracked memory.
//!
//! Use [`NodeMemoryManager::memory_pool`] for runtimes sharing that node.
//! Enabling managed memory on a [`TaskContext`](crate::TaskContext) also selects
//! that canonical pool, regardless of builder order. The pool's existing
//! infallible `grow` remains an explicit escape from fallible admission limits.
//!
//! Session-level opt-in uses
//! [`SessionConfig::with_managed_memory`](crate::config::SessionConfig::with_managed_memory).
//! The configuration holds a node and policy, not a live query: every new task
//! context registers an independent query. Operators and partitions share that
//! task context for one execution, including scalar subqueries.
//!
//! DataFrame execution owns a [`QueryMemoryExecution`] until its root output
//! streams finish or are dropped. A partition finishing does not retire other
//! output partitions. Errors retire the query immediately; EOF or cancellation
//! retires it when the last root stream closes, even if a source or background
//! task still holds the task context. Returned buffers remain charged until
//! their last clone or slice is freed.
//!
//! A lease caches idle capacity, but managed or legacy admission pressure
//! reclaims available idle grants before refusing a request. Allocations already
//! in flight count as used and cannot be reclaimed.
//!
//! Every allocation keeps its lease, query and root alive. Dropping the query
//! retires its leases and immediately returns idle capacity. Existing blocks
//! remain charged until the backend frees them; subsequent allocation attempts
//! fail even if a lease handle remains alive.
//!
//! # Public Only for Internal Use:
//!
//! This is not a public API and is for internal use only; see [API policy] for details.
//!
//! [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
//! [`LedgerAllocator`]: datafusion_common::managed_memory::LedgerAllocator
//! [`ManagedVec`]: datafusion_common::managed_memory::ManagedVec

mod ledger;
mod pool;
mod stream;

#[cfg(test)]
mod audit;
#[cfg(test)]
mod tests;

pub use ledger::{LocalLease, NodeMemoryManager, QueryMemoryContext};
pub use stream::QueryMemoryExecution;
