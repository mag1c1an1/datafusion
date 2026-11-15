// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Allocation interface for allocation-owned memory accounting: capacity is
//! charged to an [`AllocationLedger`] before a backing allocation exists and
//! uncharged only after the backend has freed it.
//!
//! The capacity policy (node root, query grants, local leases) lives in
//! `datafusion_execution::memory_pool::managed`; this module holds only what
//! code that allocates needs, so crates below `datafusion-execution` can
//! allocate through it.
//!
//! # Public Only for Internal Use:
//!
//! This is not a public API and is for internal use only; see [API policy] for details.
//!
//! [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis

mod allocator;
mod backend;
mod vec;

pub use allocator::{AllocationLedger, Denial, LedgerAllocator};
pub use backend::{GlobalBackend, ManagedBackend};
pub use vec::ManagedVec;
