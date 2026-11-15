// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::{AllocError, Allocator, Layout};
use std::fmt::{self, Debug};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};

use super::backend::ManagedBackend;
use crate::DataFusionError;

/// Why a managed allocation was refused.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Denial {
    QueryLimitExceeded {
        query_id: u64,
        requested: usize,
        granted: usize,
        max: usize,
    },
    PoolCapacityUnavailable {
        query_id: u64,
        requested: usize,
        reserved: usize,
        cap: usize,
    },
    QueryRetiring {
        query_id: u64,
        requested: usize,
    },
    SizeOverflow,
    BackendAllocationFailed {
        requested: usize,
    },
}

impl fmt::Display for Denial {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueryLimitExceeded {
                query_id,
                requested,
                granted,
                max,
            } => write!(
                f,
                "query limit exceeded: query {query_id} requested {requested} bytes with {granted} of {max} bytes granted"
            ),
            Self::PoolCapacityUnavailable {
                query_id,
                requested,
                reserved,
                cap,
            } => write!(
                f,
                "pool capacity unavailable: query {query_id} requested {requested} bytes with {reserved} of {cap} bytes reserved"
            ),
            Self::QueryRetiring {
                query_id,
                requested,
            } => write!(
                f,
                "query {query_id} is retiring and cannot grow by {requested} bytes"
            ),
            Self::SizeOverflow => write!(f, "allocation size overflow"),
            Self::BackendAllocationFailed { requested } => {
                write!(f, "backend allocation failed for {requested} bytes")
            }
        }
    }
}

impl From<Denial> for DataFusionError {
    fn from(denial: Denial) -> Self {
        DataFusionError::ResourcesExhausted(denial.to_string())
    }
}

/// Capacity a [`LedgerAllocator`] charges before allocating.
///
/// # Safety
///
/// [`Self::backend`] must return the same backend for the ledger's whole
/// lifetime: blocks are freed through whatever it returns at deallocation.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
pub unsafe trait AllocationLedger: Send + Sync + Debug {
    fn backend(&self) -> &dyn ManagedBackend;

    /// Charges `bytes`, returning how much the ledger's capacity grew so a
    /// failed backend allocation can [`Self::rollback`] it.
    ///
    /// On failure the returned [`Denial`] states why; the [`LedgerAllocator`]
    /// that called this method records it for the caller.
    fn try_charge(&self, bytes: usize) -> Result<usize, Denial>;

    /// Undoes a [`Self::try_charge`] whose backend allocation failed.
    ///
    /// This only restores capacity. The [`LedgerAllocator`] that initiated the
    /// allocation records [`Denial::BackendAllocationFailed`] itself, because
    /// only it knows which caller must observe the failure.
    fn rollback(&self, bytes: usize, grown: usize);

    /// Releases the charge of an allocation the backend has already freed.
    fn uncharge(&self, bytes: usize);
}

/// [`Allocator`] that charges its [`AllocationLedger`] before asking the
/// backend for memory and uncharges only after the backend has freed it.
///
/// Growth and shrinking use the trait's default moving implementations: the
/// new block is fully charged while the old one is still live, so the overlap
/// is always covered and a refused grow leaves the old block untouched.
///
/// Backend overallocations are fully charged, but only the requested size is
/// exposed so every fitting deallocation layout matches the original request.
///
/// Every allocator instance keeps the reason for its own most recent refusal,
/// so concurrent refusals on allocators sharing a ledger cannot overwrite each
/// other's error. [`Clone`] shares the ledger but starts with an empty slot:
/// each [`ManagedVec`](super::ManagedVec) therefore owns its error state.
/// Reading the slot is crate-private; callers of the [`Allocator`] trait only
/// observe [`AllocError`].
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug)]
pub struct LedgerAllocator {
    ledger: Arc<dyn AllocationLedger>,
    /// Why this allocator most recently returned [`AllocError`]; never shared
    /// with clones so one allocation cannot overwrite another's reason.
    denial: Mutex<Option<Denial>>,
}

impl Clone for LedgerAllocator {
    fn clone(&self) -> Self {
        Self {
            ledger: Arc::clone(&self.ledger),
            denial: Mutex::new(None),
        }
    }
}

impl LedgerAllocator {
    pub fn new(ledger: Arc<dyn AllocationLedger>) -> Self {
        Self {
            ledger,
            denial: Mutex::new(None),
        }
    }

    pub fn ledger(&self) -> &dyn AllocationLedger {
        self.ledger.as_ref()
    }

    /// Clears the reason for the previous refusal, if any.
    pub(crate) fn clear_denial(&self) {
        *self.denial.lock().unwrap() = None;
    }

    /// Returns and clears this allocator's refusal reason.
    pub(crate) fn take_denial(&self) -> Option<Denial> {
        self.denial.lock().unwrap().take()
    }

    fn record_denial(&self, denial: Denial) {
        *self.denial.lock().unwrap() = Some(denial);
    }
}

// SAFETY: blocks come from the ledger's backend, which upholds
// `ManagedBackend`'s contract and, per `AllocationLedger`'s contract, never
// changes; every clone shares that ledger, so any clone may free a block
// allocated by another.
unsafe impl Allocator for LedgerAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let backend = self.ledger.backend();
        let Some(charge) = backend.charge(layout) else {
            self.record_denial(Denial::SizeOverflow);
            return Err(AllocError);
        };
        let grown = match self.ledger.try_charge(charge) {
            Ok(grown) => grown,
            Err(denial) => {
                self.record_denial(denial);
                return Err(AllocError);
            }
        };
        match backend.allocate(layout) {
            Ok(block) => Ok(NonNull::slice_from_raw_parts(
                block.cast::<u8>(),
                layout.size(),
            )),
            Err(_) => {
                // Capacity is only restored here; the failure reason belongs to
                // this allocator's caller, not to the shared ledger.
                self.ledger.rollback(charge, grown);
                self.record_denial(Denial::BackendAllocationFailed { requested: charge });
                Err(AllocError)
            }
        }
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let backend = self.ledger.backend();
        let charge = backend
            .charge(layout)
            .expect("a live allocation's layout was charged when allocated");
        // SAFETY: forwarded from the caller's contract.
        unsafe { backend.deallocate(ptr, layout) };
        self.ledger.uncharge(charge);
    }
}
