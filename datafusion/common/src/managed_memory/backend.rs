// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::fmt::Debug;
use std::ptr::NonNull;

/// Source of backing memory for managed allocations.
///
/// # Safety
///
/// - `allocate` must return a block that fits `layout`, as required by
///   [`Allocator::allocate`], and must never abort on failure.
/// - `deallocate` must accept any block returned by `allocate` with the same
///   layout.
/// - `charge` must be a pure function of `layout` and must be at least the
///   backing bytes an allocation of that layout commits. Deallocation uncharges
///   `charge(layout)` again, so a non-deterministic charge corrupts the ledger.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
pub unsafe trait ManagedBackend: Send + Sync + Debug {
    /// Bytes charged for an allocation of `layout`, or `None` if that amount is
    /// not representable.
    fn charge(&self, layout: Layout) -> Option<usize>;

    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError>;

    /// # Safety
    ///
    /// `ptr` must have been returned by [`Self::allocate`] with `layout` and
    /// not yet deallocated.
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout);
}

/// Backend over the process [`Global`] allocator.
///
/// Charges the size padded to alignment. It cannot observe allocator size
/// classes or page residency, so those stay in the host headroom rather than
/// being estimated here.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug, Default)]
pub struct GlobalBackend;

// SAFETY: delegates to `Global`, whose `allocate` returns a fitting block or
// `AllocError` without aborting; `charge` depends only on `layout`.
unsafe impl ManagedBackend for GlobalBackend {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        Global.allocate(layout)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: forwarded from the caller's contract.
        unsafe { Global.deallocate(ptr, layout) }
    }
}
