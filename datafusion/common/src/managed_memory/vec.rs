// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::Layout;
use std::ops::{Deref, DerefMut};
use std::panic::AssertUnwindSafe;
use std::ptr::NonNull;
use std::sync::Arc;

use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::ArrowNativeType;

use super::allocator::{Denial, LedgerAllocator};
use crate::{DataFusionError, Result};

/// A `Vec<T, LedgerAllocator>` that only exposes fallible growth.
///
/// `Vec`'s infallible growth (`push`, `extend`, `shrink_to_fit`, ...) calls
/// `handle_alloc_error` and aborts the process when the allocator refuses, so
/// it is unreachable through this type. A failed operation leaves the
/// contents, length and capacity unchanged.
///
/// The charge follows capacity, not length: [`Self::clear`] and
/// [`Self::truncate`] keep the allocation and its charge.
///
/// Every growth attempt reports the refusal of this vector's own allocator,
/// not a ledger-wide "last error", so two vectors sharing a ledger can fail
/// concurrently without mixing up their reasons. Requests that fit in spare
/// capacity do not touch the allocator at all, which also keeps them lock-free.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[derive(Debug)]
pub struct ManagedVec<T> {
    vec: Vec<T, LedgerAllocator>,
}

impl<T> ManagedVec<T> {
    pub fn new_in(allocator: LedgerAllocator) -> Self {
        Self {
            vec: Vec::new_in(allocator),
        }
    }

    pub fn allocator(&self) -> &LedgerAllocator {
        self.vec.allocator()
    }

    pub fn capacity(&self) -> usize {
        self.vec.capacity()
    }

    /// Reserves capacity for at least `additional` more elements.
    ///
    /// Requests that fit in the current spare capacity are a no-op and never
    /// consult the ledger. Otherwise the previous refusal is cleared first, so
    /// a failure below reports only this attempt's reason.
    ///
    /// If the ledger refuses amortized growth, this retries with exactly
    /// `additional` elements. Growth charges the new block while the old one
    /// is still live, so doubling can need about three times the old capacity
    /// even when the exact request fits.
    pub fn try_reserve(&mut self, additional: usize) -> Result<()> {
        self.check_size(additional)?;
        if self.has_spare_capacity(additional) {
            return Ok(());
        }
        self.allocator().clear_denial();
        if self.vec.try_reserve(additional).is_ok() {
            return Ok(());
        }
        match self.allocator().take_denial() {
            Some(
                Denial::QueryLimitExceeded { .. }
                | Denial::PoolCapacityUnavailable { .. },
            ) => self
                .vec
                .try_reserve_exact(additional)
                .map_err(|_| self.denial_error()),
            denial => Err(denial.unwrap_or(Denial::SizeOverflow).into()),
        }
    }

    /// Like [`Self::try_reserve`], but asks for exactly `additional` elements.
    pub fn try_reserve_exact(&mut self, additional: usize) -> Result<()> {
        self.check_size(additional)?;
        if self.has_spare_capacity(additional) {
            return Ok(());
        }
        self.allocator().clear_denial();
        self.vec
            .try_reserve_exact(additional)
            .map_err(|_| self.denial_error())
    }

    /// Appends `value`; on error `value` is dropped and `self` is unchanged.
    pub fn try_push(&mut self, value: T) -> Result<()> {
        self.try_reserve(1)?;
        self.vec.push(value);
        Ok(())
    }

    pub fn try_extend_from_slice(&mut self, other: &[T]) -> Result<()>
    where
        T: Clone,
    {
        self.try_reserve(other.len())?;
        self.vec.extend_from_slice(other);
        Ok(())
    }

    /// Resizes to `new_len`, filling new slots with `value`.
    pub fn try_resize(&mut self, new_len: usize, value: T) -> Result<()>
    where
        T: Clone,
    {
        if let Some(additional) = new_len.checked_sub(self.vec.len()) {
            self.try_reserve(additional)?;
        }
        self.vec.resize(new_len, value);
        Ok(())
    }

    /// Removes and returns the first `n` elements, keeping the rest in `self`.
    ///
    /// The smaller side is copied into a new allocation from the same
    /// allocator, so the larger side is never copied. On error `self` is
    /// unchanged.
    // `Vec::drain` with a custom allocator is still unstable, hence `T: Copy`.
    pub fn try_take_first(&mut self, n: usize) -> Result<Self>
    where
        T: Copy,
    {
        let len = self.vec.len();
        if n >= len {
            let empty = Self::new_in(self.allocator().clone());
            return Ok(std::mem::replace(self, empty));
        }
        let mut moved = Self::new_in(self.allocator().clone());
        if n <= len - n {
            moved.try_reserve_exact(n)?;
            moved.vec.extend_from_slice(&self.vec[..n]);
            self.vec.copy_within(n.., 0);
            self.vec.truncate(len - n);
            Ok(moved)
        } else {
            moved.try_reserve_exact(len - n)?;
            moved.vec.extend_from_slice(&self.vec[n..]);
            self.vec.truncate(n);
            Ok(std::mem::replace(self, moved))
        }
    }

    pub fn clear(&mut self) {
        self.vec.clear();
    }

    pub fn truncate(&mut self, len: usize) {
        self.vec.truncate(len);
    }

    /// Rejects requests whose element count or byte size is unrepresentable,
    /// so every `TryReserveError` after this point is an allocator refusal.
    fn check_size(&self, additional: usize) -> Result<()> {
        self.vec
            .len()
            .checked_add(additional)
            .and_then(|len| Layout::array::<T>(len).ok())
            .map(drop)
            .ok_or_else(|| Denial::SizeOverflow.into())
    }

    /// Whether `additional` elements fit without asking the allocator.
    fn has_spare_capacity(&self, additional: usize) -> bool {
        additional <= self.vec.capacity() - self.vec.len()
    }

    fn denial_error(&self) -> DataFusionError {
        self.allocator()
            .take_denial()
            .unwrap_or(Denial::SizeOverflow)
            .into()
    }
}

impl<T: ArrowNativeType> ManagedVec<T> {
    /// Converts into a [`Buffer`] without copying.
    ///
    /// The buffer and every clone or slice of it share this allocation, which
    /// stays charged at its full capacity until the last of them is dropped.
    pub fn into_buffer(self) -> Buffer {
        let ptr = NonNull::from(self.vec.as_slice()).cast::<u8>();
        let len = size_of_val(self.vec.as_slice());
        // Arrow only ever drops the owner, so no state is observable after a
        // panic and asserting unwind safety is sound.
        let owner = Arc::new(AssertUnwindSafe(self.vec));
        // SAFETY: `ptr` addresses `len` initialized bytes in the heap block
        // `owner` keeps alive and never mutates again; moving the `Vec` into
        // `owner` does not move that block.
        unsafe { Buffer::from_custom_allocation(ptr, len, owner) }
    }

    /// Converts into a [`ScalarBuffer`] without copying; see [`Self::into_buffer`].
    pub fn into_scalar_buffer(self) -> ScalarBuffer<T> {
        let len = self.vec.len();
        ScalarBuffer::new(self.into_buffer(), 0, len)
    }
}

impl<T> Deref for ManagedVec<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        &self.vec
    }
}

impl<T> DerefMut for ManagedVec<T> {
    fn deref_mut(&mut self) -> &mut [T] {
        &mut self.vec
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::{AllocError, Layout};
    use std::ptr::NonNull;
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;

    use super::*;
    use crate::managed_memory::{
        AllocationLedger, Denial, GlobalBackend, LedgerAllocator, ManagedBackend,
    };

    /// Refuses 8-byte charges as a query-limit violation and 16-byte charges
    /// as pool exhaustion. Both failures rendezvous before returning so they
    /// are in flight at the same time.
    #[derive(Debug)]
    struct SplitDenialLedger {
        barrier: Barrier,
    }

    // SAFETY: always returns the same `GlobalBackend`.
    unsafe impl AllocationLedger for SplitDenialLedger {
        fn backend(&self) -> &dyn ManagedBackend {
            &GlobalBackend
        }

        fn try_charge(&self, bytes: usize) -> Result<usize, Denial> {
            // Rendezvous first so an unexpected request still releases the
            // other thread before this one panics.
            self.barrier.wait();
            match bytes {
                8 => Err(Denial::QueryLimitExceeded {
                    query_id: 7,
                    requested: bytes,
                    granted: 0,
                    max: 0,
                }),
                16 => Err(Denial::PoolCapacityUnavailable {
                    query_id: 9,
                    requested: bytes,
                    reserved: 0,
                    cap: 0,
                }),
                other => panic!("unexpected charge of {other} bytes"),
            }
        }

        fn rollback(&self, _bytes: usize, _grown: usize) {
            unreachable!("no charge succeeds")
        }

        fn uncharge(&self, _bytes: usize) {}
    }

    /// The 8-byte charge is refused as a query-limit violation; the 16-byte
    /// charge succeeds and then the backend refuses to allocate.
    #[derive(Debug)]
    struct BackendFailureLedger {
        barrier: Barrier,
        charged: Mutex<usize>,
    }

    #[derive(Debug)]
    struct FailingBackend;

    // SAFETY: `charge` depends only on `layout` and `allocate` never aborts.
    unsafe impl ManagedBackend for FailingBackend {
        fn charge(&self, layout: Layout) -> Option<usize> {
            Some(layout.pad_to_align().size())
        }

        fn allocate(&self, _layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            Err(AllocError)
        }

        unsafe fn deallocate(&self, _ptr: NonNull<u8>, _layout: Layout) {
            unreachable!("no allocation succeeds")
        }
    }

    // SAFETY: always returns the same `FailingBackend`.
    unsafe impl AllocationLedger for BackendFailureLedger {
        fn backend(&self) -> &dyn ManagedBackend {
            &FailingBackend
        }

        fn try_charge(&self, bytes: usize) -> Result<usize, Denial> {
            // Rendezvous first so an unexpected request still releases the
            // other thread before this one panics.
            self.barrier.wait();
            if bytes == 8 {
                return Err(Denial::QueryLimitExceeded {
                    query_id: 3,
                    requested: bytes,
                    granted: 0,
                    max: 0,
                });
            }
            assert_eq!(bytes, 16);
            *self.charged.lock().unwrap() += bytes;
            Ok(0)
        }

        fn rollback(&self, bytes: usize, _grown: usize) {
            *self.charged.lock().unwrap() -= bytes;
        }

        fn uncharge(&self, bytes: usize) {
            *self.charged.lock().unwrap() -= bytes;
        }
    }

    #[test]
    fn concurrent_failures_report_their_own_reason() {
        let allocator = LedgerAllocator::new(Arc::new(SplitDenialLedger {
            barrier: Barrier::new(2),
        }) as Arc<dyn AllocationLedger>);
        let mut query_vec = ManagedVec::<u64>::new_in(allocator.clone());
        let mut pool_vec = ManagedVec::<u64>::new_in(allocator);

        let query = thread::spawn(move || {
            query_vec.try_reserve_exact(1).unwrap_err().to_string()
        });
        let pool =
            thread::spawn(move || pool_vec.try_reserve_exact(2).unwrap_err().to_string());

        let query = query.join().unwrap();
        let pool = pool.join().unwrap();
        assert!(query.contains("query limit exceeded"), "{query}");
        assert!(query.contains("query 7"), "{query}");
        assert!(!query.contains("pool capacity"), "{query}");
        assert!(pool.contains("pool capacity unavailable"), "{pool}");
        assert!(pool.contains("query 9"), "{pool}");
        assert!(!pool.contains("query limit"), "{pool}");
    }

    #[test]
    fn backend_failure_is_attributed_to_its_own_vector() {
        let ledger = Arc::new(BackendFailureLedger {
            barrier: Barrier::new(2),
            charged: Mutex::new(0),
        });
        let allocator =
            LedgerAllocator::new(Arc::clone(&ledger) as Arc<dyn AllocationLedger>);
        let mut query_vec = ManagedVec::<u64>::new_in(allocator.clone());
        let mut backend_vec = ManagedVec::<u64>::new_in(allocator);

        let query = thread::spawn(move || {
            query_vec.try_reserve_exact(1).unwrap_err().to_string()
        });
        let backend = thread::spawn(move || {
            backend_vec.try_reserve_exact(2).unwrap_err().to_string()
        });

        let query = query.join().unwrap();
        let backend = backend.join().unwrap();
        assert!(query.contains("query limit exceeded"), "{query}");
        assert!(!query.contains("backend allocation failed"), "{query}");
        assert!(
            backend.contains("backend allocation failed for 16 bytes"),
            "{backend}"
        );
        assert!(!backend.contains("query limit"), "{backend}");
        assert_eq!(
            *ledger.charged.lock().unwrap(),
            0,
            "a failed backend allocation must be rolled back"
        );
    }
}
