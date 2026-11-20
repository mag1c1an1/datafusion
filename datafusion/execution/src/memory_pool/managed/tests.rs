// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

use arrow::array::Int64Array;
use datafusion_common::managed_memory::{
    Denial, GlobalBackend, ManagedBackend, ManagedVec,
};
use datafusion_common::{DataFusionError, assert_contains};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::audit::AuditBackend;
use super::*;
use crate::memory_pool::GreedyMemoryPool;

fn audited(cap: usize) -> (Arc<AuditBackend>, NodeMemoryManager) {
    let audit = Arc::new(AuditBackend::default());
    let node = NodeMemoryManager::new(
        Arc::new(GreedyMemoryPool::new(cap)),
        Arc::clone(&audit) as Arc<dyn ManagedBackend>,
    );
    audit.attach(&node);
    (audit, node)
}

/// With no concurrent activity the ledger must agree exactly with the audit.
fn assert_quiescent(audit: &AuditBackend, node: &NodeMemoryManager) {
    assert_eq!(audit.violations(), Vec::<String>::new());
    assert_eq!(node.charged(), audit.live_bytes());
    assert!(node.charged() <= node.reserved());
    assert!(node.reserved() <= node.cap());
    assert!(audit.peak_bytes() <= node.cap());
}

fn assert_released(audit: &AuditBackend, node: &NodeMemoryManager) {
    assert_quiescent(audit, node);
    assert_eq!(audit.live_bytes(), 0);
    assert_eq!(audit.allocations(), audit.deallocations());
    assert_eq!(node.reserved(), 0);
}

#[test]
fn two_queries_compete_under_one_root_cap() {
    let (audit, node) = audited(1024);
    let q1 = node.register_query(1024);
    let q2 = node.register_query(1024);
    assert_ne!(q1.id(), q2.id());
    let l1 = q1.new_lease(0);
    let l2 = q2.new_lease(0);

    let mut v1 = ManagedVec::<u8>::new_in(l1.allocator());
    v1.try_reserve_exact(768).unwrap();

    let mut v2 = ManagedVec::<u8>::new_in(l2.allocator());
    let err = v2.try_reserve_exact(512).unwrap_err();
    assert!(matches!(err, DataFusionError::ResourcesExhausted(_)));
    assert_contains!(err.to_string(), "pool capacity unavailable");
    assert_eq!(v2.capacity(), 0);

    v2.try_reserve_exact(256).unwrap();
    v2.try_extend_from_slice(&[7; 256]).unwrap();
    assert_eq!(
        (q1.granted(), q2.granted(), node.reserved()),
        (768, 256, 1024)
    );
    assert_quiescent(&audit, &node);

    // Idle capacity stays cached until another query needs it.
    drop(v1);
    assert_eq!((l1.capacity(), l1.used()), (768, 0));

    // Pressure reclaims q1's cache. Growing 256 -> 768 holds both blocks
    // at once, exactly the shared pool cap.
    v2.try_reserve_exact(512).unwrap();
    assert_eq!((l1.capacity(), q1.granted()), (0, 0));
    assert_eq!(audit.peak_bytes(), 1024);
    assert_eq!(&*v2, &[7; 256]);
    assert_eq!(node.charged(), 768);
    assert_quiescent(&audit, &node);

    drop((v2, l1, l2, q1, q2));
    assert_released(&audit, &node);
}

#[test]
fn query_hard_maximum_applies_below_root_cap() {
    let (audit, node) = audited(1024);
    let query = node.register_query(300);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(200).unwrap();

    // 250 fits the query alone, but not alongside the 200-byte block it replaces.
    let err = v.try_reserve_exact(250).unwrap_err().to_string();
    assert_contains!(&err, "query limit exceeded");
    assert_contains!(&err, "200 of 300 bytes granted");
    assert_eq!((v.capacity(), node.reserved()), (200, 200));

    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn moving_growth_is_rejected_before_allocating() {
    let (audit, node) = audited(1000);
    let query = node.register_query(usize::MAX);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    let data: Vec<u8> = (0..=255).cycle().take(400).collect();
    v.try_reserve_exact(400).unwrap();
    v.try_extend_from_slice(&data).unwrap();

    // Charging only the 400-byte increment would fit; old + new (1200) does not.
    let attempts = audit.attempts();
    assert_contains!(
        v.try_reserve_exact(400).unwrap_err().to_string(),
        "pool capacity unavailable"
    );
    assert_eq!(
        audit.attempts(),
        attempts,
        "backend called without a permit"
    );
    assert_eq!(&*v, &data[..]);
    assert_eq!(v.capacity(), 400);
    assert_eq!((node.charged(), node.reserved()), (400, 400));
    assert_quiescent(&audit, &node);
    drop((v, lease, query));
    assert_released(&audit, &node);

    let (audit, node) = audited(1200);
    let query = node.register_query(1200);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(400).unwrap();
    v.try_extend_from_slice(&data).unwrap();
    v.try_reserve_exact(400).unwrap();
    assert_eq!(audit.peak_bytes(), 1200);
    assert_eq!(&*v, &data[..]);
    assert_eq!(node.charged(), 800);
    assert_quiescent(&audit, &node);
    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn backend_failure_rolls_back_charge_and_growth() {
    let (audit, node) = audited(8192);
    let query = node.register_query(8192);
    let lease = query.new_lease(1024);
    let mut v = ManagedVec::<u32>::new_in(lease.allocator());
    v.try_extend_from_slice(&[1, 2, 3, 4]).unwrap();
    assert_eq!((lease.capacity(), lease.used()), (1024, 16));

    // The ledger grants 4016 bytes and grows the lease; then the backend fails.
    audit.fail_attempt(audit.attempts());
    let err = v.try_reserve_exact(1000).unwrap_err().to_string();
    assert_contains!(&err, "backend allocation failed for 4016 bytes");
    assert_eq!(&*v, &[1, 2, 3, 4]);
    assert_eq!(v.capacity(), 4);
    assert_eq!((lease.capacity(), lease.used()), (1024, 16));
    assert_eq!((node.charged(), node.reserved()), (16, 1024));
    assert_quiescent(&audit, &node);

    v.try_reserve_exact(1000).unwrap();
    assert_eq!(&v[..4], &[1, 2, 3, 4]);

    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn failure_at_every_allocation_point_preserves_data() {
    let push_all = |v: &mut ManagedVec<u64>| -> Result<(), (u64, DataFusionError)> {
        for x in 0..200 {
            v.try_push(x).map_err(|e| (x, e))?;
        }
        Ok(())
    };

    let (audit, node) = audited(1 << 20);
    let query = node.register_query(1 << 20);
    let lease = query.new_lease(256);
    let mut v = ManagedVec::new_in(lease.allocator());
    push_all(&mut v).unwrap();
    let points = audit.attempts();
    assert!(points >= 5, "only {points} allocations to fail");
    drop((v, lease, query));
    assert_released(&audit, &node);

    for point in 0..points {
        let (audit, node) = audited(1 << 20);
        let query = node.register_query(1 << 20);
        let lease = query.new_lease(256);
        let mut v = ManagedVec::new_in(lease.allocator());
        audit.fail_attempt(point);

        let (failed_at, err) = push_all(&mut v).unwrap_err();
        assert_contains!(err.to_string(), "backend allocation failed");
        assert_eq!(&*v, &(0..failed_at).collect::<Vec<_>>()[..]);
        assert_quiescent(&audit, &node);

        drop((v, lease, query));
        assert_released(&audit, &node);
    }
}

#[test]
fn cancelled_query_returns_capacity_only_after_cross_thread_drop() {
    let (audit, node) = audited(1 << 16);
    let query = node.register_query(1 << 16);
    let lease = query.new_lease(1024);
    let mut v = ManagedVec::<u64>::new_in(lease.allocator());
    v.try_extend_from_slice(&[1, 2, 3]).unwrap();
    let charged = node.charged();
    assert_eq!(charged, v.capacity() * 8);
    assert_eq!(node.reserved(), 1024);

    // Dropping the lease returns idle capacity but keeps the live charge.
    drop(lease);
    assert_eq!((node.charged(), node.reserved()), (charged, charged));

    // Cancelling the query refuses new grants without touching existing data.
    drop(query);
    assert_contains!(v.try_reserve(1024).unwrap_err().to_string(), "is retiring");
    assert_eq!(&*v, &[1, 2, 3]);
    assert_eq!((node.charged(), node.reserved()), (charged, charged));

    std::thread::spawn(move || {
        assert_eq!(&*v, &[1, 2, 3]);
        drop(v);
    })
    .join()
    .unwrap();
    assert_released(&audit, &node);
}

#[test]
fn length_changes_keep_the_capacity_charge() {
    let (audit, node) = audited(1024);
    let query = node.register_query(1024);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(100).unwrap();
    v.try_extend_from_slice(&[1; 100]).unwrap();

    v.truncate(10);
    assert_eq!((v.len(), node.charged()), (10, 100));
    v.clear();
    assert_eq!((v.len(), node.charged()), (0, 100));
    assert_quiescent(&audit, &node);

    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn lease_quantum_serves_small_allocations_locally() {
    let (audit, node) = audited(1 << 20);
    let query = node.register_query(1 << 20);
    let lease = query.new_lease(4096);
    let mut vecs = Vec::new();
    for _ in 0..8 {
        let mut v = ManagedVec::<u8>::new_in(lease.allocator());
        v.try_reserve_exact(100).unwrap();
        vecs.push(v);
    }
    assert_eq!((node.charged(), node.reserved()), (800, 4096));
    assert_eq!(query.granted(), 4096);

    drop(vecs);
    assert_eq!((lease.used(), node.reserved()), (0, 4096));
    assert_eq!(lease.release_unused(), 4096);
    assert_eq!(node.reserved(), 0);
    drop((lease, query));
    assert_released(&audit, &node);

    // A quantum larger than the free capacity falls back to the exact deficit.
    let (audit, node) = audited(1000);
    let query = node.register_query(1000);
    let lease = query.new_lease(4096);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(100).unwrap();
    assert_eq!(node.reserved(), 100);
    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn lease_floor_survives_reclaim_and_returns_on_retire() {
    let (audit, node) = audited(4096);
    let query = node.register_query(4096);
    let lease = query.new_lease(0);
    lease.try_reserve_floor(1024).unwrap();
    assert_eq!((lease.capacity(), lease.used()), (1024, 0));
    assert_eq!(query.granted(), 1024);

    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(3000).unwrap();
    assert_eq!(lease.capacity(), 3000);
    drop(v);
    // Idle capacity above the floor goes back; the floor stays.
    assert_eq!(lease.release_unused(), 3000 - 1024);
    assert_eq!((lease.capacity(), query.granted()), (1024, 1024));
    assert_eq!(lease.release_unused(), 0);

    drop(lease);
    assert_eq!(query.granted(), 0);
    drop(query);
    assert_released(&audit, &node);
}

/// Without floors the busy lease could hold the whole grant, and the empty
/// lease could not allocate even one byte to make progress.
#[test]
fn lease_floor_lets_an_empty_lease_allocate_while_a_sibling_holds_the_rest() {
    let (audit, node) = audited(1 << 20);
    let query = node.register_query(4096);
    let busy = query.new_lease(0);
    let empty = query.new_lease(0);
    busy.try_reserve_floor(1024).unwrap();
    empty.try_reserve_floor(1024).unwrap();

    let mut held = ManagedVec::<u8>::new_in(busy.allocator());
    held.try_reserve_exact(3072).unwrap();
    assert_eq!(query.granted(), 4096);
    // Reclaim cannot take the empty lease's floor to grow the busy one.
    let err = held.try_reserve_exact(3073).unwrap_err().to_string();
    assert_contains!(&err, "query limit exceeded");
    assert_eq!(empty.capacity(), 1024);

    let mut v = ManagedVec::<u8>::new_in(empty.allocator());
    v.try_reserve_exact(1024).unwrap();
    let mut beyond = ManagedVec::<u8>::new_in(empty.allocator());
    beyond.try_reserve_exact(1).unwrap_err();

    drop((v, beyond, held, busy, empty, query));
    assert_released(&audit, &node);
}

#[test]
fn lease_floor_beyond_the_query_grant_is_refused_up_front() {
    let (audit, node) = audited(1 << 20);
    let node = node.with_lease_quantum(1024);
    let query = node.register_query(2048);
    assert_eq!(query.lease_quantum(), 1024);
    let leases: Vec<_> = (0..3).map(|_| query.new_lease(0)).collect();
    leases[0].try_reserve_floor(1024).unwrap();
    leases[1].try_reserve_floor(1024).unwrap();
    let err = leases[2].try_reserve_floor(1024).unwrap_err();
    assert!(
        matches!(
            err,
            Denial::QueryLimitExceeded {
                requested: 1024,
                ..
            }
        ),
        "{err}"
    );
    assert_eq!((leases[2].capacity(), query.granted()), (0, 2048));
    drop(leases);
    assert_eq!(query.granted(), 0);

    query.retire();
    let late = query.new_lease(0);
    let err = late.try_reserve_floor(1).unwrap_err();
    assert!(matches!(err, Denial::QueryRetiring { .. }), "{err}");
    drop((late, query));
    assert_released(&audit, &node);
}

#[test]
fn unrepresentable_sizes_are_rejected_without_allocating() {
    let (audit, node) = audited(1024);
    let query = node.register_query(1024);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u64>::new_in(lease.allocator());
    v.try_push(1).unwrap();
    let attempts = audit.attempts();

    for additional in [usize::MAX, usize::MAX / 8, isize::MAX as usize / 4] {
        assert_contains!(
            v.try_reserve(additional).unwrap_err().to_string(),
            "allocation size overflow"
        );
    }
    assert_eq!(audit.attempts(), attempts);
    assert_eq!(&*v, &[1]);
    assert_quiescent(&audit, &node);

    drop((v, lease, query));
    assert_released(&audit, &node);
}

/// The audit must catch the bugs it exists for, or its silence proves nothing.
#[test]
fn audit_detects_unpermitted_and_early_released_allocations() {
    let layout = Layout::array::<u8>(64).unwrap();

    let (audit, _node) = audited(1024);
    let block = audit.allocate(layout).unwrap();
    assert_contains!(
        audit.violations().join("\n"),
        "64 live backing bytes but only 0 charged"
    );
    // SAFETY: `block` was just allocated by `audit` with `layout`.
    unsafe { audit.deallocate(block.cast(), layout) };

    let (audit, node) = audited(1024);
    let query = node.register_query(1024);
    let lease = query.new_lease(0);
    let allocator = lease.allocator();
    let block = allocator.allocate(layout).unwrap();
    allocator.ledger().uncharge(64);
    // SAFETY: `block` came from `audit` through `allocator` with `layout`.
    unsafe { audit.deallocate(block.cast(), layout) };
    assert_contains!(
        audit.violations().join("\n"),
        "deallocate: 64 live backing bytes"
    );
    assert_eq!(node.charged(), 0);
}

#[test]
fn concurrent_queries_never_exceed_the_root_cap() {
    const CAP: usize = 64 * 1024;
    let (audit, node) = audited(CAP);
    let queries = [
        node.register_query(48 * 1024),
        node.register_query(48 * 1024),
    ];
    let denials = AtomicUsize::new(0);
    let (survivors, received) = mpsc::channel::<(u8, ManagedVec<u8>)>();

    std::thread::scope(|scope| {
        for thread in 0..8_u8 {
            let lease = queries[usize::from(thread % 2)].new_lease(if thread % 4 < 2 {
                0
            } else {
                1024
            });
            let (denials, survivors) = (&denials, survivors.clone());
            scope.spawn(move || {
                let mut rng = StdRng::seed_from_u64(u64::from(thread));
                let mut vecs = Vec::new();
                for _ in 0..2000 {
                    match rng.random_range(0..10) {
                        0 => vecs.push(ManagedVec::<u8>::new_in(lease.allocator())),
                        1..=6 if !vecs.is_empty() => {
                            let index = rng.random_range(0..vecs.len());
                            let v = &mut vecs[index];
                            let before = v.len();
                            let fill = vec![thread; rng.random_range(1..4096)];
                            if let Err(err) = v.try_extend_from_slice(&fill) {
                                assert!(
                                    matches!(err, DataFusionError::ResourcesExhausted(_)),
                                    "{err}"
                                );
                                assert_eq!(v.len(), before);
                                denials.fetch_add(1, Ordering::Relaxed);
                            }
                            assert!(v.iter().all(|&b| b == thread));
                        }
                        7 | 8 if !vecs.is_empty() => {
                            let index = rng.random_range(0..vecs.len());
                            drop(vecs.swap_remove(index));
                        }
                        9 => {
                            lease.release_unused();
                        }
                        _ => {}
                    }
                }
                // Half the survivors outlive their thread, lease, and query.
                for v in vecs.into_iter().step_by(2) {
                    survivors.send((thread, v)).unwrap();
                }
            });
        }
    });
    drop(survivors);
    assert_eq!(audit.violations(), Vec::<String>::new());
    assert!(
        denials.load(Ordering::Relaxed) > 0,
        "the cap was never contended"
    );
    assert!(audit.peak_bytes() <= CAP);

    drop(queries);
    let survivors: Vec<_> = received.into_iter().collect();
    assert!(!survivors.is_empty());
    assert!(node.charged() > 0);
    assert_quiescent(&audit, &node);

    std::thread::spawn(move || {
        for (thread, v) in survivors {
            assert!(v.iter().all(|&b| b == thread));
        }
    })
    .join()
    .unwrap();
    assert_released(&audit, &node);
}

#[test]
fn overallocated_blocks_expose_requested_size_and_keep_full_charge() {
    #[derive(Debug)]
    struct OverallocatingBackend;

    impl OverallocatingBackend {
        fn backing_layout(layout: Layout) -> Option<Layout> {
            Layout::from_size_align(layout.size().checked_mul(2)?, layout.align())
                .ok()
                .map(|layout| layout.pad_to_align())
        }
    }

    // SAFETY: delegates to `Global` with a deterministically enlarged layout;
    // the same original layout reconstructs it for charging and deallocation.
    unsafe impl ManagedBackend for OverallocatingBackend {
        fn charge(&self, layout: Layout) -> Option<usize> {
            Self::backing_layout(layout).map(|layout| layout.size())
        }

        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            Global.allocate(Self::backing_layout(layout).ok_or(AllocError)?)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            let backing_layout = Self::backing_layout(layout).unwrap();
            // SAFETY: `ptr` was allocated with this reconstructed layout.
            unsafe { Global.deallocate(ptr, backing_layout) };
        }
    }

    let node = NodeMemoryManager::new(
        Arc::new(GreedyMemoryPool::new(16)),
        Arc::new(OverallocatingBackend),
    );
    let query = node.register_query(16);
    let lease = query.new_lease(0);
    let allocator = lease.allocator();
    let requested = Layout::from_size_align(8, 8).unwrap();
    let block = allocator.allocate(requested).unwrap();
    assert_eq!(block.len(), requested.size());
    assert_eq!(node.charged(), 16);

    let fitting_layout = Layout::from_size_align(block.len(), requested.align()).unwrap();
    // SAFETY: `block` came from `allocator`, and `fitting_layout` fits it.
    unsafe { allocator.deallocate(block.cast(), fitting_layout) };
    assert_eq!(node.charged(), 0);
    drop((allocator, lease, query));
    assert_eq!(node.reserved(), 0);
}

#[test]
fn global_backend_round_trip() {
    let node = NodeMemoryManager::new(
        Arc::new(GreedyMemoryPool::new(4096)),
        Arc::new(GlobalBackend),
    );
    let query = node.register_query(usize::MAX);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u16>::new_in(lease.allocator());
    v.try_extend_from_slice(&[1, 2, 3]).unwrap();
    assert_eq!(node.charged(), v.capacity() * 2);
    assert_contains!(
        v.try_reserve_exact(4096).unwrap_err().to_string(),
        "pool capacity unavailable"
    );
    assert_eq!(&*v, &[1, 2, 3]);
    drop((v, lease, query));
    assert_eq!((node.charged(), node.reserved()), (0, 0));
}

#[test]
fn arrow_buffer_shares_one_charge_until_the_last_reference_drops() {
    let (audit, node) = audited(1 << 20);
    let query = node.register_query(1 << 20);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<i64>::new_in(lease.allocator());
    v.try_reserve_exact(1000).unwrap();
    v.try_extend_from_slice(&(0..900).collect::<Vec<_>>())
        .unwrap();
    let charged = node.charged();
    assert_eq!(charged, 8000);
    let allocations = audit.allocations();

    let array = Int64Array::new(v.into_scalar_buffer(), None);
    let clone = array.clone();
    let slice = array.slice(100, 10);
    assert_eq!(
        audit.allocations(),
        allocations,
        "conversion copied the data"
    );
    assert_eq!(array.len(), 900);
    assert_eq!(slice.values(), &(100..110).collect::<Vec<_>>()[..]);
    // Arrow reports the buffer length; the ledger keeps the full capacity charged.
    assert_eq!(array.values().inner().capacity(), 7200);
    assert_eq!(node.charged(), charged);

    // Arrow cannot take the block back as a `Vec<_, Global>` or `MutableBuffer`.
    assert!(clone.values().inner().clone().into_vec::<i64>().is_err());
    assert!(clone.values().inner().clone().into_mutable().is_err());

    drop((array, clone, lease, query));
    assert_eq!((node.charged(), node.reserved()), (charged, charged));
    std::thread::spawn(move || assert_eq!(slice.value(0), 100))
        .join()
        .unwrap();
    assert_released(&audit, &node);
}

#[test]
fn take_first_copies_only_the_smaller_side() {
    let (audit, node) = audited(1 << 20);
    let query = node.register_query(1 << 20);
    let lease = query.new_lease(0);

    for (n, copied) in [(3, 3), (7, 3), (10, 0), (12, 0)] {
        let mut v = ManagedVec::<u32>::new_in(lease.allocator());
        v.try_reserve_exact(10).unwrap();
        v.try_extend_from_slice(&(0..10).collect::<Vec<_>>())
            .unwrap();
        let allocations = audit.allocations();

        let first = v.try_take_first(n).unwrap();
        let n = n.min(10);
        assert_eq!(&*first, &(0..n as u32).collect::<Vec<_>>()[..]);
        assert_eq!(&*v, &(n as u32..10).collect::<Vec<_>>()[..]);
        assert_eq!(audit.allocations() - allocations, u64::from(copied > 0));
        assert_eq!(first.capacity().min(v.capacity()), copied);
    }

    // A refused copy leaves the vector as it was.
    let mut v = ManagedVec::<u32>::new_in(lease.allocator());
    v.try_extend_from_slice(&[1, 2, 3, 4]).unwrap();
    audit.fail_attempt(audit.attempts());
    assert_contains!(
        v.try_take_first(1).unwrap_err().to_string(),
        "backend allocation failed"
    );
    assert_eq!(&*v, &[1, 2, 3, 4]);

    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn retiring_query_releases_idle_and_later_frees_with_live_lease() {
    let (audit, node) = audited(1024);
    let query = node.register_query(1024);
    let lease = query.new_lease(1024);
    let mut first = ManagedVec::<u8>::new_in(lease.allocator());
    first.try_reserve_exact(100).unwrap();
    first.try_extend_from_slice(&[7; 50]).unwrap();
    assert_eq!((lease.used(), lease.capacity()), (100, 1024));

    drop(query);
    assert_eq!((node.charged(), node.reserved()), (100, 100));
    first.try_extend_from_slice(&[7; 50]).unwrap();
    assert_contains!(first.try_reserve(1).unwrap_err().to_string(), "is retiring");

    let next_query = node.register_query(1024);
    let next_lease = next_query.new_lease(0);
    let mut next = ManagedVec::<u8>::new_in(next_lease.allocator());
    next.try_reserve_exact(924).unwrap();
    assert_eq!(&*first, &[7; 100]);
    drop(first);
    assert_eq!((lease.used(), lease.capacity()), (0, 0));
    assert_eq!((node.charged(), node.reserved()), (924, 924));

    let mut last = ManagedVec::<u8>::new_in(next_lease.allocator());
    last.try_reserve_exact(100).unwrap();
    assert_quiescent(&audit, &node);
    drop((next, last, lease, next_lease, next_query));
    assert_released(&audit, &node);
}

#[test]
fn pressure_reclaims_only_idle_capacity_for_query_and_node_limits() {
    for same_query in [false, true] {
        let (audit, node) = audited(if same_query { 4096 } else { 1024 });
        let query = node.register_query(1024);
        let other_query = node.register_query(1024);
        let lease = query.new_lease(1024);
        let mut first = ManagedVec::<u8>::new_in(lease.allocator());
        first.try_reserve_exact(100).unwrap();
        first.try_extend_from_slice(&[7; 100]).unwrap();
        let target = if same_query { &query } else { &other_query };
        let next_lease = target.new_lease(0);
        let mut next = ManagedVec::<u8>::new_in(next_lease.allocator());

        next.try_reserve_exact(200).unwrap();
        assert_eq!((lease.capacity(), lease.used()), (100, 100));
        assert_eq!((node.charged(), node.reserved()), (300, 300));
        assert_eq!(&*first, &[7; 100]);
        assert_quiescent(&audit, &node);

        drop((first, next, lease, next_lease, query, other_query));
        assert_released(&audit, &node);
    }
}

#[test]
fn query_limit_refusal_keeps_other_queries_idle_capacity() {
    let (audit, node) = audited(4096);
    let other_query = node.register_query(1024);
    let other_lease = other_query.new_lease(1024);
    let mut other = ManagedVec::<u8>::new_in(other_lease.allocator());
    other.try_reserve_exact(100).unwrap();
    drop(other);
    assert_eq!((other_lease.capacity(), other_lease.used()), (1024, 0));

    let query = node.register_query(300);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    v.try_reserve_exact(200).unwrap();
    let err = v.try_reserve_exact(250).unwrap_err().to_string();
    assert_contains!(&err, "query limit exceeded");
    assert_eq!(other_lease.capacity(), 1024);
    assert_quiescent(&audit, &node);

    drop((v, lease, query, other_lease, other_query));
    assert_released(&audit, &node);
}

#[test]
fn refused_amortized_growth_falls_back_to_exact() {
    let (audit, node) = audited(1 << 20);
    // Fits the old 2000 elements alongside exactly 2100, not alongside 4000.
    let query = node.register_query((2000 + 2100) * 8);
    let lease = query.new_lease(0);
    let mut v = ManagedVec::<u64>::new_in(lease.allocator());
    v.try_reserve_exact(2000).unwrap();
    v.try_resize(2000, 7).unwrap();

    v.try_reserve(100).unwrap();
    assert_eq!(v.capacity(), 2100);
    assert_eq!(&*v, &[7; 2000]);
    assert_quiescent(&audit, &node);

    drop((v, lease, query));
    assert_released(&audit, &node);
}

#[test]
fn query_retirement_preserves_in_flight_allocations_and_rollbacks() {
    #[derive(Debug)]
    struct PausingBackend {
        audit: Arc<AuditBackend>,
        started: mpsc::SyncSender<()>,
        resume: parking_lot::Mutex<mpsc::Receiver<()>>,
    }

    // SAFETY: delegates allocation, charging, and deallocation to `AuditBackend`;
    // the pause changes only when the backing allocation starts.
    unsafe impl ManagedBackend for PausingBackend {
        fn charge(&self, layout: Layout) -> Option<usize> {
            self.audit.charge(layout)
        }

        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            self.started.send(()).unwrap();
            self.resume.lock().recv().unwrap();
            self.audit.allocate(layout)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            // SAFETY: forwarded from the caller's contract.
            unsafe { self.audit.deallocate(ptr, layout) };
        }
    }

    for fail in [false, true] {
        let audit = Arc::new(AuditBackend::default());
        if fail {
            audit.fail_attempt(0);
        }
        let (started, received) = mpsc::sync_channel(0);
        let (resume, resumed) = mpsc::sync_channel(0);
        let node = NodeMemoryManager::new(
            Arc::new(GreedyMemoryPool::new(1024)),
            Arc::new(PausingBackend {
                audit: Arc::clone(&audit),
                started,
                resume: parking_lot::Mutex::new(resumed),
            }),
        );
        audit.attach(&node);
        let query = node.register_query(1024);
        let lease = query.new_lease(1024);
        let mut values = ManagedVec::<u8>::new_in(lease.allocator());
        let worker = std::thread::spawn(move || {
            let result = values.try_reserve_exact(100);
            (values, result)
        });

        received.recv().unwrap();
        drop(query);
        assert_eq!((node.charged(), node.reserved()), (100, 100));
        resume.send(()).unwrap();
        let (values, result) = worker.join().unwrap();
        if fail {
            assert_contains!(
                result.unwrap_err().to_string(),
                "backend allocation failed"
            );
            assert_eq!((lease.used(), lease.capacity()), (0, 0));
        } else {
            result.unwrap();
            assert_eq!(values.capacity(), 100);
            assert_eq!((lease.used(), lease.capacity()), (100, 100));
        }
        assert_quiescent(&audit, &node);
        drop((values, lease));
        assert_released(&audit, &node);
    }
}
