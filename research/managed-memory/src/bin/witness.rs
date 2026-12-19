// SPDX-License-Identifier: Apache-2.0
//! Characterize the unmodified checkout by default. The alternate expectations
//! are for the isolated repair experiment only.
use std::alloc::{AllocError, Layout};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::NonNull;
use std::sync::{Arc, Barrier};

use arrow::array::{Array, ArrayRef, Int64Array, RecordBatch};
use datafusion::common::managed_memory::{GlobalBackend, ManagedBackend, ManagedVec};
use datafusion::common::utils::memory::{
    RecordBatchMemoryCounter, get_record_batch_memory_size,
};
use datafusion::execution::memory_pool::managed::NodeMemoryManager;
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool,
};
use serde_json::json;

fn admission(repair: bool) {
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
    let a = MemoryConsumer::new("A")
        .with_can_spill(true)
        .register(&pool);
    a.try_grow(96).unwrap();
    let b = MemoryConsumer::new("B")
        .with_can_spill(true)
        .register(&pool);
    assert_eq!(b.try_grow(50).is_err(), repair);
    assert_eq!(pool.reserved(), if repair { 96 } else { 146 });
    println!(
        "{}",
        json!({"case":"fair_late", "limit":100, "a":a.size(), "b":b.size(),"reserved":pool.reserved()})
    );
    drop((a, b));
    assert_eq!(pool.reserved(), 0);
    let c = MemoryConsumer::new("C")
        .with_can_spill(true)
        .register(&pool);
    let sibling = c.new_empty();
    c.try_grow(100).unwrap();
    assert_eq!(sibling.try_grow(100).is_err(), repair);
    assert_eq!(pool.reserved(), if repair { 100 } else { 200 });
    println!(
        "{}",
        json!({"case":"fair_sibling", "limit":100, "reserved":pool.reserved()})
    );
    drop((sibling, c));
    assert_eq!(pool.reserved(), 0);

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
    let node = NodeMemoryManager::new(pool.clone(), Arc::new(GlobalBackend));
    let q = node.register_query(64);
    let mut v = ManagedVec::<u8>::new_in(q.new_lease(0).allocator());
    v.try_resize(64, 0).unwrap();
    let legacy = MemoryConsumer::new("legacy").register(&node.memory_pool());
    assert!(legacy.try_grow(37).is_err());
    legacy.grow(37);
    assert_eq!(pool.reserved(), 101);
    println!(
        "{}",
        json!({"case":"legacy_grow", "limit":100,"managed":node.charged(),"reserved":pool.reserved()})
    );
    drop((legacy, v, q));
    assert_eq!(pool.reserved(), 0);

    // Only arithmetic on logical reservations, no large allocation.
    #[cfg(not(debug_assertions))]
    {
        let a = MemoryConsumer::new("A").register(&pool);
        let b = MemoryConsumer::new("B").register(&pool);
        a.try_grow(1).unwrap();
        assert_eq!(b.try_grow(usize::MAX).is_err(), repair);
        assert_eq!(pool.reserved(), usize::from(repair));
        println!(
            "{}",
            json!({"case":"greedy_wrap", "limit":100, "a":a.size(),"b":b.size(), "reserved":pool.reserved()})
        );
        drop((b, a));
        assert_eq!(pool.reserved(), 0);
    }
}

fn aliasing() {
    let array: ArrayRef = Arc::new(Int64Array::from(vec![17; 1024]));
    let batch = RecordBatch::try_from_iter([("a", array.clone()), ("b", array)]).unwrap();
    let left = batch.slice(0, 1);
    let right = batch.slice(999, 1);
    drop(batch);
    let per_batch =
        get_record_batch_memory_size(&left) + get_record_batch_memory_size(&right);
    let mut shared = RecordBatchMemoryCounter::new();
    let unique = shared.count_batch(&left) + shared.count_batch(&right);
    let sliced = left.column(0).to_data().get_slice_memory_size().unwrap();
    assert_eq!((per_batch, unique, sliced), (16384, 8192, 8));
    println!(
        "{}",
        json!({"case":"two_slices","sum_batch":per_batch,"sequence":unique,"one_column_logical":sliced})
    );
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8192));
    let node = NodeMemoryManager::new(pool.clone(), Arc::new(GlobalBackend));
    let q = node.register_query(8192);
    let mut v = ManagedVec::<i64>::new_in(q.new_lease(0).allocator());
    v.try_reserve_exact(1024).unwrap();
    v.try_push(7).unwrap();
    let array = Int64Array::new(v.into_scalar_buffer(), None);
    drop(q);
    let cap = array.values().inner().capacity();
    let consumer = MemoryConsumer::new("holding output").register(&pool);
    let refused = consumer.try_grow(cap).is_err();
    assert_eq!((cap, node.charged(), refused), (8, 8192, true));
    println!(
        "{}",
        json!({"case":"custom_owner","visible_capacity":cap,"live_charge":node.charged(),"second_admission_refused":refused})
    );
    drop(array);
    assert_eq!(pool.reserved(), 0);
}

// A backend failure is injected solely to exercise rollback. Both barriers are
// outside ledger locks. No allocator is asked to exhaust system memory.
#[derive(Debug)]
struct PausedFailure(Barrier);

// SAFETY: deterministic charge, no successful allocations.
unsafe impl ManagedBackend for PausedFailure {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }
    fn allocate(&self, _: Layout) -> Result<NonNull<[u8]>, AllocError> {
        self.0.wait();
        self.0.wait();
        Err(AllocError)
    }
    unsafe fn deallocate(&self, _: NonNull<u8>, _: Layout) {
        unreachable!()
    }
}

fn floor_after_rollback(repair: bool) {
    let backend = Arc::new(PausedFailure(Barrier::new(2)));
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(128));
    let node = NodeMemoryManager::new(pool.clone(), backend.clone());
    let q = node.register_query(128);
    let lease = q.new_lease(64);
    lease.try_reserve_floor(64).unwrap();
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    let worker = std::thread::spawn(move || v.try_reserve_exact(65));
    backend.0.wait();
    let before = lease.capacity();
    let reclaimed = lease.release_unused();
    backend.0.wait();
    assert!(worker.join().unwrap().is_err());
    let after = lease.capacity();
    assert_eq!(
        (before, reclaimed, after, lease.used()),
        (128, 63, if repair { 64 } else { 1 }, 0)
    );
    if repair {
        assert_eq!(lease.release_unused(), 0);
        assert_eq!(q.granted(), 64);
    }
    println!(
        "{}",
        json!({"case":"floor_rollback","floor":64,"during":before,"reclaimed":reclaimed,"after":after,"used":lease.used()})
    );
    // Retire before another active reclaim would compute capacity - floor.
    drop(q);
    assert_eq!(pool.reserved(), 0);
}

#[derive(Debug)]
struct UnwindingBackend;

// SAFETY: the charge is deterministic and this fault injection never returns
// a block. It unwinds only in the lab, before calling a real allocator.
unsafe impl ManagedBackend for UnwindingBackend {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }
    fn allocate(&self, _: Layout) -> Result<NonNull<[u8]>, AllocError> {
        panic!("injected backend unwind before allocation")
    }
    unsafe fn deallocate(&self, _: NonNull<u8>, _: Layout) {
        unreachable!()
    }
}

fn panic_rollback(repair: bool) {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64));
    let node = NodeMemoryManager::new(pool.clone(), Arc::new(UnwindingBackend));
    let q = node.register_query(64);
    let lease = q.new_lease(0);
    let mut v = ManagedVec::<u8>::new_in(lease.allocator());
    let result = catch_unwind(AssertUnwindSafe(|| v.try_reserve_exact(64)));
    assert!(result.is_err());
    drop(q);
    let remaining = if repair { 0 } else { 64 };
    assert_eq!(
        (v.capacity(), node.charged(), pool.reserved()),
        (0, remaining, remaining)
    );
    println!(
        "{}",
        json!({"case":"backend_unwind","capacity":v.capacity(),
        "after_retirement":node.charged(),"reserved":pool.reserved()})
    );
    // Repair only this known, precisely sized failed attempt to allow normal
    // debug-mode teardown without triggering the lease destructor's assertion.
    if !repair {
        v.allocator().ledger().rollback(64, 64);
    }
    assert_eq!((node.charged(), pool.reserved()), (0, 0));
}

#[cfg(feature = "claims")]
fn arrow_claim() {
    use arrow_buffer::{Buffer, MutableBuffer, TrackingMemoryPool};
    use datafusion::execution::memory_pool::arrow::ArrowMemoryPool;
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(64));
    let adapter = ArrowMemoryPool::new(pool.clone(), MemoryConsumer::new("claim"));
    let other = TrackingMemoryPool::default();
    let mut buf = MutableBuffer::try_with_capacity(65).unwrap();
    let cap = buf.capacity();
    let before = pool.reserved();
    buf.claim(&adapter);
    let claimed = pool.reserved();
    buf.try_resize(129, 7).unwrap();
    let resized = pool.reserved();
    let grown = buf.capacity();
    assert_eq!(grown, 256);
    let buf: Buffer = buf.into();
    let slice = buf.slice_with_length(128, 1);
    slice.claim(&other);
    assert_eq!(
        (
            before,
            cap,
            claimed,
            resized,
            pool.reserved(),
            other.allocated()
        ),
        (0, 128, 128, 129, 0, 256)
    );
    println!(
        "{}",
        json!({"case":"arrow_claim","limit":64,"before":before,"capacity":cap,"claimed":claimed,"after_growth":resized,"grown_capacity":grown,"after_slice_reclaim":pool.reserved(),"other":other.allocated()})
    );
    drop((slice, buf));
    assert_eq!(other.allocated(), 0);
    let mut empty = MutableBuffer::try_with_capacity(64).unwrap();
    empty.claim(&adapter);
    empty.try_shrink_to_fit().unwrap();
    assert_eq!((empty.capacity(), pool.reserved()), (0, 64));
    println!(
        "{}",
        json!({"case":"arrow_shrink_empty","capacity":empty.capacity(),"reserved":pool.reserved()})
    );
    drop(empty);
    assert_eq!(pool.reserved(), 0);
}

fn main() {
    let repair = std::env::args()
        .nth(1)
        .is_some_and(|s| s == "--expect-repair");
    admission(repair);
    aliasing();
    floor_after_rollback(repair);
    panic_rollback(repair);
    #[cfg(feature = "claims")]
    arrow_claim();
}
