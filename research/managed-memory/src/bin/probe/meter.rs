// SPDX-License-Identifier: Apache-2.0
//! One measurement window, one canonical greedy pool; one query per process
//! except the two-query shared probe.
//! No allocations, panics, callbacks or locks in the GlobalAlloc event path.
use datafusion::common::Result;
use datafusion::common::managed_memory::ManagedBackend;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryLimit, MemoryPool, MemoryReservation,
};
use serde_json::{Value, json};
use std::alloc::{AllocError, Allocator, Global, GlobalAlloc, Layout};
use std::fmt;
use std::io::Read;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicIsize, AtomicUsize, Ordering::Relaxed};

#[cfg(feature = "resident")]
static INNER: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
#[cfg(not(feature = "resident"))]
static INNER: std::alloc::System = std::alloc::System;

struct Gauge {
    now: AtomicIsize,
    hi: AtomicIsize,
    lo: AtomicIsize,
}
impl Gauge {
    const fn zero() -> Self {
        Self {
            now: AtomicIsize::new(0),
            hi: AtomicIsize::new(0),
            lo: AtomicIsize::new(0),
        }
    }
    fn add(&self, delta: isize) {
        let n = self.now.fetch_add(delta, Relaxed).wrapping_add(delta);
        if delta > 0 {
            self.hi.fetch_max(n, Relaxed);
        }
        if delta < 0 {
            self.lo.fetch_min(n, Relaxed);
        }
    }
    fn reset(&self) {
        let n = self.value();
        self.hi.store(n, Relaxed);
        self.lo.store(n, Relaxed);
    }
    fn value(&self) -> isize {
        self.now.load(Relaxed)
    }
    fn peak(&self) -> isize {
        self.hi.load(Relaxed)
    }
}

static RUST: Gauge = Gauge::zero();
static POOL: Gauge = Gauge::zero();
static MANAGED_GRANT: Gauge = Gauge::zero();
static BACKEND: Gauge = Gauge::zero();
static DRIFT: Gauge = Gauge::zero();
static TRAFFIC: AtomicUsize = AtomicUsize::new(0);
static REALLOCS: AtomicUsize = AtomicUsize::new(0);
static BACKEND_CALLS: AtomicUsize = AtomicUsize::new(0);
static UNCOVERED: AtomicUsize = AtomicUsize::new(0);
static REFUSED: AtomicUsize = AtomicUsize::new(0);
static FIRST_REFUSAL: std::sync::OnceLock<(isize, usize, usize)> =
    std::sync::OnceLock::new();
static INFALLIBLE: AtomicUsize = AtomicUsize::new(0);

fn allocated(delta: isize) {
    RUST.add(delta);
    DRIFT.add(delta);
    if delta > 0 {
        TRAFFIC.fetch_add(delta as usize, Relaxed);
    }
}

struct Observer;
#[global_allocator]
static ALLOC: Observer = Observer;

// SAFETY: forward each original layout and pointer to exactly one allocator.
// No attempt is made to gate allocation, examine pointer contents or unwind.
unsafe impl GlobalAlloc for Observer {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { INNER.alloc(layout) };
        if !p.is_null() {
            allocated(layout.size() as isize);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { INNER.alloc_zeroed(layout) };
        if !p.is_null() {
            allocated(layout.size() as isize);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { INNER.dealloc(p, layout) };
        allocated(-(layout.size() as isize));
    }
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = unsafe { INNER.realloc(p, layout, new_size) };
        if !p.is_null() {
            REALLOCS.fetch_add(1, Relaxed);
            allocated((new_size as isize).wrapping_sub(layout.size() as isize));
        }
        p
    }
}

#[derive(Debug)]
pub(super) struct ObservedPool(pub(super) GreedyMemoryPool);
impl fmt::Display for ObservedPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
fn reserved(r: &MemoryReservation, delta: isize) {
    POOL.add(delta);
    DRIFT.add(-delta);
    if r.consumer().name() == "ManagedMemory" {
        MANAGED_GRANT.add(delta);
    }
}
impl MemoryPool for ObservedPool {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn reserved(&self) -> usize {
        self.0.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.0.memory_limit()
    }
    fn grow(&self, r: &MemoryReservation, n: usize) {
        self.0.grow(r, n);
        INFALLIBLE.fetch_add(n, Relaxed);
        reserved(r, n as isize);
    }
    fn try_grow(&self, r: &MemoryReservation, n: usize) -> Result<()> {
        let observation = (RUST.value(), self.0.reserved(), n);
        let outcome = self.0.try_grow(r, n);
        if outcome.is_ok() {
            reserved(r, n as isize);
        } else {
            let _ = FIRST_REFUSAL.set(observation);
            REFUSED.fetch_add(1, Relaxed);
        }
        outcome
    }
    fn shrink(&self, r: &MemoryReservation, n: usize) {
        self.0.shrink(r, n);
        reserved(r, -(n as isize));
    }
}

#[derive(Debug)]
pub(super) struct Backend;

impl Backend {
    // Safe to interpret when backend events are serialized, as in these probes:
    // no overlapping managed backend allocations or frees.
    fn observe_cover(additional: isize) {
        let needed = BACKEND.value().saturating_add(additional);
        if MANAGED_GRANT.value() < needed || POOL.value() < needed {
            UNCOVERED.fetch_add(1, Relaxed);
        }
    }

    pub(super) fn uncovered() -> usize {
        UNCOVERED.load(Relaxed)
    }
}

pub(super) fn counters() -> (usize, usize) {
    (BACKEND_CALLS.load(Relaxed), REFUSED.load(Relaxed))
}

// SAFETY: as in GlobalBackend. Count requested bytes only after success and
// through the end of deallocation, separately from the padded ledger charge.
unsafe impl ManagedBackend for Backend {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        BACKEND_CALLS.fetch_add(1, Relaxed);
        Self::observe_cover(layout.size() as isize);
        let p = Global.allocate(layout)?;
        BACKEND.add(layout.size() as isize);
        Ok(p)
    }
    unsafe fn deallocate(&self, p: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(p, layout) };
        Self::observe_cover(0);
        BACKEND.add(-(layout.size() as isize));
    }
}

#[derive(Clone, Copy)]
pub(super) struct Point {
    live: isize,
    reserved: isize,
    grant: isize,
    backend: isize,
    drift: isize,
    rss: usize,
    hwm: usize,
    allocator: Option<[usize; 3]>,
}
impl Point {
    pub(super) fn read() -> Self {
        let mut buf = [0u8; 8192];
        let size = std::fs::File::open("/proc/self/status")
            .unwrap()
            .read(&mut buf)
            .unwrap();
        let status = std::str::from_utf8(&buf[..size]).unwrap();
        let kb = |prefix: &str| {
            status
                .lines()
                .find_map(|x| x.strip_prefix(prefix))
                .unwrap()
                .split_whitespace()
                .next()
                .unwrap()
                .parse::<usize>()
                .unwrap()
                * 1024
        };
        #[cfg(feature = "resident")]
        let allocator = {
            use tikv_jemalloc_ctl::{epoch, stats};
            epoch::advance().unwrap();
            Some([
                stats::allocated::read().unwrap(),
                stats::active::read().unwrap(),
                stats::resident::read().unwrap(),
            ])
        };
        #[cfg(not(feature = "resident"))]
        let allocator = None;
        Self {
            live: RUST.value(),
            reserved: POOL.value(),
            grant: MANAGED_GRANT.value(),
            backend: BACKEND.value(),
            drift: DRIFT.value(),
            rss: kb("VmRSS:"),
            hwm: kb("VmHWM:"),
            allocator,
        }
    }
    pub(super) fn start() -> Self {
        let start = Self::read();
        assert_eq!((start.reserved, start.grant, start.backend), (0, 0, 0));
        assert_eq!(start.drift, start.live);
        for g in [&RUST, &POOL, &MANAGED_GRANT, &BACKEND, &DRIFT] {
            g.reset();
        }
        for c in [
            &TRAFFIC,
            &REALLOCS,
            &BACKEND_CALLS,
            &UNCOVERED,
            &REFUSED,
            &INFALLIBLE,
        ] {
            c.store(0, Relaxed);
        }
        start
    }
    pub(super) fn json(&self) -> Value {
        json!({"rust_live":self.live,"pool":self.reserved,"managed_grant":self.grant,"backend_live":self.backend,
               "drift":self.drift,"rss":self.rss,"rss_hwm":self.hwm,
               "jemalloc":self.allocator.map(|[allocated,active,resident]|json!({"allocated":allocated,"active":active,"resident":resident}))})
    }
    pub(super) fn finish(&self) -> Value {
        let peak_live = RUST.peak();
        let peak_pool = POOL.peak();
        let peak_grant = MANAGED_GRANT.peak();
        let peak_backend = BACKEND.peak();
        let peak_drift = DRIFT.peak();
        let low_drift = DRIFT.lo.load(Relaxed);
        let traffic = TRAFFIC.load(Relaxed);
        let reallocs = REALLOCS.load(Relaxed);
        let calls = BACKEND_CALLS.load(Relaxed);
        let refused = REFUSED.load(Relaxed);
        let infallible = INFALLIBLE.load(Relaxed);
        let first_denied = FIRST_REFUSAL.get().map(|(live,pool,request)| {
            json!({"rust_delta":live - self.live,"pool":pool,"requested":request})
        });
        json!({"first_denied":first_denied, "rust_peak":peak_live, "rust_peak_delta":peak_live-self.live, "pool_peak":peak_pool,
               "grant_peak":peak_grant,"backend_peak":peak_backend,"positive_growth":traffic,"reallocs":reallocs,
               "backend_calls":calls,"pool_refusals":refused,"infallible_bytes":infallible,
               "drift_peak":peak_drift,"drift_peak_delta":peak_drift-self.drift,"drift_min_delta":low_drift-self.drift})
    }
}
