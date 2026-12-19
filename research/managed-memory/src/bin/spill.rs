// SPDX-License-Identifier: Apache-2.0
//! Check actual payload layouts independently of the ledger. All inputs are
//! a whole number of deliberately unusual pages. This is a canary, not an
//! allocator that authorizes or attributes arbitrary allocations.
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{self, Read};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use datafusion::common::{DataFusionError, Result};
use futures::StreamExt;
use memory_lab::budget::{Node, UNIT};
use memory_lab::pipeline::external_sort;
use serde_json::json;

const PAGE: usize = 37 * UNIT;
const WIDTH: usize = PAGE / 8;
const RUNS: usize = 257;
const ROWS: usize = WIDTH * RUNS;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
static CALLS: AtomicUsize = AtomicUsize::new(0);
static READS: AtomicUsize = AtomicUsize::new(0);

struct Observe;
#[global_allocator]
static OBSERVE: Observe = Observe;
fn matches(layout: Layout) -> bool {
    layout.size() == PAGE && layout.align() == UNIT
}
fn record(layout: Layout, p: *mut u8) {
    if !p.is_null() && matches(layout) {
        CALLS.fetch_add(1, SeqCst);
        let live = LIVE.fetch_add(PAGE, SeqCst).wrapping_add(PAGE);
        PEAK.fetch_max(live, SeqCst);
    }
}
// SAFETY: unchanged layouts and pointers, no callbacks or allocations in the
// observer. The GlobalAlloc default realloc uses these same hooks.
unsafe impl GlobalAlloc for Observe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        record(layout, p);
        p
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        record(layout, p);
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
        if matches(layout) {
            LIVE.fetch_sub(PAGE, SeqCst);
        }
    }
}

struct Descending(usize);
impl Read for Descending {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        assert_eq!(LIVE.load(SeqCst), 3 * PAGE);
        assert_eq!(buf.len(), PAGE);
        for dst in buf.as_chunks_mut::<8>().0 {
            self.0 -= 1;
            dst.copy_from_slice(&(self.0 as i64).to_ne_bytes());
        }
        READS.fetch_add(1, SeqCst);
        Ok(buf.len())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    for case in ["too_small", "stream", "retained"] {
        assert_eq!(LIVE.load(SeqCst), 0);
        for c in [&PEAK, &READS, &CALLS] {
            c.store(0, SeqCst);
        }
        let cap = 3 * PAGE - usize::from(case == "too_small");
        let (node, mut runs) = Node::start(cap, &[cap]);
        let result = external_sort(
            runs.pop().unwrap(),
            Descending(ROWS),
            ROWS,
            WIDTH,
            16 * ROWS,
        )
        .await;
        let mut rows = 0;
        let mut held = Vec::new();
        let mut spill = None;
        let mut refused = false;
        match result {
            Err(DataFusionError::ResourcesExhausted(_)) if case == "too_small" => {
                refused = true;
                assert_eq!(READS.load(SeqCst), 0);
                assert_eq!(CALLS.load(SeqCst), 2);
            }
            Err(e) => return Err(e),
            Ok((facts, mut stream)) => {
                assert_eq!(READS.load(SeqCst), RUNS);
                assert_eq!(LIVE.load(SeqCst), 0);
                assert_eq!((facts.runs, facts.passes), (RUNS, 9));
                spill = Some(
                    json!({"runs":facts.runs,"passes":facts.passes,"file_bytes_written":facts.written,"file_content_peak":facts.disk_peak}),
                );
                while let Some(batch) = stream.next().await {
                    let b = match batch {
                        Err(DataFusionError::ResourcesExhausted(_))
                            if case == "retained" =>
                        {
                            refused = true;
                            break;
                        }
                        other => other?,
                    };
                    let a = b.column(0).as_primitive::<Int64Type>();
                    assert_eq!(a.len(), WIDTH);
                    for &value in a.values() {
                        assert_eq!(value, rows as i64);
                        rows += 1;
                    }
                    assert_eq!(LIVE.load(SeqCst), node.stats().held);
                    if case == "retained" {
                        held.push(a.slice(0, 1));
                    }
                }
                assert_eq!(rows, if case == "retained" { 3 * WIDTH } else { ROWS });
                assert_eq!(CALLS.load(SeqCst), 3 + rows / WIDTH);
            }
        }
        assert_eq!(refused, case != "stream");
        let outstanding = node.stats().held;
        assert_eq!(outstanding, held.len() * PAGE);
        assert_eq!(LIVE.load(SeqCst), outstanding);
        drop(held);
        let end = node.stats();
        assert_eq!((end.held, end.live, LIVE.load(SeqCst)), (0, 0, 0));
        assert_eq!(end.peak, PEAK.load(SeqCst));
        assert!(end.peak <= cap);
        println!(
            "{}",
            json!({"case":case,"input_rows":ROWS,"page":PAGE,"limit":cap,"reads":READS.load(SeqCst),
            "output_rows":rows,"refused":refused,"spill":spill,"ledger_peak":end.peak,"layout_peak":PEAK.load(SeqCst),
            "layout_calls":CALLS.load(SeqCst),"retained_bytes":outstanding,"after_drop":end.held})
        );
    }
    exchange().await
}
struct Alternating(usize);
impl Read for Alternating {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        assert!((PAGE..=5 * PAGE).contains(&LIVE.load(SeqCst)));
        assert_eq!(buf.len(), PAGE);
        for dst in buf.as_chunks_mut::<8>().0 {
            let i = self.0 as i64;
            let v = if i % 2 == 0 { i } else { -i - 1 };
            dst.copy_from_slice(&v.to_ne_bytes());
            self.0 += 1;
        }
        READS.fetch_add(1, SeqCst);
        Ok(buf.len())
    }
}

async fn exchange() -> Result<()> {
    use memory_lab::pipeline::range_sort;
    for case in ["exchange_small", "exchange", "exchange_retained"] {
        assert_eq!(LIVE.load(SeqCst), 0);
        for c in [&PEAK, &READS, &CALLS] {
            c.store(0, SeqCst);
        }
        let cap = 5 * PAGE - usize::from(case == "exchange_small");
        let (node, mut runs) = Node::start(cap, &[cap]);
        let mut rows = 0;
        let mut held = Vec::new();
        let mut refused = false;
        let mut spill = None;
        let result =
            range_sort(runs.pop().unwrap(), Alternating(0), ROWS, WIDTH, 24 * ROWS).await;
        match result {
            Err(DataFusionError::ResourcesExhausted(_)) if case == "exchange_small" => {
                refused = true;
                assert_eq!(READS.load(SeqCst), 0);
                assert_eq!(CALLS.load(SeqCst), 0);
            }
            Err(e) => return Err(e),
            Ok((facts, mut stream)) => {
                assert_eq!(facts.grant, cap);
                assert_eq!(facts.rows, [ROWS / 2, ROWS / 2]);
                assert_eq!(facts.passes, [8, 8]);
                assert_eq!(facts.split_pages, RUNS);
                assert_eq!(LIVE.load(SeqCst), 0);
                assert_eq!(READS.load(SeqCst), RUNS);
                assert!(PEAK.load(SeqCst) <= facts.peak && facts.peak <= cap);
                spill = Some(json!({"partition_rows":facts.rows,"passes":facts.passes,
                    "split_pages":facts.split_pages, "before_output_charge_peak":facts.peak}));
                while let Some(output) = stream.next().await {
                    let b = match output {
                        Err(DataFusionError::ResourcesExhausted(_))
                            if case == "exchange_retained" =>
                        {
                            refused = true;
                            break;
                        }
                        other => other?,
                    };
                    let a = b.column(0).as_primitive::<Int64Type>();
                    assert_eq!(a.len(), WIDTH);
                    for &v in a.values() {
                        assert_eq!(v, 2 * rows as i64 - (ROWS as i64) + 1);
                        rows += 1;
                    }
                    if case == "exchange_retained" {
                        held.push(a.slice(0, 1));
                    }
                }
                assert_eq!(
                    rows,
                    if case == "exchange_retained" {
                        5 * WIDTH
                    } else {
                        ROWS
                    }
                );
                assert_eq!(CALLS.load(SeqCst), RUNS + 6 + rows / WIDTH);
                assert!(stream.next().await.is_none());
            }
        }
        assert_eq!(refused, case != "exchange");
        let retained = node.stats().held;
        assert_eq!(retained, held.len() * PAGE);
        assert_eq!(LIVE.load(SeqCst), retained);
        drop(held);
        assert_eq!((node.stats().held, LIVE.load(SeqCst)), (0, 0));
        assert!(PEAK.load(SeqCst) <= node.stats().peak && node.stats().peak <= cap);
        println!(
            "{}",
            json!({"case":case,"input_rows":ROWS,"page":PAGE,"limit":cap,"reads":READS.load(SeqCst),
            "output_rows":rows,"refused":refused,"spill":spill,"ledger_peak":node.stats().peak,
            "layout_peak":PEAK.load(SeqCst),"layout_calls":CALLS.load(SeqCst),
            "retained_bytes":retained,"after_drop":node.stats().held})
        );
    }
    Ok(())
}
