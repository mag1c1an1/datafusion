// SPDX-License-Identifier: Apache-2.0
use std::io::Cursor as Input;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::*;
use crate::budget::Node;
use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use datafusion::prelude::SessionContext;
use futures::StreamExt;
use proptest::{prelude::*, test_runner::RngSeed};

const N: usize = UNIT / 8;

fn setup(cap: usize) -> (Node, Run) {
    let (node, mut runs) = Node::start(cap, &[cap]);
    (node, runs.pop().unwrap())
}
fn input(v: &[i64]) -> Input<Vec<u8>> {
    Input::new(v.iter().flat_map(|x| x.to_ne_bytes()).collect())
}
async fn extract(mut stream: SendableRecordBatchStream) -> Result<Vec<i64>> {
    let mut result = Vec::new();
    while let Some(batch) = stream.next().await {
        let b = batch?;
        let array = b.column(0).as_primitive::<Int64Type>();
        result.extend_from_slice(array.values());
    }
    Ok(result)
}

#[tokio::test]
async fn differential_against_real_datafusion() -> Result<()> {
    let src: Vec<_> = [i64::MIN, i64::MAX, 0, -3, 91, -18, 6, 6, 3]
        .into_iter()
        .cycle()
        .take(7 * N + 3)
        .collect();
    let ctx = SessionContext::new();
    let batch = RecordBatch::try_from_iter([(
        "v",
        Arc::new(Int64Array::from(src.clone())) as ArrayRef,
    )])?;
    ctx.register_batch("t", batch)?;
    let (node, run) = setup(3 * UNIT);
    let (stats, sorted) =
        external_sort(run, input(&src), src.len(), N, src.len() * 16).await?;
    assert_eq!((stats.runs, stats.passes), (8, 3));
    assert_eq!(node.stats().live_peak, 3 * UNIT);
    assert_eq!(node.stats().held, 0);
    let df = ctx.sql("SELECT v FROM t ORDER BY v").await?;
    assert_eq!(
        extract(sorted).await?,
        extract(df.execute_stream().await?).await?
    );
    assert_eq!(node.stats().held, 0);
    let (node, run) = setup(UNIT);
    let proj = project(run, input(&src), src.len(), N)?;
    let df = ctx.sql("SELECT v+1 AS w FROM t WHERE v%2=0").await?;
    assert_eq!(
        extract(proj).await?,
        extract(df.execute_stream().await?).await?
    );
    assert_eq!(node.stats().held, 0);
    let (node, run) = setup(5 * UNIT);
    let (stats, stream) =
        range_sort(run, input(&src), src.len(), N, 24 * src.len()).await?;
    assert!(stats.split_pages > 0);
    assert!(stats.peak <= stats.grant);
    assert_eq!(stream.schema().field(0).name(), "w");
    let df = ctx
        .sql("SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w")
        .await?;
    assert_eq!(
        extract(stream).await?,
        extract(df.execute_stream().await?).await?
    );
    assert_eq!(node.stats().held, 0);
    Ok(())
}

struct Observed {
    count: Arc<AtomicUsize>,
    heap: Heap,
    required: usize,
}
impl Read for Observed {
    fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        assert!(self.heap.held() >= self.required);
        dst.fill(0);
        self.count.fetch_add(1, Ordering::SeqCst);
        Ok(dst.len())
    }
}

#[tokio::test]
async fn authorize_before_read_and_refuse_without_advancing() -> Result<()> {
    for (cap, disk) in [(3 * UNIT - 1, usize::MAX), (3 * UNIT, UNIT - 1)] {
        let (node, run) = setup(cap);
        let count = Arc::new(AtomicUsize::new(0));
        let reader = Observed {
            count: count.clone(),
            heap: run.heap(),
            required: 3 * UNIT,
        };
        let r = external_sort(run, reader, 4 * N, N, disk).await;
        assert!(matches!(r, Err(DataFusionError::ResourcesExhausted(_))));
        assert_eq!(count.load(Ordering::SeqCst), 0);
        assert_eq!(node.stats().held, 0);
    }
    let (node, run) = setup(UNIT);
    let count = Arc::new(AtomicUsize::new(0));
    let heap = run.heap();
    let reader = Observed {
        count: count.clone(),
        heap: heap.clone(),
        required: UNIT,
    };
    let mut stream = project(run, reader, 2 * N, N)?;
    assert_eq!(count.load(Ordering::SeqCst), 0);
    let batch = stream.next().await.unwrap()?;
    let column = batch.column(0).slice(1, 1);
    drop(batch);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(matches!(
        stream.next().await,
        Some(Err(DataFusionError::ResourcesExhausted(_)))
    ));
    assert!(stream.next().await.is_none());
    assert_eq!(heap.check_open(), Err(Denied::Closed));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert_eq!(node.stats().held, UNIT);
    drop(column);
    assert_eq!(node.stats().held, 0);
    Ok(())
}

#[tokio::test]
async fn short_input_is_terminal_and_cleans_up() -> Result<()> {
    let (node, run) = setup(3 * UNIT);
    let r = external_sort(run, input(&[1, 2]), 100, N, usize::MAX).await;
    assert!(matches!(r, Err(DataFusionError::IoError(_))));
    assert_eq!(node.stats().held, 0);
    let (node, run) = setup(UNIT);
    let mut s = project(run, input(&[1, 2]), 5, N)?;
    assert!(matches!(
        s.next().await,
        Some(Err(DataFusionError::IoError(_)))
    ));
    assert!(s.next().await.is_none());
    assert_eq!(node.stats().held, 0);
    Ok(())
}

struct Gate {
    entered: Option<tokio::sync::oneshot::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}
impl Read for Gate {
    fn read(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        self.entered.take().unwrap().send(()).unwrap();
        self.release.recv_timeout(Duration::from_secs(5)).unwrap();
        dst.fill(0);
        Ok(dst.len())
    }
}

#[tokio::test]
async fn abort_while_reading_does_not_reclaim_worker_storage() {
    for pages in [1, 3, 5] {
        let cap = pages * UNIT;
        let (node, run) = setup(cap);
        let h = run.heap();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (done, release) = std::sync::mpsc::channel();
        let io = Gate {
            entered: Some(entered),
            release,
        };
        let mut tasks = datafusion::common::runtime::JoinSet::new();
        let task = tasks.spawn(async move {
            if pages == 5 {
                let _ = range_sort(run, io, N, N, usize::MAX).await;
            } else if pages == 3 {
                let _ = external_sort(run, io, N, N, usize::MAX).await;
            } else {
                let _ = project(run, io, N, N).unwrap().next().await;
            }
        });
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
        assert_eq!(h.check_open(), Err(Denied::Closed));
        // The exchange returns four idle pages when its coordinator exits.
        assert_eq!(node.stats().held, if pages == 5 { UNIT } else { cap });
        done.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while node.stats().held != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}

#[test]
fn skew_and_backpressure_with_one_blocking_thread() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    rt.block_on(async {
        for value in [-2, 0, 1] {
            let src = vec![value; 101 * N];
            let (node, run) = setup(5 * UNIT);
            tokio::time::timeout(Duration::from_secs(5), async {
                let (stats, mut s) =
                    range_sort(run, input(&src), src.len(), N, 24 * src.len())
                        .await
                        .unwrap();
                assert_eq!(stats.split_pages, 0);
                assert_eq!(
                    stats.rows,
                    match value {
                        -2 => [src.len(), 0],
                        0 => [0, src.len()],
                        _ => [0, 0],
                    }
                );
                assert!(stats.peak <= stats.grant);
                if value == 1 {
                    assert!(s.next().await.is_none());
                } else {
                    let retain = s.next().await.unwrap().unwrap().column(0).slice(0, 1);
                    drop(s);
                    assert_eq!(node.stats().held, UNIT);
                    assert_eq!(retain.as_primitive::<Int64Type>().value(0), value + 1);
                }
                assert_eq!(node.stats().held, 0);
            })
            .await
            .unwrap();
        }
    });
}

#[tokio::test]
async fn exchange_rejects_before_io_and_cleans_up_partial_error() {
    for (cap, disk) in [(5 * UNIT - 1, usize::MAX), (5 * UNIT, 3 * UNIT - 1)] {
        let (node, run) = setup(cap);
        let count = Arc::new(AtomicUsize::new(0));
        let reader = Observed {
            count: count.clone(),
            heap: run.heap(),
            required: 5 * UNIT,
        };
        let failed = range_sort(run, reader, N, N, disk).await;
        assert!(matches!(
            failed,
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        assert_eq!((count.load(Ordering::SeqCst), node.stats().held), (0, 0));
    }
    let (node, run) = setup(5 * UNIT);
    let failed = range_sort(run, input(&[2; 5 * N + 1]), 6 * N, N, usize::MAX).await;
    assert!(matches!(failed, Err(DataFusionError::IoError(_))));
    tokio::time::timeout(Duration::from_secs(5), async {
        while node.stats().held != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig { cases:128, rng_seed:RngSeed::Fixed(8711), ..ProptestConfig::default() })]
    #[test]
    fn generated_streams(v in prop::collection::vec(any::<i64>(),0..500),pages in 1usize..5) {
        let rt=tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            let page_rows=pages*N;
            let (node,run)=setup(3*UNIT*pages);
            let (metrics,s)=external_sort(run,input(&v),v.len(),page_rows,16*v.len()).await.unwrap();
            let mut reference=v.clone();
            reference.sort();
            assert_eq!(extract(s).await.unwrap(),reference);
            assert_eq!(metrics.runs,v.len().div_ceil(page_rows));
            assert_eq!(metrics.written,8*v.len() as u128*(1+metrics.passes as u128));
            assert!(node.stats().peak<=3*UNIT*pages);
            assert_eq!(node.stats().held,0);
            let (node,run)=setup(UNIT*pages);
            let s=project(run,input(&v),v.len(),page_rows).unwrap();
            let mut expected:Vec<_>=v.iter().filter(|&&x|x%2==0).map(|&x|x+1).collect();
            assert_eq!(extract(s).await.unwrap(),expected);
            assert_eq!(node.stats().held,0);
            let (node,run)=setup(5*UNIT*pages);
            let (stats,s)=range_sort(run,input(&v),v.len(),page_rows,24*v.len()).await.unwrap();
            expected.sort();
            let n=expected.partition_point(|x|*x<0);
            assert_eq!(stats.rows,[n,expected.len()-n]);
            assert_eq!(extract(s).await.unwrap(),expected);
            assert!(stats.peak<=stats.grant);
            assert_eq!(node.stats().held,0);
        })
    }
}
struct PanickingReader;
impl Read for PanickingReader {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        panic!("injected worker failure")
    }
}

#[tokio::test]
async fn worker_unwind_becomes_stream_error_and_drops_workspace() {
    let (node, run) = setup(UNIT);
    let mut s = project(run, PanickingReader, N, N).unwrap();
    assert!(matches!(
        s.next().await,
        Some(Err(DataFusionError::Execution(_)))
    ));
    assert!(s.next().await.is_none());
    assert_eq!((node.stats().held, node.stats().peak), (0, UNIT));
    let (node, run) = setup(3 * UNIT);
    let result = external_sort(run, PanickingReader, N, N, usize::MAX).await;
    assert!(matches!(result, Err(DataFusionError::Execution(_))));
    assert_eq!((node.stats().held, node.stats().peak), (0, 3 * UNIT));
    let (node, run) = setup(5 * UNIT);
    let result = range_sort(run, PanickingReader, N, N, usize::MAX).await;
    assert!(matches!(result, Err(DataFusionError::Execution(_))));
    assert_eq!((node.stats().held, node.stats().peak), (0, 5 * UNIT));
}
