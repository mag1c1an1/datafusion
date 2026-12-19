// SPDX-License-Identifier: Apache-2.0
//! Same binary, System allocator, no measurement hooks. Separate SQL execution
//! and allocation comparisons. Do not compare across unlike benchmark pairs.
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use arrow_buffer::{Buffer, MutableBuffer};
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use datafusion::common::managed_memory::{GlobalBackend, ManagedVec};
use datafusion::datasource::MemTable;
use datafusion::execution::memory_pool::{
    GreedyMemoryPool, MemoryPool, managed::NodeMemoryManager,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use memory_lab::budget::Node;

const CAP: usize = 64 << 20;
fn order<T, const N: usize>(mut list: [T; N]) -> [T; N] {
    if std::env::var_os("REVERSE").is_some() {
        list.reverse();
    }
    list
}
struct Plain(MutableBuffer);
impl AsRef<[u8]> for Plain {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

fn blocks(c: &mut Criterion) {
    let mut group = c.benchmark_group("payload");
    let (node, run) = Node::start(CAP, &[CAP]);
    let heap = run[0].heap();
    let parent: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(CAP));
    let manager = NodeMemoryManager::new(parent, Arc::new(GlobalBackend));
    let query = manager.register_query(CAP);
    let lease = query.new_lease(64 * 1024);
    for n in [128, 4096, 65536, 1048576] {
        for case in order(["plain", "exact", "vec", "lease"]) {
            group.bench_with_input(BenchmarkId::new(case, n), &n, |b, &n| match case {
                "plain" => b.iter(|| {
                    let data = MutableBuffer::try_from_len_zeroed(black_box(n)).unwrap();
                    black_box(Buffer::from(Bytes::from_owner(Plain(data))))
                }),
                "exact" => {
                    b.iter(|| black_box(heap.block(black_box(n)).unwrap().freeze()))
                }
                "vec" => b.iter(|| {
                    let mut v = Vec::new();
                    v.try_reserve_exact(black_box(n)).unwrap();
                    v.resize(n, 0_u8);
                    black_box(Buffer::from_vec(v))
                }),
                "lease" => b.iter(|| {
                    let mut v = ManagedVec::new_in(lease.allocator());
                    v.try_reserve_exact(black_box(n)).unwrap();
                    v.try_resize(n, 0_u8).unwrap();
                    black_box(v.into_buffer())
                }),
                _ => unreachable!(),
            });
        }
        assert_eq!((node.stats().held, manager.charged()), (0, 0));
        lease.release_unused();
    }
    group.finish();
}

fn sql(c: &mut Criterion) {
    const N: usize = 131072;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut group = c.benchmark_group("sql");
    for (workload, groups) in [("identity", 0), ("few", 128), ("many", 65536)] {
        let mut batches = Vec::new();
        for start in (0..N).step_by(4096) {
            let k = Int64Array::from_iter_values(
                (start..start + 4096).map(|v| (v % groups.max(1)) as i64),
            );
            let v = Int64Array::from_iter_values(start as i64..(start + 4096) as i64);
            batches.push(
                RecordBatch::try_from_iter([
                    ("k", Arc::new(k) as ArrayRef),
                    ("v", Arc::new(v)),
                ])
                .unwrap(),
            );
        }
        let table =
            Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap());
        let statement = if groups == 0 {
            "SELECT k,v FROM t"
        } else {
            "SELECT k,sum(v) FROM t GROUP BY k"
        };
        for managed in order([false, true]) {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(CAP));
            let node = Arc::new(NodeMemoryManager::new(
                pool.clone(),
                Arc::new(GlobalBackend),
            ));
            let mut config = SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(4096);
            if managed {
                config = config.with_managed_memory(node.clone(), CAP);
            }
            let env = RuntimeEnvBuilder::new()
                .with_memory_pool(if managed {
                    node.memory_pool()
                } else {
                    pool.clone()
                })
                .build_arc()
                .unwrap();
            let ctx = SessionContext::new_with_config_rt(config, env);
            ctx.register_table("t", table.clone()).unwrap();
            let df = runtime.block_on(ctx.sql(statement)).unwrap();
            let run = || runtime.block_on(df.clone().collect()).unwrap();
            let check = run();
            assert_eq!(
                check.iter().map(|b| b.num_rows()).sum::<usize>(),
                if groups == 0 { N } else { groups }
            );
            assert_eq!(
                check
                    .iter()
                    .map(|b| b
                        .column(1)
                        .as_primitive::<Int64Type>()
                        .values()
                        .iter()
                        .sum::<i64>())
                    .sum::<i64>(),
                (N * (N - 1) / 2) as i64
            );
            if groups > 0 && managed {
                assert!(node.charged() > 0);
            }
            drop(check);
            let mode = if managed { "managed" } else { "legacy" };
            group.bench_function(BenchmarkId::new(workload, mode), |b| {
                b.iter(|| black_box(run()))
            });
            assert_eq!((node.charged(), pool.reserved()), (0, 0));
        }
    }
    group.finish();
}

fn contention(c: &mut Criterion) {
    let mut group = c.benchmark_group("contention");
    for workers in [1, 4, 8] {
        for mode in order(["separate", "shared", "fixed"]) {
            group.bench_function(BenchmarkId::new(mode, workers), |b| {
                b.iter_custom(|iterations| {
                    let mut keep = Vec::new();
                    if mode == "fixed" {
                        let (node, mut runs) = Node::start(CAP, &[CAP]);
                        keep = runs
                            .pop()
                            .unwrap()
                            .partition(&vec![CAP / workers; workers])
                            .unwrap();
                        assert_eq!(node.stats().held, CAP);
                    } else if mode == "shared" {
                        keep.extend(Node::start(CAP, &vec![CAP; workers]).1);
                    } else {
                        for _ in 0..workers {
                            keep.extend(Node::start(CAP, &[CAP]).1);
                        }
                    }
                    let gate = std::sync::Barrier::new(workers + 1);
                    std::thread::scope(|scope| {
                        for run in &keep {
                            let h = run.heap();
                            let wait = &gate;
                            scope.spawn(move || {
                                wait.wait();
                                for _ in 0..iterations {
                                    for _ in 0..512 {
                                        drop(black_box(h.block(128).unwrap()));
                                    }
                                }
                                wait.wait();
                            });
                        }
                        let t = datafusion::common::instant::Instant::now();
                        gate.wait();
                        gate.wait();
                        t.elapsed()
                    })
                })
            });
        }
    }
    group.finish();
}

criterion_group! {
    name=measure;
    config=Criterion::default().without_plots().sample_size(40)
        .warm_up_time(Duration::from_millis(700)).measurement_time(Duration::from_secs(2));
    targets=blocks,sql,contention
}
criterion_main!(measure);
