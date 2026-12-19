// SPDX-License-Identifier: Apache-2.0
//! Compiled as two standalone binaries by scripts/compare.sh. No application changes.
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use criterion::{Criterion, criterion_group, criterion_main};
use datafusion::arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use datafusion::arrow::datatypes::Int64Type;
use datafusion::datasource::MemTable;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};

const ROWS: usize = 131072;
const CAP: usize = 64 << 20;

fn compare(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let label = std::env::var("MODE").unwrap();
    #[cfg(not(feature = "branch"))]
    assert_eq!(label, "main");
    #[cfg(feature = "branch")]
    assert!(matches!(label.as_str(), "legacy" | "managed"));
    let mut group = c.benchmark_group(&label);
    for case in ["identity", "clustered", "random"] {
        let mut state = 50505u64;
        let mut expected = vec![None; ROWS / 2];
        let mut batches = Vec::new();
        for start in (0..ROWS).step_by(4096) {
            let keys = Int64Array::from_iter_values((start..start + 4096).map(|i| {
                let key = if case == "random" {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    state as usize >> 48
                } else {
                    i / 1024
                };
                *expected[key].get_or_insert(0_i64) += i as i64;
                key as i64
            }));
            let values =
                Int64Array::from_iter_values(start as i64..(start + 4096) as i64);
            batches.push(
                RecordBatch::try_from_iter([
                    ("k", Arc::new(keys) as ArrayRef),
                    ("v", Arc::new(values)),
                ])
                .unwrap(),
            );
        }
        let table = MemTable::try_new(batches[0].schema(), vec![batches]).unwrap();
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(CAP));
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(4096);
        #[cfg(feature = "branch")]
        let (config, pool) = if label == "managed" {
            use datafusion::common::managed_memory::GlobalBackend;
            use datafusion::execution::memory_pool::managed::NodeMemoryManager;
            let node = Arc::new(NodeMemoryManager::new(
                pool.clone(),
                Arc::new(GlobalBackend),
            ));
            (
                config.with_managed_memory(node.clone(), CAP),
                node.memory_pool(),
            )
        } else {
            (config, pool)
        };
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(pool.clone())
            .build_arc()
            .unwrap();
        let ctx = SessionContext::new_with_config_rt(config, env);
        ctx.register_table("t", Arc::new(table)).unwrap();
        let sql = if case == "identity" {
            "SELECT k,v FROM t"
        } else {
            "SELECT k,sum(v) FROM t GROUP BY k"
        };
        let df = runtime.block_on(ctx.sql(sql)).unwrap();
        let run = || runtime.block_on(df.clone().collect()).unwrap();
        let mut count = 0;
        for batch in run() {
            let k = batch.column(0).as_primitive::<Int64Type>();
            let v = batch.column(1).as_primitive::<Int64Type>();
            for (key, val) in k.iter().zip(v.iter()) {
                let i = key.unwrap() as usize;
                if case == "identity" {
                    assert_eq!((i, val), (count / 1024, Some(count as i64)));
                } else {
                    assert_eq!(expected[i].take().unwrap(), val.unwrap());
                }
                count += 1;
            }
        }
        if case == "identity" {
            assert_eq!(count, ROWS);
        } else {
            assert!(expected.iter().all(Option::is_none));
        }
        if case == "random" {
            eprintln!("checked {count} groups");
        }
        group.bench_function(case, |b| b.iter(|| black_box(run())));
        assert_eq!(pool.reserved(), 0);
    }
    group.finish();
}
criterion_group! {
    name=timings;
    config=Criterion::default().without_plots().sample_size(40)
        .warm_up_time(Duration::from_millis(700)).measurement_time(Duration::from_secs(2));
    targets=compare
}
criterion_main!(timings);
