// SPDX-License-Identifier: Apache-2.0
//! Execute a real, preplanned DataFusion stream. Setup and the reference
//! checker's memory are present at the start of the measurement window.
mod bounded;
mod gate;
mod meter;
mod shared;
mod stages;
use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Int64Type};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::MemTable;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::managed::{
    NodeMemoryManager, QueryMemoryExecution,
};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{
    ExecutionPlan, Partitioning, displayable, execute_stream, expressions::Column,
    repartition::RepartitionExec,
};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use futures::StreamExt;
use meter::{Backend, ObservedPool, Point};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use serde_json::json;
use std::sync::Arc;

const MIB: usize = 1 << 20;
const AGG: &str = "SELECT k, sum(v) AS s FROM t GROUP BY k";

struct Case<'a> {
    name: &'a str,
    sql: &'a str,
    rows: usize,
    batch: usize,
    groups: usize,
    parts: usize,
    limit: usize,
    query_max: Option<usize>,
    retain: bool,
}
impl<'a> Case<'a> {
    fn new(name: &'a str) -> Self {
        let mut c = Self {
            name,
            sql: "SELECT v FROM t",
            rows: 65536,
            batch: 4096,
            groups: 16384,
            parts: 1,
            limit: 1,
            query_max: Some(1),
            retain: false,
        };
        match name {
            "identity" | "parquet" => {}
            "project" | "collect" => {
                c.sql = "SELECT v + 1 AS w FROM t";
                c.retain = name == "collect";
            }
            "wide" | "wide_collect" => {
                c.sql = "SELECT repeat('x', v % 2 + 1024) AS w FROM t";
                c.retain = name == "wide_collect";
            }
            "filter" => c.sql = "SELECT v FROM t WHERE v % 2 = 0",
            "window" => c.sql = "SELECT v, sum(v + 1) OVER () AS s FROM t",
            "group" | "legacy" | "partitioned" => {
                c.sql = AGG;
                c.limit = 64 * MIB;
                c.query_max = (name != "legacy").then_some(4 * MIB);
                c.parts = if name == "partitioned" { 4 } else { 1 };
                c.retain = true;
            }
            "legacy_deny" => {
                c.sql = AGG;
                c.limit = 65536;
                c.query_max = None;
            }
            "group_spill" | "group_deny" => {
                c.sql = AGG;
                c.limit = 8 * MIB;
                c.query_max = Some(24 * 1024);
                c.rows = 4000;
                c.groups = 3000;
                c.batch = 1000;
            }
            "shuffle" | "shuffle_spill" => {
                c.sql = "SELECT k, v FROM t";
                c.limit = if name == "shuffle" { 2 * MIB } else { 65536 };
            }
            "join" => {
                c.sql = "SELECT a.v FROM t a JOIN t b ON a.v = b.v";
                c.limit = 64 * MIB;
            }
            "nlj_spill" => {
                c.sql = "SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42";
                c.limit = 64;
                c.rows = 256;
                c.batch = 64;
            }
            "sort" | "sort_spill" => {
                c.sql = "SELECT v FROM t ORDER BY v DESC";
                c.rows = 262144;
                c.batch = 2048;
                c.limit = if name == "sort" { 64 * MIB } else { MIB };
            }
            _ => panic!("unknown case {name}"),
        }
        c
    }

    fn input(&self) -> Result<Vec<Vec<RecordBatch>>> {
        let mut parts = vec![Vec::new(); self.parts];
        for (i, start) in (0..self.rows).step_by(self.batch).enumerate() {
            let end = self.rows.min(start + self.batch);
            let k: Int64Array = Int64Array::from_iter_values(
                (start..end).map(|i| (i % self.groups) as i64),
            );
            let v = Int64Array::from_iter_values(start as i64..end as i64);
            let batch = RecordBatch::try_from_iter([
                ("k", Arc::new(k) as ArrayRef),
                ("v", Arc::new(v)),
            ])?;
            parts[i % self.parts].push(batch);
        }
        Ok(parts)
    }

    fn check(&self, b: &RecordBatch, first: usize, seen: &mut [bool]) {
        assert_eq!(b.column(0).null_count(), 0);
        if self.name != "nlj_spill" {
            assert!(b.columns().iter().all(|a| a.null_count() == 0));
        }
        let i64_at = |c: usize, i: usize| {
            b.column(c).as_primitive::<Int64Type>().value(i) as usize
        };
        for i in 0..b.num_rows() {
            let logical = match self.name {
                "nlj_spill" => {
                    let left = i64_at(0, i);
                    assert_eq!(b.column(1).is_null(i), left > 42);
                    if left <= 42 {
                        assert_eq!(i64_at(1, i), 42 - left);
                    }
                    left
                }
                "wide" | "wide_collect" => {
                    let a = b.column(0);
                    let x = match a.data_type() {
                        DataType::Utf8View => a.as_string_view().value(i),
                        DataType::Utf8 => a.as_string::<i32>().value(i),
                        t => panic!("unexpected {t}"),
                    };
                    assert_eq!(x.len(), 1024 + (first + i) % 2);
                    assert!(x.as_bytes().iter().all(|&byte| byte == b'x'));
                    first + i
                }
                "project" | "collect" => i64_at(0, i).checked_sub(1).unwrap(),
                "filter" => {
                    let v = i64_at(0, i);
                    assert_eq!(v % 2, 0);
                    v / 2
                }
                "window" => {
                    assert_eq!(i64_at(1, i), self.rows * (self.rows + 1) / 2);
                    i64_at(0, i)
                }
                "shuffle" | "shuffle_spill" => {
                    assert_eq!(i64_at(1, i) % self.groups, i64_at(0, i));
                    i64_at(1, i)
                }
                "sort" | "sort_spill" => {
                    assert_eq!(i64_at(0, i), self.rows - 1 - first - i);
                    i64_at(0, i)
                }
                _ if self.sql == AGG => {
                    let k = i64_at(0, i);
                    let n = (self.rows - 1 - k) / self.groups + 1;
                    assert_eq!(i64_at(1, i), n * k + self.groups * n * (n - 1) / 2);
                    k
                }
                _ => i64_at(0, i),
            };
            assert!(!std::mem::replace(&mut seen[logical], true));
        }
    }
}

fn spill(plan: &dyn ExecutionPlan) -> (usize, usize) {
    let here = plan
        .metrics()
        .map(|m| (m.spill_count().unwrap_or(0), m.spilled_bytes().unwrap_or(0)))
        .unwrap_or_default();
    plan.children()
        .into_iter()
        .map(|p| spill(p.as_ref()))
        .fold(here, |(a, b), (c, d)| (a + c, b + d))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let name = std::env::args().nth(1).expect("case name");
    if name == "bounded" {
        return bounded::run().await;
    }
    if name == "gate" {
        return gate::run().await;
    }
    if name == "stages" {
        return stages::run().await;
    }
    if name == "shared" {
        return shared::run().await;
    }
    let c = Case::new(&name);
    let pool: Arc<dyn MemoryPool> =
        Arc::new(ObservedPool(GreedyMemoryPool::new(c.limit)));
    let node = Arc::new(
        NodeMemoryManager::new(pool.clone(), Arc::new(Backend)).with_lease_quantum(1024),
    );
    let mut config = SessionConfig::new()
        .with_target_partitions(c.parts)
        .with_batch_size(c.batch)
        .with_sort_spill_reservation_bytes(256 * 1024);
    if let Some(max) = c.query_max {
        config = config.with_managed_memory(node.clone(), max);
    }
    let disk = if c.name.ends_with("_deny") {
        DiskManagerMode::Disabled
    } else {
        DiskManagerMode::OsTmpDirectory
    };
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(if c.query_max.is_some() {
            node.memory_pool()
        } else {
            pool.clone()
        })
        .with_disk_manager_builder(DiskManagerBuilder::default().with_mode(disk))
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let input = c.input()?;
    let schema = input[0][0].schema();
    let tmp = tempfile::tempdir()?;
    if c.name == "parquet" {
        let path = tmp.path().join("in.parquet");
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_max_row_group_row_count(Some(16384))
            .build();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(&path)?, schema, Some(props))?;
        for batch in &input[0] {
            writer.write(batch)?;
        }
        writer.close()?;
        drop(input);
        ctx.register_parquet("t", path.to_str().unwrap(), ParquetReadOptions::default())
            .await?;
    } else {
        ctx.register_table("t", Arc::new(MemTable::try_new(schema, input)?))?;
    }
    let df = ctx.sql(c.sql).await?;
    let task = Arc::new(df.task_ctx());
    let execution = task
        .query_memory()
        .map(|q| QueryMemoryExecution::new(q.clone()));
    let mut plan = df.create_physical_plan().await?;
    if c.name.starts_with("shuffle") {
        plan = Arc::new(RepartitionExec::try_new(
            plan,
            Partitioning::Hash(vec![Arc::new(Column::new("k", 0))], 4),
        )?);
    }
    let plan_text = displayable(plan.as_ref())
        .indent(false)
        .to_string()
        .replace(tmp.path().file_name().unwrap().to_str().unwrap(), "<temp>");
    let expected = if c.sql == AGG {
        c.groups
    } else if c.name == "filter" {
        c.rows / 2
    } else {
        c.rows
    };
    let mut seen = vec![false; expected];
    let mut held = Vec::new();
    let mut rows = 0;
    let mut batches = 0;
    let mut output_peak = 0;
    let mut first_output = None;
    let before = Point::start();
    let result: Result<()> = async {
        let stream = execute_stream(plan.clone(), task.clone())?;
        let mut stream = match execution {
            Some(x) => x.wrap_stream(stream),
            None => stream,
        };
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            first_output.get_or_insert_with(Point::read);
            c.check(&batch, rows, &mut seen);
            output_peak = output_peak.max(
                batch
                    .columns()
                    .iter()
                    .map(|a| a.get_buffer_memory_size())
                    .sum::<usize>(),
            );
            rows += batch.num_rows();
            batches += 1;
            if c.retain {
                held.push(batch);
            }
        }
        Ok(())
    }
    .await;
    let complete = Point::read();
    let charged_at_eof = node.charged();
    drop(held);
    // Allow cancellation of any queued task before checking cleanup.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let released = Point::read();
    let summary = before.finish();
    let (spills, spilled_bytes) = spill(plan.as_ref());
    let error = result.as_ref().err().map(|e| e.strip_backtrace());
    if c.name.ends_with("_deny") {
        assert!(matches!(
            result.as_ref().unwrap_err().find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
    } else {
        result?;
        assert_eq!(rows, expected);
        assert!(seen.iter().all(|&x| x));
    }
    drop((plan, task, ctx, df));
    assert_eq!(
        (node.charged(), node.reserved(), pool.reserved()),
        (0, 0, 0)
    );
    let teardown = Point::read();
    let report = json!({
        "teardown":teardown.json(),
        "case":c.name,"sql":c.sql,"plan":plan_text,"rows":rows,"batches":batches,"input":c.rows,"batch_size":c.batch,
        "limit":c.limit,"query_max":c.query_max,"retained":c.retain,"eof_charged":charged_at_eof,"error":error,
        "max_output_buffer_sum":output_peak,"spill_count":spills,"spilled_bytes":spilled_bytes,
        "before":before.json(),"first":first_output.map(|p|p.json()),"complete":complete.json(),"released":released.json(),
        "summary":summary
    });
    println!("{report}");
    Ok(())
}
