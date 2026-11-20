// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! SQL-level acceptance for allocation-owned (managed) query memory.
//!
//! These tests drive ordinary [`SessionContext`] SQL and [`DataFrame`] entry
//! points: managed accounting is enabled once on the session configuration and
//! every execution receives its own query. Nothing here attaches a
//! [`TaskContext`] or rewrites a plan, so the assertions cover the behavior a
//! user of the feature actually observes:
//!
//! * results stay exact while accumulators allocate through a query lease,
//! * separate executions of one `DataFrame` get independent query maxima,
//! * managed grants and legacy reservations compete for the node pool,
//! * a small query budget spills instead of failing, in single-stage and
//!   partitioned final aggregation,
//! * one root partition ending or being dropped does not retire its siblings,
//! * cancelling, finishing, or failing a root stream retires the query even
//!   while someone still holds the [`TaskContext`], and
//! * managed capacity stays charged until the last buffer slice is dropped.
//!
//! [`DataFrame`]: datafusion::dataframe::DataFrame

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::collections::BTreeMap;
use std::fmt;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{AsArray, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::datasource::TableProvider;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_catalog::streaming::StreamingTable;
use datafusion_common::managed_memory::{ManagedBackend, ManagedVec};
use datafusion_common::{DataFusionError, Result, assert_contains};
use datafusion_execution::TaskContext;
use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion_execution::memory_pool::managed::{NodeMemoryManager, QueryMemoryContext};
use datafusion_execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use datafusion_physical_plan::common::collect;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use datafusion_physical_plan::streaming::PartitionStream;
use datafusion_physical_plan::{SendableRecordBatchStream, displayable};
use futures::StreamExt;
use tokio::sync::{Notify, oneshot};

/// Number of distinct group keys shared by the low-budget fixtures.
const GROUPS: i64 = 3000;
/// Rows in every source batch of the low-budget fixtures.
const BATCH_ROWS: usize = 1000;
/// Batches produced by the low-budget source; the last rows repeat keys.
const BATCHES: usize = 4;

/// Counts live and peak backing bytes independently of the ledger under test.
///
/// The ledger promises that a charge covers at least the backing allocation and
/// is released only after the backend frees it. Comparing these counters with
/// the ledger therefore catches both leaked capacity and premature release.
#[derive(Default)]
struct CountingBackend {
    live: AtomicUsize,
    peak: AtomicUsize,
}

impl CountingBackend {
    fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }
}

impl fmt::Debug for CountingBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountingBackend")
            .field("live", &self.live())
            .field("peak", &self.peak())
            .finish()
    }
}

// SAFETY: delegates to `Global`, whose `allocate` returns a fitting block or
// `AllocError` without aborting; `charge` depends only on `layout`.
unsafe impl ManagedBackend for CountingBackend {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }

    fn allocate(&self, layout: Layout) -> std::result::Result<NonNull<[u8]>, AllocError> {
        let block = Global.allocate(layout)?;
        let charged = layout.pad_to_align().size();
        let live = self.live.fetch_add(charged, Ordering::SeqCst) + charged;
        self.peak.fetch_max(live, Ordering::SeqCst);
        Ok(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: forwarded from the caller's contract.
        unsafe { Global.deallocate(ptr, layout) };
        self.live
            .fetch_sub(layout.pad_to_align().size(), Ordering::SeqCst);
    }
}

/// Node pool, managed ledger, and independent backing counter for one test.
struct ManagedFixture {
    pool: Arc<GreedyMemoryPool>,
    node: Arc<NodeMemoryManager>,
    backend: Arc<CountingBackend>,
}

impl ManagedFixture {
    fn new(pool_limit: usize) -> Self {
        let pool = Arc::new(GreedyMemoryPool::new(pool_limit));
        let backend = Arc::new(CountingBackend::default());
        // Lease floors must fit the small query budgets used here.
        let node = Arc::new(
            NodeMemoryManager::new(
                Arc::clone(&pool) as Arc<dyn MemoryPool>,
                Arc::clone(&backend) as Arc<dyn ManagedBackend>,
            )
            .with_lease_quantum(1024),
        );
        Self {
            pool,
            node,
            backend,
        }
    }

    /// Session over `table` with managed accounting enabled for every
    /// execution. `can_spill` selects a disk manager that can or cannot spill.
    ///
    /// One target partition plans a single-stage aggregate and keeps exactly
    /// one aggregate per branch.
    fn context(
        &self,
        table: Arc<dyn TableProvider>,
        query_max: usize,
        can_spill: bool,
    ) -> Result<SessionContext> {
        self.partitioned_context(table, query_max, can_spill, 1)
    }

    fn partitioned_context(
        &self,
        table: Arc<dyn TableProvider>,
        query_max: usize,
        can_spill: bool,
        target_partitions: usize,
    ) -> Result<SessionContext> {
        let disk = DiskManagerBuilder::default().with_mode(if can_spill {
            DiskManagerMode::OsTmpDirectory
        } else {
            DiskManagerMode::Disabled
        });
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(self.node.memory_pool())
            .with_disk_manager_builder(disk)
            .build_arc()?;
        let config = SessionConfig::new()
            .with_target_partitions(target_partitions)
            // Keep the output of a 3000-group aggregation in one batch so a
            // retained slice addresses the whole managed buffer.
            .with_batch_size(4096)
            .with_managed_memory(Arc::clone(&self.node), query_max);
        let context = SessionContext::new_with_config_rt(config, runtime);
        context.register_table("t", table)?;
        Ok(context)
    }

    /// Asserts that both the ledger and the canonical pool are empty.
    fn assert_zero(&self) {
        assert_eq!(self.node.charged(), 0, "managed charge");
        assert_eq!(self.node.reserved(), 0, "managed grant");
        assert_eq!(self.backend.live(), 0, "live backing bytes");
        assert_eq!(self.pool.reserved(), 0, "canonical pool");
    }
}

/// A source partition that records the [`TaskContext`] it is executed with and
/// optionally pauses after `gate_after` batches until its gate is released.
///
/// The gate is a real `oneshot`; nothing sleeps, so a test can drop the root
/// stream deterministically while the source is pending.
#[derive(Debug)]
struct RecordingPartition {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    gate_after: Option<usize>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
    gate_waiting: Option<Arc<Notify>>,
    contexts: Arc<Mutex<Vec<Arc<TaskContext>>>>,
}

impl PartitionStream for RecordingPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        self.contexts.lock().expect("contexts").push(ctx);
        let schema = Arc::clone(&self.schema);
        let split = self
            .gate_after
            .unwrap_or(self.batches.len())
            .min(self.batches.len());
        let early = self.batches[..split].to_vec();
        let late = self.batches[split..].to_vec();
        let gate = self.gate.lock().expect("gate").take();
        let gate_waiting = self.gate_waiting.as_ref().map(Arc::clone);

        let head = futures::stream::iter(early.into_iter().map(Ok::<_, DataFusionError>));
        let tail = futures::stream::once(async move {
            if let Some(gate) = gate {
                if let Some(waiting) = gate_waiting {
                    waiting.notify_one();
                }
                let _ = gate.await;
            }
            futures::stream::iter(late.into_iter().map(Ok::<_, DataFusionError>))
        })
        .flatten();
        Box::pin(RecordBatchStreamAdapter::new(schema, head.chain(tail)))
    }
}

fn streaming_table(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    contexts: &Arc<Mutex<Vec<Arc<TaskContext>>>>,
    gate: Option<(usize, oneshot::Receiver<()>, Arc<Notify>)>,
) -> Arc<dyn TableProvider> {
    let (gate_after, gate, gate_waiting) = match gate {
        Some((after, gate, waiting)) => (Some(after), Some(gate), Some(waiting)),
        None => (None, None, None),
    };
    let partition: Arc<dyn PartitionStream> = Arc::new(RecordingPartition {
        schema: Arc::clone(&schema),
        batches,
        gate_after,
        gate: Mutex::new(gate),
        gate_waiting,
        contexts: Arc::clone(contexts),
    });
    Arc::new(StreamingTable::try_new(schema, vec![partition]).expect("streaming table"))
}

fn recording_table(
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    contexts: &Arc<Mutex<Vec<Arc<TaskContext>>>>,
) -> Arc<dyn TableProvider> {
    streaming_table(schema, batches, contexts, None)
}

/// `k` and `v` columns over `batches * rows` rows and `groups` distinct keys.
///
/// `7919` is coprime with every group count used here, so the first `groups`
/// rows visit every key exactly once and later rows repeat keys.
fn grouped_batches(rows: usize, batches: usize, groups: i64) -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    (0..batches)
        .map(|batch| {
            let start = batch * rows;
            let keys: Vec<i64> = (start..start + rows)
                .map(|row| (row as i64 * 7919) % groups)
                .collect();
            let values: Vec<i64> = (start..start + rows).map(|row| row as i64).collect();
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
            .expect("valid group batch")
        })
        .collect()
}

/// Exact `(key, SUM(value))` expected from the source, in key order.
fn expected_sums(batches: &[RecordBatch], keep: impl Fn(i64) -> bool) -> Vec<(i64, i64)> {
    let mut sums = BTreeMap::new();
    for batch in batches {
        let keys = batch.column(0).as_primitive::<Int64Type>();
        let values = batch.column(1).as_primitive::<Int64Type>();
        for (key, value) in keys.values().iter().zip(values.values()) {
            if keep(*value) {
                *sums.entry(*key).or_insert(0) += *value;
            }
        }
    }
    sums.into_iter().collect()
}

/// `(key, SUM(value))` pairs read from aggregate output, sorted by key.
fn actual_sums(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
    let mut sums: Vec<(i64, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let keys = batch.column(0).as_primitive::<Int64Type>();
            let sums = batch.column(1).as_primitive::<Int64Type>();
            keys.values()
                .iter()
                .copied()
                .zip(sums.values().iter().copied())
                .collect::<Vec<_>>()
        })
        .collect();
    sums.sort_unstable();
    sums
}

/// Proves that a query is retired: it still has a lease handle, but growth is
/// refused before the backend is asked for memory.
fn assert_refuses_managed_growth(query: &QueryMemoryContext) {
    let lease = query.new_lease(64 * 1024);
    let mut values = ManagedVec::<u64>::new_in(lease.allocator());
    let err = values.try_reserve(1024).unwrap_err();
    assert_contains!(err.to_string(), "is retiring");
}

/// Managed accumulators feed a nested `SUM` -> `MAX` pipeline without being
/// rewritten away, and both aggregates share the execution's query.
#[tokio::test]
async fn nested_sum_then_max_pipeline() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let mut maxima = BTreeMap::<i64, i64>::new();
    for (key, sum) in expected_sums(&batches, |_| true) {
        maxima
            .entry(key % 10)
            .and_modify(|max| *max = (*max).max(sum))
            .or_insert(sum);
    }
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;

    let df = context
        .sql(
            "SELECT k % 10 AS bucket, MAX(s) AS m \
             FROM (SELECT k, SUM(v) AS s FROM t GROUP BY k) sub GROUP BY k % 10",
        )
        .await?;
    let result = df.collect().await?;

    assert_eq!(actual_sums(&result), maxima.into_iter().collect::<Vec<_>>());
    {
        let executions = contexts.lock().expect("contexts");
        assert_eq!(executions.len(), 1, "one scan for one execution");
        assert!(
            executions[0].query_memory().is_some(),
            "the execution must carry a managed query"
        );
    }

    drop(result);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// Two executions of one `DataFrame` have independent query maxima even while
/// the first execution's output still holds managed capacity.
///
/// The maximum fits one execution's moving-growth peak, but not that peak
/// alongside another execution's retained output. Disabling spill makes an
/// accidentally shared query limit fail instead of silently changing execution.
#[tokio::test]
async fn cloned_dataframe_executions_have_independent_query_limits() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(1 << 20);
    let context = fixture.context(
        recording_table(schema, batches, &contexts),
        64 * 1024,
        false,
    )?;
    let df = context
        .sql("SELECT k, SUM(v) AS s FROM t GROUP BY k")
        .await?;

    let first = df.clone().collect().await?;
    assert_eq!(actual_sums(&first), expected);

    // Output 1 stays alive: a shared query budget would now be half spent.
    let second = df.collect().await?;
    assert_eq!(actual_sums(&second), expected);

    let (query1, query2) = {
        let executions = contexts.lock().expect("contexts");
        assert_eq!(executions.len(), 2, "two executions, two scans");
        let query1 = Arc::clone(executions[0].query_memory().expect("first query"));
        let query2 = Arc::clone(executions[1].query_memory().expect("second query"));
        (query1, query2)
    };
    assert_ne!(
        query1.id(),
        query2.id(),
        "executions must not share a query"
    );
    assert!(query1.granted() >= GROUPS as usize * 8);
    assert!(query2.granted() >= GROUPS as usize * 8);
    assert_eq!(query1.granted() + query2.granted(), fixture.node.reserved());
    assert!(fixture.node.charged() >= 2 * GROUPS as usize * 8);
    assert_eq!(fixture.node.charged(), fixture.backend.live());
    assert!(fixture.backend.peak() >= fixture.node.charged());

    drop(first);
    assert_eq!(query1.granted(), 0);
    assert_eq!(fixture.node.reserved(), query2.granted());

    drop(second);
    assert_eq!(fixture.node.charged(), 0);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// Managed grants and legacy reservations share the node's canonical pool.
///
/// A retained output slice keeps its capacity charged; a real legacy
/// reservation then fills the rest of the pool, so the next SQL query is
/// refused. Releasing the slice reopens exactly enough budget for that same
/// query to run.
#[tokio::test]
async fn legacy_reservation_competes_for_the_node_budget() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(256 * 1024);
    let context = fixture.context(
        recording_table(schema, batches, &contexts),
        64 * 1024,
        false,
    )?;

    let grouped = context
        .sql("SELECT k, SUM(v) AS s FROM t GROUP BY k")
        .await?;
    let output = grouped.collect().await?;
    assert_eq!(actual_sums(&output), expected);
    // A one-row slice still pins the whole managed output buffer.
    let retained = fixture.node.charged();
    assert!(retained >= GROUPS as usize * 8);
    let slice = output[0].slice(0, 1);
    drop(output);
    assert_eq!(fixture.node.charged(), retained);
    assert_eq!(fixture.node.reserved(), retained);

    let pool = fixture.node.memory_pool();
    let spare = fixture
        .node
        .cap()
        .checked_sub(pool.reserved())
        .expect("pool usage is within its limit");
    let legacy = MemoryConsumer::new("acceptance-legacy").register(&pool);
    legacy
        .try_grow(spare)
        .expect("fill the remaining node budget");
    assert_eq!(pool.reserved(), fixture.node.cap());

    let retry_query = context
        .sql("SELECT k, SUM(v) AS s FROM t WHERE k < 16 GROUP BY k")
        .await?;
    let err = retry_query.clone().collect().await.unwrap_err();
    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{err}"
    );
    // The refused execution left no capacity of its own behind.
    assert_eq!(fixture.node.charged(), retained);
    assert_eq!(fixture.node.reserved(), retained);

    // Releasing the output slice frees its full capacity for the same query,
    // which now runs over a fresh execution.
    drop(slice);
    assert_eq!(fixture.node.charged(), 0);
    let retried = retry_query.collect().await?;
    assert_eq!(
        actual_sums(&retried),
        expected
            .into_iter()
            .filter(|(key, _)| *key < 16)
            .collect::<Vec<_>>()
    );

    drop(retried);
    drop(legacy);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// With spilling disabled, the small query budget must fail; with spilling
/// enabled, the same SQL succeeds with exact results, so the required spill
/// actually happened.
#[tokio::test]
async fn small_query_budget_spills_grouped_aggregate() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let query_max = 24 * 1024;
    let sql = "SELECT k, SUM(v) AS s FROM t GROUP BY k";

    let no_spill_fixture = ManagedFixture::new(8 << 20);
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let no_spill = no_spill_fixture.context(
        recording_table(Arc::clone(&schema), batches.clone(), &contexts),
        query_max,
        false,
    )?;
    let err = no_spill.sql(sql).await?.collect().await.unwrap_err();
    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{err}"
    );
    assert_contains!(err.to_string(), "query limit exceeded");
    assert_contains!(err.to_string(), "cannot spill");
    drop(no_spill);
    no_spill_fixture.assert_zero();

    let spill_fixture = ManagedFixture::new(8 << 20);
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let spill = spill_fixture.context(
        recording_table(schema, batches, &contexts),
        query_max,
        true,
    )?;
    let output = spill.sql(sql).await?.collect().await?;
    assert_eq!(actual_sums(&output), expected);
    assert!(spill_fixture.backend.peak() > 0);
    assert!(spill_fixture.backend.peak() <= query_max);
    assert_eq!(spill_fixture.node.charged(), spill_fixture.backend.live());

    drop(output);
    drop(spill);
    spill_fixture.assert_zero();
    Ok(())
}

/// With several target partitions the planner splits the aggregate into a
/// partial and a hash-partitioned final stage. The final partitions keep their
/// merged state in one query budget: a generous budget holds it, and a budget
/// smaller than all partitions' state makes them spill.
#[tokio::test]
async fn partitioned_final_aggregate_uses_the_query_budget() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let sql = "SELECT k, SUM(v) AS s FROM t GROUP BY k";

    let fixture = ManagedFixture::new(8 << 20);
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let ctx = fixture.partitioned_context(
        recording_table(Arc::clone(&schema), batches.clone(), &contexts),
        1 << 20,
        true,
        4,
    )?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    assert_contains!(
        displayable(plan.as_ref()).indent(true).to_string(),
        "AggregateExec: mode=FinalPartitioned"
    );
    let output = ctx.sql(sql).await?.collect().await?;
    assert_eq!(actual_sums(&output), expected);
    assert!(fixture.backend.peak() >= GROUPS as usize * 8);
    drop((output, ctx));
    fixture.assert_zero();

    // Each final partition holds about a quarter of the 24000 bytes of sums;
    // together, with growth overlap, they need more than this budget.
    let query_max = 16 * 1024;
    let no_spill_fixture = ManagedFixture::new(8 << 20);
    let no_spill = no_spill_fixture.partitioned_context(
        recording_table(Arc::clone(&schema), batches.clone(), &contexts),
        query_max,
        false,
        4,
    )?;
    let err = no_spill.sql(sql).await?.collect().await.unwrap_err();
    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{err}"
    );
    assert_contains!(err.to_string(), "query limit exceeded");
    drop(no_spill);
    no_spill_fixture.assert_zero();

    let spill_fixture = ManagedFixture::new(8 << 20);
    let spill = spill_fixture.partitioned_context(
        recording_table(schema, batches, &contexts),
        query_max,
        true,
        4,
    )?;
    let output = spill.sql(sql).await?.collect().await?;
    assert_eq!(actual_sums(&output), expected);
    assert!(spill_fixture.backend.peak() > 0);
    assert!(spill_fixture.backend.peak() <= query_max);

    drop((output, spill));
    spill_fixture.assert_zero();
    Ok(())
}

/// Root partitions of one execution share a query but finish independently.
#[tokio::test]
async fn union_root_partitions_end_and_drop_independently() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;
    let sql = "SELECT k, SUM(v) AS s FROM t GROUP BY k \
               UNION ALL \
               SELECT k, SUM(v) AS s FROM t GROUP BY k";

    // Ending one root stream must not retire the query for its sibling.
    let df = context.sql(sql).await?;
    let mut streams = df.execute_stream_partitioned().await?;
    assert!(
        streams.len() > 1,
        "expected multiple root partitions, got {}",
        streams.len()
    );
    let second = collect(streams.pop().expect("second partition")).await?;
    assert_eq!(actual_sums(&second), expected);
    let first = collect(streams.pop().expect("first partition")).await?;
    assert_eq!(actual_sums(&first), expected);

    // Dropping one root stream without polling it must not retire the query
    // for the stream that is still driven.
    let df = context.sql(sql).await?;
    let mut streams = df.execute_stream_partitioned().await?;
    let discarded = streams.pop().expect("partition to discard");
    drop(discarded);
    let remaining = collect(streams.pop().expect("remaining partition")).await?;
    assert_eq!(actual_sums(&remaining), expected);

    drop((first, second, remaining));
    let partitioned = context.sql(sql).await?.collect_partitioned().await?;
    for output in &partitioned {
        assert_eq!(actual_sums(output), expected);
    }
    let query = {
        let executions = contexts.lock().expect("contexts");
        Arc::clone(executions.last().unwrap().query_memory().unwrap())
    };
    assert_refuses_managed_growth(&query);
    drop(partitioned);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// Root partitions of one execution draw from the same query maximum, so a
/// retained output partition can make a sibling fail; after releasing it, a
/// fresh execution succeeds.
#[tokio::test]
async fn union_root_partitions_share_one_query_budget() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context = fixture.context(
        recording_table(schema, batches, &contexts),
        64 * 1024,
        false,
    )?;
    let sql = "SELECT k, SUM(v) AS s FROM t GROUP BY k \
               UNION ALL \
               SELECT k, SUM(v) AS s FROM t GROUP BY k";

    let df = context.sql(sql).await?;
    let mut streams = df.execute_stream_partitioned().await?;
    assert!(
        streams.len() > 1,
        "expected multiple root partitions, got {}",
        streams.len()
    );
    {
        let executions = contexts.lock().expect("contexts");
        assert!(executions.len() >= 2, "both branches scan");
        let id = executions[0].query_memory().expect("managed").id();
        assert!(
            executions
                .iter()
                .all(|ctx| ctx.query_memory().expect("managed").id() == id),
            "partitions of one execution must share one query"
        );
    }

    // Hold one partition's output (32 KiB of a 64 KiB maximum) while the
    // second partition needs its own 48 KiB peak.
    let held = collect(streams.pop().expect("held partition")).await?;
    assert_eq!(actual_sums(&held), expected);
    let err = collect(streams.pop().expect("limited partition"))
        .await
        .unwrap_err();
    assert!(
        matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
        "{err}"
    );
    assert_contains!(err.to_string(), "query limit exceeded");

    drop(held);
    assert_eq!(fixture.node.charged(), 0);

    // A new execution registers a fresh query and both partitions fit when
    // their outputs are released in turn.
    let df = context.sql(sql).await?;
    let streams = df.execute_stream_partitioned().await?;
    assert_eq!(streams.len(), 2);
    for stream in streams {
        let output = collect(stream).await?;
        assert_eq!(actual_sums(&output), expected);
    }

    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// A scalar subquery runs through the physical-plan entry point, not the
/// DataFrame root guard: its completion must not retire the outer query.
#[tokio::test]
async fn scalar_subquery_completion_keeps_the_root_query_alive() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    // `MIN(v)` is 0, so `v > MIN(v)` drops the single v = 0 row.
    let expected = expected_sums(&batches, |value| value > 0);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;

    let output = context
        .sql(
            "SELECT k, SUM(v) AS s FROM t \
             WHERE v > (SELECT MIN(v) FROM t) GROUP BY k",
        )
        .await?
        .collect()
        .await?;
    assert_eq!(actual_sums(&output), expected);
    {
        let executions = contexts.lock().expect("contexts");
        assert!(
            executions.len() >= 2,
            "outer query and scalar subquery scan"
        );
        let id = executions[0].query_memory().expect("managed").id();
        assert!(
            executions
                .iter()
                .all(|ctx| ctx.query_memory().expect("managed").id() == id),
            "the subquery must not create a separate query"
        );
    }

    drop(output);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// Cancelling the root stream retires its query even though the test keeps a
/// [`TaskContext`] and the [`QueryMemoryContext`] alive.
#[tokio::test]
async fn cancelled_root_stream_retires_query_with_retained_context() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, 2, 2000);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let (gate, gate_rx) = oneshot::channel();
    let waiting = Arc::new(Notify::new());
    let fixture = ManagedFixture::new(8 << 20);
    let context = fixture.context(
        streaming_table(
            schema,
            batches,
            &contexts,
            Some((1, gate_rx, Arc::clone(&waiting))),
        ),
        64 * 1024,
        false,
    )?;
    let df = context
        .sql("SELECT k, SUM(v) AS s FROM t GROUP BY k")
        .await?;

    let mut stream = df.execute_stream().await?;
    {
        let next = stream.next();
        tokio::pin!(next);
        tokio::select! {
            _ = waiting.notified() => {},
            result = &mut next => panic!("expected pending input, got {result:?}"),
        }
    }
    assert!(fixture.node.charged() > 0, "no managed allocation observed");

    let retained = {
        let executions = contexts.lock().expect("contexts");
        assert_eq!(executions.len(), 1);
        Arc::clone(&executions[0])
    };
    let query = Arc::clone(retained.query_memory().expect("managed query"));
    assert!(query.granted() > 0);

    drop(stream);
    assert_eq!(query.granted(), 0, "retirement must release the grant");
    assert_eq!(fixture.node.charged(), 0);
    // The retained context cannot start allocating managed state again.
    assert_refuses_managed_growth(&query);

    drop(retained);
    drop(gate);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// A root stream that reaches EOF retires its query while a retained
/// [`TaskContext`] still keeps the query context alive.
#[tokio::test]
async fn completed_root_stream_retires_query_with_retained_context() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;
    let df = context
        .sql("SELECT k, SUM(v) AS s FROM t GROUP BY k")
        .await?;

    let output = df.collect().await?;
    let retained = {
        let executions = contexts.lock().expect("contexts");
        Arc::clone(&executions[0])
    };
    let query = Arc::clone(retained.query_memory().expect("managed query"));
    // The query holds the output buffer but refuses new growth.
    assert!(query.granted() > 0);
    assert_refuses_managed_growth(&query);

    drop(output);
    assert_eq!(query.granted(), 0);
    assert_eq!(fixture.node.charged(), 0);
    assert_eq!(fixture.backend.live(), 0);

    drop(retained);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// An error from the root stream retires its query even though the test keeps
/// the [`TaskContext`].
#[tokio::test]
async fn errored_root_stream_retires_query_with_retained_context() -> Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
    ]));
    let batches = vec![
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![1, 1, 1])),
            ],
        )?,
        // The second batch divides by zero during aggregate evaluation.
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![4, 5])),
                Arc::new(Int64Array::from(vec![0, 0])),
            ],
        )?,
    ];
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;
    let df = context
        .sql("SELECT v, SUM(v / d) AS s FROM t GROUP BY v")
        .await?;

    let err = df.collect().await.unwrap_err();
    assert_contains!(err.to_string(), "Divide by zero");
    assert!(fixture.backend.peak() > 0);

    let retained = {
        let executions = contexts.lock().expect("contexts");
        Arc::clone(&executions[0])
    };
    let query = Arc::clone(retained.query_memory().expect("managed query"));
    assert_refuses_managed_growth(&query);
    assert_eq!(fixture.node.charged(), 0);
    assert_eq!(fixture.node.reserved(), 0);
    assert_eq!(fixture.backend.live(), 0);

    drop(retained);
    drop(context);
    fixture.assert_zero();
    Ok(())
}

/// Managed capacity follows the last buffer slice, not the batch or stream that
/// produced it: dropping everything but a one-row slice keeps the whole
/// allocation charged until that slice is released.
#[tokio::test]
async fn retained_output_slice_keeps_full_capacity() -> Result<()> {
    let batches = grouped_batches(BATCH_ROWS, BATCHES, GROUPS);
    let expected = expected_sums(&batches, |_| true);
    let schema = batches[0].schema();
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let fixture = ManagedFixture::new(8 << 20);
    let context =
        fixture.context(recording_table(schema, batches, &contexts), 1 << 20, false)?;
    let output = context
        .sql("SELECT k, SUM(v) AS s FROM t GROUP BY k")
        .await?
        .collect()
        .await?;
    assert_eq!(actual_sums(&output), expected);
    assert_eq!(output.len(), 1, "the fixture emits one output batch");

    let charged = fixture.node.charged();
    assert!(
        charged >= GROUPS as usize * 8,
        "charged {charged} for {GROUPS} groups"
    );
    assert_eq!(charged, fixture.backend.live());

    let slice = output[0].slice(0, 1);
    drop(output);
    // The source batches, the stream, and the session are all gone, but the
    // small slice still references the full managed buffer.
    drop(context);
    assert_eq!(fixture.node.charged(), charged);
    assert_eq!(fixture.backend.live(), charged);
    assert_eq!(fixture.node.reserved(), charged);

    drop(slice);
    fixture.assert_zero();
    Ok(())
}
