// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Single-stage hash aggregation stream implementation.
//!
//! See comments in [`SingleHashAggregateStream`] for details.

use std::mem::size_of;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result, assert_ne_or_internal_err};
use datafusion_execution::memory_pool::managed::LocalLease;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion_execution::{TaskContext, TryEmitter, async_try_stream};
use futures::stream::StreamExt;

use super::aggregate_hash_table::{
    AggregateHashTable, ClusteredAggregateTableMetrics, SingleMarker,
};
use super::order::GroupClusteringMode;
use super::spill::AggregateSpill;
use super::{AggregateExec, create_schema};
use crate::SendableRecordBatchStream;
use crate::aggregates::AggregateMode;
use crate::metrics::{BaselineMetrics, SpillMetrics};
use crate::stream::{ObservedStream, RecordBatchStreamAdapter};

/// Hash aggregation can run the full logical aggregation in one operator. This
/// stream implements the single stage for grouped hash aggregation.
///
/// This aggregation variant is useful when:
/// - There is only one partition (config `target_partitions` is set to 1)
/// - When input is already partitioned (`t` is backed by Parquet files, that is range/hash
///   partitioned on the group keys), the single aggregation mode is the most efficient
///   approach to use.
///
/// # Example
///
/// SELECT k, AVG(v) FROM t GROUP BY k;
///
/// ## Plan
/// AggregateExec(stage=single)
/// -- DataSourceExec(t)
///
/// ## Single Stage Behavior
/// Input: raw rows
/// Output: final aggregate values for all groups (for example, `AVG(x)`)
///
/// This stream implements the complete aggregation without a partial/final
/// split. It consumes raw input rows and emits final aggregate values.
///
/// # Grouping Sets
///
/// `GROUPING SETS`, `CUBE` and `ROLLUP` are expanded while consuming raw input:
/// every grouping set of an input batch is evaluated and interned into the same
/// hash table, the same way [`super::hash_stream::PartialHashAggregateStream`]
/// does it. When spilling, the expanded keys are sorted and replayed as a plain
/// group by.
///
/// # Spilling
///
/// During aggregation, group keys and states accumulate. If memory usage exceeds
/// the budget, spilling is triggered as follows:
/// 1. After aggregating a new input batch, if the memory reservation exceeds its
///    limit, spill all accumulated groups and states.
///    - Sort all groups by the group keys before spilling.
/// 2. Repeat until the input is exhausted.
/// 3. Perform a sort-preserving merge of all spill files and feed the merged output
///    into an ordered streaming aggregation, which ensures bounded memory usage and
///    evaluates the final result.
///    - [`ClusteredFinalAggregateStream`](super::clustered_final_stream::ClusteredFinalAggregateStream) is reused for the streaming aggregation.
///
/// Managed accumulators reserve capacity for the actual interned groups before
/// updating each grouping set. A refusal spills only groups with accumulated
/// state and retries the current grouping set without repeating earlier updates.
/// Rows that do not fit even in an empty table are aggregated in smaller slices.
///
/// # Optimization: DISTINCT LIMIT Soft Limit
///
/// When the input has only one partition or the input is already partitioned,
/// unordered distinct queries such as:
///
/// ```sql
/// SELECT DISTINCT x FROM t LIMIT 10;
/// ```
///
/// are optimized into a single-stage aggregate like:
///
/// ```txt
/// LimitExec, limit=10
/// --AggregateExec(Single), group_by=[x], aggr=[], soft_limit=10
/// ---- Scan(t)
/// ```
///
/// After each input batch, the stream checks whether the soft limit has been
/// reached. If so, it emits the accumulated groups and stops reading input.
///
/// This early termination is skipped after spilling has occurred to keep the
/// spill and replay path simple. In that case, the stream consumes the remaining
/// input and merges all spill runs before producing output.
///
/// This operator does not guarantee an exact limit because a single batch can
/// cross the threshold. The downstream limit operator enforces the exact result
/// size.
pub(crate) struct SingleHashAggregateStream {
    /// Covers group keys, accumulators, and spill sorting; replay reuses it
    /// through a sibling reservation.
    reservation: MemoryReservation,
    context: SingleHashAggregateContext,
    stage: ExecutionStage,
}

/// Execution stages described in [`SingleHashAggregateStream::into_stream`].
enum ExecutionStage {
    Aggregating(Aggregating),
    Outputting(Outputting),
    MergingSpills(SendableRecordBatchStream),
}

struct Aggregating {
    /// Input batches containing raw rows, not partial aggregate state.
    input: SendableRecordBatchStream,
    /// The hash table owns the lower-level state for emitting output batches.
    hash_table: AggregateHashTable<SingleMarker>,
    /// `None` if spilling is not supported by the configured `DiskManager`.
    spill_context: Option<Box<AggregateSpill>>,
    /// Query capacity for accumulator state charged to the managed ledger
    /// instead of the stream's reservation; `None` if no accumulator uses it.
    managed_lease: Option<LocalLease>,
}

struct Outputting {
    /// Hash table that has switched to output mode; final aggregate values are
    /// emitted from it incrementally.
    hash_table: AggregateHashTable<SingleMarker>,
}

/// Immutable execution context shared by aggregation and output emission.
struct SingleHashAggregateContext {
    /// Output schema: group columns followed by final aggregate value columns.
    schema: SchemaRef,
    /// Execution metrics shared with the aggregate plan node.
    baseline_metrics: BaselineMetrics,
    /// See the "Optimization: DISTINCT LIMIT Soft Limit" section in
    /// [`SingleHashAggregateStream`] for details.
    group_values_soft_limit: Option<usize>,
}

impl SingleHashAggregateStream {
    pub fn new(
        agg: &AggregateExec,
        context: &Arc<TaskContext>,
        partition: usize,
    ) -> Result<Self> {
        debug_assert!(matches!(
            agg.mode,
            AggregateMode::Single | AggregateMode::SinglePartitioned
        ));
        debug_assert_eq!(agg.group_clustering_mode, GroupClusteringMode::None);

        let schema = Arc::clone(&agg.schema);
        let input = agg.input.execute(partition, Arc::clone(context))?;
        let input_schema = input.schema();
        let batch_size = context.session_config().batch_size();
        let baseline_metrics = BaselineMetrics::new(&agg.metrics, partition);
        let spill_metrics = SpillMetrics::new(&agg.metrics, partition);
        let state_schema = Arc::new(create_schema(
            input_schema.as_ref(),
            agg.group_by(),
            agg.aggr_expr(),
            AggregateMode::Partial,
        )?);

        let mut hash_table = AggregateHashTable::<SingleMarker>::new(
            agg,
            partition,
            Arc::clone(&schema),
            Arc::clone(&state_schema),
            batch_size,
        )?;
        let managed_lease = match context.query_memory() {
            Some(query) => {
                let quantum = query.lease_quantum();
                let lease = query.new_lease(quantum);
                if hash_table.use_allocator(&lease.allocator()) {
                    lease.try_reserve_floor(quantum).map_err(|denial| {
                        DataFusionError::from(denial).context(format!(
                            "Single hash aggregate cannot reserve its {quantum}-byte managed memory floor"
                        ))
                    })?;
                    Some(lease)
                } else {
                    None
                }
            }
            None => None,
        };

        let can_spill = context.runtime_env().disk_manager.tmp_files_enabled();
        let spill_context = if can_spill {
            Some(Box::new(AggregateSpill::try_new(
                "SingleHashAggregateSpill",
                agg,
                context,
                partition,
                batch_size,
                &GroupClusteringMode::None,
                &state_schema,
                spill_metrics,
            )?))
        } else {
            None
        };

        let reservation =
            MemoryConsumer::new(format!("SingleHashAggregateStream[{partition}]"))
                .with_can_spill(can_spill)
                .register(context.memory_pool());

        // Reserve memory for the initial hash table. that we hold for the lifetime of the stream.
        reservation.try_grow(hash_table.memory_size())?;

        Ok(Self {
            reservation,
            context: SingleHashAggregateContext {
                schema,
                baseline_metrics,
                group_values_soft_limit: agg.limit_options().map(|config| config.limit()),
            },
            stage: ExecutionStage::Aggregating(Aggregating {
                input,
                hash_table,
                spill_context,
                managed_lease,
            }),
        })
    }

    /// Entry point for the single hash aggregate execution stages.
    ///
    /// # Stage transition graph:
    ///
    /// ```text
    ///                  +----[2]----+                +----[4]----+
    ///                  |           |                |           |
    ///                  v           |                v           |
    ///              +-------------------+         +------------------+
    ///              |                   |         |                  |
    /// (start)-[1]->|    Aggregating    |---[3]-->|    Outputting    |
    ///              |                   |         |                  |
    ///              +-------------------+         +------------------+
    ///                        |                            |
    ///                       [6]                          [5]
    ///                        |                            |
    ///                        v                            v
    ///              +-------------------+         +------------------+
    ///              |                   |         |                  |
    ///         +--->|   MergingSpills   |---[8]-->|      Done        |-[9]->(end)
    ///         |    |                   |         |                  |
    ///         |    +-------------------+         +------------------+
    ///         |              |
    ///         +-----[7]------+
    /// ```
    ///
    /// ## Stages
    ///
    /// - [`Aggregating`]: Aggregate raw input batches into the hash table.
    /// - [`Outputting`]: Emit final aggregate values from the in-memory hash table.
    /// - [`ExecutionStage::MergingSpills`]: If OOM and spilled before, use this
    ///   stage to finish execution.
    ///
    /// ## Transition Edges
    ///
    /// 1. Start.
    /// 2. Aggregate one input batch:
    ///    - If memory fits, continue reading input.
    ///    - If OOM, spill all accumulated groups as one sorted run and continue.
    /// 3. Input was exhausted without spilling, or the soft group limit was
    ///    reached before any spill: switch the hash table to output mode.
    /// 4. Incremental output at `batch_size`.
    /// 5. All final aggregate values were emitted.
    /// 6. Input was exhausted after spilling: spill the last in-memory run and
    ///    build the replay stream over the merged spill runs.
    /// 7. Forward output of the replay stream.
    /// 8. The replay stream was fully consumed.
    /// 9. End.
    pub(crate) fn into_stream(self) -> SendableRecordBatchStream {
        let Self {
            reservation,
            context,
            stage,
        } = self;
        let schema = Arc::clone(&context.schema);
        let metrics = context.baseline_metrics.clone();
        let stream = async_try_stream(|mut emitter| async move {
            let mut stage = Some(stage);
            while let Some(current_stage) = stage {
                stage = match current_stage {
                    ExecutionStage::Aggregating(aggregating) => {
                        aggregating.handle_stage(&context, &reservation).await?
                    }
                    ExecutionStage::Outputting(outputting) => {
                        outputting
                            .handle_stage(&context, &reservation, &mut emitter)
                            .await?
                    }
                    ExecutionStage::MergingSpills(mut stream) => {
                        while let Some(batch) = stream.next().await.transpose()? {
                            emitter.emit(batch).await;
                        }
                        None
                    }
                };
            }
            Ok(())
        });
        let stream = Box::pin(RecordBatchStreamAdapter::new(schema, stream));
        Box::pin(ObservedStream::new(stream, metrics, None))
    }
}

impl Aggregating {
    /// Reserve memory for the current aggregate table.
    fn reservation_size(&self) -> usize {
        let table_size = self.hash_table.memory_size();
        if self.spill_context.is_some() {
            // Count extra space needed for in-memory sorting and spilling. Only
            // count memory for indices, the payload will be materialize incrementally
            // in smaller chunks.
            table_size.saturating_add(
                self.hash_table
                    .building_group_count()
                    .saturating_mul(size_of::<u32>()),
            )
        } else {
            table_size
        }
    }

    fn has_spills(&self) -> bool {
        self.spill_context.as_ref().is_some_and(|s| s.has_spills())
    }

    /// Spills only groups with accumulated state, discarding any keys interned
    /// by a grouping set whose managed reservation was refused.
    fn spill(
        hash_table: &mut AggregateHashTable<SingleMarker>,
        spill_context: Option<&mut AggregateSpill>,
        reservation: &MemoryReservation,
        aggregated_groups: usize,
        oom: DataFusionError,
    ) -> Result<()> {
        let Some(spill_context) = spill_context else {
            return Err(oom.context(
                "Single hash aggregate cannot spill because temporary files are not enabled in the DiskManager",
            ));
        };
        assert_ne_or_internal_err!(
            aggregated_groups,
            0,
            "Single hash aggregate ran out of memory with no aggregated groups"
        );
        spill_context
            .sort_and_spill(hash_table.take_state_batch_for_groups(aggregated_groups)?)?;
        reservation
            .try_resize(hash_table.memory_size())
            .map_err(|e| e.context("Decreasing allocation after spilling should succeed"))
    }

    fn aggregate_batch(
        &mut self,
        batch: &RecordBatch,
        reservation: &MemoryReservation,
    ) -> Result<()> {
        if self.managed_lease.is_none() {
            return self.hash_table.aggregate_batch(batch);
        }
        self.hash_table.aggregate_batch_managed(
            batch,
            |hash_table, aggregated_groups, oom| {
                Self::spill(
                    hash_table,
                    self.spill_context.as_deref_mut(),
                    reservation,
                    aggregated_groups,
                    oom,
                )
            },
        )
    }

    /// See the "Optimization: DISTINCT LIMIT Soft Limit" section in
    /// [`SingleHashAggregateStream`] for details.
    fn hit_soft_group_limit(&self, context: &SingleHashAggregateContext) -> bool {
        context
            .group_values_soft_limit
            .is_some_and(|limit| limit <= self.hash_table.building_group_count())
    }

    /// Aggregates raw input batches until the input is exhausted or the soft
    /// group limit is reached, then moves to output or spill replay.
    async fn handle_stage(
        mut self,
        context: &SingleHashAggregateContext,
        reservation: &MemoryReservation,
    ) -> Result<Option<ExecutionStage>> {
        debug_assert!(self.hash_table.is_building());
        let elapsed_compute = context.baseline_metrics.elapsed_compute();

        while let Some(batch) = self.input.next().await.transpose()? {
            let _timer = elapsed_compute.timer();
            self.aggregate_batch(&batch, reservation)?;

            match reservation.try_resize(self.reservation_size()) {
                Ok(()) => {}
                Err(oom @ DataFusionError::ResourcesExhausted(_)) => {
                    let aggregated_groups = self.hash_table.building_group_count();
                    Self::spill(
                        &mut self.hash_table,
                        self.spill_context.as_deref_mut(),
                        reservation,
                        aggregated_groups,
                        oom,
                    )?;
                    continue;
                }
                Err(e) => return Err(e),
            }

            // Soft group limits are usually small and rarely coincide with
            // spilling. Once spilling has occurred, skip this optimization to
            // make the internal logic simpler.
            if self.hit_soft_group_limit(context) && !self.has_spills() {
                break;
            }
        }

        // Release upstream resources before producing output or replaying spills.
        drop(self.input);
        let _timer = elapsed_compute.timer();

        if let Some(mut spill_context) = self.spill_context.filter(|s| s.has_spills()) {
            // Input was exhausted after spilling. Spill the last in-memory run.
            let mut hash_table = self.hash_table;
            hash_table
                .take_state_batch()
                .and_then(|batch| spill_context.sort_and_spill(batch))?;

            // Construct the replay stream: an ordered final aggregate stream
            // over the sort-preserving merge of all spill runs.
            let metrics = ClusteredAggregateTableMetrics::from_hash_table(&hash_table);
            drop(hash_table);
            reservation.try_resize(0)?;
            // The outer ObservedStream counts output; replay only shares compute time.
            let stream = spill_context.into_replay_stream(
                &context.baseline_metrics.intermediate(),
                metrics,
                reservation.new_empty(),
            )?;
            return Ok(Some(ExecutionStage::MergingSpills(stream)));
        }

        // Either all the input fit in memory or hit soft group limit with no spilling
        let mut hash_table = self.hash_table;
        hash_table.start_output()?;
        Ok(Some(ExecutionStage::Outputting(Outputting { hash_table })))
    }
}

impl Outputting {
    /// Emits final aggregate value batches:
    /// Input was exhausted without spilling, or the soft group limit was reached.
    async fn handle_stage(
        self,
        context: &SingleHashAggregateContext,
        reservation: &MemoryReservation,
        emitter: &mut TryEmitter<RecordBatch, DataFusionError>,
    ) -> Result<Option<ExecutionStage>> {
        let Self { mut hash_table } = self;
        debug_assert!(!hash_table.is_building());
        let elapsed_compute = context.baseline_metrics.elapsed_compute();
        let mut reserved = true;

        loop {
            let timer = elapsed_compute.timer();
            let Some(batch) = hash_table.next_output_batch()? else {
                // Only reachable when the table held no groups at all: a
                // non-empty table always reports its last batch together with
                // the `Done` state, which the `try_resize` below already zeroes.
                reservation.try_resize(0)?;
                return Ok(None);
            };

            debug_assert!(batch.num_rows() > 0);

            // The table hands over its groups as they are materialized and
            // reports a size of 0 once it reaches `Done`, so this releases the
            // reservation before the final batch goes downstream.
            if reserved {
                match reservation.try_resize(hash_table.memory_size()) {
                    Ok(()) => {}
                    Err(DataFusionError::ResourcesExhausted(_)) => {
                        // Already materialized and nothing left to spill: hand it off unreserved.
                        reservation.try_resize(0)?;
                        reserved = false;
                    }
                    Err(e) => return Err(e),
                }
            }

            timer.done();
            emitter.emit(batch).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::{AllocError, Allocator, Global, Layout};
    use std::ptr::NonNull;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{AsArray, BooleanArray, Int64Array};
    use arrow::datatypes::{DataType, Field, Int64Type, Schema};
    use datafusion_common::managed_memory::ManagedBackend;
    use datafusion_common::{ScalarValue, assert_contains};
    use datafusion_execution::config::SessionConfig;
    use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion_execution::memory_pool::managed::{
        NodeMemoryManager, QueryMemoryContext,
    };
    use datafusion_execution::memory_pool::{
        GreedyMemoryPool, MemoryPool, PeakRecordingPool,
    };
    use datafusion_execution::runtime_env::RuntimeEnvBuilder;
    use datafusion_functions_aggregate::sum::sum_udaf;
    use datafusion_physical_expr::aggregate::AggregateExprBuilder;

    use super::*;
    use crate::ExecutionPlan;
    use crate::common::collect;
    use crate::expressions::{col, lit};
    use crate::test::TestMemoryExec;
    use crate::{aggregates::PhysicalGroupBy, metrics::MetricValue};

    const GROUPS: i64 = 3000;
    /// Keeps lease floors well below the small query budgets used here.
    const TEST_LEASE_QUANTUM: usize = 1024;

    /// Counts live backing bytes independently of the ledger under test.
    #[derive(Debug, Default)]
    struct CountingBackend {
        live: AtomicUsize,
    }

    // SAFETY: delegates to `Global`; `charge` depends only on `layout`.
    unsafe impl ManagedBackend for CountingBackend {
        fn charge(&self, layout: Layout) -> Option<usize> {
            Some(layout.pad_to_align().size())
        }

        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            let block = Global.allocate(layout)?;
            self.live.fetch_add(layout.size(), Ordering::SeqCst);
            Ok(block)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            self.live.fetch_sub(layout.size(), Ordering::SeqCst);
            // SAFETY: forwarded from the caller's contract.
            unsafe { Global.deallocate(ptr, layout) }
        }
    }

    /// `SELECT key, SUM(value) ... GROUP BY key` over 4000 rows and 3000 keys.
    fn sum_by_key() -> Result<Arc<AggregateExec>> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batches = (0..4)
            .map(|batch| {
                let rows = (batch * 1000)..(batch + 1) * 1000;
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter_values(
                            rows.clone().map(|row| row * 7919 % GROUPS),
                        )),
                        Arc::new(Int64Array::from_iter_values(rows)),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        sum_batches_by_key(batches, schema)
    }

    fn sum_batches_by_key(
        batches: Vec<RecordBatch>,
        schema: SchemaRef,
    ) -> Result<Arc<AggregateExec>> {
        let input = TestMemoryExec::try_new(&[batches], Arc::clone(&schema), None)?;
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "key".to_string())]),
            vec![Arc::new(
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias("sum")
                    .build()?,
            )],
            vec![None],
            Arc::new(input),
            schema,
        )?))
    }

    /// Canonical pool for a node: large enough for one low-cardinality
    /// aggregation, so managed refusals come from the query budget.
    fn recording_pool() -> Arc<PeakRecordingPool> {
        Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
            1 << 20,
        ))))
    }

    fn task_context(
        pool: Arc<PeakRecordingPool>,
        query: Option<&Arc<QueryMemoryContext>>,
        can_spill: bool,
    ) -> Result<Arc<TaskContext>> {
        let mut runtime = RuntimeEnvBuilder::new().with_memory_pool(pool);
        if !can_spill {
            runtime = runtime.with_disk_manager_builder(
                DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
            );
        }
        let mut context = TaskContext::default()
            .with_session_config(SessionConfig::new().with_batch_size(1000))
            .with_runtime(runtime.build_arc()?);
        if let Some(query) = query {
            context = context.with_query_memory(Arc::clone(query));
        }
        Ok(Arc::new(context))
    }

    fn sorted_sums(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
        let mut sums: Vec<_> = batches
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

    fn spill_count(exec: &AggregateExec) -> usize {
        exec.metrics()
            .unwrap()
            .sum(|metric| matches!(metric.value(), MetricValue::SpillCount(_)))
            .map_or(0, |count| count.as_usize())
    }

    async fn unmanaged_baseline(exec: &Arc<AggregateExec>) -> Result<Vec<(i64, i64)>> {
        let pool = recording_pool();
        let context = task_context(Arc::clone(&pool), None, true)?;
        let batches = collect(Arc::clone(exec).execute(0, context)?).await?;
        assert_eq!(sorted_sums(&batches).len(), GROUPS as usize);
        Ok(sorted_sums(&batches))
    }

    #[tokio::test]
    async fn managed_sum_matches_and_releases_after_output_drops() -> Result<()> {
        let exec = sum_by_key()?;
        let expected = unmanaged_baseline(&exec).await?;

        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(1 << 20));
        let context = task_context(Arc::clone(&pool), Some(&query), true)?;
        let batches = collect(Arc::clone(&exec).execute(0, context)?).await?;

        assert_eq!(sorted_sums(&batches), expected);
        assert_eq!(spill_count(&exec), 0);
        // The output still references the managed group values.
        assert!(node.charged() >= GROUPS as usize * 8);
        assert_eq!(backend.live.load(Ordering::SeqCst), node.charged());
        // Managed grants are charged to the canonical pool exactly once, and
        // the stream released its idle lease capacity when it finished.
        assert_eq!(node.reserved(), query.granted());
        assert_eq!(node.charged(), node.reserved());
        assert_eq!(pool.reserved(), node.charged());

        drop(batches);
        assert_eq!(node.charged(), 0);
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        drop(query);
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    /// Snapshots total pool usage and managed grants while output is retained.
    async fn reserved_while_outputting(
        exec: &Arc<AggregateExec>,
        pool: Arc<PeakRecordingPool>,
        query: Option<&Arc<QueryMemoryContext>>,
    ) -> Result<(usize, usize)> {
        let context = task_context(Arc::clone(&pool), query, true)?;
        let mut stream = Arc::clone(exec).execute(0, context)?;
        assert!(stream.next().await.transpose()?.is_some());
        Ok((pool.reserved(), query.map_or(0, |query| query.granted())))
    }

    #[tokio::test]
    async fn output_reservation_excludes_managed_values() -> Result<()> {
        let exec = sum_by_key()?;
        let unmanaged_pool = recording_pool();
        let (unmanaged, _) =
            reserved_while_outputting(&exec, unmanaged_pool, None).await?;

        let pool = recording_pool();
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::new(CountingBackend::default()),
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(1 << 20));
        let (managed, granted) =
            reserved_while_outputting(&exec, Arc::clone(&pool), Some(&query)).await?;

        // `pool.reserved()` covers the managed grant plus the stream's legacy
        // output reservation. Subtracting the grant exactly once leaves only
        // what the output charges directly, so managed values are not counted
        // twice.
        assert!(managed >= granted, "managed {managed}, granted {granted}");
        let managed_legacy = managed - granted;
        assert!(granted >= GROUPS as usize * 8);
        assert!(
            unmanaged >= managed_legacy + GROUPS as usize * 8,
            "unmanaged {unmanaged}, managed legacy {managed_legacy}, grant {granted}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn managed_refusal_spills_and_retries_the_batch() -> Result<()> {
        let exec = sum_by_key()?;
        let expected = unmanaged_baseline(&exec).await?;

        // The shared pool is generous; the query budget is too small for 3000
        // sums at once, so managed admission is refused mid-input.
        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(24 * 1024));
        let context = task_context(Arc::clone(&pool), Some(&query), true)?;
        let batches = collect(Arc::clone(&exec).execute(0, context)?).await?;

        assert_eq!(sorted_sums(&batches), expected);
        assert!(spill_count(&exec) > 0, "the managed refusal did not spill");

        drop((batches, query));
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn managed_batch_larger_than_the_budget_is_split_and_spilled() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..8192)),
                Arc::new(Int64Array::from_iter_values((0..8192).map(|v| v * 3))),
            ],
        )?;
        let exec = sum_batches_by_key(vec![batch], schema)?;

        // 8192 sums need 64KB, twice the query budget, before any group exists.
        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(32 * 1024));
        let context = task_context(Arc::clone(&pool), Some(&query), true)?;
        let batches = collect(Arc::clone(&exec).execute(0, context)?).await?;

        let expected: Vec<_> = (0..8192).map(|key| (key, key * 3)).collect();
        assert_eq!(sorted_sums(&batches), expected);
        assert!(spill_count(&exec) > 0);

        drop((batches, query));
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn managed_refusal_without_spilling_is_a_resources_error() -> Result<()> {
        let exec = sum_by_key()?;
        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(24 * 1024));
        let context = task_context(Arc::clone(&pool), Some(&query), false)?;

        let err = collect(Arc::clone(&exec).execute(0, context)?)
            .await
            .unwrap_err();
        assert!(
            matches!(err.find_root(), DataFusionError::ResourcesExhausted(_)),
            "{err}"
        );
        assert_contains!(err.to_string(), "query limit exceeded");
        assert_contains!(err.to_string(), "cannot spill");

        drop(query);
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn managed_low_cardinality_batches_fit_without_spilling(
        #[values(false, true)] can_spill: bool,
    ) -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let input = (0..2)
            .map(|batch| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![7; 8192])),
                        Arc::new(Int64Array::from_iter_values(
                            (batch * 8192)..((batch + 1) * 8192),
                        )),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let exec = sum_batches_by_key(input, schema)?;
        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query(32 * 1024));
        let context = task_context(Arc::clone(&pool), Some(&query), can_spill)?;
        let batches = collect(exec.execute(0, context)?).await?;

        assert_eq!(sorted_sums(&batches), vec![(7, (0..16384).sum())]);
        assert_eq!(spill_count(&exec), 0);
        drop((batches, query));
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn managed_grouping_set_refusal_does_not_repeat_updates() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
            Field::new("include", DataType::Boolean, false),
        ]));
        let input = (1..=2)
            .map(|factor| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from_iter_values(0..1000)),
                        Arc::new(Int64Array::from_iter_values(
                            (1..=1000).map(|value| factor * value),
                        )),
                        Arc::new(BooleanArray::from(
                            (0..1000).map(|key| key % 2 == 0).collect::<Vec<_>>(),
                        )),
                    ],
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let input = TestMemoryExec::try_new(&[input], Arc::clone(&schema), None)?;
        let group_by = PhysicalGroupBy::new(
            vec![(col("key", &schema)?, "key".to_string())],
            vec![(lit(ScalarValue::Int64(None)), "key".to_string())],
            vec![vec![false], vec![true]],
            true,
        );
        let aggregates = ["sum", "filtered_sum"]
            .into_iter()
            .map(|alias| {
                AggregateExprBuilder::new(sum_udaf(), vec![col("value", &schema)?])
                    .schema(Arc::clone(&schema))
                    .alias(alias)
                    .build()
                    .map(Arc::new)
            })
            .collect::<Result<Vec<_>>>()?;
        let exec = Arc::new(AggregateExec::try_new(
            AggregateMode::Single,
            group_by,
            aggregates,
            vec![None, Some(col("include", &schema)?)],
            Arc::new(input),
            schema,
        )?);

        // The first accumulator can grow 1000 -> 1001 sums for the grand-total
        // group while the second still holds 1000, but the second cannot: both
        // old states and the replacement must stay charged.
        let pool = recording_pool();
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        let query = Arc::new(node.register_query((1000 + 1000 + 1001) * 8));
        let context = task_context(Arc::clone(&pool), Some(&query), true)?;
        let batches = collect(exec.execute(0, context)?).await?;
        let mut actual = batches
            .iter()
            .flat_map(|batch| {
                let keys = batch.column(0).as_primitive::<Int64Type>();
                let sums = batch
                    .column(batch.num_columns() - 2)
                    .as_primitive::<Int64Type>();
                let filtered = batch
                    .column(batch.num_columns() - 1)
                    .as_primitive::<Int64Type>();
                keys.iter()
                    .zip(sums.iter())
                    .zip(filtered.iter())
                    .map(|((key, sum), filtered)| (key, sum, filtered))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        actual.sort_unstable();
        let mut expected = vec![(None, Some(1_501_500), Some(750_000))];
        expected.extend((0..1000).map(|key| {
            let sum = 3 * (key + 1);
            (Some(key), Some(sum), (key % 2 == 0).then_some(sum))
        }));
        assert_eq!(actual, expected);
        assert!(spill_count(&exec) > 0);

        drop((batches, query));
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        assert_eq!(backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(pool.reserved(), 0);
        Ok(())
    }
}
