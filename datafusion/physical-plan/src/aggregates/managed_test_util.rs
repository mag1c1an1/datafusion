// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Test helpers for hash aggregate streams that keep state in managed memory.

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{AsArray, Int64Array};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use datafusion_common::Result;
use datafusion_common::managed_memory::ManagedBackend;
use datafusion_execution::TaskContext;
use datafusion_execution::config::SessionConfig;
use datafusion_execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion_execution::memory_pool::managed::{NodeMemoryManager, QueryMemoryContext};
use datafusion_execution::memory_pool::{
    GreedyMemoryPool, MemoryPool, PeakRecordingPool,
};
use datafusion_execution::runtime_env::RuntimeEnvBuilder;

use super::AggregateExec;
use crate::ExecutionPlan;
use crate::metrics::MetricValue;

/// Distinct keys in [`sum_input`].
pub(super) const GROUPS: i64 = 3000;

/// Keeps lease floors well below the small query budgets used in tests.
pub(super) const TEST_LEASE_QUANTUM: usize = 1024;

/// Counts live backing bytes independently of the ledger under test.
#[derive(Debug, Default)]
pub(super) struct CountingBackend {
    pub(super) live: AtomicUsize,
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

/// A node over [`recording_pool`] whose managed blocks are counted.
pub(super) struct ManagedNode {
    pub(super) pool: Arc<PeakRecordingPool>,
    pub(super) backend: Arc<CountingBackend>,
    pub(super) node: NodeMemoryManager,
}

impl ManagedNode {
    pub(super) fn new() -> Self {
        Self::with_pool(recording_pool())
    }

    /// A node over a canonical pool of `limit` bytes.
    pub(super) fn with_pool_limit(limit: usize) -> Self {
        Self::with_pool(Arc::new(PeakRecordingPool::new(Arc::new(
            GreedyMemoryPool::new(limit),
        ))))
    }

    fn with_pool(pool: Arc<PeakRecordingPool>) -> Self {
        let backend = Arc::new(CountingBackend::default());
        let node = NodeMemoryManager::new(
            Arc::clone(&pool) as Arc<dyn MemoryPool>,
            Arc::clone(&backend) as _,
        )
        .with_lease_quantum(TEST_LEASE_QUANTUM);
        Self {
            pool,
            backend,
            node,
        }
    }

    pub(super) fn query(&self, max: usize) -> Arc<QueryMemoryContext> {
        Arc::new(self.node.register_query(max))
    }

    /// Asserts that nothing is charged, granted, allocated or reserved. Call
    /// after dropping every query and output batch.
    pub(super) fn assert_released(&self) {
        assert_eq!((self.node.charged(), self.node.reserved()), (0, 0));
        assert_eq!(self.backend.live.load(Ordering::SeqCst), 0);
        assert_eq!(self.pool.reserved(), 0);
    }
}

/// Canonical pool for a node: large enough for one low-cardinality
/// aggregation, so managed refusals come from the query budget.
pub(super) fn recording_pool() -> Arc<PeakRecordingPool> {
    Arc::new(PeakRecordingPool::new(Arc::new(GreedyMemoryPool::new(
        1 << 20,
    ))))
}

pub(super) fn task_context(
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

/// `key, value` over 4000 rows and [`GROUPS`] keys, in four batches.
pub(super) fn sum_input() -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let schema = key_value_schema();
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
    Ok((schema, batches))
}

pub(super) fn key_value_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

/// `(key, sum)` pairs from the first two columns, sorted by key.
pub(super) fn sorted_sums(batches: &[RecordBatch]) -> Vec<(i64, i64)> {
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

pub(super) fn spill_count(exec: &AggregateExec) -> usize {
    exec.metrics()
        .unwrap()
        .sum(|metric| matches!(metric.value(), MetricValue::SpillCount(_)))
        .map_or(0, |count| count.as_usize())
}
