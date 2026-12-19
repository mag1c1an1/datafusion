// SPDX-License-Identifier: Apache-2.0
//! Branch adapter for the shared bounded benchmark engine.
#[path = "bounded/engine.rs"]
mod engine;

mod adapter {
    use std::sync::Arc;

    use arrow::record_batch::RecordBatch;
    use datafusion::common::managed_memory::GlobalBackend;
    use datafusion::execution::memory_pool::{
        GreedyMemoryPool, MemoryPool,
        managed::{NodeMemoryManager, QueryMemoryExecution},
    };
    use datafusion::physical_plan::{
        ExecutionPlan, SendableRecordBatchStream, execute_stream,
    };
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt;
    use memory_lab::gate::ManagedPlan;

    use crate::engine::FileSample;

    pub(crate) const MANAGED: bool = true;
    pub(crate) type Managed = ManagedPlan;

    pub(crate) struct Resources {
        node: Arc<NodeMemoryManager>,
        pool: Arc<dyn MemoryPool>,
        limit: usize,
    }

    impl Resources {
        pub(crate) fn new(limit: usize) -> Self {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
            let node = Arc::new(
                NodeMemoryManager::new(Arc::clone(&pool), Arc::new(GlobalBackend))
                    .with_lease_quantum(1024),
            );
            Self { node, pool, limit }
        }

        pub(crate) fn configure(&self, config: SessionConfig) -> SessionConfig {
            config.with_managed_memory(Arc::clone(&self.node), self.limit)
        }

        pub(crate) fn pool(&self) -> Arc<dyn MemoryPool> {
            self.node.memory_pool()
        }

        pub(crate) fn compile(
            &self,
            plan: &Arc<dyn ExecutionPlan>,
            host: Arc<[RecordBatch]>,
        ) -> ManagedPlan {
            ManagedPlan::compile(plan.as_ref(), host).unwrap()
        }

        pub(crate) fn managed_stream(
            &self,
            ctx: &SessionContext,
            compiled: &ManagedPlan,
            page: usize,
        ) -> SendableRecordBatchStream {
            compiled.execute(ctx, page).unwrap()
        }

        pub(crate) fn disk_stream(
            &self,
            ctx: &SessionContext,
            compiled: &ManagedPlan,
            page: usize,
            io: usize,
            quota: usize,
            bitmap: Option<usize>,
        ) -> SendableRecordBatchStream {
            let (stream, _) = match bitmap {
                None => compiled.execute_disk_join(ctx, page, io, quota),
                Some(match_bytes) => {
                    compiled.execute_tiled_disk_join(ctx, page, io, quota, match_bytes)
                }
            }
            .unwrap();
            stream
        }

        pub(crate) async fn disk_preflight(
            &self,
            ctx: &SessionContext,
            compiled: &ManagedPlan,
            page: usize,
            io: usize,
            quota: usize,
            bitmap: usize,
        ) -> FileSample {
            let (mut stream, stats) = compiled
                .execute_tiled_disk_join(ctx, page, io, quota, bitmap)
                .unwrap();
            let mut rows = 0usize;
            let mut batches = 0usize;
            let mut charge = None;
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                let charged = self.node.charged();
                assert_eq!(charged, self.node.reserved(), "disk preflight charge/grant");
                match charge {
                    None => charge = Some(charged),
                    Some(value) => {
                        assert_eq!(charged, value, "disk preflight charge constant")
                    }
                }
                rows += batch.num_rows();
                batches += 1;
            }
            assert_eq!(self.node.charged(), 0, "disk preflight charge at EOF");
            assert_eq!(self.node.reserved(), 0, "disk preflight grant at EOF");
            FileSample {
                rows,
                batches,
                charge: charge.expect("disk preflight batches"),
                files: stats.files(),
                writes: stats.writes(),
                bytes_written: stats.bytes_written(),
                reads: stats.reads(),
                bytes_read: stats.bytes_read(),
            }
        }

        pub(crate) fn assert_zero(&self) {
            assert_eq!(self.node.charged(), 0, "managed charge");
            assert_eq!(self.node.reserved(), 0, "managed grant");
            assert_eq!(self.pool.reserved(), 0, "canonical pool");
        }
    }

    pub(crate) fn native_stream(
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> SendableRecordBatchStream {
        let task = ctx.task_ctx();
        let guard = QueryMemoryExecution::new(task.query_memory().unwrap().clone());
        guard.wrap_stream(execute_stream(plan, task).unwrap())
    }
}

use criterion::{Criterion, criterion_group, criterion_main};

fn bounded(c: &mut Criterion) {
    engine::bounded(c);
}

criterion_group! {
    name=measure;
    config=engine::criterion_config();
    targets=bounded
}
criterion_main!(measure);
