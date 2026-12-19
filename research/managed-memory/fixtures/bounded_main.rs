// SPDX-License-Identifier: Apache-2.0
//! Archived-main adapter for the shared bounded benchmark engine.
#[path = "../benches/bounded/engine.rs"]
mod engine;

mod adapter {
    use std::sync::Arc;

    use arrow::record_batch::RecordBatch;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::physical_plan::{
        ExecutionPlan, SendableRecordBatchStream, execute_stream,
    };
    use datafusion::prelude::{SessionConfig, SessionContext};

    use crate::engine::FileSample;

    pub(crate) const MANAGED: bool = false;
    pub(crate) struct Managed;

    pub(crate) struct Resources {
        pool: Arc<dyn MemoryPool>,
    }

    impl Resources {
        pub(crate) fn new(limit: usize) -> Self {
            Self {
                pool: Arc::new(GreedyMemoryPool::new(limit)),
            }
        }

        pub(crate) fn configure(&self, config: SessionConfig) -> SessionConfig {
            config
        }

        pub(crate) fn pool(&self) -> Arc<dyn MemoryPool> {
            Arc::clone(&self.pool)
        }

        pub(crate) fn compile(
            &self,
            _plan: &Arc<dyn ExecutionPlan>,
            _host: Arc<[RecordBatch]>,
        ) -> Managed {
            unreachable!("managed pages are unavailable on main")
        }

        pub(crate) fn managed_stream(
            &self,
            _ctx: &SessionContext,
            _compiled: &Managed,
            _page: usize,
        ) -> SendableRecordBatchStream {
            unreachable!("managed pages are unavailable on main")
        }

        pub(crate) fn disk_stream(
            &self,
            _ctx: &SessionContext,
            _compiled: &Managed,
            _page: usize,
            _io: usize,
            _quota: usize,
            _bitmap: Option<usize>,
        ) -> SendableRecordBatchStream {
            unreachable!("managed pages are unavailable on main")
        }

        pub(crate) async fn disk_preflight(
            &self,
            _ctx: &SessionContext,
            _compiled: &Managed,
            _page: usize,
            _io: usize,
            _quota: usize,
            _bitmap: usize,
        ) -> FileSample {
            unreachable!("managed pages are unavailable on main")
        }

        pub(crate) fn assert_zero(&self) {
            assert_eq!(self.pool.reserved(), 0, "canonical pool");
        }
    }

    pub(crate) fn native_stream(
        ctx: &SessionContext,
        plan: Arc<dyn ExecutionPlan>,
    ) -> SendableRecordBatchStream {
        execute_stream(plan, ctx.task_ctx()).unwrap()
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
