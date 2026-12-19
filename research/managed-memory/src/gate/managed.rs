// SPDX-License-Identifier: Apache-2.0
//! Lower a checked plan to a pull stream that uses the checkout's own
//! managed allocator. The immutable table and planning stay with the host.
use super::{binary, checked_source, column, concrete, unsupported};
use arrow::array::{AsArray, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use datafusion::common::{
    DataFusionError, Result, ScalarValue, managed_memory::ManagedVec,
};
use datafusion::execution::memory_pool::{
    MemoryLimit,
    managed::{LocalLease, QueryMemoryExecution},
};
use datafusion::functions::string::repeat::RepeatFunc;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_plan::{
    ExecutionPlan, SendableRecordBatchStream, expressions::Literal,
    projection::ProjectionExec, stream::RecordBatchStreamAdapter,
};
use datafusion::prelude::SessionContext;
use futures::stream;
use std::sync::Arc;

mod disk;
mod join;
pub use disk::DiskStats;
use join::Replay;

#[derive(Clone, Copy, Debug)]
enum Kernel {
    Wide,
    Left,
}

/// A reusable specialization of a supported final physical plan.
/// All execution state, including the lease, is created on each call.
#[derive(Clone, Debug)]
pub struct ManagedPlan {
    input: Arc<[RecordBatch]>,
    column: usize,
    schema: SchemaRef,
    kernel: Kernel,
}

impl ManagedPlan {
    /// Validate the concrete operators, function implementation, arguments
    /// and identity of the externally sponsored input before binding a query.
    pub fn compile(plan: &dyn ExecutionPlan, input: Arc<[RecordBatch]>) -> Result<Self> {
        let p = concrete::<ProjectionExec>(plan)
            .ok_or_else(|| unsupported("expected a final projection"))?;
        let (column, kernel) = match p.expr() {
            [_] => {
                Self::check_repeat(p)?;
                (checked_source(p.input().as_ref(), &input)?.0, Kernel::Wide)
            }
            [_, _] => (join::check(p, &input)?, Kernel::Left),
            _ => return Err(unsupported("unexpected number of output columns")),
        };
        Ok(Self {
            input,
            column,
            schema: p.schema(),
            kernel,
        })
    }

    fn check_repeat(p: &ProjectionExec) -> Result<()> {
        let [expr] = p.expr() else {
            return Err(unsupported("expected one result"));
        };
        let fun = ScalarFunctionExpr::try_downcast_func::<RepeatFunc>(expr.expr.as_ref())
            .ok_or_else(|| unsupported("expected the built-in repeat function"))?;
        let [text, count] = fun.args() else {
            return Err(unsupported("expected repeat with two arguments"));
        };
        if expr.alias != "w"
            || !matches!(text.downcast_ref::<Literal>().map(Literal::value),
                Some(ScalarValue::Utf8(Some(s))) if s == "x")
            || !binary(count.as_ref(), Operator::Plus, 1024)
                .and_then(|e| binary(e, Operator::Modulo, 2))
                .is_some_and(|v| column(v, "v"))
            || p.schema().as_ref()
                != &Schema::new(vec![Field::new("w", DataType::Utf8, true)])
        {
            return Err(unsupported("expected repeat('x', v % 2 + 1024) AS w"));
        }
        Ok(())
    }

    /// Start a fresh root execution. The page target controls batching.
    /// Admission still depends on both the query and the shared node pool.
    pub fn execute(
        &self,
        session: &SessionContext,
        page_bytes: usize,
    ) -> Result<SendableRecordBatchStream> {
        let task = session.task_ctx();
        let query = task
            .query_memory()
            .ok_or_else(|| unsupported("managed session required"))?;
        let guard = QueryMemoryExecution::new(query.clone());
        if !matches!(task.memory_pool().memory_limit(), MemoryLimit::Finite(_)) {
            return Err(unsupported("finite node pool required"));
        }
        let execution = Execution {
            plan: self.clone(),
            lease: query.new_lease(0),
            page_bytes,
            batch_rows: task.session_config().batch_size(),
        };
        let cursor = match self.kernel {
            Kernel::Wide => Cursor::Wide(Position::default()),
            Kernel::Left => Cursor::Left(Replay::default()),
        };
        let output =
            stream::try_unfold((execution, cursor), |(exec, mut cursor)| async move {
                let next = match &mut cursor {
                    Cursor::Wide(pos) => exec.wide(pos)?,
                    Cursor::Left(replay) => replay.batch(&exec).await?,
                };
                Ok(next.map(|batch| (batch, (exec, cursor))))
            });
        Ok(guard.wrap_stream(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            output,
        ))))
    }
}

struct Execution {
    plan: ManagedPlan,
    lease: LocalLease,
    page_bytes: usize,
    batch_rows: usize,
}

enum Cursor {
    Wide(Position),
    Left(Replay),
}

#[derive(Clone, Copy, Default)]
struct Position {
    batch: usize,
    row: usize,
}

impl Position {
    fn remaining<'a>(&mut self, plan: &'a ManagedPlan) -> Option<&'a [i64]> {
        while let Some(batch) = plan.input.get(self.batch) {
            let input = batch.column(plan.column).as_primitive::<Int64Type>();
            let values = &input.values()[self.row..];
            if !values.is_empty() {
                return Some(values);
            }
            self.batch += 1;
            self.row = 0;
        }
        None
    }
}

impl Execution {
    fn wide(&self, pos: &mut Position) -> Result<Option<RecordBatch>> {
        let Some(values) = pos.remaining(&self.plan) else {
            return Ok(None);
        };
        let width = |v: i64| (v % 2 + 1024) as usize;
        let mut total = 0usize;
        let mut n = 0;
        for &v in values.iter().take(self.batch_rows) {
            let size = total + width(v);
            if size > i32::MAX as usize || n + 2 + size.div_ceil(4) > self.page_bytes / 4
            {
                break;
            }
            total = size;
            n += 1;
        }
        if n == 0 {
            return Err(DataFusionError::ResourcesExhausted(
                "repeat row exceeds page".into(),
            ));
        }
        // One owner for offsets and UTF-8 bytes. Re-evaluating this
        // pure integer expression needs no counts array or builder.
        let words = n + 1 + total.div_ceil(4);
        let mut slab = ManagedVec::new_in(self.lease.allocator());
        slab.try_reserve_exact(words)?;
        slab.try_resize(words, i32::from_ne_bytes(*b"xxxx"))?;
        slab[0] = 0;
        for (i, &v) in values[..n].iter().enumerate() {
            slab[i + 1] = slab[i] + width(v) as i32;
        }
        let buffer = slab.into_buffer();
        let data = buffer.slice_with_length(4 * (n + 1), total);
        let offsets = OffsetBuffer::new(ScalarBuffer::new(buffer, 0, n + 1));
        let output = StringArray::try_new(offsets, data, None)?;
        pos.row += n;
        Ok(Some(RecordBatch::try_new(
            self.plan.schema.clone(),
            vec![Arc::new(output)],
        )?))
    }
}
