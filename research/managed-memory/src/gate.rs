// SPDX-License-Identifier: Apache-2.0
//! Checked physical plans for the reference pages and the checkout's leases.
//! Unknown operators or kernels have no execution fallback.
mod managed;
pub use managed::{DiskStats, ManagedPlan};
use std::any::Any;
use std::io::{self, Read};
use std::sync::Arc;

use arrow::array::{Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::{memory::MemorySourceConfig, source::DataSourceExec};
use datafusion::logical_expr::Operator;
use datafusion::physical_plan::{
    ExecutionPlan, PhysicalExpr, SendableRecordBatchStream,
    expressions::{BinaryExpr, Column, Literal},
    filter::FilterExec,
    projection::ProjectionExec,
    sorts::sort::SortExec,
};

use crate::budget::Run;
use crate::pipeline::{project, range_sort};

/// A plan specialized to a preloaded immutable external table. It carries
/// neither an execution account nor data-dependent execution state.
#[derive(Clone, Debug)]
pub struct Validated {
    input: Arc<[RecordBatch]>,
    rows: usize,
    ordered: bool,
}

fn unsupported(reason: &'static str) -> DataFusionError {
    DataFusionError::NotImplemented(reason.into())
}

// ExecutionPlan::downcast_ref follows user-defined downcast_delegate hooks.
// For admission the actual wrapper also needs to be supported.
fn concrete<T: ExecutionPlan>(plan: &dyn ExecutionPlan) -> Option<&T> {
    (plan as &dyn Any).downcast_ref::<T>()
}
fn binary(expr: &dyn PhysicalExpr, op: Operator, rhs: i64) -> Option<&dyn PhysicalExpr> {
    let b = expr.downcast_ref::<BinaryExpr>()?;
    let literal = b.right().downcast_ref::<Literal>()?;
    (*b.op() == op && literal.value() == &ScalarValue::Int64(Some(rhs)))
        .then(|| b.left().as_ref())
}
fn column(expr: &dyn PhysicalExpr, name: &str) -> bool {
    expr.downcast_ref::<Column>()
        .is_some_and(|c| c.index() == 0 && c.name() == name)
}
fn schema(name: &str) -> Schema {
    Schema::new(vec![Field::new(name, DataType::Int64, false)])
}

// The probe's original table has a second, unreferenced key. A scan can
// project v from that table without changing the borrowed array's identity.
fn checked_source(
    plan: &dyn ExecutionPlan,
    host: &[RecordBatch],
) -> Result<(usize, usize)> {
    let source = concrete::<DataSourceExec>(plan)
        .ok_or_else(|| unsupported("expected DataSourceExec"))?;
    let config = source
        .data_source()
        .downcast_ref::<MemorySourceConfig>()
        .ok_or_else(|| unsupported("expected MemorySourceConfig"))?;
    let [batches] = config.partitions() else {
        return Err(unsupported("expected one memory partition"));
    };
    let original = config.original_schema();
    let input = schema("v");
    let index = match config.projection().as_deref() {
        None | Some([0]) if original.as_ref() == &input => 0,
        Some([1])
            if original.as_ref()
                == &Schema::new(vec![
                    Field::new("k", DataType::Int64, false),
                    Field::new("v", DataType::Int64, false),
                ]) =>
        {
            1
        }
        _ => return Err(unsupported("expected v or v projected from (k, v)")),
    };
    if source.fetch().is_some()
        || source.properties().partitioning.partition_count() != 1
        || source.schema().as_ref() != &input
        || host.len() != batches.len()
    {
        return Err(unsupported("expected unrestricted external table"));
    }
    let mut rows = 0usize;
    for (batch, supplied) in batches.iter().zip(host) {
        if batch.schema_ref() != &original
            || supplied.schema_ref() != &original
            || batch.num_columns() != original.fields().len()
            || supplied.num_columns() != original.fields().len()
            || !Arc::ptr_eq(batch.column(index), supplied.column(index))
            || !batch
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .is_some_and(|a| {
                    a.null_count() == 0
                        && a.len() == batch.num_rows()
                        && a.len() == supplied.num_rows()
                })
        {
            return Err(unsupported("requires the original external Int64 arrays"));
        }
        rows = rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| unsupported("row count overflow"))?;
    }
    Ok((index, rows))
}

impl Validated {
    /// Check concrete nodes, physical expressions, limits, schema and the
    /// identity of each host-supplied array. Only v+1 on even v, optionally
    /// sorted ascending by w, is supported. No producer is opened here.
    pub fn compile(plan: &dyn ExecutionPlan, host: Arc<[RecordBatch]>) -> Result<Self> {
        let sort = concrete::<SortExec>(plan);
        let root = if let Some(s) = sort {
            let order = s.expr();
            if s.fetch().is_some()
                || order.len() != 1
                || order[0].options.descending
                || !column(order[0].expr.as_ref(), "w")
            {
                return Err(unsupported("expected ascending sort on w without fetch"));
            }
            s.input().as_ref()
        } else {
            plan
        };
        let p = concrete::<ProjectionExec>(root)
            .ok_or_else(|| unsupported("expected ProjectionExec"))?;
        let [projected] = p.expr() else {
            return Err(unsupported("expected exactly one result"));
        };
        if projected.alias != "w"
            || !binary(projected.expr.as_ref(), Operator::Plus, 1)
                .is_some_and(|v| column(v, "v"))
        {
            return Err(unsupported("expected projection v + 1 AS w"));
        }
        let f = concrete::<FilterExec>(p.input().as_ref())
            .ok_or_else(|| unsupported("expected FilterExec"))?;
        if f.fetch().is_some()
            || f.projection().is_some()
            || !binary(f.predicate().as_ref(), Operator::Eq, 0)
                .and_then(|expr| binary(expr, Operator::Modulo, 2))
                .is_some_and(|v| column(v, "v"))
        {
            return Err(unsupported(
                "expected v % 2 = 0 without projection or fetch",
            ));
        }
        let (index, rows) = checked_source(f.input().as_ref(), &host)?;
        if index != 0
            || f.schema().as_ref() != &schema("v")
            || p.schema().as_ref() != &schema("w")
            || plan.schema() != p.schema()
        {
            return Err(unsupported("expected unrestricted non-null Int64 v to w"));
        }
        Ok(Self {
            input: host,
            rows,
            ordered: sort.is_some(),
        })
    }

    /// Bind one fresh Run. The exposed batch size may change. The schema,
    /// sequence of values and required ordering must remain unchanged.
    pub async fn execute(
        &self,
        run: Run,
        page_rows: usize,
        disk_limit: usize,
    ) -> Result<SendableRecordBatchStream> {
        let input = TableReader {
            batches: self.input.clone(),
            batch: 0,
            offset: 0,
        };
        if self.ordered {
            Ok(range_sort(run, input, self.rows, page_rows, disk_limit)
                .await?
                .1)
        } else {
            project(run, input, self.rows, page_rows)
        }
    }
}

struct TableReader {
    batches: Arc<[RecordBatch]>,
    batch: usize,
    offset: usize,
}

impl Read for TableReader {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        while let Some(batch) = self.batches.get(self.batch) {
            let array = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidData))?;
            let src = &array.values().inner().as_slice()[self.offset..];
            if src.is_empty() {
                self.batch += 1;
                self.offset = 0;
                continue;
            }
            let n = src.len().min(dst.len());
            dst[..n].copy_from_slice(&src[..n]);
            self.offset += n;
            return Ok(n);
        }
        Ok(0)
    }
}
#[cfg(test)]
mod tests;
