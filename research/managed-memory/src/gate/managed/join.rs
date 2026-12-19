// SPDX-License-Identifier: Apache-2.0
//! One outer row at a time. The right side is a replayable host table.
use super::*;
use arrow::array::Int64Array;
use arrow_buffer::{BooleanBuffer, NullBuffer};
use datafusion::common::{JoinSide, JoinType};
use datafusion::physical_plan::{
    expressions::{BinaryExpr, Column},
    joins::{NestedLoopJoinExec, utils::ColumnIndex},
};

pub(super) fn output_capacity(page_bytes: usize, batch_rows: usize) -> usize {
    let capacity = (((page_bytes / 8) as u128 * 64) / 129) as usize;
    capacity.min(batch_rows)
}

pub(super) fn output_words(capacity: usize) -> Option<usize> {
    capacity.checked_mul(2)?.checked_add(capacity.div_ceil(64))
}

pub(super) fn finish_output(
    slab: ManagedVec<i64>,
    capacity: usize,
    n: usize,
    schema: SchemaRef,
) -> Result<RecordBatch> {
    let b = slab.into_buffer();
    let mask = NullBuffer::new(BooleanBuffer::new(b.slice(16 * capacity), 0, n));
    let left = Int64Array::new(ScalarBuffer::new(b.clone(), 0, n), None);
    let right = Int64Array::new(ScalarBuffer::new(b, capacity, n), Some(mask));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(left), Arc::new(right)],
    )?)
}

pub(super) fn check(p: &ProjectionExec, input: &[RecordBatch]) -> Result<usize> {
    let join = concrete::<NestedLoopJoinExec>(p.input().as_ref())
        .ok_or_else(|| unsupported("expected a nested loop join"))?;
    let filter = join
        .filter()
        .ok_or_else(|| unsupported("missing join predicate"))?;
    let left = Field::new("v", DataType::Int64, false);
    let right = Field::new("rhs", DataType::Int64, true);
    let cols = [
        ColumnIndex {
            index: 0,
            side: JoinSide::Left,
        },
        ColumnIndex {
            index: 0,
            side: JoinSide::Right,
        },
    ];
    if join.join_type() != &JoinType::Left
        || join.projection().is_some()
        || filter.column_indices() != cols
        || filter.schema().as_ref() != &Schema::new(vec![left.clone(), left.clone()])
        || p.schema().as_ref() != &Schema::new(vec![left, right])
        || p.expr()[0].alias != "v"
        || p.expr()[1].alias != "rhs"
        || !column(p.expr()[0].expr.as_ref(), "v")
        || !p.expr()[1]
            .expr
            .downcast_ref::<Column>()
            .is_some_and(|c| c.index() == 1 && c.name() == "v")
    {
        return Err(unsupported("expected v, rhs from an unprojected left join"));
    }
    // Equality includes the overflow mode. The kernel implements wrapping
    // addition, so a checked addition must fail validation.
    let expected = BinaryExpr::new(
        Arc::new(Column::new("v", 0)),
        Operator::Plus,
        Arc::new(Column::new("v", 1)),
    );
    let sum = binary(filter.expression().as_ref(), Operator::Eq, 42)
        .and_then(|e| e.downcast_ref::<BinaryExpr>());
    if Some(&expected) != sum {
        return Err(unsupported("expected a.v + b.v = 42"));
    }
    let a = checked_source(join.left().as_ref(), input)?;
    let b = checked_source(join.right().as_ref(), input)?;
    if a != b {
        return Err(unsupported(
            "expected the same external input on both sides",
        ));
    }
    Ok(a.0)
}

#[derive(Default)]
pub(super) struct Replay {
    left: Position,
    right: Position,
    matched: bool,
    work: usize,
}

impl Replay {
    async fn pair(&mut self, plan: &ManagedPlan) -> Option<(i64, Option<i64>)> {
        while let Some(&x) = self.left.remaining(plan)?.first() {
            while let Some(values) = self.right.remaining(plan) {
                for &y in values {
                    if self.work == 8192 {
                        self.work = 0;
                        tokio::task::yield_now().await;
                    }
                    self.work += 1;
                    self.right.row += 1;
                    if x.wrapping_add(y) == 42 {
                        self.matched = true;
                        return Some((x, Some(y)));
                    }
                }
            }
            self.left.row += 1;
            self.right = Position::default();
            if !std::mem::take(&mut self.matched) {
                return Some((x, None));
            }
        }
        None
    }

    pub(super) async fn batch(
        &mut self,
        exec: &Execution,
    ) -> Result<Option<RecordBatch>> {
        // 2*n value words and ceil(n/64) validity words. The allocation
        // backs both columns and even an extracted null bitmap.
        let capacity = output_capacity(exec.page_bytes, exec.batch_rows);
        if self.left.remaining(&exec.plan).is_none() {
            return Ok(None);
        }
        if capacity == 0 {
            return Err(DataFusionError::ResourcesExhausted(
                "join row exceeds page".into(),
            ));
        }
        // Finish any suffix of the last matching row before asking for
        // another page. EOF must succeed even if every result is pinned.
        let Some(mut pair) = self.pair(&exec.plan).await else {
            return Ok(None);
        };
        let words = output_words(capacity).ok_or_else(|| {
            DataFusionError::ResourcesExhausted("join output layout overflow".into())
        })?;
        let mut slab = ManagedVec::new_in(exec.lease.allocator());
        slab.try_reserve_exact(words)?;
        slab.try_resize(words, 0i64)?;
        let mut n = 0;
        loop {
            slab[n] = pair.0;
            if let Some(y) = pair.1 {
                slab[capacity + n] = y;
                slab[2 * capacity + n / 64] |= (1i64 << (n % 64)).to_le();
            }
            n += 1;
            if n == capacity {
                break;
            }
            match self.pair(&exec.plan).await {
                Some(next) => pair = next,
                None => break,
            }
        }
        Ok(Some(finish_output(
            slab,
            capacity,
            n,
            exec.plan.schema.clone(),
        )?))
    }
}
