// SPDX-License-Identifier: Apache-2.0
//! SQL expression experiment. One output allocation covers three Arrow buffers.
use crate::budget::Heap;
use arrow::array::{Array, AsArray, Int64Array, StringArray};
use arrow::datatypes::{DataType, Int64Type};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::common::{DataFusionError, Result};
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use std::sync::Arc;

fn overflow() -> DataFusionError {
    DataFusionError::Execution("repeat_x exceeds UTF-8 offset or layout limits".into())
}

/// Equivalent to repeat('x', n) on an Int64 column, for regular UTF-8 output.
/// Counts are materialized input. No scalar expansion, eager builder or scratch.
pub fn repeat_x(heap: &Heap, n: &Int64Array) -> Result<StringArray> {
    let rows = n.len();
    let offsets = rows
        .checked_add(1)
        .and_then(|i| i.checked_mul(4))
        .ok_or_else(overflow)?;
    let null_bytes = if n.null_count() > 0 {
        rows.div_ceil(8)
    } else {
        0
    };
    let total = n.iter().flatten().try_fold(0i32, |sum, v| {
        let len = i32::try_from(v.max(0)).map_err(|_| overflow())?;
        sum.checked_add(len).ok_or_else(overflow)
    })? as usize;
    let valid_at = offsets.checked_add(total).ok_or_else(overflow)?;
    let size = valid_at.checked_add(null_bytes).ok_or_else(overflow)?;
    let mut slab = heap.block(size).map_err(|e| {
        DataFusionError::ResourcesExhausted(format!("repeat_x {size} bytes ({e:?})"))
    })?;
    let bytes = slab.as_mut();
    bytes[offsets..valid_at].fill(b'x');
    let mut end = 0i32;
    for (i, count) in n.iter().enumerate() {
        if let Some(v) = count {
            // Nonnegative lengths and their sum were checked on this immutable input.
            end += v.max(0) as i32;
            if null_bytes > 0 {
                bytes[valid_at + i / 8] |= 1 << (i % 8);
            }
        }
        bytes[(i + 1) * 4..(i + 2) * 4].copy_from_slice(&end.to_ne_bytes());
    }
    let data = slab.freeze();
    let positions = OffsetBuffer::new(ScalarBuffer::new(data.clone(), 0, rows + 1));
    let nulls = (null_bytes > 0)
        .then(|| NullBuffer::new(BooleanBuffer::new(data.slice(valid_at), 0, rows)));
    Ok(StringArray::try_new(
        positions,
        data.slice_with_length(offsets, total),
        nulls,
    )?)
}

/// Register this UDF only for the lifetime of one experimental execution.
/// The caller holds the Run guard. Production needs per-execution injection.
pub fn udf(heap: Heap) -> ScalarUDF {
    create_udf(
        "repeat_x",
        vec![DataType::Int64],
        DataType::Utf8,
        Volatility::Volatile,
        Arc::new(move |args| {
            let [ColumnarValue::Array(a)] = args else {
                return Err(DataFusionError::NotImplemented(
                    "repeat_x expects a column".into(),
                ));
            };
            let n = a
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(|| DataFusionError::Execution("expected Int64".into()))?;
            Ok(ColumnarValue::Array(Arc::new(repeat_x(&heap, n)?)))
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::budget::{Node, UNIT};
    use arrow::array::{ArrayRef, RecordBatch};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::{SessionConfig, SessionContext};
    use futures::StreamExt;
    use proptest::{prelude::*, test_runner::RngSeed};

    #[test]
    fn rejects_large_rows_and_offset_overflow_before_backend() {
        let (node, runs) = Node::start(UNIT, &[UNIT]);
        let heap = runs[0].heap();
        let n = Int64Array::from(vec![40_000_000i64]);
        assert!(matches!(
            repeat_x(&heap, &n),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        for n in [vec![i64::MAX], vec![i32::MAX as i64, 1]] {
            assert!(matches!(
                repeat_x(&heap, &Int64Array::from(n)),
                Err(DataFusionError::Execution(_))
            ));
        }
        assert_eq!(node.stats().admitted, 0);
    }

    #[tokio::test]
    async fn sql_equivalence_and_retained_output_refusal() -> Result<()> {
        let ctx = SessionContext::new_with_config(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(6),
        );
        let n =
            Int64Array::from(vec![Some(3), Some(-1), None, Some(0), Some(9), Some(1)]);
        let batch = RecordBatch::try_from_iter([("n", Arc::new(n) as ArrayRef)])?;
        let input = MemTable::try_new(batch.schema(), vec![vec![batch.clone(), batch]])?;
        ctx.register_table("t", Arc::new(input))?;
        let (node, runs) = Node::start(UNIT, &[UNIT]);
        ctx.register_udf(udf(runs[0].heap()));
        let normal = ctx
            .sql("SELECT repeat('x',n) AS s FROM t")
            .await?
            .collect()
            .await?;
        let mut s = ctx
            .sql("SELECT repeat_x(n) AS s FROM t")
            .await?
            .execute_stream()
            .await?;
        let first = s.next().await.unwrap()?;
        assert_eq!(first.num_rows(), 6);
        let a = first.column(0).as_string::<i32>();
        let output: Vec<_> = a.iter().collect();
        let b = normal[0].column(0);
        match b.data_type() {
            DataType::Utf8 => {
                assert_eq!(output, b.as_string::<i32>().iter().collect::<Vec<_>>())
            }
            DataType::Utf8View => {
                assert_eq!(output, b.as_string_view().iter().collect::<Vec<_>>())
            }
            t => panic!("unexpected {t}"),
        }
        let last = a.nulls().unwrap().clone();
        drop(first);
        let e = s.next().await.unwrap().unwrap_err();
        assert!(matches!(
            e.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        drop((s, runs));
        assert_eq!(node.stats().held, UNIT);
        drop(last);
        assert_eq!(node.stats().held, 0);
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases:256, rng_seed:RngSeed::Fixed(633), ..ProptestConfig::default() })]
        #[test]
        fn measured_slab_and_nulls(v in prop::collection::vec(prop::option::of(-40i64..255),0..100)) {
            let n=Int64Array::from(v.clone());
            let size=4*(v.len()+1)+v.iter().flatten().map(|&x|x.max(0) as usize).sum::<usize>()
                + if v.iter().any(Option::is_none){v.len().div_ceil(8)}else{0};
            let cap=size.div_ceil(UNIT)*UNIT;
            let (node,runs)=Node::start(cap,&[cap,cap-1]);
            prop_assert!(repeat_x(&runs[1].heap(),&n).is_err());
            prop_assert_eq!(node.stats().admitted,0);
            let result=repeat_x(&runs[0].heap(),&n).unwrap();
            prop_assert_eq!(node.stats().admitted,1);
            prop_assert_eq!(node.stats().held,cap);
            let expected:Vec<_>=v.iter().map(|x|x.map(|i|"x".repeat(i.max(0) as usize))).collect();
            prop_assert!(result.iter().eq(expected.iter().map(Option::as_deref)));
            drop((result,runs));
            prop_assert_eq!(node.stats().held,0);
        }
    }
}
