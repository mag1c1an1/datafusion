// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::budget::{Denied, Node, UNIT};
use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::Int64Type;
use datafusion::common::managed_memory::GlobalBackend;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::MemTable;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{GreedyMemoryPool, managed::NodeMemoryManager};
use datafusion::logical_expr::{Volatility, create_udf};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, PlanProperties, displayable, execute_stream,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;

const PAGE: usize = UNIT / 8;
const SQL: &str = "SELECT v+1 AS w FROM t WHERE v%2=0";
const WIDE: &str = "SELECT repeat('x', v % 2 + 1024) AS w FROM t";
const LEFT: &str = "SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42";

mod disk;

async fn pairs(mut stream: SendableRecordBatchStream) -> Result<Vec<(i64, Option<i64>)>> {
    let mut result = Vec::new();
    while let Some(next) = stream.next().await {
        let batch = next?;
        assert_eq!(stream.schema(), batch.schema());
        let a = batch.column(0).as_primitive::<Int64Type>();
        let b = batch.column(1).as_primitive::<Int64Type>();
        result.extend(a.iter().zip(b).map(|(x, y)| (x.unwrap(), y)));
    }
    result.sort_unstable();
    Ok(result)
}

fn wide_values(batch: &RecordBatch) -> Vec<String> {
    let a = batch.column(0);
    match a.data_type() {
        DataType::Utf8 => a
            .as_string::<i32>()
            .iter()
            .map(|x| x.unwrap().to_owned())
            .collect(),
        DataType::Utf8View => a
            .as_string_view()
            .iter()
            .map(|x| x.unwrap().to_owned())
            .collect(),
        t => panic!("unexpected {t}"),
    }
}

async fn all_wide(mut stream: SendableRecordBatchStream) -> Result<Vec<String>> {
    let mut result = Vec::new();
    while let Some(next) = stream.next().await {
        let batch = next?;
        assert_eq!(stream.schema(), batch.schema());
        result.extend(wide_values(&batch));
    }
    Ok(result)
}

fn wide_input() -> Arc<[RecordBatch]> {
    (0..4)
        .map(|_| {
            RecordBatch::try_new(
                Arc::new(schema("v")),
                vec![Arc::new(Int64Array::from(vec![0, 1]))],
            )
            .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn replay_left_join_keeps_multiplicity_across_output_pages() -> Result<()> {
    let v = Int64Array::from(vec![33, 1, 41, 0, 1, 41, 21, 41, 41, 90, 41]);
    let input: Arc<[RecordBatch]> = [(1, 3), (4, 0), (4, 7)]
        .into_iter()
        .map(|(start, len)| {
            RecordBatch::try_new(
                Arc::new(schema("v")),
                vec![Arc::new(v.slice(start, len))],
            )
            .unwrap()
        })
        .collect();
    let ctx = context(&input)?;
    let p = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(p.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 23);
    let compiled = ManagedPlan::compile(p.as_ref(), input)?;
    for cap in [24, 56, 64, 1032] {
        let (session, node) = managed_session(cap, cap);
        let stream = compiled.execute(&session, cap)?;
        assert_eq!(stream.schema(), p.schema());
        assert_eq!(pairs(stream).await?, expected);
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

fn session_on(node: &Arc<NodeMemoryManager>, max: usize) -> SessionContext {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_managed_memory(node.clone(), max);
    SessionContext::new_with_config(config)
}

fn managed_session(cap: usize, max: usize) -> (SessionContext, Arc<NodeMemoryManager>) {
    let node = Arc::new(NodeMemoryManager::new(
        Arc::new(GreedyMemoryPool::new(cap)),
        Arc::new(GlobalBackend),
    ));
    let session = session_on(&node, max);
    (session, node)
}

#[tokio::test]
async fn wide_output_admits_offsets_and_values_before_publishing() -> Result<()> {
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from(vec![99, 99])) as ArrayRef),
        ("v", Arc::new(Int64Array::from(vec![0, 1]))),
    ])?;
    let input: Arc<[RecordBatch]> = Arc::from([batch]);
    let ctx = context(&input)?;
    let native = plan(&ctx, WIDE).await?;
    let mut original = execute_stream(native.clone(), ctx.task_ctx())?;
    let expected = original.next().await.unwrap()?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    // 3 i32 offsets + 2049 bytes padded to a whole i32.
    let (session, node) = managed_session(2064, 2063);
    let mut short = compiled.execute(&session, 2064)?;
    assert!(matches!(
        short.next().await,
        Some(Err(DataFusionError::ResourcesExhausted(_)))
    ));
    assert!(short.next().await.is_none());
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    let (session, node) = managed_session(2064, 2064);
    let mut stream = compiled.execute(&session, 2064)?;
    assert_eq!(stream.schema(), native.schema());
    let batch = stream.next().await.unwrap()?;
    assert_eq!(batch, expected);
    let pin = batch.column(0).as_string::<i32>().offsets().clone();
    drop(batch);
    assert!(stream.next().await.is_none());
    assert_eq!((node.reserved(), node.charged()), (2064, 2064));
    assert_eq!(pin.as_ref(), &[0, 1024, 2049]);
    drop(pin);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn wide_retained_batches_refuse_one_byte_short_and_pins_keep_charge() -> Result<()>
{
    let input = wide_input();
    let ctx = context(&input)?;
    let native = plan(&ctx, WIDE).await?;
    let expected = all_wide(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 8);
    assert_eq!(
        expected,
        [1024, 1025]
            .into_iter()
            .cycle()
            .take(8)
            .map(|n| "x".repeat(n))
            .collect::<Vec<_>>()
    );
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    // 2 rows: 3 i32 offsets plus 2,049 data bytes, padded to four bytes.
    let page = 2064;
    let total = 4 * page;

    let (session, node) = managed_session(total - 1, total - 1);
    let mut short = compiled.execute(&session, page)?;
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(short.next().await.unwrap()?);
    }
    assert_eq!((node.reserved(), node.charged()), (3 * page, 3 * page));
    let error = short.next().await.unwrap().unwrap_err();
    assert!(matches!(
        error.find_root(),
        DataFusionError::ResourcesExhausted(_)
    ));
    assert!(short.next().await.is_none());
    assert_eq!((node.reserved(), node.charged()), (3 * page, 3 * page));
    drop(held);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(short);

    let (session, node) = managed_session(total, total);
    let mut stream = compiled.execute(&session, page)?;
    let mut batches = Vec::new();
    while let Some(next) = stream.next().await {
        batches.push(next?);
    }
    assert_eq!(
        batches.iter().flat_map(wide_values).collect::<Vec<_>>(),
        expected
    );
    assert_eq!((node.reserved(), node.charged()), (total, total));
    let pins: Vec<_> = batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_string::<i32>()
                .values()
                .slice_with_length(0, 1)
        })
        .collect();
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (total, total));
    drop(pins);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

fn left_input() -> Arc<[RecordBatch]> {
    let v = Int64Array::from(vec![33, 1, 41, 0, 1, 41, 21, 41, 41, 90, 41]);
    [(1, 3), (4, 0), (4, 7)]
        .into_iter()
        .map(|(start, len)| {
            RecordBatch::try_new(
                Arc::new(schema("v")),
                vec![Arc::new(v.slice(start, len))],
            )
            .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn left_join_minimum_page_refuses_below_and_slabs_fit_page() -> Result<()> {
    let input = left_input();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 23);
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;

    for cap in [1, 16] {
        let (session, node) = managed_session(cap, cap);
        let mut stream = compiled.execute(&session, cap)?;
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert!(stream.next().await.is_none());
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }

    // 3 rows need 2*3 value words plus one validity word: 56 bytes.
    let (session, node) = managed_session(56, 56);
    let stream = compiled.execute(&session, 56)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    // 23 rows across 7 full pages of 3 rows and one final page of 2 rows.
    let page = 56;
    let total = 8 * page;
    let (session, node) = managed_session(total - 1, total - 1);
    let mut short = compiled.execute(&session, page)?;
    let mut held = Vec::new();
    for _ in 0..7 {
        held.push(short.next().await.unwrap()?);
    }
    assert_eq!((node.reserved(), node.charged()), (7 * page, 7 * page));
    let error = short.next().await.unwrap().unwrap_err();
    assert!(matches!(
        error.find_root(),
        DataFusionError::ResourcesExhausted(_)
    ));
    assert!(short.next().await.is_none());
    let pin = held[0]
        .column(1)
        .nulls()
        .unwrap()
        .buffer()
        .slice_with_length(0, 1);
    drop(held);
    drop(short);
    assert_eq!((node.reserved(), node.charged()), (page, page));
    drop(pin);
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    let (session, node) = managed_session(total, total);
    let mut stream = compiled.execute(&session, page)?;
    let mut batches = Vec::new();
    while let Some(next) = stream.next().await {
        batches.push(next?);
    }
    assert_eq!(pairs_stream(batches.clone()).await?, expected);
    assert_eq!((node.reserved(), node.charged()), (total, total));
    let pins: Vec<_> = batches
        .iter()
        .map(|b| {
            b.column(1)
                .nulls()
                .unwrap()
                .buffer()
                .slice_with_length(0, 1)
        })
        .collect();
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (total, total));
    drop(pins);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

async fn pairs_stream(batches: Vec<RecordBatch>) -> Result<Vec<(i64, Option<i64>)>> {
    let schema = batches[0].schema();
    let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter(batches.into_iter().map(Ok)),
    );
    pairs(Box::pin(stream)).await
}

fn host() -> Arc<[RecordBatch]> {
    let a = Int64Array::from_iter_values(
        [i64::MIN, i64::MAX, -2, -5, 5, 4, 0, 2, 4]
            .into_iter()
            .cycle()
            .take(20 * PAGE),
    );
    // Include offsets, a zero-length batch, short reads and retained backing slack.
    [(0, 1), (2, 0), (7, 2), (0, 11 * PAGE + 3), (10, PAGE / 2)]
        .into_iter()
        .map(|(i, n)| {
            RecordBatch::try_new(Arc::new(schema("v")), vec![Arc::new(a.slice(i, n))])
                .unwrap()
        })
        .collect()
}
fn context(input: &[RecordBatch]) -> Result<SessionContext> {
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let mem = MemTable::try_new(input[0].schema(), vec![input.to_vec()])?;
    ctx.register_table("t", Arc::new(mem))?;
    Ok(ctx)
}
async fn plan(ctx: &SessionContext, sql: &str) -> Result<Arc<dyn ExecutionPlan>> {
    ctx.sql(sql).await?.create_physical_plan().await
}
async fn values(mut s: SendableRecordBatchStream) -> Result<Vec<i64>> {
    let mut rows = vec![];
    while let Some(batch) = s.next().await {
        let batch = batch?;
        assert_eq!(s.schema(), batch.schema());
        rows.extend_from_slice(batch.column(0).as_primitive::<Int64Type>().values());
    }
    Ok(rows)
}

#[tokio::test]
async fn lower_optimized_sql_and_compare_every_row() -> Result<()> {
    let input = host();
    let ctx = context(&input)?;
    for (suffix, pages) in [("", 1), (" ORDER BY w", 5)] {
        let p = plan(&ctx, &format!("{SQL}{suffix}")).await?;
        let compiled = Validated::compile(p.as_ref(), input.clone())
            .unwrap_or_else(|e| panic!("{e}\n{}", displayable(p.as_ref()).indent(true)));
        let expected = values(execute_stream(p.clone(), ctx.task_ctx())?).await?;
        let cap = pages * UNIT;
        let (node, mut runs) = Node::start(cap, &[cap, cap - 1]);
        let too_small = compiled
            .execute(runs.pop().unwrap(), PAGE, usize::MAX)
            .await;
        let error = match too_small {
            Ok(mut stream) => {
                assert!(!compiled.ordered);
                let e = stream.next().await.unwrap().unwrap_err();
                assert!(stream.next().await.is_none());
                e
            }
            Err(e) => e,
        };
        assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
        assert_eq!(node.stats().admitted, 0);
        let run = runs.pop().unwrap();
        let heap = run.heap();
        let stream = compiled.execute(run, PAGE, usize::MAX).await?;
        assert_eq!(stream.schema(), p.schema());
        assert_eq!(values(stream).await?, expected);
        assert_eq!(heap.check_open(), Err(Denied::Closed));
        assert_eq!((node.stats().held, node.stats().peak), (0, cap));
    }
    Ok(())
}

#[tokio::test]
async fn concurrent_reuse_binds_fresh_accounts_and_preserves_pins() -> Result<()> {
    let input = host();
    let ctx = context(&input)?;
    let p = plan(&ctx, SQL).await?;
    let compiled = Validated::compile(p.as_ref(), input)?;
    let (node, mut runs) = Node::start(2 * UNIT, &[UNIT, UNIT, UNIT]);
    let a = runs.pop().unwrap();
    let b = runs.pop().unwrap();
    let ha = a.heap();
    let hb = b.heap();
    let mut s1 = compiled.execute(a, PAGE, 0).await?;
    let mut s2 = compiled.execute(b, PAGE, 0).await?;
    let mut s3 = compiled.execute(runs.pop().unwrap(), PAGE, 0).await?;
    assert_eq!(node.stats().admitted, 0);
    let (x, y) = futures::join!(s1.next(), s2.next());
    let x = x.unwrap()?;
    let y = y.unwrap()?;
    assert_eq!(x, y);
    assert_eq!(
        (ha.held(), hb.held(), node.stats().held),
        (UNIT, UNIT, 2 * UNIT)
    );
    let pin = x.column(0).slice(0, 1);
    drop((x, s1, y));
    assert_eq!(ha.check_open(), Err(Denied::Closed));
    assert_eq!(hb.check_open(), Ok(()));
    let next = s2.next().await.unwrap()?;
    assert!(matches!(
        s3.next().await,
        Some(Err(DataFusionError::ResourcesExhausted(_)))
    ));
    assert!(s3.next().await.is_none());
    drop((next, s2));
    assert_eq!(node.stats().held, UNIT);
    assert_eq!(pin.as_primitive::<Int64Type>().value(0), i64::MIN + 1);
    drop(pin);
    assert_eq!(node.stats().held, 0);
    Ok(())
}

#[derive(Debug)]
struct Delegating(Arc<dyn ExecutionPlan>);
impl DisplayAs for Delegating {
    fn fmt_as(
        &self,
        _: DisplayFormatType,
        _: &mut std::fmt::Formatter,
    ) -> std::fmt::Result {
        panic!("introspection")
    }
}
impl ExecutionPlan for Delegating {
    fn name(&self) -> &str {
        "ProjectionExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        panic!("introspection")
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        panic!("introspection")
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        panic!("introspection")
    }
    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        panic!("rewrite")
    }
    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.0.as_ref())
    }
    fn execute(
        &self,
        _: usize,
        _: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        panic!("unexpected execution")
    }
}

#[tokio::test]
async fn delegation_is_not_an_admission_certificate() -> Result<()> {
    let input = host();
    let ctx = context(&input)?;
    let p = plan(&ctx, SQL).await?;
    let wrapped: Arc<dyn ExecutionPlan> = Arc::new(Delegating(p.clone()));
    assert!(wrapped.is::<ProjectionExec>());
    assert!(wrapped.downcast_ref::<ProjectionExec>().is_some());
    assert!(Validated::compile(wrapped.as_ref(), input.clone()).is_err());
    // Same rows, same schema, different storage.
    assert!(Validated::compile(p.as_ref(), host()).is_err());
    assert!(Validated::compile(p.as_ref(), input).is_ok());
    Ok(())
}

#[tokio::test]
async fn no_fallback_on_unsupported_shapes_and_types() -> Result<()> {
    let input = host();
    let ctx = context(&input)?;
    ctx.register_udf(create_udf(
        "trap",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_| panic!("must not evaluate a volatile UDF")),
    ));
    for sql in [
        "SELECT v+1 AS w FROM t",
        "SELECT v+2 AS w FROM t WHERE v%2=0",
        "SELECT v+1 AS w FROM t WHERE v%3=0",
        "SELECT v+1 AS w FROM t WHERE v%2=0 LIMIT 1",
        "SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w DESC",
        "SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w LIMIT 3",
        "SELECT trap(v)+1 AS w FROM t WHERE v%2=0",
        "SELECT v+1 AS w FROM t WHERE trap(v)%2=0",
        "SELECT sum(v) AS w FROM t WHERE v%2=0",
    ] {
        let p = plan(&ctx, sql).await?;
        assert!(
            matches!(
                Validated::compile(p.as_ref(), input.clone()),
                Err(DataFusionError::NotImplemented(_))
            ),
            "{sql}"
        );
    }
    let nullable = Int64Array::from(vec![Some(2), None, Some(1)]);
    let batch = RecordBatch::try_from_iter([("v", Arc::new(nullable) as ArrayRef)])?;
    let ctx = context(std::slice::from_ref(&batch))?;
    assert!(
        Validated::compile(plan(&ctx, SQL).await?.as_ref(), Arc::from([batch])).is_err()
    );
    Ok(())
}
