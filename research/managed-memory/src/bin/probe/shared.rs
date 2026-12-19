// SPDX-License-Identifier: Apache-2.0
//! Two checked SQL executions with overlapping ownership on one node ledger.
use super::*;
use arrow_buffer::Buffer;
use datafusion::execution::runtime_env::RuntimeEnv;
use memory_lab::gate::ManagedPlan;
use serde_json::Value;

const EXACT_LIMIT: usize = 64856;
const SHORT_LIMIT: usize = 64855;

#[derive(Clone, Copy)]
struct Shape {
    page: usize,
    slab: usize,
    batches: usize,
    first_rows: usize,
    max_rows: usize,
    reduced_page: usize,
    reduced_slab: usize,
    reduced_batches: usize,
    reduced_max_rows: usize,
}

fn shape(name: &str) -> Shape {
    match name {
        "wide" => Shape {
            page: 65536,
            slab: 64800,
            batches: 1056,
            first_rows: 63,
            max_rows: 63,
            reduced_page: 64000,
            reduced_slab: 63772,
            reduced_batches: 1072,
            reduced_max_rows: 62,
        },
        "nlj_spill" => Shape {
            page: 64,
            slab: 56,
            batches: 86,
            first_rows: 3,
            max_rows: 3,
            reduced_page: 40,
            reduced_slab: 40,
            reduced_batches: 128,
            reduced_max_rows: 2,
        },
        _ => panic!("unknown shared case {name}"),
    }
}

fn expected_nulls(name: &str) -> usize {
    if name == "nlj_spill" { 213 } else { 0 }
}

struct Prepared {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    checked: ManagedPlan,
    sql: String,
    plan_text: String,
}

async fn prepare(
    case: &Case<'_>,
    node: &Arc<NodeMemoryManager>,
    runtime: &Arc<RuntimeEnv>,
    max: usize,
) -> Result<Prepared> {
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(case.batch)
        .with_managed_memory(node.clone(), max);
    let ctx = SessionContext::new_with_config_rt(config, runtime.clone());
    let input = case.input()?;
    let host: Arc<[RecordBatch]> = Arc::from(input[0].clone());
    ctx.register_table("t", Arc::new(MemTable::try_new(host[0].schema(), input)?))?;
    let df = ctx.sql(case.sql).await?;
    let plan = df.create_physical_plan().await?;
    let checked = ManagedPlan::compile(plan.as_ref(), host)?;
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    Ok(Prepared {
        ctx,
        plan,
        checked,
        sql: case.sql.to_string(),
        plan_text,
    })
}

struct Attempt {
    page: usize,
    rows: usize,
    batches: usize,
    nulls: usize,
    first_rows: Option<usize>,
    first_slab: Option<usize>,
    max_rows: usize,
    max_charged: usize,
    max_reserved: usize,
    max_pool: usize,
    backend_calls: usize,
    pool_refusals: usize,
    error: Option<String>,
    seen_all: bool,
    end_charged: usize,
    end_reserved: usize,
    end_pool: usize,
}

impl Attempt {
    fn json(&self) -> Value {
        json!({
            "page":self.page,"rows":self.rows,"batches":self.batches,"nulls":self.nulls,
            "first_rows":self.first_rows,"first_slab":self.first_slab,"max_rows":self.max_rows,
            "max_charged":self.max_charged,"max_reserved":self.max_reserved,"max_pool":self.max_pool,
            "backend_calls":self.backend_calls,"pool_refusals":self.pool_refusals,
            "error":self.error,"seen_all":self.seen_all,
            "end_charged":self.end_charged,"end_reserved":self.end_reserved,"end_pool":self.end_pool
        })
    }
}

fn checkpoint(
    node: &NodeMemoryManager,
    pool: &Arc<dyn MemoryPool>,
    limit: usize,
    label: &str,
) -> Value {
    let (charged, reserved, pooled) = (node.charged(), node.reserved(), pool.reserved());
    assert!(charged <= reserved, "{label}: {charged} > {reserved}");
    assert!(reserved <= limit, "{label}: {reserved} > {limit}");
    assert_eq!(pooled, reserved, "{label}: pool {pooled} != {reserved}");
    let point = Point::read().json();
    assert_eq!(point["pool"], json!(pooled), "{label}: observer pool");
    assert_eq!(
        point["managed_grant"],
        json!(reserved),
        "{label}: observer grant"
    );
    assert_eq!(
        point["backend_live"],
        json!(charged),
        "{label}: observer backend"
    );
    let (calls, refusals) = meter::counters();
    json!({
        "label":label,"charged":charged,"reserved":reserved,"pool":pooled,
        "backend_calls":calls,"pool_refusals":refusals,"point":point
    })
}

async fn attempt(
    prepared: &Prepared,
    case: &Case<'_>,
    node: &NodeMemoryManager,
    pool: &Arc<dyn MemoryPool>,
    limit: usize,
    page: usize,
    max_rows: usize,
) -> Result<Attempt> {
    let (calls0, refusals0) = meter::counters();
    let base_charged = node.charged();
    let base_reserved = node.reserved();
    let base_pool = pool.reserved();
    let mut stream = prepared.checked.execute(&prepared.ctx, page)?;
    assert_eq!(stream.schema(), prepared.plan.schema());
    let mut rows = 0;
    let mut batches = 0;
    let mut nulls = 0;
    let mut first_rows = None;
    let mut first_slab = None;
    let mut max_rows_seen = 0;
    let mut max_charged = base_charged;
    let mut max_reserved = base_reserved;
    let mut max_pool = base_pool;
    let mut seen = vec![false; case.rows];
    let mut error = None;
    let result: Result<()> = async {
        while let Some(next) = stream.next().await {
            let b = match next {
                Ok(b) => b,
                Err(e)
                    if matches!(
                        e.find_root(),
                        DataFusionError::ResourcesExhausted(_)
                    ) =>
                {
                    error = Some(e.strip_backtrace());
                    assert!(stream.next().await.is_none());
                    break;
                }
                Err(e) => return Err(e),
            };
            assert_eq!(b.schema(), stream.schema());
            first_rows.get_or_insert(b.num_rows());
            first_slab.get_or_insert_with(|| node.charged().saturating_sub(base_charged));
            assert!(b.num_rows() <= max_rows);
            max_rows_seen = max_rows_seen.max(b.num_rows());
            case.check(&b, rows, &mut seen);
            nulls += b.columns().iter().map(|a| a.null_count()).sum::<usize>();
            rows += b.num_rows();
            batches += 1;
            let (charged, reserved, pooled) =
                (node.charged(), node.reserved(), pool.reserved());
            assert!(charged <= reserved);
            assert!(reserved <= limit);
            assert_eq!(pooled, reserved);
            max_charged = max_charged.max(charged);
            max_reserved = max_reserved.max(reserved);
            max_pool = max_pool.max(pooled);
        }
        Ok(())
    }
    .await;
    result?;
    drop(stream);
    let (charged, reserved, pooled) = (node.charged(), node.reserved(), pool.reserved());
    assert!(charged <= reserved);
    assert!(reserved <= limit);
    assert_eq!(pooled, reserved);
    max_charged = max_charged.max(charged);
    max_reserved = max_reserved.max(reserved);
    max_pool = max_pool.max(pooled);
    let (calls1, refusals1) = meter::counters();
    let seen_all = rows == case.rows && seen.iter().all(|x| *x);
    Ok(Attempt {
        page,
        rows,
        batches,
        nulls,
        first_rows,
        first_slab,
        max_rows: max_rows_seen,
        max_charged,
        max_reserved,
        max_pool,
        backend_calls: calls1 - calls0,
        pool_refusals: refusals1 - refusals0,
        error,
        seen_all,
        end_charged: charged,
        end_reserved: reserved,
        end_pool: pooled,
    })
}

fn assert_success(
    a: &Attempt,
    case: &Case<'_>,
    batches: usize,
    first_rows: usize,
    first_slab: usize,
    max_rows: usize,
) {
    assert!(a.error.is_none(), "unexpected error {:?}", a.error);
    assert_eq!(a.rows, case.rows);
    assert_eq!(a.batches, batches);
    assert_eq!(a.nulls, expected_nulls(case.name));
    assert!(a.seen_all);
    assert_eq!(a.first_rows, Some(first_rows));
    assert_eq!(a.first_slab, Some(first_slab));
    assert_eq!(a.max_rows, max_rows);
    assert_eq!(a.backend_calls, batches);
}

fn assert_failure(a: &Attempt, needle: &str, metadata: &str, budget: usize) {
    assert_eq!((a.rows, a.batches, a.nulls), (0, 0, 0));
    let err = a.error.as_ref().expect("expected terminal error");
    assert!(err.starts_with("Resources exhausted:"), "{err}");
    assert!(err.contains(needle), "{err}");
    assert!(err.contains(metadata), "{err}");
    assert_eq!(a.first_rows, None);
    assert_eq!(a.first_slab, None);
    assert_eq!(a.max_rows, 0);
    assert_eq!(a.backend_calls, 0);
    assert!(!a.seen_all);
    assert_eq!(a.end_charged, budget);
    assert_eq!(a.end_reserved, budget);
    assert_eq!(a.end_pool, budget);
}

fn assert_pin(name: &str, pin: &Buffer) {
    let bytes = pin.as_slice();
    assert_eq!(bytes.len(), 1);
    if name == "wide" {
        assert_eq!(bytes[0], b'x');
    } else {
        assert_eq!(bytes[0] & 1, 1);
    }
}

pub(super) async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(2).collect();
    let [first, scenario] = args.as_slice() else {
        panic!("shared <wide|nlj_spill> <exact|pool_short|query_short|idle>");
    };
    assert!(matches!(first.as_str(), "wide" | "nlj_spill"));
    assert!(matches!(
        scenario.as_str(),
        "exact" | "pool_short" | "query_short" | "idle"
    ));
    let second = if first == "wide" { "nlj_spill" } else { "wide" };
    let case_a = Case::new(first);
    let case_b = Case::new(second);
    let sha = shape(first);
    let shb = shape(second);
    let limit = match scenario.as_str() {
        "exact" | "query_short" => EXACT_LIMIT,
        "pool_short" | "idle" => SHORT_LIMIT,
        _ => unreachable!(),
    };
    let max_a = sha.slab;
    let max_b = if scenario == "query_short" {
        shb.slab - 1
    } else {
        shb.slab
    };
    let pool: Arc<dyn MemoryPool> = Arc::new(ObservedPool(GreedyMemoryPool::new(limit)));
    let node = Arc::new(
        NodeMemoryManager::new(pool.clone(), Arc::new(Backend)).with_lease_quantum(1024),
    );
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(node.memory_pool())
        .build_arc()?;
    let prepared_a = prepare(&case_a, &node, &runtime, max_a).await?;
    let prepared_b = prepare(&case_b, &node, &runtime, max_b).await?;
    let start = Point::start();
    let before = start.json();

    let mut a_stream = Some(prepared_a.checked.execute(&prepared_a.ctx, sha.page)?);
    let stream_a = a_stream.as_mut().unwrap();
    assert_eq!(stream_a.schema(), prepared_a.plan.schema());
    let first_batch = stream_a.next().await.expect("A first output")?;
    assert_eq!(first_batch.schema(), prepared_a.plan.schema());
    let first_rows = first_batch.num_rows();
    let first_nulls = first_batch
        .columns()
        .iter()
        .map(|a| a.null_count())
        .sum::<usize>();
    assert_eq!(first_rows, sha.first_rows);
    assert_eq!(first_nulls, 0);
    let first_slab = node.charged();
    assert_eq!(first_slab, sha.slab);
    assert_eq!(node.reserved(), sha.slab);
    assert_eq!(pool.reserved(), sha.slab);
    let mut a_seen = vec![false; case_a.rows];
    case_a.check(&first_batch, 0, &mut a_seen);
    let mut a_rows = first_rows;
    let mut a_batches = 1;
    let mut a_nulls = first_nulls;

    let mut pin: Option<Buffer> = None;
    if scenario == "idle" {
        drop(first_batch);
        assert_eq!(node.charged(), 0);
        assert_eq!(node.reserved(), sha.slab);
        assert_eq!(pool.reserved(), sha.slab);
    } else {
        let alias = match first.as_str() {
            "wide" => {
                let values = first_batch.column(0).as_string::<i32>().values();
                values.slice_with_length(0, 1)
            }
            "nlj_spill" => {
                let validity = first_batch.column(1).nulls().unwrap().buffer();
                validity.slice_with_length(0, 1)
            }
            _ => unreachable!(),
        };
        assert_pin(first, &alias);
        pin = Some(alias);
        drop(first_batch);
        drop(a_stream.take());
        assert_eq!(node.charged(), sha.slab);
        assert_eq!(node.reserved(), sha.slab);
        assert_eq!(pool.reserved(), sha.slab);
        assert_pin(first, pin.as_ref().unwrap());
    }
    let after_a_drop = checkpoint(&node, &pool, limit, "after_a_drop");

    let b_initial;
    let mut b_reduced = None;
    let mut b_retry = None;
    let mut a_resume = Value::Null;
    let after_b;
    let mut after_b_reduced = None;
    let after_a_release;
    let mut after_b_retry = None;

    match scenario.as_str() {
        "exact" => {
            let b = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            assert_success(
                &b,
                &case_b,
                shb.batches,
                shb.first_rows,
                shb.slab,
                shb.max_rows,
            );
            assert_eq!(b.pool_refusals, 0);
            let both = sha.slab + shb.slab;
            assert_eq!(b.max_charged, both);
            assert_eq!(b.max_reserved, both);
            assert_eq!(b.max_pool, both);
            assert_eq!(
                (b.end_charged, b.end_reserved, b.end_pool),
                (sha.slab, sha.slab, sha.slab)
            );
            assert_pin(first, pin.as_ref().unwrap());
            after_b = checkpoint(&node, &pool, limit, "after_b");
            drop(pin.take());
            assert_eq!(
                (node.charged(), node.reserved(), pool.reserved()),
                (0, 0, 0)
            );
            after_a_release = checkpoint(&node, &pool, limit, "after_a_release");
            b_initial = b;
        }
        "pool_short" => {
            let b0 = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            let reserved = format!(
                "requested {} bytes with {} of {limit} bytes reserved",
                shb.slab, sha.slab
            );
            assert_failure(&b0, "pool capacity unavailable", &reserved, sha.slab);
            assert_eq!(b0.max_charged, sha.slab);
            assert_eq!(b0.max_reserved, sha.slab);
            assert_eq!(b0.max_pool, sha.slab);
            assert!(b0.pool_refusals >= 1);
            assert_pin(first, pin.as_ref().unwrap());
            after_b = checkpoint(&node, &pool, limit, "after_b");
            b_initial = b0;

            let br = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.reduced_page,
                shb.reduced_max_rows,
            )
            .await?;
            assert_success(
                &br,
                &case_b,
                shb.reduced_batches,
                shb.reduced_max_rows,
                shb.reduced_slab,
                shb.reduced_max_rows,
            );
            assert_eq!(br.pool_refusals, 0);
            let reduced = sha.slab + shb.reduced_slab;
            assert_eq!(br.max_charged, reduced);
            assert_eq!(br.max_reserved, reduced);
            assert_eq!(br.max_pool, reduced);
            assert_eq!(
                (br.end_charged, br.end_reserved, br.end_pool),
                (sha.slab, sha.slab, sha.slab)
            );
            assert_pin(first, pin.as_ref().unwrap());
            after_b_reduced = Some(checkpoint(&node, &pool, limit, "after_b_reduced"));
            b_reduced = Some(br);

            drop(pin.take());
            assert_eq!(
                (node.charged(), node.reserved(), pool.reserved()),
                (0, 0, 0)
            );
            after_a_release = checkpoint(&node, &pool, limit, "after_a_release");

            let b2 = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            assert_success(
                &b2,
                &case_b,
                shb.batches,
                shb.first_rows,
                shb.slab,
                shb.max_rows,
            );
            assert_eq!(b2.pool_refusals, 0);
            assert_eq!(b2.max_charged, shb.slab);
            assert_eq!(b2.max_reserved, shb.slab);
            assert_eq!(b2.max_pool, shb.slab);
            assert_eq!((b2.end_charged, b2.end_reserved, b2.end_pool), (0, 0, 0));
            after_b_retry = Some(checkpoint(&node, &pool, limit, "after_b_retry"));
            b_retry = Some(b2);
        }
        "query_short" => {
            let b0 = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            let granted = format!(
                "requested {} bytes with 0 of {max_b} bytes granted",
                shb.slab
            );
            assert_failure(&b0, "query limit exceeded", &granted, sha.slab);
            assert_eq!(b0.pool_refusals, 0);
            assert_eq!(b0.max_charged, sha.slab);
            assert_eq!(b0.max_reserved, sha.slab);
            assert_eq!(b0.max_pool, sha.slab);
            assert_pin(first, pin.as_ref().unwrap());
            after_b = checkpoint(&node, &pool, limit, "after_b");
            b_initial = b0;

            let br = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.reduced_page,
                shb.reduced_max_rows,
            )
            .await?;
            assert_success(
                &br,
                &case_b,
                shb.reduced_batches,
                shb.reduced_max_rows,
                shb.reduced_slab,
                shb.reduced_max_rows,
            );
            assert_eq!(br.pool_refusals, 0);
            let reduced = sha.slab + shb.reduced_slab;
            assert_eq!(br.max_charged, reduced);
            assert_eq!(br.max_reserved, reduced);
            assert_eq!(br.max_pool, reduced);
            assert_eq!(
                (br.end_charged, br.end_reserved, br.end_pool),
                (sha.slab, sha.slab, sha.slab)
            );
            assert_pin(first, pin.as_ref().unwrap());
            after_b_reduced = Some(checkpoint(&node, &pool, limit, "after_b_reduced"));
            b_reduced = Some(br);

            drop(pin.take());
            assert_eq!(
                (node.charged(), node.reserved(), pool.reserved()),
                (0, 0, 0)
            );
            after_a_release = checkpoint(&node, &pool, limit, "after_a_release");

            let b2 = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            assert_failure(&b2, "query limit exceeded", &granted, 0);
            assert_eq!(b2.pool_refusals, 0);
            assert_eq!((b2.max_charged, b2.max_reserved, b2.max_pool), (0, 0, 0));
            after_b_retry = Some(checkpoint(&node, &pool, limit, "after_b_retry"));
            b_retry = Some(b2);
        }
        "idle" => {
            let b = attempt(
                &prepared_b,
                &case_b,
                &node,
                &pool,
                limit,
                shb.page,
                shb.max_rows,
            )
            .await?;
            assert_success(
                &b,
                &case_b,
                shb.batches,
                shb.first_rows,
                shb.slab,
                shb.max_rows,
            );
            assert!(b.pool_refusals >= 1);
            let peak = sha.slab.max(shb.slab);
            assert_eq!(b.max_charged, shb.slab);
            assert_eq!(b.max_reserved, peak);
            assert_eq!(b.max_pool, peak);
            assert_eq!((b.end_charged, b.end_reserved, b.end_pool), (0, 0, 0));
            after_b = checkpoint(&node, &pool, limit, "after_b");
            b_initial = b;

            let (calls0, refusals0) = meter::counters();
            let base_charged = node.charged();
            let mut max_charged = base_charged;
            let mut max_reserved = node.reserved();
            let mut max_pool = pool.reserved();
            let mut max_rows_seen = 0;
            let mut stream = a_stream.take().expect("A stream kept open");
            while let Some(next) = stream.next().await {
                let b = next?;
                assert_eq!(b.schema(), prepared_a.plan.schema());
                max_rows_seen = max_rows_seen.max(b.num_rows());
                assert!(b.num_rows() <= sha.max_rows);
                case_a.check(&b, a_rows, &mut a_seen);
                a_nulls += b.columns().iter().map(|a| a.null_count()).sum::<usize>();
                a_rows += b.num_rows();
                a_batches += 1;
                let (charged, reserved, pooled) =
                    (node.charged(), node.reserved(), pool.reserved());
                assert!(charged <= reserved);
                assert!(reserved <= limit);
                assert_eq!(pooled, reserved);
                max_charged = max_charged.max(charged);
                max_reserved = max_reserved.max(reserved);
                max_pool = max_pool.max(pooled);
            }
            drop(stream);
            let (calls1, refusals1) = meter::counters();
            assert_eq!(a_rows, case_a.rows);
            assert_eq!(a_batches, sha.batches);
            assert_eq!(a_nulls, expected_nulls(first));
            assert!(a_seen.iter().all(|x| *x));
            assert_eq!(
                (node.charged(), node.reserved(), pool.reserved()),
                (0, 0, 0)
            );
            assert_eq!(max_charged, sha.slab);
            assert_eq!(max_reserved, sha.slab);
            assert_eq!(max_pool, sha.slab);
            assert_eq!(calls1 - calls0, sha.batches - 1);
            assert_eq!(refusals1 - refusals0, 0);
            let total_batches = a_batches;
            let total_rows = a_rows;
            let total_nulls = a_nulls;
            a_resume = json!({
                "page":sha.page,"rows":total_rows-first_rows,
                "batches":total_batches-1,"nulls":total_nulls-first_nulls,
                "total_rows":total_rows,"total_batches":total_batches,
                "total_nulls":total_nulls,"seen_all":true,"error":Value::Null,
                "max_rows":max_rows_seen,"max_charged":max_charged,
                "max_reserved":max_reserved,"max_pool":max_pool,
                "backend_calls":calls1-calls0,"pool_refusals":refusals1-refusals0,
                "end_charged":0,"end_reserved":0,"end_pool":0
            });
            after_a_release = checkpoint(&node, &pool, limit, "after_a_release");
        }
        _ => unreachable!(),
    }

    assert_eq!(
        (node.charged(), node.reserved(), pool.reserved()),
        (0, 0, 0)
    );
    let after_all_releases = checkpoint(&node, &pool, limit, "after_all_releases");
    let summary = start.finish();
    let sql_a = prepared_a.sql.clone();
    let plan_a = prepared_a.plan_text.clone();
    let sql_b = prepared_b.sql.clone();
    let plan_b = prepared_b.plan_text.clone();
    drop((prepared_a, prepared_b, runtime));
    let uncovered = Backend::uncovered();
    let teardown = checkpoint(&node, &pool, limit, "teardown");
    assert_eq!(uncovered, 0);
    assert_eq!(summary["infallible_bytes"], 0);
    let report = json!({
        "observer":if cfg!(feature = "resident") { "jemalloc" } else { "system" },
        "a":{"case":first,"sql":sql_a,"plan":plan_a},
        "b":{"case":second,"sql":sql_b,"plan":plan_b},
        "scenario":scenario,
        "limit":limit,"query_max_a":max_a,"query_max_b":max_b,
        "shapes":{
            "a":{"page":sha.page,"slab":sha.slab,"batches":sha.batches,
                 "reduced_page":sha.reduced_page,"reduced_slab":sha.reduced_slab,
                 "reduced_batches":sha.reduced_batches},
            "b":{"page":shb.page,"slab":shb.slab,"batches":shb.batches,
                 "reduced_page":shb.reduced_page,"reduced_slab":shb.reduced_slab,
                 "reduced_batches":shb.reduced_batches}
        },
        "a_first":{"page":sha.page,"rows":first_rows,"batches":1,"nulls":first_nulls,
                   "slab":first_slab,"error":Value::Null},
        "pin":scenario != "idle",
        "after_a_drop":after_a_drop,
        "b_initial":b_initial.json(),
        "b_reduced":b_reduced.as_ref().map(Attempt::json),
        "b_retry":b_retry.as_ref().map(Attempt::json),
        "a_resume":a_resume,
        "after_b":after_b,
        "after_b_reduced":after_b_reduced,
        "after_a_release":after_a_release,
        "after_b_retry":after_b_retry,
        "after_all_releases":after_all_releases,
        "before":before,"summary":summary,"uncovered":uncovered,"teardown":teardown
    });
    println!("{report}");
    Ok(())
}
