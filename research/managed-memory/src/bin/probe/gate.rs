// SPDX-License-Identifier: Apache-2.0
//! Execute a real optimized plan or its checked page specialization. Planning
//! and the external table are established before the allocation window.
use super::*;
use arrow::datatypes::{Field, Schema};
use memory_lab::budget::{Node, UNIT};
use memory_lab::gate::Validated;

const PAGE: usize = 37 * UNIT;
const WIDTH: usize = PAGE / 8;

pub(super) async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(2).collect();
    let [path, operation, count, layout] = args.as_slice() else {
        panic!(
            "gate <lab|native|short|native_small> <project|order> <32|1024> <single|tiny>"
        )
    };
    assert!(matches!(operation.as_str(), "project" | "order"));
    let ordered = operation == "order";
    let pages = match count.as_str() {
        "32" => 32,
        "1024" => 1024,
        _ => panic!("page count"),
    };
    let rows = pages * WIDTH;
    let output = rows / 2;
    let batch = match layout.as_str() {
        "single" => rows,
        "tiny" => 64,
        _ => panic!("layout"),
    };
    let cap = PAGE * if ordered { 5 } else { 1 };
    let (lower, limit) = match path.as_str() {
        "lab" => (true, cap),
        "short" => (true, cap - 1),
        "native" => (false, if ordered { 64 * MIB } else { cap }),
        "native_small" if ordered => (false, cap),
        _ => panic!("path"),
    };
    let sql = if ordered {
        "SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w"
    } else {
        "SELECT v+1 AS w FROM t WHERE v%2=0"
    };
    let pool = Arc::new(ObservedPool(GreedyMemoryPool::new(limit)));
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(WIDTH)
        .with_sort_spill_reservation_bytes(256 * 1024);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let expected = |i: usize| 2 * i as i64 - output as i64 + 1;
    let input: Arc<[RecordBatch]> = (0..rows)
        .step_by(batch)
        .map(|start| {
            let array = Int64Array::from_iter_values(
                (start..(start + batch).min(rows)).map(|i| {
                    if i % 2 == 0 {
                        expected(output - 1 - i / 2) - 1
                    } else {
                        i as i64
                    }
                }),
            );
            RecordBatch::try_new(schema.clone(), vec![Arc::new(array)]).unwrap()
        })
        .collect();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(schema, vec![input.to_vec()])?),
    )?;
    let df = ctx.sql(sql).await?;
    let task = Arc::new(df.task_ctx());
    let plan = df.create_physical_plan().await?;
    let checked = Validated::compile(plan.as_ref(), input.clone())?;
    let (node, mut runs) = Node::start(limit, &[limit]);
    let mut emitted = 0;
    let mut batches = 0;
    let start = Point::start();
    let result: Result<()> = async {
        let mut stream = if lower {
            checked
                .execute(runs.pop().unwrap(), WIDTH, rows * 24)
                .await?
        } else {
            execute_stream(plan.clone(), task.clone())?
        };
        assert_eq!(stream.schema(), plan.schema());
        while let Some(next) = stream.next().await {
            let b = next?;
            let values = b.column(0).as_primitive::<Int64Type>();
            assert_eq!(values.null_count(), 0);
            if lower {
                assert!(node.stats().held <= limit);
            }
            for &v in values.values() {
                assert!(emitted < output);
                let i = if ordered {
                    emitted
                } else {
                    output - 1 - emitted
                };
                assert_eq!(v, expected(i));
                emitted += 1;
            }
            batches += 1;
        }
        Ok(())
    }
    .await;
    let end = Point::read();
    let summary = start.finish();
    let error = result.as_ref().err().map(|e| e.strip_backtrace());
    if matches!(path.as_str(), "short" | "native_small") {
        assert!(matches!(
            result.as_ref().unwrap_err().find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert_eq!(emitted, 0);
    } else {
        result?;
        assert_eq!(emitted, output);
    }
    let stats = node.stats();
    assert_eq!(stats.held, 0);
    assert_eq!(stats.peak, if path == "lab" { limit } else { 0 });
    if lower {
        assert_eq!(summary["pool_peak"], 0);
    }
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    drop((plan, task, ctx, df));
    assert_eq!(pool.reserved(), 0);
    println!(
        "{}",
        json!({"sql":sql,"plan":plan_text,"path":path,"op":operation,"layout":layout,
        "input_rows":rows,"input_batches":input.len(),"pages":pages,"page_bytes":PAGE,
        "limit":limit,"output_rows":emitted,"output_batches":batches,"error":error,
        "grant_peak":stats.peak,"after":stats.held,"admitted":stats.admitted,
        "summary":summary,"before":start.json(),"complete":end.json()})
    );
    Ok(())
}
