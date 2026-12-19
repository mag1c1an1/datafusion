// SPDX-License-Identifier: Apache-2.0
//! Reuse the original SQL, host fixtures and independent value checks.
use super::*;
use memory_lab::gate::{DiskStats, ManagedPlan};

const USAGE: &str = "bounded <wide|nlj_spill> <native|managed> <stream|hold|pin> <pool> <query> <page>\n\
bounded nlj_spill disk <stream|hold|pin> <pool> <query> <page> <io> <quota> [match_bytes]";
const MATCHED_ROWS: usize = 43;
const ROWS_PER_MATCH_BYTE: usize = 8;

struct Options<'a> {
    name: &'a str,
    path: &'a str,
    usage: &'a str,
    limit: usize,
    max: usize,
    page: usize,
    io: Option<usize>,
    quota: Option<usize>,
    match_bytes: usize,
}

fn parse_usize(text: &str, label: &str) -> usize {
    match text.parse() {
        Ok(value) => value,
        Err(error) => panic!("bounded: invalid {label} {text:?}: {error:?}"),
    }
}

impl<'a> Options<'a> {
    fn parse(args: &'a [String]) -> Self {
        let (name, path, usage, rest) = match args {
            [name, path, usage, rest @ ..] => {
                (name.as_str(), path.as_str(), usage.as_str(), rest)
            }
            _ => panic!("{USAGE}"),
        };
        assert!(matches!(name, "wide" | "nlj_spill"));
        assert!(matches!(path, "native" | "managed" | "disk"));
        assert!(matches!(usage, "stream" | "hold" | "pin"));
        let [pool, query, page, tail @ ..] = rest else {
            panic!("{USAGE}");
        };
        let (io, quota, match_bytes) = match (path, tail) {
            ("disk", [io, quota]) => (
                Some(parse_usize(io, "io")),
                Some(parse_usize(quota, "quota")),
                0,
            ),
            ("disk", [io, quota, match_bytes]) => (
                Some(parse_usize(io, "io")),
                Some(parse_usize(quota, "quota")),
                parse_usize(match_bytes, "match_bytes"),
            ),
            (_, []) if path != "disk" => (None, None, 0),
            _ => panic!("{USAGE}"),
        };
        if path == "disk" {
            assert_eq!(name, "nlj_spill");
        }
        Self {
            name,
            path,
            usage,
            limit: parse_usize(pool, "pool"),
            max: parse_usize(query, "query"),
            page: parse_usize(page, "page"),
            io,
            quota,
            match_bytes,
        }
    }

    fn disk(&self) -> bool {
        self.path == "disk"
    }

    fn managed(&self) -> bool {
        self.path != "native"
    }

    fn disk_io(&self) -> (usize, usize) {
        match (self.io, self.quota) {
            (Some(io), Some(quota)) => (io, quota),
            _ => panic!("bounded: disk options require io and quota"),
        }
    }
}

#[derive(Clone, Copy, Default)]
struct IoSnapshot {
    files: usize,
    writes: u64,
    reads: u64,
    bytes_written: u64,
    bytes_read: u64,
}

impl IoSnapshot {
    fn read(stats: &DiskStats) -> Self {
        Self {
            files: stats.files(),
            writes: stats.writes(),
            reads: stats.reads(),
            bytes_written: stats.bytes_written(),
            bytes_read: stats.bytes_read(),
        }
    }
}

fn check_nlj_ascending(batch: &RecordBatch, first: usize) {
    let left = batch.column(0).as_primitive::<Int64Type>();
    for i in 0..batch.num_rows() {
        assert_eq!(left.value(i), (first + i) as i64);
    }
}

fn check_nlj_seen(seen: &[bool], rows: usize, match_bytes: usize) {
    let tile = if match_bytes == 0 {
        1
    } else {
        match_bytes.saturating_mul(ROWS_PER_MATCH_BYTE)
    };
    for (left, present) in seen.iter().enumerate() {
        let ordinal = if left < MATCHED_ROWS {
            let start = (left / tile) * tile;
            let end = start.saturating_add(tile).min(MATCHED_ROWS);
            start + (end - 1 - left)
        } else {
            left
        };
        assert_eq!(
            *present,
            ordinal < rows,
            "left {left}, ordinal {ordinal}, rows {rows}, match_bytes {match_bytes}"
        );
    }
}

pub(super) async fn run() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(2).collect();
    let opts = Options::parse(&args);
    let disk = opts.disk();
    let managed = opts.managed();
    let tiled = opts.match_bytes > 0;
    let case = Case::new(opts.name);
    let pool: Arc<dyn MemoryPool> =
        Arc::new(ObservedPool(GreedyMemoryPool::new(opts.limit)));
    let node = Arc::new(
        NodeMemoryManager::new(pool.clone(), Arc::new(Backend)).with_lease_quantum(1024),
    );
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(case.batch)
        .with_managed_memory(node.clone(), opts.max);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(node.memory_pool())
        .build_arc()?;
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let input = case.input()?;
    let host: Arc<[RecordBatch]> = Arc::from(input[0].clone());
    ctx.register_table("t", Arc::new(MemTable::try_new(host[0].schema(), input)?))?;
    let plan = ctx.sql(case.sql).await?.create_physical_plan().await?;
    let checked = ManagedPlan::compile(plan.as_ref(), host)?;
    let mut seen = vec![false; case.rows];
    let mut held = Vec::new();
    let mut pin = None;
    let mut rows = 0;
    let mut batches = 0;
    let mut nulls = 0;
    let mut error = None;
    let mut first_io = None;
    let start = Point::start();
    let (mut stream, disk_stats) = if disk {
        let (io, quota) = opts.disk_io();
        let (stream, stats) = checked.execute_tiled_disk_join(
            &ctx,
            opts.page,
            io,
            quota,
            opts.match_bytes,
        )?;
        (stream, Some(stats))
    } else if opts.path == "managed" {
        (checked.execute(&ctx, opts.page)?, None)
    } else {
        let task = ctx.task_ctx();
        let guard = QueryMemoryExecution::new(task.query_memory().unwrap().clone());
        (guard.wrap_stream(execute_stream(plan.clone(), task)?), None)
    };
    assert_eq!(stream.schema(), plan.schema());
    while let Some(batch) = stream.next().await {
        let b = match batch {
            Ok(b) => b,
            Err(e)
                if managed
                    && matches!(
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
        if let Some(stats) = &disk_stats
            && first_io.is_none()
        {
            first_io = Some(IoSnapshot::read(stats));
        }
        assert_eq!(b.schema(), stream.schema());
        case.check(&b, rows, &mut seen);
        if managed && opts.name == "nlj_spill" && !tiled {
            check_nlj_ascending(&b, rows);
        }
        nulls += b.columns().iter().map(|a| a.null_count()).sum::<usize>();
        rows += b.num_rows();
        batches += 1;
        if managed {
            assert!(
                node.charged() <= node.reserved()
                    && node.reserved() <= opts.max.min(opts.limit)
            );
        }
        if disk {
            assert_eq!(pool.reserved(), node.reserved());
        }
        if opts.usage == "hold" {
            held.push(b);
        } else if opts.usage == "pin" && pin.is_none() {
            let data = if opts.name == "wide" {
                b.column(0).as_string::<i32>().values()
            } else {
                b.column(1).nulls().unwrap().buffer()
            };
            pin = Some(data.slice_with_length(0, 1));
        }
    }
    if error.is_none() {
        assert_eq!(rows, case.rows);
        assert!(seen.iter().all(|x| *x));
        assert_eq!(nulls, if opts.name == "wide" { 0 } else { 213 });
    }
    if managed && opts.name == "nlj_spill" {
        check_nlj_seen(&seen, rows, opts.match_bytes);
    }
    if disk
        && opts.usage == "pin"
        && let Some(alias) = pin.as_ref()
    {
        let bytes = alias.as_slice();
        assert_eq!(bytes.len(), 1);
        assert_eq!(bytes[0] & 1, 1);
    }
    let disk_snapshot = disk_stats
        .as_ref()
        .map(IoSnapshot::read)
        .unwrap_or_default();
    let at_end = node.charged();
    let at_end_reserved = pool.reserved();
    if disk && opts.usage == "pin" && pin.is_none() {
        assert!(error.is_some(), "disk pin without output requires refusal");
        assert_eq!((at_end, at_end_reserved), (0, 0));
    }
    drop((held, pin));
    let after = node.charged();
    let after_reserved = pool.reserved();
    let metrics = start.finish();
    let (spills, _) = spill(plan.as_ref());
    assert_eq!(Backend::uncovered(), 0);
    if managed {
        assert_eq!(at_end_reserved, at_end);
        assert_eq!(after_reserved, 0);
        assert_eq!(metrics["infallible_bytes"], 0);
        assert_eq!(spills, 0);
    }
    let plan_text = displayable(plan.as_ref()).indent(false).to_string();
    drop((stream, checked, plan, ctx));
    assert_eq!(
        (after, node.charged(), node.reserved(), pool.reserved()),
        (0, 0, 0, 0)
    );
    let observer = if cfg!(feature = "resident") {
        "jemalloc"
    } else {
        "system"
    };
    println!(
        "{}",
        json!({
            "name":opts.name,"path":opts.path,"usage":opts.usage,
            "limit":opts.limit,"query_max":opts.max,"page":opts.page,
            "io":opts.io,"quota":opts.quota,"match_bytes":opts.match_bytes,
            "sql":case.sql,"plan":plan_text,"input":case.rows,"batch_size":case.batch,
            "rows":rows,"nulls":nulls,"batches":batches,"error":error,"spills":spills,
            "at_end":at_end,"at_end_reserved":at_end_reserved,"after":after,
            "after_reserved":after_reserved,"uncovered":Backend::uncovered(),"summary":metrics,
            "observer":observer,
            "files":disk_snapshot.files,"writes":disk_snapshot.writes,
            "reads":disk_snapshot.reads,"bytes_written":disk_snapshot.bytes_written,
            "bytes_read":disk_snapshot.bytes_read,
            "first_io":first_io.map(|io| json!({
                "files":io.files,"writes":io.writes,"reads":io.reads,
                "bytes_written":io.bytes_written,"bytes_read":io.bytes_read
            }))
        })
    );
    Ok(())
}
