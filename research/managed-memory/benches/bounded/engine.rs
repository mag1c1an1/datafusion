// SPDX-License-Identifier: Apache-2.0
//! Shared timing and verification for the branch bench and archived-main driver.
use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::datatypes::Int64Type;
use criterion::{BenchmarkId, Criterion};
use datafusion::datasource::MemTable;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{
    ExecutionPlan, SendableRecordBatchStream, execution_plan::reset_plan_states,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use tokio::runtime::Runtime;

use crate::adapter;

pub(crate) const POOL: usize = 64 << 20;
const REPLAY_POOL: usize = 64;
const PAGES_POOL: usize = 1056;
const VALUE_BYTES: usize = std::mem::size_of::<i64>();
const VALUE_BITS: usize = i64::BITS as usize;
const IDENTITY: &str = "SELECT v FROM t";
const WIDE: &str = "SELECT repeat('x', v % 2 + 1024) AS w FROM t";
const LEFT: &str = "SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42";
const WIDE_PAGE: usize = 4 * 1024 * 1024 + 2048 + 4 * 4097;
const SHUFFLE_SEED: u64 = 0x5eed_1234_5678_9abc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Identity,
    Wide,
    Left,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Input {
    Ascending,
    Grouped,
    Shuffled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Suite {
    Matched,
    Replay,
    Pages,
}

impl Suite {
    fn current() -> Self {
        match std::env::var("REPLAY_BENCH").as_deref() {
            Ok("1") => Self::Replay,
            Ok("pages") => Self::Pages,
            _ => Self::Matched,
        }
    }

    fn join_pool(self) -> usize {
        match self {
            Self::Matched => POOL,
            Self::Replay => REPLAY_POOL,
            Self::Pages => PAGES_POOL,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Matched => "matched",
            Self::Replay => "replay",
            Self::Pages => "pages",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Output {
    Native,
    Resident(usize),
    Row {
        page: usize,
        io: usize,
    },
    Tile {
        page: usize,
        io: usize,
        bitmap: usize,
    },
}

impl Output {
    fn managed(self) -> bool {
        !matches!(self, Self::Native)
    }

    fn label(self) -> String {
        match self {
            Self::Native => "native".into(),
            Self::Resident(WIDE_PAGE) => "managed-4m".into(),
            Self::Resident(65536) => "managed-64k".into(),
            Self::Resident(page) => format!("managed-{page}"),
            Self::Row { page, io } => format!("row-{io}-{page}"),
            Self::Tile { page, io, bitmap } => format!("tile-{io}-{bitmap}-{page}"),
        }
    }

    fn checked_capacity(self, batch_rows: usize) -> Option<usize> {
        let page = match self {
            Self::Native => return None,
            Self::Resident(page) | Self::Row { page, .. } | Self::Tile { page, .. } => {
                page
            }
        };
        Some(
            (1..=batch_rows)
                .rev()
                .find(|&rows| {
                    (2 * rows + rows.div_ceil(VALUE_BITS)) * VALUE_BYTES <= page
                })
                .unwrap_or(0),
        )
    }

    fn file_layout(self) -> Option<(usize, usize, usize)> {
        match self {
            Self::Row { page, io } => Some((page, io, 0)),
            Self::Tile { page, io, bitmap } => Some((page, io, bitmap)),
            Self::Native | Self::Resident(_) => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Case {
    name: &'static str,
    sql: &'static str,
    rows: usize,
    batch: usize,
    kind: Kind,
    input: Input,
    output: Output,
}

impl Case {
    fn new(
        name: &'static str,
        sql: &'static str,
        rows: usize,
        batch: usize,
        kind: Kind,
        input: Input,
        output: Output,
    ) -> Self {
        Self {
            name,
            sql,
            rows,
            batch,
            kind,
            input,
            output,
        }
    }
}

const JOIN_INPUTS: [(&str, Input); 3] = [
    ("nlj", Input::Ascending),
    ("nlj-grouped", Input::Grouped),
    ("nlj-shuffled", Input::Shuffled),
];

const REPLAY_COMMON: [Output; 4] = [
    Output::Native,
    Output::Resident(40),
    Output::Row { page: 40, io: 24 },
    Output::Tile {
        page: 40,
        io: 8,
        bitmap: 16,
    },
];

const PAGES_OUTPUTS: [Output; 5] = [
    Output::Native,
    Output::Resident(40),
    Output::Resident(1032),
    Output::Tile {
        page: 40,
        io: 8,
        bitmap: 16,
    },
    Output::Tile {
        page: 1032,
        io: 8,
        bitmap: 16,
    },
];

fn control_case() -> Case {
    Case::new(
        "control",
        IDENTITY,
        65536,
        4096,
        Kind::Identity,
        Input::Ascending,
        Output::Native,
    )
}

fn cases(suite: Suite) -> Vec<Case> {
    match suite {
        Suite::Matched => default_cases(),
        Suite::Replay => replay_cases(),
        Suite::Pages => pages_cases(),
    }
}

fn push_join(
    cases: &mut Vec<Case>,
    name: &'static str,
    input: Input,
    outputs: &[Output],
) {
    for &output in outputs {
        cases.push(Case::new(name, LEFT, 256, 64, Kind::Left, input, output));
    }
}

const REPLAY_ASCENDING_EXTRA: [Output; 4] = [
    Output::Tile {
        page: 40,
        io: 16,
        bitmap: 8,
    },
    Output::Row { page: 24, io: 40 },
    Output::Tile {
        page: 24,
        io: 24,
        bitmap: 16,
    },
    Output::Tile {
        page: 24,
        io: 8,
        bitmap: 32,
    },
];

fn replay_cases() -> Vec<Case> {
    let mut cases = vec![control_case()];
    for (name, input) in JOIN_INPUTS {
        if input == Input::Ascending {
            let mut ascending = REPLAY_COMMON.to_vec();
            ascending.extend(REPLAY_ASCENDING_EXTRA);
            push_join(&mut cases, name, input, &ascending);
        } else {
            push_join(&mut cases, name, input, &REPLAY_COMMON);
        }
    }
    cases
}

fn pages_cases() -> Vec<Case> {
    let mut cases = vec![control_case()];
    for (name, input) in JOIN_INPUTS {
        push_join(&mut cases, name, input, &PAGES_OUTPUTS);
    }
    cases
}

fn default_cases() -> Vec<Case> {
    let mut cases = vec![control_case()];
    for (rows, batch) in [(8192, 4096), (65536, 4096)] {
        cases.push(Case::new(
            "wide",
            WIDE,
            rows,
            batch,
            Kind::Wide,
            Input::Ascending,
            Output::Native,
        ));
        for page in [WIDE_PAGE, 65536] {
            cases.push(Case::new(
                "wide",
                WIDE,
                rows,
                batch,
                Kind::Wide,
                Input::Ascending,
                Output::Resident(page),
            ));
        }
    }
    for (rows, batch) in [(64, 64), (256, 64)] {
        cases.push(Case::new(
            "nlj",
            LEFT,
            rows,
            batch,
            Kind::Left,
            Input::Ascending,
            Output::Native,
        ));
        for page in [65536, 24] {
            cases.push(Case::new(
                "nlj",
                LEFT,
                rows,
                batch,
                Kind::Left,
                Input::Ascending,
                Output::Resident(page),
            ));
        }
    }
    cases.push(Case::new(
        "nlj",
        LEFT,
        256,
        64,
        Kind::Left,
        Input::Ascending,
        Output::Resident(56),
    ));
    for (input, wide_name, nlj_name) in [
        (Input::Grouped, "wide-grouped", "nlj-grouped"),
        (Input::Shuffled, "wide-shuffled", "nlj-shuffled"),
    ] {
        cases.push(Case::new(
            wide_name,
            WIDE,
            8192,
            4096,
            Kind::Wide,
            input,
            Output::Native,
        ));
        cases.push(Case::new(
            wide_name,
            WIDE,
            8192,
            4096,
            Kind::Wide,
            input,
            Output::Resident(65536),
        ));
        cases.push(Case::new(
            nlj_name,
            LEFT,
            256,
            64,
            Kind::Left,
            input,
            Output::Native,
        ));
        cases.push(Case::new(
            nlj_name,
            LEFT,
            256,
            64,
            Kind::Left,
            input,
            Output::Resident(65536),
        ));
    }
    cases
}

#[derive(Clone, Copy, Debug)]
enum Scope {
    EndToEnd,
    Prepared,
}

impl Scope {
    fn name(self) -> &'static str {
        match self {
            Self::EndToEnd => "bounded_end_to_end",
            Self::Prepared => "bounded_prepared",
        }
    }
}

fn ordered<T>(mut items: Vec<T>, reverse: bool) -> Vec<T> {
    if reverse {
        items.reverse();
    }
    items
}

fn shuffle(values: &mut [i64]) {
    let mut state = SHUFFLE_SEED;
    for i in (1..values.len()).rev() {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let j = ((state >> 33) as usize) % (i + 1);
        values.swap(i, j);
    }
}

fn values(case: &Case) -> Vec<i64> {
    let mut values = match case.input {
        Input::Ascending => (0..case.rows as i64).collect(),
        Input::Grouped | Input::Shuffled => {
            assert_eq!(case.rows % 2, 0);
            let mut values = vec![21; case.rows / 2];
            values.resize(case.rows, 90);
            values
        }
    };
    if case.input == Input::Shuffled {
        shuffle(&mut values);
    }
    values
}

fn input(values: &[i64], batch: usize) -> Arc<[RecordBatch]> {
    values
        .chunks(batch)
        .map(|chunk| {
            let v = Int64Array::from_iter_values(chunk.iter().copied());
            RecordBatch::try_from_iter([("v", Arc::new(v) as ArrayRef)]).unwrap()
        })
        .collect()
}

fn expected_join(values: &[i64]) -> BTreeMap<(i64, Option<i64>), usize> {
    let mut right: BTreeMap<i64, usize> = BTreeMap::new();
    for &value in values {
        *right.entry(value).or_default() += 1;
    }
    let mut expected: BTreeMap<(i64, Option<i64>), usize> = BTreeMap::new();
    for &x in values {
        let y = 42 - x;
        match right.get(&y) {
            Some(&count) => *expected.entry((x, Some(y))).or_default() += count,
            None => *expected.entry((x, None)).or_default() += 1,
        }
    }
    expected
}

async fn plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    ctx.sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap()
}

struct Fixture {
    suite: Suite,
    case: Case,
    values: Vec<i64>,
    expected_rows: usize,
    join: Option<BTreeMap<(i64, Option<i64>), usize>>,
    host: Arc<[RecordBatch]>,
    ctx: SessionContext,
    resources: adapter::Resources,
    original: Arc<dyn ExecutionPlan>,
    compiled: Option<adapter::Managed>,
}

impl Fixture {
    fn new(runtime: &Runtime, suite: Suite, case: Case) -> Self {
        let values = values(&case);
        let join = (case.kind == Kind::Left).then(|| expected_join(&values));
        let expected_rows = join.as_ref().map_or(case.rows, |m| m.values().sum());
        let host = input(&values, case.batch);
        let limit = if case.kind == Kind::Left {
            suite.join_pool()
        } else {
            POOL
        };
        let resources = adapter::Resources::new(limit);
        let config = resources.configure(
            SessionConfig::new()
                .with_target_partitions(1)
                .with_batch_size(case.batch),
        );
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(resources.pool())
            .build_arc()
            .unwrap();
        let ctx = SessionContext::new_with_config_rt(config, env);
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(host[0].schema(), vec![host.to_vec()]).unwrap()),
        )
        .unwrap();
        let original = runtime.block_on(plan(&ctx, case.sql));
        let compiled = case
            .output
            .managed()
            .then(|| resources.compile(&original, Arc::clone(&host)));
        Self {
            suite,
            case,
            values,
            expected_rows,
            join,
            host,
            ctx,
            resources,
            original,
            compiled,
        }
    }

    fn assert_zero(&self) {
        self.resources.assert_zero();
    }
}

fn check_batch(
    case: &Case,
    batch: &RecordBatch,
    offset: usize,
    expected: &[i64],
    join: &mut Option<BTreeMap<(i64, Option<i64>), usize>>,
) {
    match case.kind {
        Kind::Identity => {
            assert_eq!(batch.num_columns(), 1);
            assert_eq!(batch.column(0).null_count(), 0);
            let values = batch.column(0).as_primitive::<Int64Type>();
            for i in 0..batch.num_rows() {
                assert_eq!(values.value(i), expected[offset + i]);
            }
        }
        Kind::Wide => {
            assert_eq!(batch.num_columns(), 1);
            assert_eq!(batch.column(0).null_count(), 0);
            let values = batch.column(0).as_string::<i32>();
            for i in 0..batch.num_rows() {
                let v = expected[offset + i];
                let value = values.value(i);
                assert_eq!(value.len(), 1024 + (v % 2) as usize);
                assert!(value.as_bytes().iter().all(|&b| b == b'x'));
            }
        }
        Kind::Left => {
            assert_eq!(batch.num_columns(), 2);
            let left = batch.column(0).as_primitive::<Int64Type>();
            let right = batch.column(1).as_primitive::<Int64Type>();
            assert_eq!(left.null_count(), 0);
            let remaining = join.as_mut().expect("join multiset");
            for i in 0..batch.num_rows() {
                let key = (left.value(i), (!right.is_null(i)).then(|| right.value(i)));
                let count = remaining
                    .get_mut(&key)
                    .unwrap_or_else(|| panic!("unexpected join row {key:?}"));
                assert!(*count > 0, "duplicate join row {key:?}");
                *count -= 1;
            }
        }
    }
}

async fn verify_drain(mut stream: SendableRecordBatchStream, fixture: &Fixture) {
    let mut total = 0usize;
    let mut batches = 0usize;
    let mut join = fixture.join.clone();
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        check_batch(&fixture.case, &batch, total, &fixture.values, &mut join);
        total += batch.num_rows();
        batches += 1;
    }
    assert_eq!(total, fixture.expected_rows);
    if let Some(remaining) = join {
        assert!(
            remaining.values().all(|&count| count == 0),
            "missing join rows"
        );
    }
    if fixture.case.kind == Kind::Left
        && let Some(capacity) = fixture.case.output.checked_capacity(fixture.case.batch)
    {
        assert!(capacity > 0, "zero output capacity");
        assert_eq!(
            batches,
            fixture.expected_rows.div_ceil(capacity),
            "checked batches for {}/{} {}",
            fixture.case.name,
            fixture.case.rows,
            fixture.case.output.label()
        );
    }
}

async fn drain(mut stream: SendableRecordBatchStream, expected_rows: usize) {
    let mut total = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = black_box(batch.unwrap());
        total += batch.num_rows();
    }
    assert_eq!(black_box(total), expected_rows);
}

async fn finish(stream: SendableRecordBatchStream, fixture: &Fixture, validate: bool) {
    if validate {
        verify_drain(stream, fixture).await;
    } else {
        drain(stream, fixture.expected_rows).await;
    }
}

fn open_managed(
    fixture: &Fixture,
    ctx: &SessionContext,
    compiled: &adapter::Managed,
) -> SendableRecordBatchStream {
    let quota = fixture.case.rows * VALUE_BYTES;
    match fixture.case.output {
        Output::Native => unreachable!("native is not a managed output"),
        Output::Resident(page) => fixture.resources.managed_stream(ctx, compiled, page),
        Output::Row { page, io } => fixture
            .resources
            .disk_stream(ctx, compiled, page, io, quota, None),
        Output::Tile { page, io, bitmap } => {
            fixture
                .resources
                .disk_stream(ctx, compiled, page, io, quota, Some(bitmap))
        }
    }
}

fn run(scope: Scope, runtime: &Runtime, fixture: &Fixture, validate: bool) {
    runtime.block_on(async {
        let output = fixture.case.output;
        let stream = match (scope, output) {
            (Scope::EndToEnd, output) => {
                let original = plan(&fixture.ctx, fixture.case.sql).await;
                if output == Output::Native {
                    adapter::native_stream(&fixture.ctx, original)
                } else {
                    let compiled = fixture
                        .resources
                        .compile(&original, Arc::clone(&fixture.host));
                    open_managed(fixture, &fixture.ctx, &compiled)
                }
            }
            (Scope::Prepared, Output::Native) => {
                let plan = reset_plan_states(Arc::clone(&fixture.original)).unwrap();
                adapter::native_stream(&fixture.ctx, plan)
            }
            (Scope::Prepared, _) => {
                open_managed(fixture, &fixture.ctx, fixture.compiled.as_ref().unwrap())
            }
        };
        finish(stream, fixture, validate).await;
    });
}

/// Observed counters from one untimed file-backed preflight execution.
/// Adapters record them and the shared verifier checks them against the layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileSample {
    pub(crate) rows: usize,
    pub(crate) batches: usize,
    pub(crate) charge: usize,
    pub(crate) files: usize,
    pub(crate) writes: u64,
    pub(crate) bytes_written: u64,
    pub(crate) reads: u64,
    pub(crate) bytes_read: u64,
}

fn spill_count(plan: &dyn ExecutionPlan) -> usize {
    let here = plan
        .metrics()
        .map(|metrics| metrics.spill_count().unwrap_or(0))
        .unwrap_or(0);
    here + plan
        .children()
        .into_iter()
        .map(|child| spill_count(child.as_ref()))
        .sum::<usize>()
}

fn native_preflight_spills(runtime: &Runtime, fixture: &Fixture) -> usize {
    let spills = runtime.block_on(async {
        let original = plan(&fixture.ctx, fixture.case.sql).await;
        let stream = adapter::native_stream(&fixture.ctx, Arc::clone(&original));
        drain(stream, fixture.expected_rows).await;
        spill_count(original.as_ref())
    });
    fixture.assert_zero();
    spills
}

fn verify_file(
    fixture: &Fixture,
    page: usize,
    io: usize,
    bitmap: usize,
    sample: FileSample,
) {
    let capacity = fixture
        .case
        .output
        .checked_capacity(fixture.case.batch)
        .expect("file join checked capacity");
    assert!(capacity > 0, "zero output capacity");
    let slab_bytes = (2 * capacity + capacity.div_ceil(VALUE_BITS)) * VALUE_BYTES;
    let funded = slab_bytes + io + bitmap;
    let quota = fixture.case.rows * VALUE_BYTES;
    let tile_rows = if bitmap == 0 {
        1
    } else {
        bitmap * u8::BITS as usize
    };
    let scans = fixture.case.rows.div_ceil(tile_rows);
    let chunks = quota.div_ceil(io);
    assert_eq!(sample.rows, fixture.expected_rows, "disk preflight rows");
    assert_eq!(
        sample.batches,
        fixture.expected_rows.div_ceil(capacity),
        "disk preflight batches"
    );
    assert_eq!(sample.charge, funded, "disk preflight charge");
    assert_eq!(sample.files, 1, "disk files");
    assert_eq!(sample.writes, chunks as u64, "disk writes");
    assert_eq!(sample.bytes_written, quota as u64, "disk bytes written");
    assert_eq!(sample.reads, (scans * chunks) as u64, "disk reads");
    assert_eq!(sample.bytes_read, (scans * quota) as u64, "disk bytes read");
    eprintln!(
        "file preflight suite={} workload={}/{} layout=page:{} io:{} bitmap:{} rows={} batches={} charge={} files={} writes={} written={} reads={} read={}",
        fixture.suite.name(),
        fixture.case.name,
        fixture.case.rows,
        page,
        io,
        bitmap,
        sample.rows,
        sample.batches,
        sample.charge,
        sample.files,
        sample.writes,
        sample.bytes_written,
        sample.reads,
        sample.bytes_read,
    );
}

fn verify(runtime: &Runtime, fixture: &Fixture) {
    run(Scope::EndToEnd, runtime, fixture, true);
    fixture.assert_zero();
    for _ in 0..2 {
        run(Scope::Prepared, runtime, fixture, true);
        fixture.assert_zero();
    }
    if fixture.case.kind == Kind::Left
        && let Some((page, io, bitmap)) = fixture.case.output.file_layout()
    {
        let quota = fixture.case.rows * VALUE_BYTES;
        let sample = runtime.block_on(fixture.resources.disk_preflight(
            &fixture.ctx,
            fixture.compiled.as_ref().unwrap(),
            page,
            io,
            quota,
            bitmap,
        ));
        verify_file(fixture, page, io, bitmap, sample);
        fixture.assert_zero();
    }
    if fixture.case.kind == Kind::Left && fixture.case.output == Output::Native {
        match fixture.suite {
            Suite::Replay => {
                let spills = native_preflight_spills(runtime, fixture);
                assert!(
                    spills > 0,
                    "native join did not spill for {}/{}",
                    fixture.case.name,
                    fixture.case.rows
                );
            }
            Suite::Pages => {
                let spills = native_preflight_spills(runtime, fixture);
                eprintln!(
                    "pages native preflight {}/{} cap {}: {spills} spills",
                    fixture.case.name,
                    fixture.case.rows,
                    fixture.suite.join_pool()
                );
            }
            Suite::Matched => {}
        }
    }
}

pub(crate) fn criterion_config() -> Criterion {
    Criterion::default()
        .without_plots()
        .sample_size(20)
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(1))
}

pub(crate) fn bounded(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let suite = Suite::current();
    let reverse = std::env::var_os("REVERSE").is_some();
    let fixtures: Vec<_> = ordered(cases(suite), reverse)
        .into_iter()
        .filter(|case| adapter::MANAGED || case.output == Output::Native)
        .map(|case| {
            let fixture = Fixture::new(&runtime, suite, case);
            verify(&runtime, &fixture);
            fixture
        })
        .collect();
    for scope in ordered(vec![Scope::EndToEnd, Scope::Prepared], reverse) {
        let mut group = c.benchmark_group(scope.name());
        for fixture in &fixtures {
            let case = &fixture.case;
            let id = BenchmarkId::new(
                format!("{}/{}", case.name, case.rows),
                case.output.label(),
            );
            group.bench_function(id, |b| {
                b.iter(|| run(scope, &runtime, fixture, false));
            });
            fixture.assert_zero();
        }
        group.finish();
    }
}
