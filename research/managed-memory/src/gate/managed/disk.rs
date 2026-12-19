// SPDX-License-Identifier: Apache-2.0
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use arrow::array::{Array, Int64Array, RecordBatch};
use datafusion::common::{DataFusionError, Result, managed_memory::ManagedVec};
use datafusion::execution::memory_pool::{
    MemoryLimit,
    managed::{LocalLease, QueryMemoryExecution},
};
use datafusion::physical_plan::{
    SendableRecordBatchStream, stream::RecordBatchStreamAdapter,
};
use datafusion::prelude::SessionContext;
use futures::stream;

use super::join::{finish_output, output_capacity, output_words};
use super::{Kernel, ManagedPlan, Position, unsupported};
use crate::pipeline::on_worker;

const WORK: usize = 8192;

/// Clonable counters for logical disk chunks observed on a disk join stream.
///
/// Clones share live counters. Counts describe successful logical read/write
/// chunks, not OS physical I/O.
#[derive(Clone, Debug, Default)]
pub struct DiskStats {
    inner: Arc<Counters>,
    #[cfg(test)]
    hook: Arc<ReadHook>,
}

#[cfg(test)]
type ReadAction = Box<dyn FnOnce(&File) + Send>;

#[cfg(test)]
#[derive(Default)]
struct ReadHook {
    hook: std::sync::Mutex<Option<ReadAction>>,
}

#[cfg(test)]
impl std::fmt::Debug for ReadHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadHook")
    }
}

#[cfg(test)]
impl ReadHook {
    fn arm(&self, hook: impl FnOnce(&File) + Send + 'static) {
        *self.hook.lock().unwrap() = Some(Box::new(hook));
    }

    fn run(&self, file: &File) {
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(file);
        }
    }
}

#[derive(Debug, Default)]
struct Counters {
    bytes_written: AtomicU64,
    bytes_read: AtomicU64,
    writes: AtomicU64,
    reads: AtomicU64,
    files: AtomicUsize,
}

impl DiskStats {
    /// Total payload bytes successfully written to the temporary file.
    pub fn bytes_written(&self) -> u64 {
        self.inner.bytes_written.load(Ordering::Relaxed)
    }

    /// Total payload bytes successfully read back from the temporary file.
    pub fn bytes_read(&self) -> u64 {
        self.inner.bytes_read.load(Ordering::Relaxed)
    }

    /// Number of successful logical write chunks.
    pub fn writes(&self) -> u64 {
        self.inner.writes.load(Ordering::Relaxed)
    }

    /// Number of successful logical read chunks.
    pub fn reads(&self) -> u64 {
        self.inner.reads.load(Ordering::Relaxed)
    }

    /// Number of temporary files created by this execution.
    pub fn files(&self) -> usize {
        self.inner.files.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn arm_read_hook(&self, hook: impl FnOnce(&File) + Send + 'static) {
        self.hook.arm(hook);
    }

    #[cfg(test)]
    fn before_read(&self, file: &File) {
        self.hook.run(file);
    }

    fn write_chunk(&self, bytes: usize) {
        self.inner.writes.fetch_add(1, Ordering::Relaxed);
        self.inner
            .bytes_written
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn read_chunk(&self, bytes: usize) {
        self.inner.reads.fetch_add(1, Ordering::Relaxed);
        self.inner
            .bytes_read
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn file_created(&self) {
        self.inner.files.fetch_add(1, Ordering::Relaxed);
    }
}

impl ManagedPlan {
    /// Execute the checked left join by materializing the right Int64 values
    /// into one anonymous little-endian temporary file and replaying them.
    ///
    /// `page_bytes` selects the resident join output slab and batch-size cap,
    /// `io_bytes` is the positive multiple-of-eight scratch chunk size, and
    /// `disk_bytes` bounds the `rows * 8` file content. Work starts on the
    /// first poll. Only the left join kernel and a finite managed execution
    /// are accepted.
    pub fn execute_disk_join(
        &self,
        session: &SessionContext,
        page_bytes: usize,
        io_bytes: usize,
        disk_bytes: usize,
    ) -> Result<(SendableRecordBatchStream, DiskStats)> {
        self.execute_tiled_disk_join(session, page_bytes, io_bytes, disk_bytes, 0)
    }

    /// Execute the same checked left join with a tiled right-file replay.
    ///
    /// A zero `match_bytes` selects the row-at-a-time replay. A positive
    /// `match_bytes` buys a tile of up to `8 * match_bytes` consecutive host
    /// left rows, scanned once per right-file pass. The single managed
    /// workspace is exactly `io_bytes + match_bytes` bytes: a reusable
    /// `io_bytes` I/O region followed by a `match_bytes` match bitmap.
    /// Work starts on the first poll.
    pub fn execute_tiled_disk_join(
        &self,
        session: &SessionContext,
        page_bytes: usize,
        io_bytes: usize,
        disk_bytes: usize,
        match_bytes: usize,
    ) -> Result<(SendableRecordBatchStream, DiskStats)> {
        if !matches!(self.kernel, Kernel::Left) {
            return Err(unsupported("disk join requires the left join kernel"));
        }
        let task = session.task_ctx();
        let query = task
            .query_memory()
            .ok_or_else(|| unsupported("managed session required"))?;
        let guard = QueryMemoryExecution::new(query.clone());
        if !matches!(task.memory_pool().memory_limit(), MemoryLimit::Finite(_)) {
            return Err(unsupported("finite node pool required"));
        }
        let metrics = DiskStats::default();
        let rows = input_rows(self)?;
        if rows == 0 {
            let empty = RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::empty::<Result<RecordBatch>>(),
            );
            return Ok((guard.wrap_stream(Box::pin(empty)), metrics));
        }
        let stop = Stop::default();
        let stop_guard = stop.guard();
        let lazy = LazyJoin {
            plan: self.clone(),
            lease: query.new_lease(0),
            page_bytes,
            io_bytes,
            disk_bytes,
            match_bytes,
            batch_rows: task.session_config().batch_size(),
            rows,
            metrics: metrics.clone(),
            stop,
        };
        let output =
            stream::try_unfold(State::Lazy(lazy, stop_guard), |state| async move {
                match state {
                    State::Lazy(lazy, stop_guard) => {
                        let Some((batch, workspace)) = first_page(lazy).await? else {
                            return Ok(None);
                        };
                        Ok(Some((batch, State::Ready(workspace, stop_guard))))
                    }
                    State::Ready(workspace, stop_guard) => {
                        let next = on_worker(move || next_page(workspace)).await?;
                        Ok(next.map(|(batch, workspace)| {
                            (batch, State::Ready(workspace, stop_guard))
                        }))
                    }
                }
            });
        let output = RecordBatchStreamAdapter::new(self.schema.clone(), output);
        Ok((guard.wrap_stream(Box::pin(output)), metrics))
    }
}

fn input_rows(plan: &ManagedPlan) -> Result<usize> {
    let mut rows = 0usize;
    for batch in plan.input.iter() {
        rows = rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| unsupported("row count overflow"))?;
    }
    Ok(rows)
}

fn io_error(context: impl Into<String>, error: std::io::Error) -> DataFusionError {
    let context = context.into();
    DataFusionError::IoError(std::io::Error::new(
        error.kind(),
        format!("{context}: {error}"),
    ))
}

fn left_values<'a>(pos: &mut Position, plan: &'a ManagedPlan) -> Result<&'a [i64]> {
    pos.remaining(plan)
        .ok_or_else(|| DataFusionError::Execution("disk join left tile exhausted".into()))
}

fn set_bit(bitmap: &mut [u8], bit: usize) {
    bitmap[bit / 8] |= 1u8 << (bit % 8);
}

fn bit_is_set(bitmap: &[u8], bit: usize) -> bool {
    bitmap[bit / 8] & (1u8 << (bit % 8)) != 0
}

#[derive(Clone, Default)]
struct Stop(Arc<AtomicBool>);

struct StopGuard(Arc<AtomicBool>);

impl Stop {
    fn guard(&self) -> StopGuard {
        StopGuard(Arc::clone(&self.0))
    }

    fn check(&self) -> Result<()> {
        if self.0.load(Ordering::Acquire) {
            return Err(DataFusionError::Execution("disk join cancelled".into()));
        }
        Ok(())
    }
}

impl Drop for StopGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

struct LazyJoin {
    plan: ManagedPlan,
    lease: LocalLease,
    page_bytes: usize,
    io_bytes: usize,
    disk_bytes: usize,
    match_bytes: usize,
    batch_rows: usize,
    rows: usize,
    metrics: DiskStats,
    stop: Stop,
}

enum State {
    Lazy(LazyJoin, StopGuard),
    Ready(Workspace, StopGuard),
}

#[derive(Clone, Copy)]
struct Layout {
    capacity: usize,
    words: usize,
    io_bytes: usize,
    workspace_bytes: usize,
}

struct Init {
    plan: ManagedPlan,
    lease: LocalLease,
    layout: Layout,
    match_bytes: usize,
    tile_rows: usize,
    rows: usize,
    content_bytes: usize,
    metrics: DiskStats,
    stop: Stop,
}

async fn first_page(lazy: LazyJoin) -> Result<Option<(RecordBatch, Workspace)>> {
    let LazyJoin {
        plan,
        lease,
        page_bytes,
        io_bytes,
        disk_bytes,
        match_bytes,
        batch_rows,
        rows,
        metrics,
        stop,
    } = lazy;
    if io_bytes == 0 || !io_bytes.is_multiple_of(8) {
        return Err(DataFusionError::Execution(
            "invalid scratch size: expected a positive multiple of 8 bytes".into(),
        ));
    }
    let tile_rows = match_bytes.checked_mul(8).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join tile row count overflow".into())
    })?;
    let capacity = output_capacity(page_bytes, batch_rows);
    if capacity == 0 {
        return Err(DataFusionError::ResourcesExhausted(
            "join row exceeds page".into(),
        ));
    }
    let words = output_words(capacity).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join output layout overflow".into())
    })?;
    let slab_bytes = words.checked_mul(8).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join output slab size overflow".into())
    })?;
    let content_bytes = rows.checked_mul(8).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join disk content size overflow".into())
    })?;
    if content_bytes > disk_bytes {
        return Err(DataFusionError::ResourcesExhausted(format!(
            "disk quota exceeded: join requires {content_bytes} bytes with {disk_bytes} bytes allowed"
        )));
    }
    let workspace_bytes = io_bytes.checked_add(match_bytes).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join workspace layout overflow".into())
    })?;
    let required = workspace_bytes.checked_add(slab_bytes).ok_or_else(|| {
        DataFusionError::ResourcesExhausted("join workspace layout overflow".into())
    })?;
    lease.try_reserve_floor(required).map_err(|denial| {
        DataFusionError::ResourcesExhausted(format!(
            "join workspace admission refused: {denial}"
        ))
    })?;
    let layout = Layout {
        capacity,
        words,
        io_bytes,
        workspace_bytes,
    };
    let init = Init {
        plan,
        lease,
        layout,
        match_bytes,
        tile_rows,
        rows,
        content_bytes,
        metrics,
        stop,
    };
    on_worker(move || start(init)).await
}

fn start(init: Init) -> Result<Option<(RecordBatch, Workspace)>> {
    let Init {
        plan,
        lease,
        layout,
        match_bytes,
        tile_rows,
        rows,
        content_bytes,
        metrics,
        stop,
    } = init;
    stop.check()?;
    let mut scratch = ManagedVec::<u8>::new_in(lease.allocator());
    scratch.try_reserve_exact(layout.workspace_bytes)?;
    scratch.try_resize(layout.workspace_bytes, 0)?;
    debug_assert_eq!(scratch.len(), layout.workspace_bytes);
    debug_assert_eq!(scratch.capacity(), layout.workspace_bytes);
    stop.check()?;
    let file = tempfile::tempfile()
        .map_err(|e| io_error("disk join tempfile creation failed", e))?;
    metrics.file_created();
    let cursor = if match_bytes == 0 {
        Cursor::Rows(DiskCursor::default())
    } else {
        Cursor::Tiles(TileCursor::new(rows, tile_rows))
    };
    let mut workspace = Workspace {
        plan,
        lease,
        scratch,
        file,
        layout,
        content_bytes,
        cursor,
        metrics,
        stop,
    };
    workspace.materialize()?;
    let batch = workspace.step_page()?;
    Ok(batch.map(|batch| (batch, workspace)))
}

fn next_page(mut workspace: Workspace) -> Result<Option<(RecordBatch, Workspace)>> {
    let batch = workspace.step_page()?;
    Ok(batch.map(|batch| (batch, workspace)))
}

enum Cursor {
    Rows(DiskCursor),
    Tiles(TileCursor),
}

#[derive(Default, Clone, Copy)]
struct Chunk {
    pos: usize,
    len: usize,
    next_offset: usize,
}

#[derive(Default)]
struct DiskCursor {
    left: Position,
    active: bool,
    x: i64,
    matched: bool,
    chunk: Chunk,
}

struct TileCursor {
    tile: Position,
    rows_left: usize,
    tile_rows: usize,
    tile_len: usize,
    chunk: Chunk,
    stage: TileStage,
    y: i64,
    scan: Position,
    index: usize,
}

#[derive(Clone, Copy)]
enum TileStage {
    Begin,
    Scan,
    Emit,
    Done,
}

struct Workspace {
    plan: ManagedPlan,
    lease: LocalLease,
    scratch: ManagedVec<u8>,
    file: File,
    layout: Layout,
    content_bytes: usize,
    cursor: Cursor,
    metrics: DiskStats,
    stop: Stop,
}

impl Workspace {
    fn materialize(&mut self) -> Result<()> {
        let Self {
            plan,
            scratch,
            file,
            metrics,
            content_bytes,
            layout,
            stop,
            ..
        } = self;
        stop.check()?;
        let scratch_bytes = layout.io_bytes;
        let mut fill = 0usize;
        let mut offset = 0usize;
        let mut work = 0usize;
        for batch in plan.input.iter() {
            stop.check()?;
            let array = batch
                .column(plan.column)
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| {
                    DataFusionError::Execution("disk join requires Int64 v input".into())
                })?;
            if array.null_count() != 0 || array.len() != batch.num_rows() {
                return Err(DataFusionError::Execution(
                    "disk join requires non-null Int64 v input".into(),
                ));
            }
            for &value in array.values() {
                if work == WORK {
                    stop.check()?;
                    work = 0;
                }
                work += 1;
                scratch[fill..fill + 8].copy_from_slice(&value.to_le_bytes());
                fill += 8;
                if fill == scratch_bytes {
                    stop.check()?;
                    file.write_all(&scratch[..fill]).map_err(|e| {
                        io_error(format!("disk join write failed at offset {offset}"), e)
                    })?;
                    metrics.write_chunk(fill);
                    offset += fill;
                    fill = 0;
                }
            }
        }
        if fill > 0 {
            stop.check()?;
            file.write_all(&scratch[..fill]).map_err(|e| {
                io_error(format!("disk join write failed at offset {offset}"), e)
            })?;
            metrics.write_chunk(fill);
            offset += fill;
        }
        if offset != *content_bytes {
            return Err(DataFusionError::Execution(format!(
                "disk join wrote {offset} bytes, expected {content_bytes}"
            )));
        }
        Ok(())
    }

    fn step_page(&mut self) -> Result<Option<RecordBatch>> {
        let Some(mut pair) = self.next_pair()? else {
            return Ok(None);
        };
        self.stop.check()?;
        let Layout {
            capacity, words, ..
        } = self.layout;
        let mut slab = ManagedVec::<i64>::new_in(self.lease.allocator());
        slab.try_reserve_exact(words)?;
        slab.try_resize(words, 0i64)?;
        let mut n = 0usize;
        loop {
            if n > 0 && n.is_multiple_of(WORK) {
                self.stop.check()?;
            }
            slab[n] = pair.0;
            if let Some(y) = pair.1 {
                slab[capacity + n] = y;
                slab[2 * capacity + n / 64] |= (1i64 << (n % 64)).to_le();
            }
            n += 1;
            if n == capacity {
                break;
            }
            match self.next_pair()? {
                Some(next) => pair = next,
                None => break,
            }
        }
        Ok(Some(finish_output(
            slab,
            capacity,
            n,
            self.plan.schema.clone(),
        )?))
    }

    fn next_pair(&mut self) -> Result<Option<(i64, Option<i64>)>> {
        let Self {
            plan,
            scratch,
            file,
            content_bytes,
            layout,
            cursor,
            metrics,
            stop,
            ..
        } = self;
        let input = ReplayContext {
            plan,
            file,
            content_bytes: *content_bytes,
            metrics,
            stop,
        };
        let (io, bitmap) = scratch[..].split_at_mut(layout.io_bytes);
        match cursor {
            Cursor::Rows(cursor) => cursor.next_pair(&input, io),
            Cursor::Tiles(cursor) => cursor.next_pair(&input, io, bitmap),
        }
    }
}

struct ReplayContext<'a> {
    plan: &'a ManagedPlan,
    file: &'a File,
    content_bytes: usize,
    metrics: &'a DiskStats,
    stop: &'a Stop,
}

impl ReplayContext<'_> {
    fn next_right(&self, io: &mut [u8], chunk: &mut Chunk) -> Result<Option<i64>> {
        if chunk.pos == chunk.len {
            if chunk.next_offset >= self.content_bytes {
                return Ok(None);
            }
            let remaining = self.content_bytes - chunk.next_offset;
            let len = remaining.min(io.len());
            let offset = chunk.next_offset;
            self.stop.check()?;
            #[cfg(test)]
            self.metrics.before_read(self.file);
            self.file
                .read_exact_at(&mut io[..len], offset as u64)
                .map_err(|e| {
                    io_error(format!("disk join read failed at offset {offset}"), e)
                })?;
            self.metrics.read_chunk(len);
            chunk.pos = 0;
            chunk.len = len;
            chunk.next_offset = offset + len;
        }
        let start = chunk.pos;
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&io[start..start + 8]);
        chunk.pos = start + 8;
        Ok(Some(i64::from_le_bytes(raw)))
    }
}

impl DiskCursor {
    fn next_pair(
        &mut self,
        input: &ReplayContext<'_>,
        io: &mut [u8],
    ) -> Result<Option<(i64, Option<i64>)>> {
        let mut work = 0usize;
        loop {
            if !self.active {
                let Self { left, chunk, .. } = self;
                let Some(&x) = left.remaining(input.plan).and_then(|v| v.first()) else {
                    return Ok(None);
                };
                left.row += 1;
                self.active = true;
                self.x = x;
                self.matched = false;
                *chunk = Chunk::default();
            }
            if work == WORK {
                input.stop.check()?;
                work = 0;
            }
            work += 1;
            match input.next_right(io, &mut self.chunk)? {
                Some(y) if self.x.wrapping_add(y) == 42 => {
                    self.matched = true;
                    return Ok(Some((self.x, Some(y))));
                }
                Some(_) => {}
                None => {
                    self.active = false;
                    if self.matched {
                        continue;
                    }
                    return Ok(Some((self.x, None)));
                }
            }
        }
    }
}

impl TileCursor {
    fn new(rows: usize, tile_rows: usize) -> Self {
        Self {
            tile: Position::default(),
            rows_left: rows,
            tile_rows,
            tile_len: 0,
            chunk: Chunk::default(),
            stage: TileStage::Begin,
            y: 0,
            scan: Position::default(),
            index: 0,
        }
    }

    fn next_pair(
        &mut self,
        input: &ReplayContext<'_>,
        io: &mut [u8],
        bitmap: &mut [u8],
    ) -> Result<Option<(i64, Option<i64>)>> {
        loop {
            match self.stage {
                TileStage::Begin => {
                    input.stop.check()?;
                    self.tile_len = self.tile_rows.min(self.rows_left);
                    bitmap.fill(0);
                    self.chunk = Chunk::default();
                    self.index = self.tile_len;
                    self.stage = TileStage::Scan;
                }
                TileStage::Scan => {
                    if self.index == self.tile_len {
                        match input.next_right(io, &mut self.chunk)? {
                            Some(y) => {
                                self.y = y;
                                self.scan = self.tile;
                                self.index = 0;
                            }
                            None => {
                                self.scan = self.tile;
                                self.index = 0;
                                self.stage = TileStage::Emit;
                            }
                        }
                        continue;
                    }
                    let values = left_values(&mut self.scan, input.plan)?;
                    let take = values.len().min(self.tile_len - self.index);
                    let mut used = 0usize;
                    for chunk in values[..take].chunks(WORK) {
                        input.stop.check()?;
                        for &x in chunk {
                            let bit = self.index + used;
                            used += 1;
                            if x.wrapping_add(self.y) == 42 {
                                self.scan.row += used;
                                self.index += used;
                                set_bit(bitmap, bit);
                                return Ok(Some((x, Some(self.y))));
                            }
                        }
                    }
                    self.scan.row += take;
                    self.index += take;
                }
                TileStage::Emit => {
                    if self.index == self.tile_len {
                        self.rows_left -= self.tile_len;
                        if self.rows_left == 0 {
                            self.stage = TileStage::Done;
                        } else {
                            self.tile = self.scan;
                            self.stage = TileStage::Begin;
                        }
                        continue;
                    }
                    let values = left_values(&mut self.scan, input.plan)?;
                    let take = values.len().min(self.tile_len - self.index);
                    let mut used = 0usize;
                    for chunk in values[..take].chunks(WORK) {
                        input.stop.check()?;
                        for &x in chunk {
                            let bit = self.index + used;
                            used += 1;
                            if !bit_is_set(bitmap, bit) {
                                self.scan.row += used;
                                self.index += used;
                                return Ok(Some((x, None)));
                            }
                        }
                    }
                    self.scan.row += take;
                    self.index += take;
                }
                TileStage::Done => return Ok(None),
            }
        }
    }
}
