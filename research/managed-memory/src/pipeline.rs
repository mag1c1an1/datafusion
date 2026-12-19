// SPDX-License-Identifier: Apache-2.0
//! Narrow pipelines for a file of native-endian, non-null
//! i64 values. No format framing, codec, or general Arrow kernel is assumed
//! to be covered. Use DataFusion blocking workers for file I/O.
mod exchange;
pub use exchange::{Exchange, range_sort};
use std::fs::File;
use std::io::{Read, Seek, Write};
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow_buffer::ScalarBuffer;
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::{
    SendableRecordBatchStream, stream::RecordBatchStreamAdapter,
};
use futures::stream;

use crate::budget::{Block, Denied, Heap, Run, UNIT};

fn exhausted(e: Denied) -> DataFusionError {
    DataFusionError::ResourcesExhausted(format!("page admission failed ({e:?})"))
}

fn bytes(rows: usize) -> Result<usize> {
    rows.checked_mul(8).ok_or_else(|| exhausted(Denied::Size))
}

fn validate(page_rows: usize, rows: usize) -> Result<()> {
    bytes(rows)?;
    if page_rows == 0 || !bytes(page_rows)?.is_multiple_of(UNIT) {
        return Err(DataFusionError::Execution("invalid page size".into()));
    }
    Ok(())
}

pub(crate) async fn on_worker<T: Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    datafusion::common::runtime::SpawnedTask::spawn_blocking(f)
        .await
        .map_err(|e| DataFusionError::Execution(format!("page worker failed ({e})")))?
}

struct Source<R> {
    reader: R,
    remaining: usize,
    page_rows: usize,
    project: bool,
    heap: Heap,
    schema: SchemaRef,
}

fn project_values(values: &mut [i64]) -> usize {
    let mut out = 0;
    for i in 0..values.len() {
        let v = values[i];
        if v % 2 == 0 {
            // i64::MAX is odd.
            values[out] = v + 1;
            out += 1;
        }
    }
    out
}

impl<R: Read> Source<R> {
    fn batch(&mut self) -> Result<RecordBatch> {
        let n = self.page_rows.min(self.remaining);
        let mut page = self.heap.block(bytes(n)?).map_err(exhausted)?;
        self.reader.read_exact(page.as_mut())?;
        self.heap.check_open().map_err(exhausted)?;
        self.remaining -= n;
        let count = if self.project {
            project_values(page.words_mut())
        } else {
            n
        };
        if count == 0 {
            return Ok(RecordBatch::new_empty(self.schema.clone()));
        }
        page.truncate(bytes(count)?);
        let data = ScalarBuffer::new(page.freeze(), 0, count);
        let column: ArrayRef = Arc::new(Int64Array::new(data, None));
        Ok(RecordBatch::try_new(self.schema.clone(), vec![column])?)
    }
}

fn pages<R: Read + Send + 'static>(
    run: Run,
    reader: R,
    rows: usize,
    page_rows: usize,
    project: bool,
    name: &str,
) -> SendableRecordBatchStream {
    let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
    let source = Source {
        reader,
        remaining: rows,
        page_rows,
        project,
        heap: run.heap(),
        schema: schema.clone(),
    };
    // Run stays in the async frame. Cancelling a pending read closes the
    // account, but the blocking worker owns any in-flight page until it exits.
    let stream = stream::unfold(Some((run, source)), |state| async move {
        let (run, mut src) = state?;
        if src.remaining == 0 {
            return None;
        }
        let result = on_worker(move || {
            let batch = src.batch()?;
            Ok((batch, src))
        })
        .await;
        Some(match result {
            Ok((batch, src)) => (Ok(batch), Some((run, src))),
            Err(e) => (Err(e), None),
        })
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, stream))
}

/// Pull-based SELECT v + 1 AS w FROM t WHERE v % 2 = 0. Each page is
/// admitted before reading, compacted in place, then frozen exactly once.
pub fn project(
    run: Run,
    reader: impl Read + Send + 'static,
    rows: usize,
    page_rows: usize,
) -> Result<SendableRecordBatchStream> {
    validate(page_rows, rows)?;
    Ok(pages(run, reader, rows, page_rows, true, "w"))
}

/// Physical facts about one completed spill, excluding filesystem overhead.
#[derive(Clone, Copy, Debug)]
pub struct Spill {
    /// Initial sorted runs, before merging.
    pub runs: usize,
    /// Full binary merge passes.
    pub passes: usize,
    /// Total bytes written including intermediate runs.
    pub written: u128,
    /// Maximum temporary file content bytes across both files.
    pub disk_peak: usize,
}

/// SELECT v FROM t ORDER BY v. Start only with a full three-page workspace
/// and space for the spill files. Return a stream that reads the last run
/// on demand. Input storage belongs to the host.
pub async fn external_sort(
    run: Run,
    reader: impl Read + Send + 'static,
    rows: usize,
    page_rows: usize,
    disk_limit: usize,
) -> Result<(Spill, SendableRecordBatchStream)> {
    validate(page_rows, rows)?;
    let total = bytes(rows)?;
    let runs = rows.div_ceil(page_rows);
    let disk_peak = total
        .checked_mul(if runs > 1 { 2 } else { 1 })
        .ok_or_else(|| exhausted(Denied::Size))?;
    if disk_peak > disk_limit {
        return Err(DataFusionError::ResourcesExhausted(
            "spill file quota".into(),
        ));
    }
    if rows == 0 {
        return Ok((
            Spill {
                runs,
                passes: 0,
                written: 0,
                disk_peak,
            },
            pages(run, std::io::empty(), 0, page_rows, false, "v"),
        ));
    }
    let heap = run.heap();
    let (file, passes) =
        on_worker(move || sort_runs(&heap, reader, rows, page_rows)).await?;
    Ok((
        Spill {
            runs,
            passes,
            written: (passes as u128 + 1) * total as u128,
            disk_peak,
        },
        pages(run, file, rows, page_rows, false, "v"),
    ))
}

fn sort_runs(
    heap: &Heap,
    mut reader: impl Read,
    rows: usize,
    width: usize,
) -> Result<(File, usize)> {
    let mut a = heap.block(bytes(width)?).map_err(exhausted)?;
    let mut b = heap.block(bytes(width)?).map_err(exhausted)?;
    let mut out = heap.block(bytes(width)?).map_err(exhausted)?;
    let mut file = tempfile::tempfile()?;
    for i in (0..rows).step_by(width) {
        heap.check_open().map_err(exhausted)?;
        let n = width.min(rows - i);
        reader.read_exact(&mut a.as_mut()[..bytes(n)?])?;
        a.words_mut()[..n].sort_unstable();
        file.write_all(&a.as_ref()[..bytes(n)?])?;
    }
    let mut run = width;
    let mut passes = 0;
    while run < rows {
        let mut next = tempfile::tempfile()?;
        // Offsets are implicit. There is no input-sized directory of runs.
        // rows * 8 was checked, hence 2 * run and start + 2 * run fit.
        for start in (0..rows).step_by(2 * run) {
            let mid = (start + run).min(rows);
            let end = (start + 2 * run).min(rows);
            let mut left = Cursor::new(&file, &mut a, start, mid);
            let mut right = Cursor::new(&file, &mut b, mid, end);
            for pos in (start..end).step_by(width) {
                heap.check_open().map_err(exhausted)?;
                let n = width.min(end - pos);
                for x in &mut out.words_mut()[..n] {
                    *x = match (left.peek()?, right.peek()?) {
                        (Some(l), Some(r)) if l <= r => left.take(l),
                        (Some(l), None) => left.take(l),
                        (_, Some(r)) => right.take(r),
                        _ => {
                            return Err(DataFusionError::Execution("short merge".into()));
                        }
                    };
                }
                next.write_all(&out.as_ref()[..bytes(n)?])?;
            }
        }
        file = next;
        run *= 2;
        passes += 1;
    }
    file.rewind()?;
    Ok((file, passes))
}

struct Cursor<'a> {
    file: &'a File,
    page: &'a mut Block,
    next: usize,
    end: usize,
    i: usize,
    len: usize,
}
impl<'a> Cursor<'a> {
    fn new(file: &'a File, page: &'a mut Block, next: usize, end: usize) -> Self {
        Self {
            file,
            page,
            next,
            end,
            i: 0,
            len: 0,
        }
    }
    fn peek(&mut self) -> Result<Option<i64>> {
        if self.i == self.len {
            if self.next == self.end {
                return Ok(None);
            }
            self.len = (self.end - self.next).min(self.page.words().len());
            self.file.read_exact_at(
                &mut self.page.as_mut()[..bytes(self.len)?],
                bytes(self.next)? as u64,
            )?;
            self.next += self.len;
            self.i = 0;
        }
        Ok(Some(self.page.words()[self.i]))
    }
    fn take(&mut self, x: i64) -> i64 {
        self.i += 1;
        x
    }
}

#[cfg(test)]
mod tests;
