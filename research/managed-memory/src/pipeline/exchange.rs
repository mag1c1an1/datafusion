// SPDX-License-Identifier: Apache-2.0
//! In-place range partition followed by two asynchronous spill sinks.
//! All three futures are polled together. Blocking workers never wait on
//! channels, so a single blocking thread can run the entire graph.
use super::*;
use arrow_buffer::Buffer;
use tokio::sync::mpsc::{self, Receiver, Sender};

/// Audit facts at the barrier between sorting and result delivery.
#[derive(Debug)]
pub struct Exchange {
    /// Number of negative and nonnegative results in that order.
    pub rows: [usize; 2],
    /// Merge pass count for each partition.
    pub passes: [usize; 2],
    /// Capacity delegated under the node and query limits.
    pub grant: usize,
    /// Peak local charge before the first output poll.
    pub peak: usize,
    /// Number of input pages shared by both destinations.
    pub split_pages: usize,
}

async fn route<R: Read + Send + 'static>(
    mut input: R,
    mut remaining: usize,
    width: usize,
    heap: Heap,
    outputs: [Sender<Buffer>; 2],
) -> Result<usize> {
    let mut splits = 0;
    while remaining > 0 {
        let rows = width.min(remaining);
        let grant = heap.clone();
        let (reader, data, mid) = on_worker(move || {
            let mut page = grant.block(bytes(rows)?).map_err(exhausted)?;
            input.read_exact(page.as_mut())?;
            grant.check_open().map_err(exhausted)?;
            let values = page.words_mut();
            let n = project_values(values);
            let mut negative = 0;
            for i in 0..n {
                if values[i] < 0 {
                    values.swap(i, negative);
                    negative += 1;
                }
            }
            page.truncate(bytes(n)?);
            Ok((input, page.freeze(), bytes(negative)?))
        })
        .await?;
        input = reader;
        splits += usize::from(mid > 0 && mid < data.len());
        for (channel, start, end) in
            [(&outputs[0], 0, mid), (&outputs[1], mid, data.len())]
        {
            if start != end {
                channel
                    .send(data.slice_with_length(start, end - start))
                    .await
                    .map_err(|_| {
                        DataFusionError::Execution("exchange sink closed".into())
                    })?;
            }
        }
        remaining -= rows;
    }
    Ok(splits)
}

async fn drain(input: Receiver<Buffer>) -> Result<(File, usize)> {
    let file = on_worker(|| Ok(tempfile::tempfile()?)).await?;
    drain_to(input, file).await
}

async fn drain_to<W: Write + Send + 'static>(
    mut input: Receiver<Buffer>,
    mut file: W,
) -> Result<(W, usize)> {
    let mut rows = 0;
    while let Some(data) = input.recv().await {
        rows += data.len() / 8;
        file = on_worker(move || {
            file.write_all(&data)?;
            Ok(file)
        })
        .await?;
    }
    Ok((file, rows))
}

#[cfg(test)]
mod tests;

async fn sort_one(
    heap: Heap,
    mut file: File,
    rows: usize,
    width: usize,
) -> Result<(File, usize)> {
    on_worker(move || {
        file.rewind()?;
        if rows == 0 {
            return Ok((file, 0));
        }
        sort_runs(&heap, file, rows, width)
    })
    .await
}

/// SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w. Input is a host-owned
/// native i64 stream. Order within either range can change before sorting.
/// A single grant funds both phases. It covers one source page and two
/// destinations, each with one queued page and one write in flight.
pub async fn range_sort(
    run: Run,
    reader: impl Read + Send + 'static,
    rows: usize,
    page_rows: usize,
    disk_limit: usize,
) -> Result<(Exchange, SendableRecordBatchStream)> {
    validate(page_rows, rows)?;
    // Both unsorted partitions together occupy <= input bytes. One sort at
    // a time uses two additional generations of its own partition.
    let disk_bound = bytes(rows)?
        .checked_mul(3)
        .ok_or_else(|| exhausted(Denied::Size))?;
    if disk_bound > disk_limit {
        return Err(DataFusionError::ResourcesExhausted(
            "range file quota".into(),
        ));
    }
    let grant = if rows == 0 {
        0
    } else {
        bytes(page_rows)?
            .checked_mul(5)
            .ok_or_else(|| exhausted(Denied::Size))?
    };
    let mut guards = run.partition(&[grant]).map_err(exhausted)?;
    let worker = guards.pop().unwrap();
    let heap = worker.heap();
    let (tx0, rx0) = mpsc::channel(1);
    let (tx1, rx1) = mpsc::channel(1);
    let (split_pages, (negative, n), (positive, p)) = futures::try_join!(
        route(reader, rows, page_rows, heap.clone(), [tx0, tx1]),
        drain(rx0),
        drain(rx1)
    )?;
    let (left, a) = sort_one(heap.clone(), negative, n, page_rows).await?;
    let (right, b) = sort_one(heap.clone(), positive, p, page_rows).await?;
    let peak = heap.local_peak();
    debug_assert_eq!(heap.held(), 0);
    let output = pages(worker, left.chain(right), n + p, page_rows, false, "w");
    Ok((
        Exchange {
            rows: [n, p],
            passes: [a, b],
            grant,
            peak,
            split_pages,
        },
        output,
    ))
}
