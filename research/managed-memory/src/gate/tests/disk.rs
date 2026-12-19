// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::sync::mpsc;
use std::time::Duration;

struct LeftCase {
    compiled: ManagedPlan,
    schema: arrow::datatypes::SchemaRef,
    expected: Vec<(i64, Option<i64>)>,
}

async fn left_case() -> Result<LeftCase> {
    let input = left_input();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    let schema = native.schema();
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    Ok(LeftCase {
        compiled,
        schema,
        expected,
    })
}

async fn wait_charges(node: &Arc<NodeMemoryManager>, expected: (usize, usize)) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while (node.charged(), node.reserved()) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("charges did not reach {expected:?}"));
}

fn sliced_input(values: &[i64], slices: &[(usize, usize)]) -> Arc<[RecordBatch]> {
    let array = Int64Array::from(values.to_vec());
    slices
        .iter()
        .map(|&(start, len)| {
            RecordBatch::try_new(
                Arc::new(schema("v")),
                vec![Arc::new(array.slice(start, len))],
            )
            .unwrap()
        })
        .collect::<Vec<_>>()
        .into()
}

fn assert_zero_io(stats: &DiskStats) {
    assert_eq!(
        (
            stats.files(),
            stats.writes(),
            stats.reads(),
            stats.bytes_written(),
            stats.bytes_read()
        ),
        (0, 0, 0, 0, 0)
    );
}

#[tokio::test]
async fn disk_join_replays_seeded_matches_through_stream() -> Result<()> {
    let LeftCase {
        compiled,
        schema,
        expected,
    } = left_case().await?;
    assert_eq!(expected.len(), 23);
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    assert_eq!(stream.schema(), schema);
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(stats.files(), 1);
    assert_eq!(stats.bytes_written(), 80);
    assert_eq!(stats.writes(), 4);
    assert_eq!(stats.bytes_read(), 800);
    assert_eq!(stats.reads(), 40);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_minimum_layout_accepts_32_and_refuses_63_before_file_work()
-> Result<()> {
    let LeftCase {
        compiled, expected, ..
    } = left_case().await?;

    // Exact 64 = 24 scratch bytes + 40 output-slab bytes for a two-row page.
    let (session, node) = managed_session(64, 64);
    let (stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 4, 80)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (40, 800));
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    // One byte less is refused during first-poll admission, before any file.
    let (session, node) = managed_session(63, 63);
    let (mut stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    let error = stream.next().await.unwrap().unwrap_err();
    assert!(matches!(
        error.find_root(),
        DataFusionError::ResourcesExhausted(_)
    ));
    assert!(stream.next().await.is_none());
    assert_zero_io(&stats);
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    // Minimum layout: 8 scratch bytes + 24 output-slab bytes for one row.
    let (session, node) = managed_session(32, 32);
    let (stream, stats) = compiled.execute_disk_join(&session, 24, 8, 80)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 10, 80)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (100, 800));
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_rejects_bad_scratch_page_and_disk_before_file_work() -> Result<()> {
    let LeftCase { compiled, .. } = left_case().await?;
    for (page, io, disk, exhausted) in [
        (40, 0, 80, false),
        (40, 7, 80, false),
        (40, 12, 80, false),
        (8, 24, 80, true),
        (40, 24, 79, true),
    ] {
        let (session, node) = managed_session(1024, 1024);
        let (mut stream, stats) = compiled.execute_disk_join(&session, page, io, disk)?;
        let error = stream.next().await.unwrap().unwrap_err();
        let root = error.find_root();
        if exhausted {
            assert!(
                matches!(root, DataFusionError::ResourcesExhausted(_)),
                "{page}/{io}/{disk}: {root}"
            );
        } else {
            assert!(
                matches!(root, DataFusionError::Execution(_)),
                "{page}/{io}/{disk}: {root}"
            );
        }
        assert!(stream.next().await.is_none());
        assert_eq!(
            (
                stats.files(),
                stats.writes(),
                stats.reads(),
                stats.bytes_written(),
                stats.bytes_read()
            ),
            (0, 0, 0, 0, 0)
        );
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn disk_join_retains_all_pages_including_last_match_and_releases() -> Result<()> {
    let LeftCase {
        compiled, expected, ..
    } = left_case().await?;
    assert_eq!(expected.len(), 23);

    // 12 pages of capacity two: 24 scratch + 12 * 40 output bytes.
    let total = 24 + 12 * 40;
    let (session, node) = managed_session(total, total);
    let (mut stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    let mut batches = Vec::new();
    while let Some(next) = stream.next().await {
        batches.push(next?);
    }
    assert_eq!(batches.len(), 12);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 23);
    let last = batches.last().unwrap();
    assert_eq!(last.num_rows(), 1);
    let left = last.column(0).as_primitive::<Int64Type>();
    let right = last.column(1).as_primitive::<Int64Type>();
    assert_eq!((left.value(0), right.iter().next().unwrap()), (41, Some(1)));
    assert_eq!(pairs_stream(batches.clone()).await?, expected);
    // EOF released the scratch workspace; the twelve retained slabs remain.
    assert_eq!((node.reserved(), node.charged()), (12 * 40, 12 * 40));
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    assert_eq!((stats.files(), stats.bytes_read()), (1, 800));
    Ok(())
}

#[tokio::test]
async fn disk_join_one_byte_pin_survives_stream_drop() -> Result<()> {
    let LeftCase { compiled, .. } = left_case().await?;
    let (session, node) = managed_session(64, 64);
    let (mut stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    let batch = stream.next().await.unwrap()?;
    let pin = batch
        .column(1)
        .nulls()
        .unwrap()
        .buffer()
        .slice_with_length(0, 1);
    assert_eq!(pin.as_ref().len(), 1);
    drop(batch);
    drop(stream);
    assert_eq!((stats.files(), stats.writes()), (1, 4));
    assert_eq!((node.reserved(), node.charged()), (40, 40));
    drop(pin);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_is_lazy_when_unpolled_and_empty_input_has_no_work() -> Result<()> {
    let input = left_input();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    assert!(matches!(
        compiled.execute_disk_join(&ctx, 40, 24, 80),
        Err(DataFusionError::NotImplemented(_))
    ));
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    assert_zero_io(&stats);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    assert_zero_io(&stats);
    assert_eq!((node.reserved(), node.charged()), (0, 0));

    let empty = RecordBatch::try_new(
        Arc::new(schema("v")),
        vec![Arc::new(Int64Array::from(Vec::<i64>::new()))],
    )?;
    let empty_input: Arc<[RecordBatch]> = Arc::from([empty]);
    let empty_ctx = context(&empty_input)?;
    let empty_native = plan(&empty_ctx, LEFT).await?;
    let empty_compiled = ManagedPlan::compile(empty_native.as_ref(), empty_input)?;
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = empty_compiled.execute_disk_join(&session, 40, 24, 0)?;
    assert!(pairs(stream).await?.is_empty());
    assert_zero_io(&stats);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_wraps_addition_like_native_sql() -> Result<()> {
    let values = [i64::MIN, i64::MIN + 42, i64::MAX, 1, 41, 41, 0];
    let input: Arc<[RecordBatch]> = [RecordBatch::try_new(
        Arc::new(schema("v")),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )?]
    .into();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 8);
    assert!(expected.contains(&(i64::MIN, Some(i64::MIN + 42))));
    assert!(expected.contains(&(i64::MAX, None)));
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = compiled.execute_disk_join(&session, 40, 24, 56)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 3, 56)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (21, 392));
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_retained_short_budget_is_terminal_and_keeps_prior_charges()
-> Result<()> {
    let LeftCase { compiled, .. } = left_case().await?;
    // One byte below the scratch plus twelve output slabs.
    let total = 24 + 12 * 40 - 1;
    let (session, node) = managed_session(total, total);
    let (mut stream, stats) = compiled.execute_disk_join(&session, 40, 24, 80)?;
    let mut batches = Vec::new();
    loop {
        match stream.next().await {
            Some(Ok(batch)) => batches.push(batch),
            Some(Err(error)) => {
                assert!(matches!(
                    error.find_root(),
                    DataFusionError::ResourcesExhausted(_)
                ));
                break;
            }
            None => panic!("expected terminal refusal before EOF"),
        }
    }
    assert_eq!(batches.len(), 11);
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 22);
    assert!(stream.next().await.is_none());
    assert_eq!(stats.files(), 1);
    // Error released the scratch workspace; eleven retained slabs stay charged.
    assert_eq!((node.reserved(), node.charged()), (11 * 40, 11 * 40));
    drop(stream);
    assert_eq!((node.reserved(), node.charged()), (11 * 40, 11 * 40));
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_seeded_reuses_one_scan_per_tile() -> Result<()> {
    let LeftCase {
        compiled,
        schema,
        expected,
    } = left_case().await?;
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = compiled.execute_tiled_disk_join(&session, 40, 16, 80, 1)?;
    assert_eq!(stream.schema(), schema);
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(stats.files(), 1);
    assert_eq!(stats.bytes_written(), 80);
    assert_eq!(stats.writes(), 5);
    assert_eq!(stats.bytes_read(), 160);
    assert_eq!(stats.reads(), 10);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_zero_budget_keeps_row_replay() -> Result<()> {
    let LeftCase {
        compiled, expected, ..
    } = left_case().await?;
    let (session, node) = managed_session(1024, 1024);
    let (stream, stats) = compiled.execute_tiled_disk_join(&session, 40, 24, 80, 0)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 4, 80)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (40, 800));
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_admission_includes_bitmap_and_partial_tile_floor() -> Result<()>
{
    let LeftCase {
        compiled, expected, ..
    } = left_case().await?;
    // (page, io, match_bytes, floor = io + match + 40, reads, bytes_read)
    for (page, io, m, floor, reads, read_bytes) in
        [(40, 16, 1, 57, 10, 160), (40, 8, 16, 64, 10, 80)]
    {
        let short = floor - 1;
        let (session, node) = managed_session(short, short);
        let (mut stream, stats) =
            compiled.execute_tiled_disk_join(&session, page, io, 80, m)?;
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert!(stream.next().await.is_none());
        assert_eq!(
            (
                stats.files(),
                stats.writes(),
                stats.reads(),
                stats.bytes_written(),
                stats.bytes_read()
            ),
            (0, 0, 0, 0, 0)
        );
        assert_eq!((node.reserved(), node.charged()), (0, 0));

        let (session, node) = managed_session(floor, floor);
        let (stream, stats) =
            compiled.execute_tiled_disk_join(&session, page, io, 80, m)?;
        assert_eq!(pairs(stream).await?, expected);
        assert_eq!((stats.reads(), stats.bytes_read()), (reads, read_bytes));
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_rejects_layout_overflow_before_file_work() -> Result<()> {
    let input = left_input();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    let tile_overflow = usize::MAX / 8 + 1;
    for (io, m) in [(8, tile_overflow), (usize::MAX - 7, 16)] {
        let (session, node) = managed_session(1024, 1024);
        let (mut stream, stats) =
            compiled.execute_tiled_disk_join(&session, 40, io, 80, m)?;
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(matches!(
            error.find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        assert!(stream.next().await.is_none());
        assert_eq!(
            (
                stats.files(),
                stats.writes(),
                stats.reads(),
                stats.bytes_written(),
                stats.bytes_read()
            ),
            (0, 0, 0, 0, 0)
        );
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_full_layouts_amortize_scans_across_batches() -> Result<()> {
    let mut values = Vec::with_capacity(256);
    for i in 0..21i64 {
        values.push(100 + i);
        values.push(42 - (100 + i));
    }
    values.push(21);
    values.extend(1000..1213);
    assert_eq!(values.len(), 256);
    let array = Int64Array::from(values);
    let input: Arc<[RecordBatch]> = (0..4)
        .map(|i| {
            RecordBatch::try_new(
                Arc::new(schema("v")),
                vec![Arc::new(array.slice(i * 64, 64))],
            )
            .unwrap()
        })
        .collect::<Vec<_>>()
        .into();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 256);
    assert_eq!(expected.iter().filter(|(_, y)| y.is_none()).count(), 213);
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    for (page, m, scans, pages, rows) in [(40, 16, 2, 128, 2), (24, 32, 1, 256, 1)] {
        let (session, node) = managed_session(64, 64);
        let (mut stream, stats) =
            compiled.execute_tiled_disk_join(&session, page, 8, 2048, m)?;
        let mut got = Vec::new();
        let mut page_count = 0;
        let mut nulls = 0;
        while let Some(next) = stream.next().await {
            let batch = next?;
            page_count += 1;
            assert_eq!(batch.num_rows(), rows);
            let a = batch.column(0).as_primitive::<Int64Type>();
            let b = batch.column(1).as_primitive::<Int64Type>();
            for (x, y) in a.iter().zip(b) {
                if y.is_none() {
                    nulls += 1;
                }
                got.push((x.unwrap(), y));
            }
        }
        got.sort_unstable();
        assert_eq!(got, expected);
        assert_eq!((page_count, nulls), (pages, 213));
        assert_eq!(
            (stats.files(), stats.writes(), stats.bytes_written()),
            (1, 256, 2048)
        );
        assert_eq!(
            (stats.reads(), stats.bytes_read()),
            (scans * 256, scans * 2048)
        );
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_retains_all_match_pages_and_fails_terminal_when_short()
-> Result<()> {
    let input: Arc<[RecordBatch]> = [RecordBatch::try_new(
        Arc::new(schema("v")),
        vec![Arc::new(Int64Array::from(vec![41, 1, 1]))],
    )?]
    .into();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 4);
    assert!(expected.iter().all(|(_, y)| y.is_some()));
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    // Workspace 8+1=9, page 24 gives one-row slabs of 24 bytes.
    let (session, node) = managed_session(105, 105);
    let (mut stream, stats) = compiled.execute_tiled_disk_join(&session, 24, 8, 24, 1)?;
    let mut batches = Vec::new();
    while let Some(next) = stream.next().await {
        batches.push(next?);
    }
    assert_eq!(batches.len(), 4);
    assert!(
        batches
            .iter()
            .all(|b| b.num_rows() == 1 && b.column(1).null_count() == 0)
    );
    assert_eq!(pairs_stream(batches.clone()).await?, expected);
    assert_eq!((node.reserved(), node.charged()), (96, 96));
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    assert_eq!(
        (stats.files(), stats.reads(), stats.bytes_read()),
        (1, 3, 24)
    );

    let (session, node) = managed_session(104, 104);
    let (mut stream, _) = compiled.execute_tiled_disk_join(&session, 24, 8, 24, 1)?;
    let mut batches = Vec::new();
    loop {
        match stream.next().await {
            Some(Ok(batch)) => batches.push(batch),
            Some(Err(error)) => {
                assert!(matches!(
                    error.find_root(),
                    DataFusionError::ResourcesExhausted(_)
                ));
                break;
            }
            None => panic!("expected terminal refusal before EOF"),
        }
    }
    assert_eq!(batches.len(), 3);
    assert!(stream.next().await.is_none());
    assert_eq!((node.reserved(), node.charged()), (72, 72));
    drop(stream);
    assert_eq!((node.reserved(), node.charged()), (72, 72));
    drop(batches);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_pin_survives_stream_drop() -> Result<()> {
    let LeftCase { compiled, .. } = left_case().await?;
    let (session, node) = managed_session(57, 57);
    let (mut stream, stats) =
        compiled.execute_tiled_disk_join(&session, 40, 16, 80, 1)?;
    let batch = stream.next().await.unwrap()?;
    let pin = batch
        .column(1)
        .nulls()
        .unwrap()
        .buffer()
        .slice_with_length(0, 1);
    assert_eq!(pin.as_ref().len(), 1);
    drop(batch);
    drop(stream);
    assert_eq!((stats.files(), stats.writes()), (1, 5));
    assert_eq!((node.reserved(), node.charged()), (40, 40));
    drop(pin);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn tiled_disk_join_wraps_addition_like_native_sql() -> Result<()> {
    let values = [i64::MIN, i64::MIN + 42, i64::MAX, 1, 41, 41, 0];
    let input: Arc<[RecordBatch]> = [RecordBatch::try_new(
        Arc::new(schema("v")),
        vec![Arc::new(Int64Array::from(values.to_vec()))],
    )?]
    .into();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    let (session, node) = managed_session(56, 56);
    let (stream, stats) = compiled.execute_tiled_disk_join(&session, 40, 8, 56, 1)?;
    assert_eq!(pairs(stream).await?, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 7, 56)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (7, 56));
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_drop_cancels_future_read_chunks() -> Result<()> {
    let input: Arc<[RecordBatch]> = [RecordBatch::try_new(
        Arc::new(schema("v")),
        vec![Arc::new(Int64Array::from(vec![0i64; 10]))],
    )?]
    .into();
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    for (match_bytes, workspace, floor) in [(0, 8, 48), (16, 24, 64)] {
        let (session, node) = managed_session(floor, floor);
        let (mut stream, stats) =
            compiled.execute_tiled_disk_join(&session, 40, 8, 80, match_bytes)?;
        let (entered, ready) = tokio::sync::oneshot::channel();
        let (release, blocked) = mpsc::channel();
        stats.arm_read_hook(move |_| {
            entered.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
        });
        let mut tasks = datafusion::common::runtime::JoinSet::new();
        let task = tasks.spawn(async move { stream.next().await });
        tokio::time::timeout(Duration::from_secs(5), ready)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((node.reserved(), node.charged()), (floor, workspace));
        task.abort();
        assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
        assert_eq!((node.reserved(), node.charged()), (workspace, workspace));
        release.send(()).unwrap();
        wait_charges(&node, (0, 0)).await;
        assert_eq!(stats.files(), 1);
        assert_eq!((stats.writes(), stats.bytes_written()), (10, 80));
        assert_eq!((stats.reads(), stats.bytes_read()), (1, 8));
    }
    Ok(())
}

#[tokio::test]
async fn disk_join_short_read_is_terminal_and_keeps_first_slab() -> Result<()> {
    let LeftCase { compiled, .. } = left_case().await?;
    let (session, node) = managed_session(1024, 1024);
    let (mut stream, stats) = compiled.execute_tiled_disk_join(&session, 40, 8, 80, 1)?;
    let first = stream.next().await.unwrap()?;
    stats.arm_read_hook(|file| file.set_len(0).unwrap());
    let mut extra = 0;
    let error = loop {
        match stream.next().await {
            Some(Ok(batch)) => {
                extra += 1;
                drop(batch);
            }
            Some(Err(error)) => break error,
            None => panic!("expected terminal short read"),
        }
    };
    assert_eq!(extra, 1);
    assert!(matches!(error.find_root(), DataFusionError::IoError(_)));
    assert!(stream.next().await.is_none());
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 10, 80)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (1, 8));
    assert_eq!((node.reserved(), node.charged()), (40, 40));
    let left = first.column(0).as_primitive::<Int64Type>();
    let right = first.column(1).as_primitive::<Int64Type>();
    assert_eq!(left.len(), 2);
    assert!(
        left.iter()
            .zip(right)
            .all(|(x, y)| x == Some(41) && y == Some(1))
    );
    drop(first);
    assert_eq!((node.reserved(), node.charged()), (0, 0));
    drop(stream);
    Ok(())
}

#[tokio::test]
async fn protected_floor_resists_idle_reclaim() -> Result<()> {
    let LeftCase { compiled: left, .. } = left_case().await?;
    let wide_input = wide_input();
    let wide_ctx = context(&wide_input)?;
    let wide_native = plan(&wide_ctx, WIDE).await?;
    let wide = ManagedPlan::compile(wide_native.as_ref(), wide_input)?;
    for (cap, allowed) in [(2064 + 63, false), (2064 + 64, true)] {
        let node = Arc::new(NodeMemoryManager::new(
            Arc::new(GreedyMemoryPool::new(cap)),
            Arc::new(GlobalBackend),
        ));
        let first_session = session_on(&node, 64);
        let second_session = session_on(&node, 2064);
        let (mut first, _) =
            left.execute_tiled_disk_join(&first_session, 40, 8, 80, 16)?;
        drop(first.next().await.unwrap()?);
        assert_eq!((node.reserved(), node.charged()), (64, 24));

        let mut second = wide.execute(&second_session, 2064)?;
        if allowed {
            assert_eq!(second.next().await.unwrap()?.num_rows(), 2);
            drop(second);
            assert_eq!((node.reserved(), node.charged()), (64, 24));
        } else {
            let error = second.next().await.unwrap().unwrap_err();
            assert!(matches!(
                error.find_root(),
                DataFusionError::ResourcesExhausted(_)
            ));
            assert!(second.next().await.is_none());
            assert_eq!((node.reserved(), node.charged()), (64, 24));
        }

        assert_eq!(first.next().await.unwrap()?.num_rows(), 2);
        drop(first);
        assert_eq!((node.reserved(), node.charged()), (0, 0));
        let second = wide.execute(&second_session, 2064)?;
        assert_eq!(all_wide(second).await?.len(), 8);
        assert_eq!((node.reserved(), node.charged()), (0, 0));
    }
    Ok(())
}

#[tokio::test]
async fn disk_join_cancellation_keeps_pinned_and_unpublished_slabs_charged() -> Result<()>
{
    let input = sliced_input(&[21; 9], &[(0, 9)]);
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    let (session, node) = managed_session(104, 104);
    let (mut stream, stats) = compiled.execute_disk_join(&session, 40, 24, 72)?;
    let batch = stream.next().await.unwrap()?;
    assert_eq!(batch.num_rows(), 2);
    let pin = batch
        .column(1)
        .nulls()
        .unwrap()
        .buffer()
        .slice_with_length(0, 1);
    assert_eq!(pin.as_ref(), &[0b11]);
    drop(batch);
    assert_eq!((node.charged(), node.reserved()), (64, 64));

    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = mpsc::channel();
    stats.arm_read_hook(move |_| {
        entered.send(()).unwrap();
        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
    });
    let mut tasks = datafusion::common::runtime::JoinSet::new();
    let task = tasks.spawn(async move { stream.next().await });
    tokio::time::timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((node.charged(), node.reserved()), (104, 104));
    assert_eq!((stats.reads(), stats.bytes_read()), (1, 24));
    task.abort();
    assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
    assert_eq!((node.charged(), node.reserved()), (104, 104));

    release.send(()).unwrap();
    wait_charges(&node, (40, 40)).await;
    assert_eq!(pin.as_ref(), &[0b11]);
    assert_eq!((stats.reads(), stats.bytes_read()), (2, 48));
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 3, 72)
    );
    drop(pin);
    assert_eq!((node.charged(), node.reserved()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn disk_join_validity_word_boundary_and_partial_last_page() -> Result<()> {
    let mut values = vec![21i64; 65];
    values.extend([90, 90]);
    let input = sliced_input(
        &values,
        &[(0, 0), (0, 17), (17, 0), (17, 31), (48, 0), (48, 19)],
    );
    let ctx = context(&input)?;
    let native = plan(&ctx, LEFT).await?;
    let expected = pairs(execute_stream(native.clone(), ctx.task_ctx())?).await?;
    assert_eq!(expected.len(), 4227);
    assert_eq!(expected.iter().filter(|(_, rhs)| rhs.is_none()).count(), 2);
    let compiled = ManagedPlan::compile(native.as_ref(), input)?;
    let (session, node) = managed_session(1088, 1088);
    let (mut stream, stats) =
        compiled.execute_tiled_disk_join(&session, 1056, 24, 536, 8)?;
    let mut got = Vec::new();
    let mut batches = 0;
    loop {
        let Some(next) = stream.next().await else {
            assert_eq!((node.charged(), node.reserved()), (0, 0));
            break;
        };
        let batch = next?;
        let batch_index = batches;
        batches += 1;
        assert_eq!((node.charged(), node.reserved()), (1088, 1088));
        if batch_index < 65 {
            assert_eq!(batch.num_rows(), 65);
            let left = batch.column(0).as_primitive::<Int64Type>();
            let right = batch.column(1).as_primitive::<Int64Type>();
            assert_eq!(batch.column(1).null_count(), 0);
            assert!(left.iter().all(|value| value == Some(21)));
            assert!(right.iter().all(|value| value == Some(21)));
            let valid = batch.column(1).nulls().unwrap();
            assert!(valid.is_valid(63) && valid.is_valid(64));
            let bits = valid.buffer().as_slice();
            assert_eq!(bits.len(), 16);
            assert_eq!(&bits[..8], &[0xff; 8]);
            assert_eq!(&bits[8..], &[1, 0, 0, 0, 0, 0, 0, 0]);
        } else {
            assert_eq!(batch_index, 65);
            assert_eq!(batch.num_rows(), 2);
            let left = batch.column(0).as_primitive::<Int64Type>();
            assert_eq!(left.iter().collect::<Vec<_>>(), vec![Some(90), Some(90)]);
            assert_eq!(batch.column(1).null_count(), 2);
            assert!(batch.column(1).is_null(0) && batch.column(1).is_null(1));
            let bits = batch.column(1).nulls().unwrap().buffer().as_slice();
            assert_eq!(bits.len(), 16);
            assert!(bits.iter().all(|&byte| byte == 0));
        }
        let left = batch.column(0).as_primitive::<Int64Type>();
        let right = batch.column(1).as_primitive::<Int64Type>();
        got.extend(left.iter().zip(right).map(|(x, y)| (x.unwrap(), y)));
        drop(batch);
        assert_eq!((node.charged(), node.reserved()), (32, 1088));
    }
    assert_eq!(batches, 66);
    got.sort_unstable();
    assert_eq!(got, expected);
    assert_eq!(
        (stats.files(), stats.writes(), stats.bytes_written()),
        (1, 23, 536)
    );
    assert_eq!((stats.reads(), stats.bytes_read()), (46, 1072));
    assert_eq!((node.charged(), node.reserved()), (0, 0));
    Ok(())
}
