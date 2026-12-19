// SPDX-License-Identifier: Apache-2.0
//! Cross a managed-to-native seam with an already full prototype budget.
//! Observe direct Arrow, DataFusion IPC and Parquet calls, not whole SQL plans.
use super::meter::{ObservedPool, Point};
use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array};
use arrow::compute::take;
use datafusion::common::{DataFusionError, Result, config::SpillCompression};
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{
    metrics::{ExecutionPlanMetricsSet, SpillMetrics},
    spill::SpillManager,
};
use futures::TryStreamExt;
use memory_lab::{
    budget::{Node, UNIT},
    repeat::repeat_x,
};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use serde_json::json;
use std::sync::Arc;

const ROWS: usize = 4096;
const SIZE: usize = 4 * (ROWS + 1) + 1024 * ROWS + ROWS / 2;
const PADDED: usize = SIZE.next_multiple_of(UNIT);

struct Phase {
    start: Point,
    held: usize,
}
impl Phase {
    fn begin(node: &Node) -> Self {
        let held = node.stats().held;
        Self {
            start: Point::start(),
            held,
        }
    }
    fn end(self, name: &str, node: &Node, file_bytes: u64) {
        let end = Point::read();
        let report = self.start.finish();
        let end_live = end.json()["rust_live"].as_i64().unwrap();
        let delta = end_live - self.start.json()["rust_live"].as_i64().unwrap();
        assert_eq!(report["pool_peak"], 0);
        let stats = node.stats();
        assert!(stats.peak <= PADDED);
        println!(
            "{}",
            json!({"stage":name,"held_in":self.held,"held_out":stats.held,
            "rust_peak_delta":report["rust_peak_delta"],"rust_end_delta":delta,
            "pool_peak":report["pool_peak"],"file_bytes":file_bytes})
        );
    }
}

pub(super) async fn run() -> Result<()> {
    let counts = Int64Array::from_iter_values((0..ROWS as i64).map(|i| 1024 + i % 2));
    let (node, runs) = Node::start(PADDED, &[PADDED - 1, PADDED]);
    let p = Phase::begin(&node);
    let no = repeat_x(&runs[0].heap(), &counts);
    p.end("deny", &node, 0);
    assert!(matches!(no, Err(DataFusionError::ResourcesExhausted(_))));
    assert_eq!(node.stats().admitted, 0);

    let p = Phase::begin(&node);
    let array = repeat_x(&runs[1].heap(), &counts)?;
    p.end("slab", &node, 0);
    assert_eq!((node.stats().admitted, node.stats().held), (1, PADDED));
    let batch = RecordBatch::try_from_iter([("s", Arc::new(array) as ArrayRef)])?;
    drop(runs);
    let p = Phase::begin(&node);
    let alias = batch.slice(3, 1);
    p.end("slice", &node, 0);
    assert_eq!(alias.column(0).as_string::<i32>().value(0).len(), 1025);
    let indices = UInt32Array::from_iter_values((0..ROWS as u32).rev());
    let p = Phase::begin(&node);
    let reversed = take(batch.column(0), &indices, None)?;
    p.end("take", &node, 0);
    assert!(
        reversed.as_string::<i32>().iter().eq(batch
            .column(0)
            .as_string::<i32>()
            .iter()
            .rev())
    );
    drop(reversed);

    let pool: Arc<dyn MemoryPool> = Arc::new(ObservedPool(GreedyMemoryPool::new(1)));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .build_arc()?;
    for (write, read, codec) in [
        ("ipc_write", "ipc_read", SpillCompression::Uncompressed),
        ("lz4_write", "lz4_read", SpillCompression::Lz4Frame),
        ("zstd_write", "zstd_read", SpillCompression::Zstd),
    ] {
        let metrics = SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        let spill = SpillManager::new(runtime.clone(), metrics, batch.schema())
            .with_compression_type(codec);
        let p = Phase::begin(&node);
        let file = spill
            .spill_record_batch_and_finish(std::slice::from_ref(&batch), "probe")?
            .unwrap();
        let size = runtime.disk_manager.used_disk_space();
        p.end(write, &node, size);
        assert!(size > 0);
        let p = Phase::begin(&node);
        let decoded: Vec<_> = spill
            .read_spill_as_stream_unbuffered(file, Some(1))?
            .try_collect()
            .await?;
        p.end(read, &node, size);
        assert_eq!(decoded.as_slice(), std::slice::from_ref(&batch));
        assert_eq!(runtime.disk_manager.used_disk_space(), 0);
    }
    for (write, read, dict) in [
        ("plain_write", "plain_read", false),
        ("dict_write", "dict_read", true),
    ] {
        let file = tempfile::tempfile()?;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(dict)
            .build();
        let p = Phase::begin(&node);
        let mut writer =
            ArrowWriter::try_new(file.try_clone()?, batch.schema(), Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
        let size = file.metadata()?.len();
        p.end(write, &node, size);
        let p = Phase::begin(&node);
        let decoded = ParquetRecordBatchReaderBuilder::try_new(file)?
            .with_batch_size(ROWS)
            .build()?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        p.end(read, &node, size);
        assert_eq!(decoded.as_slice(), std::slice::from_ref(&batch));
    }
    drop(batch);
    assert_eq!(node.stats().held, PADDED);
    drop(alias);
    assert_eq!((node.stats().held, pool.reserved()), (0, 0));
    Ok(())
}
