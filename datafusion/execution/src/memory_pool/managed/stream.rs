// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Root-execution lifetime for a query's managed memory.
//!
//! [`QueryMemoryExecution`] ties a [`QueryMemoryContext`] to the output streams
//! of one top-level execution. The guard is shared by all partitions; the query
//! retires when the last partition finishes, when any partition fails, or when
//! the guard itself is dropped. Retiring never uncharges allocations that are
//! already live: they stay charged until their owners free them, while new
//! allocations are refused.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::Result;
use futures::Stream;

use super::ledger::QueryMemoryContext;
use crate::stream::{RecordBatchStream, SendableRecordBatchStream};

/// Retires a query's managed memory when its root execution finishes.
///
/// Create one guard per top-level execution and let it wrap every partition
/// stream that execution returns. The partitions share the guard:
///
/// * the query retires when the last partition reports end-of-stream or is
///   dropped, returning idle capacity immediately;
/// * any partition that returns an error retires the query immediately, even
///   if sibling partitions are still running;
/// * an empty partition list retires the query immediately.
///
/// Live allocations are never uncharged by retirement. They remain charged
/// until their owners free them, so dropping an output stream cannot make room
/// for work that still uses the same blocks. New allocations, however, are
/// refused as soon as the query is retiring.
///
/// The guard is for the root of a high-level execution only. Do not wrap the
/// physical-plan execution helpers or individual operator streams: scalar
/// subqueries use those helpers with the root query's budget, so retiring at
/// an inner end-of-stream would reject allocations the rest of the query needs.
///
/// # Public Only for Internal Use:
///
/// This is not a public API and is for internal use only; see [API policy] for details.
///
/// [API policy]: https://datafusion.apache.org/contributor-guide/api-health.html#internal-public-apis
#[doc(hidden)]
#[derive(Debug)]
pub struct QueryMemoryExecution {
    query: Arc<QueryMemoryContext>,
}

impl QueryMemoryExecution {
    /// Creates a guard that retires `query` when it is dropped.
    ///
    /// A root execution should create at most one guard for the query, because
    /// dropping any guard retires the query for every other user of that
    /// [`QueryMemoryContext`].
    #[doc(hidden)]
    pub fn new(query: Arc<QueryMemoryContext>) -> Self {
        Self { query }
    }

    /// Wraps one output stream, retiring the query when the stream ends.
    ///
    /// The returned stream records the schema of `stream`. On end-of-stream or
    /// an error it releases the inner stream and this guard reference
    /// immediately instead of waiting for the wrapper to be dropped; after an
    /// error it reports end-of-stream on subsequent polls.
    #[doc(hidden)]
    pub fn wrap_stream(
        self,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        Self::wrap_partition(Arc::new(self), stream)
    }

    /// Wraps every output partition, sharing one guard between them.
    ///
    /// The query retires when the last partition ends or is dropped. Any
    /// partition that returns an error retires the query immediately and
    /// releases only its own inner stream; the remaining partitions observe
    /// the retirement when they next try to grow. An empty `streams` retires
    /// the query immediately.
    #[doc(hidden)]
    pub fn wrap_streams(
        self,
        streams: Vec<SendableRecordBatchStream>,
    ) -> Vec<SendableRecordBatchStream> {
        let execution = Arc::new(self);
        streams
            .into_iter()
            .map(|stream| Self::wrap_partition(Arc::clone(&execution), stream))
            .collect()
    }

    fn wrap_partition(
        execution: Arc<Self>,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        let schema = stream.schema();
        Box::pin(QueryMemoryStream {
            execution: Some(execution),
            inner: Some(stream),
            schema,
        })
    }
}

impl Drop for QueryMemoryExecution {
    fn drop(&mut self) {
        self.query.retire();
    }
}

/// Output stream of one partition watched by a [`QueryMemoryExecution`].
///
/// Field order matters: on cancellation the guard is dropped before the inner
/// stream, so the last partition retires the query while its allocations are
/// still charged. The inner stream then frees those allocations, and each
/// uncharge returns capacity immediately because the query is retiring.
struct QueryMemoryStream {
    /// Last reference retires the query; must drop before `inner`.
    execution: Option<Arc<QueryMemoryExecution>>,
    /// Released on end-of-stream, error, or cancellation.
    inner: Option<SendableRecordBatchStream>,
    schema: SchemaRef,
}

impl Stream for QueryMemoryStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        let poll = inner.as_mut().poll_next(cx);
        match poll {
            Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Poll::Ready(Some(Err(error))) => {
                // A failing partition ends the whole root execution. Retire
                // first so the stream's live allocations cannot be reclaimed
                // before they are freed below.
                if let Some(execution) = this.execution.take() {
                    execution.query.retire();
                    drop(execution);
                }
                this.inner = None;
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                // Dropping the guard may retire the query; do it before
                // releasing the inner stream so live charges outlive it.
                this.execution = None;
                this.inner = None;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl RecordBatchStream for QueryMemoryStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};

    use arrow::datatypes::{Schema, SchemaRef};
    use arrow::record_batch::RecordBatch;
    use datafusion_common::managed_memory::{GlobalBackend, ManagedVec};
    use datafusion_common::{DataFusionError, Result};
    use futures::Stream;

    use super::QueryMemoryExecution;
    use crate::memory_pool::GreedyMemoryPool;
    use crate::memory_pool::managed::{NodeMemoryManager, QueryMemoryContext};
    use crate::stream::{RecordBatchStream, SendableRecordBatchStream};

    /// Test stream with controllable results and an optional live allocation.
    struct TestStream {
        schema: SchemaRef,
        items: VecDeque<Result<RecordBatch>>,
        _allocation: Option<ManagedVec<u8>>,
    }

    impl Stream for TestStream {
        type Item = Result<RecordBatch>;

        fn poll_next(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.get_mut().items.pop_front())
        }
    }

    impl RecordBatchStream for TestStream {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    fn test_stream(
        items: Vec<Result<RecordBatch>>,
        allocation: Option<ManagedVec<u8>>,
    ) -> SendableRecordBatchStream {
        Box::pin(TestStream {
            schema: Arc::new(Schema::empty()),
            items: items.into(),
            _allocation: allocation,
        })
    }

    fn poll(stream: &mut SendableRecordBatchStream) -> Poll<Option<Result<RecordBatch>>> {
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        stream.as_mut().poll_next(&mut cx)
    }

    fn node_and_query() -> (NodeMemoryManager, Arc<QueryMemoryContext>) {
        let node = NodeMemoryManager::new(
            Arc::new(GreedyMemoryPool::new(1 << 20)),
            Arc::new(GlobalBackend),
        );
        let query = Arc::new(node.register_query(1 << 20));
        (node, query)
    }

    #[test]
    fn last_partition_retires_only_after_all_streams_finish() {
        let (node, query) = node_and_query();
        let lease = query.new_lease(0);

        let mut first = ManagedVec::<u8>::new_in(lease.allocator());
        first.try_reserve_exact(64).unwrap();
        let mut second = ManagedVec::<u8>::new_in(lease.allocator());
        second.try_reserve_exact(64).unwrap();
        assert_eq!((node.charged(), node.reserved()), (128, 128));

        let mut streams =
            QueryMemoryExecution::new(Arc::clone(&query)).wrap_streams(vec![
                test_stream(Vec::new(), Some(first)),
                test_stream(Vec::new(), Some(second)),
            ]);

        assert!(matches!(poll(&mut streams[0]), Poll::Ready(None)));
        // One partition is gone, but the query still admits allocations.
        assert_eq!(node.charged(), 64);
        let mut probe = ManagedVec::<u8>::new_in(lease.allocator());
        probe.try_reserve_exact(16).unwrap();
        drop(probe);

        assert!(matches!(poll(&mut streams[1]), Poll::Ready(None)));
        assert_eq!((node.charged(), node.reserved()), (0, 0));

        let mut denied = ManagedVec::<u8>::new_in(lease.allocator());
        let error = denied.try_reserve_exact(1).unwrap_err();
        assert!(error.to_string().contains("is retiring"), "{error}");
    }

    #[test]
    fn stream_error_retires_query_and_releases_inner_stream() {
        let (node, query) = node_and_query();
        let lease = query.new_lease(0);
        let mut allocation = ManagedVec::<u8>::new_in(lease.allocator());
        allocation.try_reserve_exact(64).unwrap();

        let mut stream =
            QueryMemoryExecution::new(Arc::clone(&query)).wrap_stream(test_stream(
                vec![Err(DataFusionError::ResourcesExhausted("boom".into()))],
                Some(allocation),
            ));

        assert!(matches!(poll(&mut stream), Poll::Ready(Some(Err(_)))));
        // Retaining the query Arc cannot admit new allocations.
        let mut denied = ManagedVec::<u8>::new_in(lease.allocator());
        let error = denied.try_reserve_exact(1).unwrap_err();
        assert!(error.to_string().contains("is retiring"), "{error}");
        // The failing partition was released with its live allocation.
        assert_eq!((node.charged(), node.reserved()), (0, 0));
        // The wrapper never polls the failed stream again.
        assert!(matches!(poll(&mut stream), Poll::Ready(None)));
    }

    #[test]
    fn empty_partition_list_retires_immediately() {
        let (node, query) = node_and_query();
        let lease = query.new_lease(1024);
        let mut live = ManagedVec::<u8>::new_in(lease.allocator());
        live.try_reserve_exact(64).unwrap();
        assert_eq!(node.reserved(), 1024);

        let streams =
            QueryMemoryExecution::new(Arc::clone(&query)).wrap_streams(Vec::new());
        assert!(streams.is_empty());
        // Retirement returns idle capacity but never uncharges live bytes.
        assert_eq!((node.charged(), node.reserved()), (64, 64));
        let mut denied = ManagedVec::<u8>::new_in(lease.allocator());
        let error = denied.try_reserve_exact(1).unwrap_err();
        assert!(error.to_string().contains("is retiring"), "{error}");

        drop(live);
        assert_eq!((node.charged(), node.reserved()), (0, 0));
    }
}
