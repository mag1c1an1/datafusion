// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::budget::Node;
use std::io;
use std::time::Duration;
use tokio::sync::oneshot;

const WIDTH: usize = UNIT / 8;
const ROWS: usize = 5 * WIDTH;
struct Skew {
    pages: usize,
    fifth: Option<oneshot::Sender<()>>,
}
impl Read for Skew {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        assert_eq!(out.len(), UNIT);
        let value = [-2i64, -2, 0, 0, -2][self.pages];
        for x in out.as_chunks_mut::<8>().0 {
            x.copy_from_slice(&value.to_ne_bytes());
        }
        self.pages += 1;
        if self.pages == 5
            && let Some(tx) = self.fifth.take()
        {
            tx.send(()).unwrap();
        }
        Ok(UNIT)
    }
}
async fn wait_for(node: &Node, n: usize) {
    while node.stats().held != n {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn two_stalled_writes_can_require_all_five_pages() {
    tokio::time::timeout(Duration::from_secs(5), async {
        for pages in [4, 5] {
            let cap = pages * UNIT;
            let (node, mut runs) = Node::start(cap, &[cap]);
            // Deliberately bypass the five-page admission policy for the
            // four-page negative control. The allocation checks stay active.
            let worker = runs
                .pop()
                .unwrap()
                .partition(&[cap])
                .unwrap()
                .pop()
                .unwrap();
            let (tx0, mut rx0) = mpsc::channel(1);
            let (tx1, mut rx1) = mpsc::channel(1);
            let (tx, ready) = oneshot::channel();
            let source = Skew {
                pages: 0,
                fifth: Some(tx),
            };
            let heap = worker.heap();
            let mut tasks = datafusion::common::runtime::JoinSet::new();
            let task = tasks.spawn(route(source, ROWS, WIDTH, heap.clone(), [tx0, tx1]));
            // Each write holds the page it dequeued. Both queues refill.
            let a = rx0.recv().await.unwrap();
            let b = rx1.recv().await.unwrap();
            if pages == 5 {
                ready.await.unwrap();
                assert_eq!((heap.held(), rx0.len(), rx1.len()), (cap, 1, 1));
                task.abort();
                assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
            } else {
                assert!(matches!(
                    tasks.join_next().await.unwrap().unwrap(),
                    Err(DataFusionError::ResourcesExhausted(_))
                ));
                assert!(ready.await.is_err());
            }
            assert_eq!((rx0.len(), rx1.len()), (1, 1));
            assert_eq!(heap.local_peak(), cap);
            drop(worker);
            wait_for(&node, 4 * UNIT).await;
            drop((rx0, rx1));
            assert_eq!(node.stats().held, 2 * UNIT);
            drop((a, b));
            assert_eq!(node.stats().held, 0);
        }
    })
    .await
    .unwrap();
}

struct PartialWrite(bool);
impl Write for PartialWrite {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.0 {
            return Err(io::ErrorKind::StorageFull.into());
        }
        self.0 = true;
        Ok(buf.len() / 2)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn partial_spill_write_error_cancels_the_other_paths() {
    tokio::time::timeout(Duration::from_secs(5),async {
        let cap=5*UNIT;
        let (node,mut runs)=Node::start(cap,&[cap]);
        let worker=runs.pop().unwrap().partition(&[cap]).unwrap().pop().unwrap();
        let (tx0,rx0)=mpsc::channel(1);
        let (tx1,rx1)=mpsc::channel(1);
        let source=Skew{pages:0,fifth:None};
        let r=futures::try_join!(
            route(source,ROWS,WIDTH,worker.heap(),[tx0,tx1]),
            drain_to(rx0,PartialWrite(false)),drain(rx1));
        assert!(matches!(r,Err(DataFusionError::IoError(e)) if e.kind()==io::ErrorKind::StorageFull));
        drop(worker);
        wait_for(&node,0).await;
    }).await.unwrap();
}
