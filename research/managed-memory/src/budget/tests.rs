// SPDX-License-Identifier: Apache-2.0
use super::*;
use proptest::{prelude::*, test_runner::RngSeed};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;

fn one(n: usize) -> (Node, Run, Heap) {
    let (node, mut runs) = Node::start(n, &[n]);
    let run = runs.pop().unwrap();
    let heap = run.heap();
    (node, run, heap)
}

#[test]
fn authorization_precedes_backend_and_rollback_survives_unwind() {
    let (node, _run, heap) = one(UNIT);
    let fail = heap.with_backend(UNIT, |size| {
        assert_eq!(heap.held(), size);
        assert_eq!(node.stats().live, 0);
        assert_eq!(
            heap.with_backend(1, |_| panic!("refused request reached backend"))
                .unwrap_err(),
            Denied::Query
        );
        Err(Denied::Backend)
    });
    assert_eq!(fail.unwrap_err(), Denied::Backend);
    assert_eq!(heap.held(), 0);
    let panic = catch_unwind(AssertUnwindSafe(|| {
        let _ = heap.with_backend(1, |size| {
            let _data = MutableBuffer::try_from_len_zeroed(size).unwrap();
            panic!("injected before publication")
        });
    }));
    assert!(panic.is_err());
    assert_eq!(heap.held(), 0);
    assert!(
        catch_unwind(AssertUnwindSafe(|| {
            let _owner = heap.block(1).unwrap().freeze();
            panic!("injected after publication")
        }))
        .is_err()
    );
    assert_eq!((heap.held(), node.stats().live), (0, 0));
}

#[test]
fn overflow_zero_padding_replacement_and_shrink() {
    let (node, _run, heap) = one(3 * UNIT);
    for n in [usize::MAX, isize::MAX as usize] {
        assert_eq!(heap.block(n).unwrap_err(), Denied::Size);
    }
    assert_eq!(node.stats(), Stats::default());
    let zero = heap.block(0).unwrap().freeze();
    assert_eq!((zero.len(), node.stats().held), (0, 0));
    let mut v = heap.block(UNIT - 1).unwrap();
    v.as_mut().fill(17);
    v.try_replace(UNIT + 1).unwrap();
    assert_eq!(v.charge(), 2 * UNIT);
    assert_eq!(&v.as_ref()[..UNIT - 1], &[17; UNIT - 1]);
    assert_eq!(&v.as_ref()[UNIT - 1..], &[0; 2]);
    assert_eq!(node.stats().live_peak, 3 * UNIT);
    let kept = heap.block(1).unwrap();
    let before = v.as_ref().to_vec();
    assert_eq!(v.try_replace(1), Err(Denied::Query));
    assert_eq!(v.as_ref(), before);
    drop(kept);
    v.try_replace(1).unwrap();
    assert_eq!(v.as_ref(), &[17]);
    assert_eq!(node.stats().held, UNIT);
    drop(v);
    assert_eq!(node.stats().held, 0);
}

#[test]
fn in_flight_cancellation_holds_until_backend_returns() {
    let (node, mut runs) = Node::start(UNIT, &[UNIT, UNIT]);
    let a = runs.pop().unwrap();
    let b = runs.pop().unwrap();
    let heap = a.heap();
    let gate = Arc::new(Barrier::new(2));
    let other = gate.clone();
    let worker = std::thread::spawn(move || {
        heap.with_backend(1, |size| {
            let mem = MutableBuffer::try_from_len_zeroed(size).unwrap();
            other.wait();
            other.wait();
            Ok(mem)
        })
    });
    gate.wait();
    drop(a);
    let observed = node.stats();
    let denied = b.heap().block(1);
    gate.wait();
    assert_eq!((observed.held, observed.live), (UNIT, 0));
    assert_eq!(denied.unwrap_err(), Denied::Node);
    assert_eq!(worker.join().unwrap().unwrap_err(), Denied::Closed);
    assert_eq!(node.stats().held, 0);
    assert!(b.heap().block(1).is_ok());
}

#[test]
fn last_foreign_alias_owns_the_charge() {
    let (node, mut runs) = Node::start(UNIT, &[UNIT, UNIT]);
    let a = runs.pop().unwrap();
    let b = runs.pop().unwrap();
    let h = a.heap();
    let v = h.block(UNIT).unwrap();
    let ptr = v.as_ref().as_ptr();
    let buffer = v.freeze();
    assert_eq!(buffer.as_ptr(), ptr);
    let fragment = Bytes::from(buffer.slice_with_length(2, 1));
    let alias = Buffer::from(fragment.clone());
    drop((buffer, fragment, a));
    assert_eq!(h.block(1).unwrap_err(), Denied::Closed);
    assert_eq!(b.heap().held(), 0);
    assert_eq!(b.heap().block(1).unwrap_err(), Denied::Node);
    assert_eq!(node.stats().held, UNIT);
    std::thread::spawn(move || drop(alias)).join().unwrap();
    assert_eq!(node.stats().held, 0);
}

#[test]
fn eight_concurrent_queries_hold_only_four_slots() {
    const N: usize = 8;
    let (node, runs) = Node::start(4 * UNIT, &[2 * UNIT; N]);
    let gate = Arc::new(Barrier::new(N));
    let workers: Vec<_> = runs
        .into_iter()
        .map(|run| {
            let barrier = gate.clone();
            std::thread::spawn(move || {
                let heap = run.heap();
                let mut wins = 0;
                for _ in 0..100 {
                    barrier.wait();
                    let block = heap.block(UNIT);
                    barrier.wait();
                    let state = heap.node.stats();
                    barrier.wait();
                    assert_eq!((state.held, state.live), (4 * UNIT, 4 * UNIT));
                    match block {
                        Ok(b) => {
                            wins += 1;
                            drop(b);
                        }
                        Err(e) => assert_eq!(e, Denied::Node),
                    }
                }
                wins
            })
        })
        .collect();
    assert_eq!(
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .sum::<usize>(),
        400
    );
    assert_eq!(node.stats().held, 0);
}

#[tokio::test(flavor = "current_thread")]
async fn drop_blocked_send_and_queued_arrow_data() {
    let (node, run, heap) = one(2 * UNIT);
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let (ready, started) = tokio::sync::oneshot::channel();
    let mut tasks = datafusion::common::runtime::JoinSet::new();
    let task = tasks.spawn(async move {
        tx.send(heap.block(1).unwrap().freeze()).await.unwrap();
        let b = heap.block(1).unwrap().freeze();
        ready.send(()).unwrap();
        tx.send(b).await.unwrap();
    });
    started.await.unwrap();
    assert_eq!(node.stats().held, 2 * UNIT);
    drop(run);
    task.abort();
    assert!(tasks.join_next().await.unwrap().unwrap_err().is_cancelled());
    assert_eq!(node.stats().held, UNIT);
    drop(rx.recv().await.unwrap());
    assert_eq!(node.stats().held, 0);
}

proptest! {
    #![proptest_config(ProptestConfig { cases:512, rng_seed:RngSeed::Fixed(6927), ..ProptestConfig::default() })]
    #[test]
    fn random_ownership_traces(ops in prop::collection::vec((0u8..6,0usize..8,0usize..8,0usize..(4*UNIT+1)),1..129)) {
        let (node,run,h)=one(7*UNIT);
        let mut run=Some(run);
        let mut slots:Vec<Option<(usize,usize,Buffer)>>=vec![None;8];
        let mut ids=std::collections::BTreeMap::<usize,usize>::new();
        for (id,(op,src,dst,len)) in ops.into_iter().enumerate() {
            match op {
                0|1 => {
                    let bytes=len.div_ceil(UNIT)*UNIT;
                    let total:usize=ids.values().sum();
                    let r=h.block(len);
                    if run.is_none() { prop_assert_eq!(r.unwrap_err(),Denied::Closed); }
                    else if total+bytes>7*UNIT { prop_assert_eq!(r.unwrap_err(),Denied::Query); }
                    else {
                        let mut b=r.unwrap();
                        b.as_mut().fill(id as u8);
                        slots[dst]=Some((id,bytes,b.freeze()));
                    }
                }
                2=>slots[dst]=slots[src].clone(),
                3=>slots[dst]=slots[src].as_ref().map(|(k,n,b)|(*k,*n,b.slice_with_length(0,b.len().min(1)))),
                4=>slots[dst]=None,
                _ if src==0 => drop(run.take()),
                _=>slots.swap(src,dst),
            }
            ids.clear();
            for (k,n,b) in slots.iter().flatten() {
                ids.insert(*k,*n);
                prop_assert!(b.iter().all(|x| *x==*k as u8));
            }
            let expected:usize=ids.values().sum();
            let t=node.stats();
            prop_assert_eq!((t.held,t.live,h.held()),(expected,expected,expected));
            prop_assert!(t.peak<=7*UNIT);
        }
        drop((slots,run));
        prop_assert_eq!(node.stats().held,0);
    }
}

#[test]
fn loom_admit_publish_retire_release() {
    // Use the prototype's actual transition functions under a Loom mutex.
    // Two attempts, a retire and all interleavings of their critical sections.
    use loom::sync::{Arc, Mutex};
    use loom::thread;
    loom::model(|| {
        let state = Arc::new(Mutex::new(Ledger::new(1, &[1, 1])));
        let spawn = |q| {
            let state = state.clone();
            thread::spawn(move || {
                let admitted = state.lock().unwrap().authorize(q, 1).is_ok();
                if admitted {
                    let published = state.lock().unwrap().publish(q, 1).is_ok();
                    let mut s = state.lock().unwrap();
                    assert_eq!(s.totals.held, 1);
                    assert_eq!(s.totals.live, usize::from(published));
                    s.release(q, 1, published);
                }
            })
        };
        let a = spawn(0);
        let b = spawn(1);
        state.lock().unwrap().close(0);
        a.join().unwrap();
        b.join().unwrap();
        let mut s = state.lock().unwrap();
        assert_eq!(s.authorize(0, 1), Err(Denied::Closed));
        assert_eq!((s.totals.held, s.totals.live, s.totals.peak), (0, 0, 1));
        assert!(s.slots.iter().all(|q| q.held == 0));
    });
}

#[test]
fn fixed_grants_are_atomic_and_idle_bytes_return_on_retirement() {
    let (node, mut runs) =
        Node::start(4 * UNIT, &[4 * UNIT, 4 * UNIT, 4 * UNIT, 4 * UNIT]);
    let other = runs.pop().unwrap();
    let failed = runs.pop().unwrap();
    let busy = other.heap().block(1).unwrap();
    assert_eq!(
        failed.partition(&[2 * UNIT, 2 * UNIT]).unwrap_err(),
        Denied::Node
    );
    assert_eq!(node.stats().held, UNIT);
    drop(busy);
    assert_eq!(
        runs.pop().unwrap().partition(&[usize::MAX, 1]).unwrap_err(),
        Denied::Size
    );
    let run = runs.pop().unwrap();
    let stale = run.heap();
    let mut workers = run.partition(&[2 * UNIT, 2 * UNIT]).unwrap();
    assert_eq!(stale.block(0).unwrap_err(), Denied::Closed);
    assert_eq!(node.stats().held, 4 * UNIT);
    let worker = workers.pop().unwrap();
    let heap = worker.heap();
    let output = heap.block(1).unwrap().freeze();
    assert_eq!(heap.block(UNIT + 1).unwrap_err(), Denied::Query);
    assert_eq!(other.heap().block(1).unwrap_err(), Denied::Node);
    drop(worker);
    assert_eq!(heap.check_open(), Err(Denied::Closed));
    assert_eq!(node.stats().held, 3 * UNIT);
    let admitted = other.heap().block(1).unwrap();
    assert_eq!(
        workers.pop().unwrap().partition(&[UNIT]).unwrap_err(),
        Denied::NestedGrant
    );
    assert_eq!(node.stats().held, 2 * UNIT);
    let slice = output.slice_with_length(0, 1);
    drop((output, admitted));
    assert_eq!(node.stats().held, UNIT);
    std::thread::spawn(move || drop(slice)).join().unwrap();
    assert_eq!(node.stats().held, 0);
}

#[test]
fn cancel_fixed_workers_during_allocation() {
    const N: usize = 8;
    let (node, run, _) = one(2 * N * UNIT);
    let workers = run.partition(&[2 * UNIT; N]).unwrap();
    let gate = Barrier::new(N + 1);
    std::thread::scope(|scope| {
        let mut tasks = Vec::new();
        for worker in &workers {
            let heap = worker.heap();
            let gate = &gate;
            tasks.push(scope.spawn(move || {
                heap.with_backend(1, |size| {
                    let data = MutableBuffer::try_from_len_zeroed(size).unwrap();
                    gate.wait();
                    gate.wait();
                    Ok(data)
                })
            }));
        }
        gate.wait();
        let before = node.stats().held;
        drop(workers);
        let after = node.stats().held;
        gate.wait();
        assert_eq!((before, after), (2 * N * UNIT, N * UNIT));
        for task in tasks {
            assert_eq!(task.join().unwrap().unwrap_err(), Denied::Closed);
        }
    });
    assert_eq!(node.stats().held, 0);
    assert_eq!(node.stats().admitted, 1);
}
#[test]
fn owner_blocks_detachment_but_does_not_control_deep_copies() {
    use arrow::array::{ArrayData, Int64Array};
    use arrow::datatypes::DataType;
    use bytes::BytesMut;
    let (node, run, h) = one(UNIT);
    let mut block = h.block(UNIT).unwrap();
    block.as_mut()[1..9].copy_from_slice(&42i64.to_ne_bytes());
    let buf = block.freeze();
    let original = buf.as_ptr();
    let buf = buf
        .into_vec::<u8>()
        .unwrap_err()
        .into_mutable()
        .unwrap_err();
    assert_eq!(buf.as_ptr(), original);
    assert_eq!(h.block(1).unwrap_err(), Denied::Query);

    // Native alignment repair creates a distinct buffer outside the grant.
    let unaligned = buf.slice_with_length(1, 8);
    let ptr = unaligned.as_ptr();
    assert_ne!(ptr.align_offset(8), 0);
    let data = ArrayData::builder(DataType::Int64)
        .len(1)
        .add_buffer(unaligned)
        .align_buffers(true)
        .build()
        .unwrap();
    assert_ne!(data.buffers()[0].as_ptr(), ptr);
    let aligned = Int64Array::from(data);
    let writable: BytesMut = Bytes::from(buf.clone()).into();
    assert_ne!(writable.as_ptr(), original);
    assert_eq!(node.stats().admitted, 1);
    assert_eq!(node.stats().held, UNIT);
    drop((run, buf));
    assert_eq!(node.stats().held, 0);
    assert_eq!(aligned.value(0), 42);
    assert_eq!(&writable[1..9], &42i64.to_ne_bytes());
}
