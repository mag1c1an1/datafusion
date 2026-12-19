<!-- SPDX-License-Identifier: Apache-2.0 -->

# What other systems enforce

These are readings of specific implementations retrieved on 2026-12-19 UTC. Versions are pinned for comparison. They are not performance comparisons or claims about every path in those systems.

## Velox

[MemoryPoolImpl at 0b6ccae](https://github.com/velox-foundation/velox/blob/0b6ccae1307ccf257b57894ba6d12838d3efa008/velox/common/memory/MemoryPool.cpp#L530-L653) rounds the request, reserves before calling the allocator, releases on null and frees before releasing. Its two realloc paths reserve the **entire aligned new size**. One can call an allocator realloc, the other copies into a replacement. Both keep the old charge through the overlap. This is a strong precedent for charging the replacement even if an in-place resize looks likely.

[Leaf accounting](https://github.com/velox-foundation/velox/blob/0b6ccae1307ccf257b57894ba6d12838d3efa008/velox/common/memory/MemoryPool.cpp#L906-L1058) separates used bytes from quantized reservations. It drops the leaf mutex before incrementing ancestors, retries races with concurrent releases and cleans up idle reservations on exception. [SharedArbitrator](https://github.com/velox-foundation/velox/blob/0b6ccae1307ccf257b57894ba6d12838d3efa008/velox/common/memory/SharedArbitrator.cpp#L939-L987) bounds a wait for arbitration. Its [reclaim and victim paths](https://github.com/velox-foundation/velox/blob/0b6ccae1307ccf257b57894ba6d12838d3efa008/velox/common/memory/SharedArbitrator.cpp#L1336-L1395) distinguish participant abort from ordinary reclaim.

**DataFusion implication.** Preserve overlap and grant semantics. Keep async spill outside the allocator. [Velox transferTo](https://github.com/velox-foundation/velox/blob/0b6ccae1307ccf257b57894ba6d12838d3efa008/velox/common/memory/MemoryPool.cpp#L689-L709) reserves at the destination before releasing the source. At a full node that order may need extra headroom. A shared Arrow slice should keep its original owner, with no financial transfer. An explicit same-root handoff, if needed, must be atomic.

## DuckDB

[StandardBufferManager v1.4.3](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/standard_buffer_manager.cpp#L119-L178) computes block cost, obtains an eviction-backed reservation or raises an error, can reuse an evicted buffer and moves the reservation into the block handle. [Pin](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/standard_buffer_manager.cpp#L340-L390) avoids destroying a handle while its lock is held, obtains room outside the lock and rechecks whether another reader loaded the block.

[Block resize](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/standard_buffer_manager.cpp#L210-L243) requests a positive delta. The [allocator adapter](https://github.com/duckdb/duckdb/blob/v1.4.3/src/storage/standard_buffer_manager.cpp#L711-L740) also contains manual reservation changes, including before free and realloc. These paths alone do not establish a transient allocation bound for a copying backend.

**DataFusion implication.** Use pages with explicit pins for spillable state. A reference to a slice pins the full page. Evicting a logical run cannot return the page's capacity while another owner still holds it. Recheck after dropping a lock to perform I/O.

## Apache Spark

[TaskMemoryManager v4.0.1](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java#L155-L291) asks for execution memory, chooses consumers to spill when a grant is short and tries to reacquire capacity. The grant may be partial. [Page allocation](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java#L356-L434) obtains bytes before allocating, tracks page identity, and frees before releasing execution memory. The allocation-error path keeps acquired-but-unused capacity and retries, with [task cleanup](https://github.com/apache/spark/blob/v4.0.1/core/src/main/java/org/apache/spark/memory/TaskMemoryManager.java#L510-L539) covering that capacity.

**DataFusion implication.** Partial grants are useful when the operator can select a smaller page before doing any work. The fixed-row Rust experiment rejects an inadequate grant. An allocator failure must leave an old allocation usable and roll back the pending grant. Avoid recursive spill callbacks or backend failure as a pressure signal.

## Trino

The [worker pool in release 476](https://github.com/trinodb/trino/blob/476/core/trino-main/src/main/java/io/trino/memory/MemoryPool.java#L124-L223) exposes two different contracts. `reserve` increases counters before returning a blocking future if free bytes are nonpositive. `tryReserve` checks free space before mutation. Both normal and revocable memory participate in [free space and wake-up](https://github.com/trinodb/trino/blob/476/core/trino-main/src/main/java/io/trino/memory/MemoryPool.java#L224-L333).

**DataFusion implication.** A wake-up is an invitation to retry. It cannot simultaneously serve as an irrevocable byte grant to every waiter. A revocable allocation still consumes memory until its owner frees it.

## ClickHouse

[MemoryTracker at d6a2d0b](https://github.com/ClickHouse/ClickHouse/blob/d6a2d0b4c7517dc1daecabcde30d2b05ac34d3fc/src/Common/MemoryTracker.cpp#L367-L434) tracks usage, handles tracking suppression and explicitly allows some over-allocation. It keeps a separate global RSS quantity. [Limit handling](https://github.com/ClickHouse/ClickHouse/blob/d6a2d0b4c7517dc1daecabcde30d2b05ac34d3fc/src/Common/MemoryTracker.cpp#L492-L611) can consult the overcommit tracker and rolls back local accounting on exceptions, including an ancestor's exception.

**DataFusion implication.** Track attribution, host pressure and strict capacity separately. Reserve a bounded control path to report errors. Thread-local tracking would also have to follow a Tokio future across executor threads.

## Arrow C++

[MemoryPool implementation in 23.0.0](https://github.com/apache/arrow/blob/apache-arrow-23.0.0/cpp/src/arrow/memory_pool.cc#L461-L518) has fallible aligned allocation methods and updates statistics after the backend succeeds. [CappedMemoryPool](https://github.com/apache/arrow/blob/apache-arrow-23.0.0/cpp/src/arrow/memory_pool.cc#L861-L892) checks the wrapped pool's byte count before delegation. The source explicitly identifies a concurrent check-then-allocate race. It uses the size delta for realloc. The [aligned system path](https://github.com/apache/arrow/blob/apache-arrow-23.0.0/cpp/src/arrow/memory_pool.cc#L337-L364) allocates a replacement, copies, then frees.

**DataFusion implication.** A fallible interface is necessary but insufficient. The capacity check and grant must linearize together. The [executable model](model.md) includes a negative control for the split check and a second one for delta-only realloc.
