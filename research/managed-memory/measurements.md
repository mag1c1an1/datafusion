<!-- SPDX-License-Identifier: Apache-2.0 -->

# Measurements and verification

**Result.** A reservation limit alone failed at both ends. A real spilling join reserved more than the configured limit, and a projection retained tens of megabytes with zero reservations. Owner-based admission worked for the isolated payloads we controlled. Passing those same payloads to native kernels and codecs produced additional allocations. These experiments establish the need for coverage checks.

All sizes below are **bytes** unless stated. [Environment](evidence/environment.txt) · [reproduction](README.md) · [scope and definitions](model.md) · [failures and checkpoints](LOG.md)

## Deterministic counterexamples

Run `cargo run --release --locked --features claims --bin witness`. The [program](src/bin/witness.rs) asserts the observed behavior in this checkout and prints [ten JSON records](evidence/witness.jsonl). The panic in the unwind experiment is caught. Its diagnostic on stderr is expected. A fixed future version should make the relevant characterization fail until its assertions are updated.

| Case | Construction | Observation and interpretation |
| --- | --- | --- |
| `fair_late` | One spillable consumer grows to 96, a second registers and obtains 50 | Both `try_grow` calls succeed, totaling 146 against 100. The first grant was never reduced. |
| `fair_sibling` | One spillable registration creates a sibling reservation. Each requests 100. | 200 against 100. Share checked independently for both reservations. |
| `legacy_grow` | A managed Vec holds 64, then legacy `try_grow(37)` is refused and `grow(37)` is used. | 101 against 100. The managed block still has its correct charge. |
| `greedy_wrap` | Separate reservations ask for 1 and `usize::MAX` in release mode. | Aggregate counter wraps to zero. Pure arithmetic, no attempt to allocate a huge block. Skipped in debug mode. |
| `two_slices` | Two one-row batches built from the same 1,024-element i64 allocation, each with duplicate columns | Sum of per-batch counts 16,384, sequence counter 8,192, one column's slice 8. These answer three different questions. |
| `custom_owner` | Reserve 1,024 i64s, push one, freeze, retire | Visible buffer capacity 8, managed charge 8,192. A further reservation for the same retained output is refused at the full parent. |
| `floor_rollback` | At a 64-byte floor, a paused 65-byte request brings capacity to 128. Another thread reclaims 63 and the backend returns an injected error. | Rollback leaves capacity 1 with zero use. Retire before another active reclaim. This violates the promised floor, not the live-byte cap. |
| `backend_unwind` | An injected backend unwinds **before** allocating under a 64-byte charge. Catch unwind and retire the query. | The vector has zero capacity, but 64 remains charged. The harness explicitly rolls back the known failed attempt for cleanup. This fault injection tests the unguarded interval. It does not demonstrate that the normal Global backend panics. |
| `arrow_claim` | Allocate capacity 128, claim against 64, resize to 129 and claim a slice elsewhere | Initial charge 128, then reported 129 for capacity 256. A slice reassigns the claim to another pool, which reports 256. |
| `arrow_shrink_empty` | Claim a 64-byte empty mutable buffer and shrink to fit | Zero capacity, claim remains 64 until drop. |

The [compiler and dependency probe](scripts/compat.sh) independently confirms that 60.1 loses a reservation across `Buffer::into_vec`, even after vector drop. In 60.2 it is released at conversion while the Vec still owns the storage. Both tested releases reproduced the capacity/length and empty-shrink discrepancies. [Upstream status](upstream.md) distinguishes later fixes.

### Which failures survived the isolated fixes?

The [candidate patch](fixtures/repairs.diff) applies only to a Git archive under `target/repair`. The [replay script](scripts/repair.sh) compares the 105 checkout test names and the [ten witness records](evidence/repairs.jsonl). Both fair-pool cases stayed within 100 bytes, at 96 with a late consumer and 100 with siblings. Checked growth retained the original byte on overflow. Failed allocation restored the full 64-byte floor, and unwinding before allocation left zero bytes after retirement.

Five records stayed unchanged, including the infallible growth to 101 against 100. In the [two SQL reruns](evidence/repair-queries.jsonl) the join still reached 648 against 64 and the retained projection still reserved zero while Rust requests rose by 67,469,076. The observations separate the pool and rollback fixes from the work of accounting for output buffers.

## Query baseline

[Probe](src/bin/probe/main.rs) · [observer](src/bin/probe/meter.rs) · [driver](scripts/measure.py) · [SQL, plans and exact errors](evidence/plans.json) · [raw samples](evidence/samples.csv) · [medians](evidence/medians.csv)

Twenty cases × five fresh processes × two Rust global allocators = **200 checked query executions**. Cases were permuted with a deterministic seed for each repetition. One Tokio current-thread runtime per process with blocking work where required. System and jemalloc builds were measured separately. The harness validates every output value or expected root error and checks charges after teardown. Input is a MemTable built before the baseline except a local Snappy Parquet file with 16,384-row groups. Most inputs have 65,536 rows in 4,096-row batches. The saved plans record exceptions. Hash exchange is inserted explicitly with four output partitions. A `_collect` or `collect` case retains streamed batches in a Vec. It does not include SQL parsing or a second plan creation.

The table gives **System medians**. Pool limit and managed query limit are independent. An off entry disables the branch's query setup. Grant is the managed share of the pool, already included in the pool total. Backend is requested live bytes observed at that share's allocator. Rust Δ and drift Δ are event peaks above the pre-execution baseline. RSS is the process-exit high-water report, with no baseline subtraction. Each column is aggregated independently.

| Case | Pool limit | Query limit | Pool peak | Grant peak | Backend peak | Rust Δ | Drift Δ | Peak RSS | Spills |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `identity` | 1 | 1 | 0 | 0 | 0 | 1,624 | 1,624 | 70,340,608 | 0 |
| `project` | 1 | 1 | 0 | 0 | 0 | 36,134 | 36,134 | 74,448,896 | 0 |
| `collect` | 1 | 1 | 0 | 0 | 0 | 531,774 | 531,774 | 76,210,176 | 0 |
| `wide` | 1 | 1 | 0 | 0 | 0 | 4,270,916 | 4,270,916 | 80,830,464 | 0 |
| `wide_collect` | 1 | 1 | 0 | 0 | 0 | 67,468,236 | 67,468,236 | 143,294,464 | 0 |
| `filter` | 1 | 1 | 0 | 0 | 0 | 69,656 | 69,656 | 78,794,752 | 0 |
| `window` | 1 | 1 | 0 | 0 | 0 | 1,579,492 | 1,579,492 | 80,343,040 | 0 |
| `parquet` | 1 | 1 | 0 | 0 | 0 | 414,055 | 414,055 | 80,416,768 | 0 |
| `join` | 67,108,864 | 1 | 1,048,576 | 0 | 0 | 875,093 | 57,637 | 80,101,376 | 0 |
| `nlj_spill` | 64 | 1 | 648 | 0 | 0 | 541,262 | 540,614 | 80,797,696 | 2 |
| `legacy` | 67,108,864 | off | 917,624 | 0 | 0 | 1,143,235 | 520,523 | 80,678,912 | 0 |
| `legacy_deny` | 65,536 | off | 5,496 | 0 | 0 | 286,299 | 280,803 | 79,294,464 | 0 |
| `group` | 67,108,864 | 4,194,304 | 983,160 | 196,608 | 196,608 | 1,143,411 | 455,163 | 79,761,408 | 0 |
| `partitioned` | 67,108,864 | 4,194,304 | 1,114,576 | 196,592 | 163,824 | 1,202,224 | 634,904 | 82,710,528 | 0 |
| `group_spill` | 8,388,608 | 24,576 | 261,560 | 24,000 | 24,000 | 678,520 | 524,720 | 82,661,376 | 2 |
| `group_deny` | 8,388,608 | 24,576 | 118,328 | 24,000 | 24,000 | 148,203 | 88,883 | 77,762,560 | 0 |
| `shuffle` | 2,097,152 | 1 | 328,640 | 0 | 0 | 703,512 | 619,592 | 75,247,616 | 0 |
| `shuffle_spill` | 65,536 | 1 | 0 | 0 | 0 | 2,551,039 | 2,551,039 | 77,733,888 | 4 |
| `sort` | 67,108,864 | 1 | 4,456,448 | 0 | 0 | 3,474,832 | 804,240 | 84,566,016 | 0 |
| `sort_spill` | 1,048,576 | 1 | 1,048,576 | 0 | 0 | 1,855,125 | 1,461,909 | 83,910,656 | 6 |

### What changed during execution

- **Projection and retention.** `wide` evaluates `repeat('x', v % 2 + 1024)`. Retaining all 16 outputs changes Rust Δ from 4,270,916 to 67,468,236, with zero pool activity in both. Identity gives a control for runtime and observer work. The one-byte limits are a coverage stressor, not a realistic service configuration.
- **Late refusal.** Immediately before the first unsuccessful legacy aggregate growth, the Rust delta was 248,795, the pool held 5,496 and the requested increment was 232,192. The plan returned a resource error with spill disabled. The operator's state mutation precedes the reservation resize. The measured process delta includes other activity and is not a precise operator size.
- **Working managed subset.** `group` had 16,384 result groups. At EOF its 131,072 bytes of managed values stayed charged until the held output dropped. With a 24,576-byte query grant limit, `group_spill` peaked at 24,000 backend bytes, spilled twice and delivered the correct sums. `group_deny` refused a 16,000-byte managed request when 24,000 was granted and disk was disabled. This rejection happens inside the query ledger, not necessarily at the parent pool observer.
- **Real overfill.** `nlj_spill` uses `a.v + b.v = 42` on two sides of 256 rows each. All ten processes returned 256 correct left-join rows including the 213 null-padded rows, two spills and a reservation peak of 648 against 64. A first 608-byte draw was refused. Cumulative infallible growth was 2,528 bytes, which is traffic, not peak. [Chunk fallback](../../datafusion/physical-plan/src/joins/nested_loop_join.rs#L1627) explicitly accepts a batch to make progress.
- **Invisible spill work.** `shuffle_spill` attempts a first 65,728-byte draw against 65,536. Four spills report 1,052,576 bytes, no successful pool growth and over 2.5 MB peak requested growth. `sort_spill` reported six spills and 2,116,400 bytes. Spill metrics sum the execution plan's counters. They do not measure I/O cache residency.
- **Over-reservation and long lifetimes.** `sort` has minimum drift delta −4,426,332 as headroom is reserved. `join` still holds 1,048,576 logical bytes after stream completion and result release. Shared build state remains reachable via the plan. Pool, managed-grant and managed-backend counters all reach zero after teardown. No such claim is made for all process allocations.

### Observer semantics

1. Construct inputs, plan, runtime, expected-row bitset and query guard before the start sample. Observe from immediately before opening the physical stream through EOF or error, output release and eight yield points. Record a separate post-teardown sample. Eight yields are a measurement convention, not a synchronization guarantee. Actual final accounting assertions must still pass.
2. A forwarding `GlobalAlloc` adds successful Rust layout sizes and subtracts after deallocation. Realloc records the net change on success. `positive_growth` sums positive changes, not actual allocator traffic. It misses hidden copying realloc peaks, private/native allocations, mappings, page cache, allocator slack and compiler-eliminated allocations. It includes runtime, host and instrumentation work in this process. Atomic event order can differ from simultaneous physical reality on other threads.
3. A wrapper around the canonical greedy pool records successful growth, shrink, failed attempts and a sample just before the first refusal. A separate backend observes managed requested layouts. One signed drift gauge is updated at **both** allocation and pool events. Subtract the starting gauge from its event peak or trough. Subtracting two independently timed peaks gives a different quantity.
4. Linux `/proc/self/status` gives approximate VmRSS and VmHWM, converted from KiB. `execution_rss_hwm` is the maximum of the before, first-output if present, completion and output-released VmHWM readings. `exit_peak_rss` comes from the parent via `wait4` and includes setup, reporting and teardown. Neither is a query-only RSS peak. The kernel reports can differ slightly, including a later reported high water below an earlier sample. The raw observations preserve both.
5. For jemalloc, advance the statistics epoch at the lifecycle points and read allocated, active and resident. These are whole-allocator snapshots, not continuous peaks. They are affected by size classes, caches and refresh behavior. The observer does not turn allocator statistics into a reservation bound.

For example, the jemalloc `wide_collect` median snapshots were as follows.

| Point | Rust requested live | jemalloc allocated | Active | Resident estimate | Process VmRSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| Before execution | 1,304,863 | 1,845,888 | 2,117,632 | 7,499,776 | 78,733,312 |
| First output | 5,520,885 | 7,236,224 | 7,528,448 | 12,910,592 | 84,324,352 |
| EOF, output held | 68,716,653 | 85,912,688 | 86,470,656 | 91,967,488 | 147,808,256 |
| Output released | 1,306,285 | 1,908,936 | 2,400,256 | 39,497,728 | 105,803,776 |
| Teardown sample | 139,381 | 1,202,120 | 1,642,496 | 39,497,728 | 106,328,064 |

Dropping the outputs brought requested live bytes close to the start, while allocator residence and RSS stayed elevated. The retention is an observation from this run. The experiment does not identify every contributing allocator extent or OS mapping.
## Test the handoff, not just construction

[Phase driver](src/bin/probe/stages.rs) · [140 raw observations](evidence/stages.csv)

Each of 10 fresh processes ran 14 phases in fixed order, five processes per allocator. An immutable Int64 count column alternates 1,024 and 1,025 over 4,096 rows. `repeat_x` computes 4,196,352 data bytes plus 16,388 offset bytes and no validity buffer. One padded slab costs 4,212,864. The first account has one byte too little. The successful account is full, then retired with the original array still alive. All later stages operate on that retained input. A separate one-byte greedy pool is installed in the spill runtime. Direct Arrow and parquet-rs calls have no such pool interface.

| Phase | System median additional Rust live peak | File bytes | Observation |
| --- | ---: | ---: | --- |
| Refused expression | 36 | — | The error path allocated a small amount. No block admitted. |
| Managed slab | 4,213,048 | — | Single 4,212,864-byte payload grant. Small control allocations remain outside. |
| One-row slice | 152 | — | No additional payload grant. |
| Reversed Arrow take | 4,212,988 | — | Separate result outside the ledger. |
| IPC write / read | 34,880 / 4,607,867 | 4,213,032 | Native DataFusion spill manager, uncompressed. |
| LZ4 write / read | 8,878,559 / 12,882,428 | 17,312 | Native spill with LZ4 frame. |
| Zstd write / read | 4,251,081 / 4,493,960 | 896 | Native spill with Zstd. Rust hooks cannot see all native codec memory. |
| Parquet plain write / read | 5,501,300 / 9,479,760 | 199,905 | Snappy, dictionary disabled. |
| Parquet dictionary write / read | 115,804 / 4,241,748 | 826 | Snappy, dictionary enabled. Only two distinct strings. |

Each peak is a delta relative to its own phase start, with original storage already present after construction. IPC uses `SpillManager::read_spill_as_stream_unbuffered` with the validation hint set to one. All IPC and Parquet round trips matched the source, and the Arrow result was the reverse of the source. The pool peak was zero in every phase. The original grant survived until the sliced batch dropped, and disk usage returned to zero after each spill. These inputs are extremely compressible. The ratios are counterexamples to using encoded size as an upper bound, not estimates for typical data.

A separate [ownership test](src/budget/tests.rs) confirms that the custom backing resists zero-copy detachment through `into_vec` or `into_mutable`. An unaligned Arrow buffer passed to safe alignment repair, and a `Bytes` converted to `BytesMut`, each produced a distinct allocation that outlived the original charge. This is also the documented [Bytes owner contract](https://docs.rs/bytes/1.12.1/src/bytes/bytes.rs.html#247-258).

## Isolated payload measurements

[Page and exchange driver](src/bin/spill.rs) · [six results](evidence/spill.jsonl) · [implementation](src/pipeline.rs) · [range exchange](src/pipeline/exchange.rs)

The independent System allocator observer counts only the distinctive page layout `(4,736 bytes, alignment 128)`. It cannot prove that other layouts are absent. A collision would contaminate the observation. Known call counts, payload liveness during reads, all values, refusal behavior and final release are checked. Input is generated directly into the funded page. A whole input page holds 592 native-endian i64s. Each full run processes 152,144 rows.

| Case | Cap | Root peak | Layout peak | Matching allocations | Input reads | Rows emitted | End |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Sort one byte short | 14,207 | 9,472 | 9,472 | 2 | 0 | 0 | Third page refused, first two released. |
| Sort streaming | 14,208 | 14,208 | 14,208 | 260 | 257 | 152,144 | EOF |
| Sort with retained slices | 14,208 | 14,208 | 14,208 | 6 | 257 | 1,776 | Three pages pinned, fourth refused. |
| Exchange one byte short | 23,679 | 0 | 0 | 0 | 0 | 0 | Entire grant refused. |
| Exchange streaming | 23,680 | 23,680 | 14,208 | 520 | 257 | 152,144 | EOF |
| Exchange with retained slices | 23,680 | 23,680 | 23,680 | 268 | 257 | 2,960 | Five pages pinned, sixth refused. |

- Sort starts with descending input, creates 257 runs and makes nine binary merge passes. Total file content written was 12,171,520 bytes including intermediate generations. Maximum simultaneous temporary file content was 2,434,304. The algorithm favors a small working set over I/O efficiency.
- Exchange uses alternating signs and even values. Every source page splits into two shared slices, resulting in 76,072 rows per range and eight merge passes per range. Exact output order is checked. All 30 additional streaming runs observed the same three-page peak, below the conservative five-page grant. Other schedules may change the instantaneous payload peak.
- Retaining just one value from each output page pins the whole page. Refusal is terminal, and all six cases finish with zero payload charge after results drop. These are lab paths for raw i64 streams. The separate measurements above cover the native IPC and Parquet paths.

The [routing model](scripts/routing.py) distinguishes references from live allocations. It enumerated [2,617 states](evidence/routing.json) with five input pages and arbitrary routing. Five live pages were reachable and admission always succeeded with a five-page cap. A four-page cap admitted a refusal trace in 2,598 states. If every page split across both destinations, five references needed at most three live pages in 344 states. This explains the lower observed peak on the alternating input. The search covers finite schedules for the modeled queues and sinks.

### Effect of the host batch layout

The [separate filter and projection experiment](scripts/gate.py) used the lab's reference ledger. Its [75 observations](evidence/gate.csv) compare native execution and checked execution of the [same physical trees](evidence/gate-plans.json). For 606,208 input rows, changing the host from one batch to batches of 64 increased the native projection's median peak Rust delta from 13,606 to 548,518. The checked projection used a 4,736-byte grant and a 6,260-byte Rust delta in both layouts. This also held for 18,944 rows in a single batch.

With `ORDER BY`, the checked path used 23,680 bytes in all three layouts. The native sort requested a 256 KiB merge reservation and failed at 23,680. Native runs with a 64 MiB pool succeeded. The [medians](evidence/gate-medians.csv) distinguish grants from total Rust requests. The following two queries use the checkout's managed allocator.

## Bounded end-to-end SQL shapes

[Checked plans](src/gate.rs) · [managed projection](src/gate/managed.rs) · [left join](src/gate/managed/join.rs) · [bounded driver](scripts/bounded.py) · [75 observations](evidence/bounded.csv) · [physical plans](evidence/bounded-plans.json) · [medians](evidence/bounded-medians.csv)

Two optimized SQL shapes are admitted before opening a source: `SELECT repeat('x', v % 2 + 1024) AS w FROM t` and `SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42`. Concrete node types, expressions, schemas and the identity of each host-owned input array are checked. Unsupported wrappers or shapes return `NotImplemented`; they do not fall back to ordinary execution. The managed lowering reuses the checkout's query lease, `ManagedVec` and task guard, and allocates one slab per output page.

Each row below is the median of five fresh processes; every process validated values, multiplicity, root error, final cleanup and that the managed allocator never had uncovered live bytes. Limits, query maxima and pages are bytes. "Hold" retains every returned batch; "pin" keeps a one-byte slice from one returned buffer. The input is an immutable resident memory table on both sides of the join, not a disk replay.

| Case | Limit / query / page | Result | Retained at EOF | Peak grant | Peak backend |
| --- | --- | --- | ---: | ---: | ---: |
| Wide native hold | 1 / 1 / 4,212,740 | 65,536 rows, 16 batches; pool 0, Rust Δ 67,468,396 | 0 | 0 | 0 |
| Wide managed hold, one-byte limits | 1 / 1 / 4,212,740 | Error before allocator: requests 4,212,740 | 0 | 0 | 0 |
| Wide managed stream | 4,212,740 / same / same | 65,536 rows, 16 batches | 0 | 4,212,740 | 4,212,740 |
| Wide managed hold | 67,403,840 / same / 4,212,740 | 65,536 rows, 16 batches | 67,403,840 | 67,403,840 | 67,403,840 |
| Wide managed hold, one byte short | 67,403,839 / same / same | 61,440 rows, 15 batches; 16th request refused | 63,191,100 until drop | 63,191,100 | 63,191,100 |
| Wide managed pin | 67,403,840 / same / 4,212,740 | 65,536 rows, 16 batches; one pinned byte from first page | 4,212,740 | 8,425,480 | 8,425,480 |
| Wide managed pin | 65,536 / same / 65,536 | 63 rows, one batch; next 64,800 request refused | 64,800 until drop | 64,800 | 64,800 |
| Left join native stream | 64 / 1 / 64 | 256 rows, 213 nulls, 2 spills; pool 648 | 0 | 0 | 0 |
| Left join managed stream | 1 / 1 / 64 | Error before allocator: requests 56 | 0 | 0 | 0 |
| Left join managed stream | 24 / 24 / 24 | 256 rows, 256 pages | 0 | 24 | 24 |
| Left join managed stream | 64 / 64 / 64 | 256 rows, 86 pages | 0 | 56 | 56 |
| Left join managed hold | 4,816 / same / 56 | 256 rows, 86 pages | 4,816 | 4,816 | 4,816 |
| Left join managed hold, one byte short | 4,815 / same / 56 | 255 rows, 85 pages; last request refused | 4,760 until drop | 4,760 | 4,760 |
| Left join managed pin | 112 / same / 56 | 256 rows, 86 pages; one validity byte pinned | 56 | 112 | 112 |
| Left join managed pin | 111 / same / 56 | 3 rows, one batch; next 56 request refused | 56 until drop | 56 | 56 |

For the wide shape, each 4,096-row page carries 16,388 bytes of UTF-8 offsets and 4,196,352 bytes of values in one 4,212,740-byte slab. Retaining all 16 pages therefore costs 67,403,840 bytes. The last byte-short failure leaves all 15 published pages charged until their owner is dropped; retirement of the query alone does not release them. A one-byte slice pins the entire slab because its Arrow buffer retains the shared allocation owner.

For the join, three rows need six value words plus one validity word: 56 bytes. The 23-row unit fixture fits in eight charged pages, while the 256-row probe uses 86 charged pages including the partially filled last page. Refusal is terminal and the final charge returns after the last buffer slice drops. The custom lowering does not cover general joins, hash joins, spilled build state, foreign input, or native Arrow kernels outside these two admitted shapes.

### Sharing one node across two queries

The [shared probe](src/bin/probe/shared.rs) places the projection and the join on the same greedy pool and node. Each executes through its own session and query account. The first query produces one batch. The second starts while some of the first query's resources are still held. Swapping the two roles distinguishes the size of the existing owner from the size of the new request. A single-threaded executor controls this overlap. [Admission arithmetic](model.md#two-queries-sharing-a-finite-greedy-pool) describes the assumptions.

| Query | Target | First charge | Rows in first batch | Batches per full drain | Smaller target | Smaller first charge | Batches at smaller target |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Projection | 65,536 | 64,800 | 63 | 1,056 | 64,000 | 63,772 | 1,072 |
| Left join | 64 | 56 | 3 | 86 | 40 | 40 | 128 |

The projection packs each 4,096-row input batch separately. At 63 rows per page, 65 pages of 63 rows and one final row use 66 pages per input batch. Reducing the target yields 66 pages of 62 rows and four remaining rows. The two full-size requests together need **64,856 bytes**.

[Driver](scripts/shared.py) · [80 process records](evidence/shared.jsonl) · [both physical plans](evidence/shared-plans.json) · [per-allocator summary](evidence/shared-summary.csv)

Each row below ran in both directions, five times per allocator with System and jemalloc. For the first three rows the host kept only one byte from the first page, either a UTF-8 value or the right column's validity bitmap, then dropped the batch and stream. The final row kept the first stream open with no surviving result.

| First query | Pool | Second query limit | Pool refusals during first attempt | Second query at original target | After releasing the pin |
| --- | ---: | --- | ---: | --- | --- |
| One-byte pin | 64,856 | Full slab | 0 | Complete | All charges return |
| One-byte pin | 64,855 | Full slab | 2 | Pool error before allocation | Original target completes |
| One-byte pin | 64,856 | Slab minus one | 0 | Query error before allocation | Same query error |
| Open stream, no pin | 64,855 | Full slab | 1 | Complete after reclaim | First stream also finishes |

In the pool-limited case, the first denial prompted a reclaim pass. The retry encountered the same live owner. The caller received **one** terminal error, zero batches and no new backing allocation. At a query limit of 55 or 64,799 bytes the request stopped at the query check. Even a completely empty pool could not accommodate the request under that query limit.

For both errors a fresh execution with the smaller target completed **while the first pin was still live**. The join used 128 batches in place of 86. The projection used 1,072 in place of 1,056. Then the harness released the pin and started one more execution at the original target without changing the query limit. These are explicit new executions after zero published rows. The test does not retry after a partial result.

In the open-stream case, the first grant was 64,800 or 56 with zero live bytes. Reclaim made that capacity available and the two streams returned their full results. All 80 runs had zero uncovered backing events, zero infallible growth and zero charges and reservations after teardown. The observed number of internal attempts is specific to this checkout. The additional snapshots and reference checks allocate control objects, so use the payload counters here for admission analysis.

### File-backed left join

[Stream](src/gate/managed/disk.rs) · [admission model](model.md#a-protected-file-replay-workspace) · [driver](scripts/disk.py) · [process records](evidence/disk.jsonl) · [medians](evidence/disk-summary.csv) · [independent repetition](evidence/disk-repeat/disk.jsonl) · [repeat medians](evidence/disk-repeat/disk-summary.csv)

Could the original left join fund file I/O as well as output within 64 bytes? The checked stream did so with a 24-byte reusable file buffer and one 40-byte slab for two rows. The measured backend, query grant and greedy pool all peaked at **64 bytes**. The resident control used the same output page and peaked at 40 bytes. Both returned each left value from 0 through 255 once. The 43 matches had `rhs = 42 - v` and the other 213 rows had null `rhs`.

The original native observation used a 64-byte pool and a one-byte managed query limit. To separate the effect of raising that limit from changing the execution strategy, the following four controls kept the pool at 64 and changed only the query limit within each pair. The checked configuration uses 8 bytes for I/O, 16 for match bits and 40 for two output rows.

| Path | Query limit | Rows | Batches | Pool peak | Managed grant peak | Pool refusals | Native spills |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Native | 1 | 256 | 4 | 648 | 0 | 10 | 2 |
| Native | 64 | 256 | 4 | 648 | 0 | 10 | 2 |
| Checked file replay | 1 | 0 | 0 | 0 | 0 | 0 | 0 |
| Checked file replay | 64 | 256 | 128 | 64 | 64 | 0 | 0 |

In both native runs the first denied pool request was for 608 bytes with zero reserved. Native execution still completed using legacy reservations, including 2,528 cumulative bytes of infallible growth. The managed query limit had no effect on that path. The checked execution at a one-byte query limit refused its 64-byte request before allocating backing or creating a file. Even the smallest nonempty file layout needs 32 managed bytes. The native operator and the checked implementation both returned all 256 rows when the two limits were 64. Only the checked path kept the measured reservation within the pool limit.

The probe uses the [original SQL and physical tree](evidence/plans.json). It supplies four immutable 64-row batches to the checked lowering. A blocking worker writes the right column once to one anonymous temporary file as little-endian Int64 values. Only the file supplies right candidates during the join. The left side remains a borrowed view of the host table. The host still owns the entire input. The file quota covers 2,048 content bytes independently of memory.

Each pull requests at most one result page. The lease protects the full workspace before the first managed allocation or file creation. Every successful page owns both columns and its validity bits. The execution retires on EOF, error or drop. The probe counts successful logical chunks, including the final short chunk. The machine used Btrfs for temporary files. Page cache hits, device traffic and filesystem block allocation were not measured. There is no forced durability step. The physical plan's own spill counter stays zero because the lab supplies the execution path.

Each pass ran 29 configurations in five shuffled orders under System and jemalloc, with a fresh process per observation. The [probe](src/bin/probe/bounded.rs) validates each pair, the exact subset returned before any refusal and the final release of the pool reservation. The driver checks the first page and terminal I/O counts separately. Across **580 observations**, the two passes agreed on all 58 case and allocator summaries except process high-water RSS. Native I/O is visible through its own spill metrics. The file counters in the archive cover only the checked implementation.

#### One left row per scan

Every successful run below wrote 2,048 bytes and read 524,288 bytes. The rows show how the same limit can pay for larger transfers or more results per page. The first three runs all used the full 64 bytes. A larger buffer reduces calls while leaving the number of full scans at 256.

| I/O bytes | Output bytes | Peak bytes | Batches | Write chunks | Read chunks | Bytes read by first output |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 56 | 64 | 86 | 256 | 65,536 | 4,424 |
| 24 | 40 | 64 | 128 | 86 | 22,016 | 2,384 |
| 40 | 24 | 64 | 256 | 52 | 13,312 | 360 |
| 8 | 24 | 32 | 256 | 256 | 65,536 | 344 |
| 2,048 | 40 | 2,088 | 128 | 1 | 256 | 4,096 |

The 8 + 24 layout refused at 31 bytes. For 24 + 40, setting only the query limit to 63 stopped admission before the pool saw a request. Setting only the pool to 63 produced two internal pool refusals around a reclaim attempt, then one terminal error. A disk quota of 2,047 bytes failed independently with both memory limits at 64. All four failures produced zero result rows, files and managed backend calls.

#### Retained results

These runs kept the 24-byte file buffer and 40-byte pages. Both memory limits equal the budget. The last column counts output owners after the stream terminated and released its buffer. Releasing the retained owners then returned every charge and reservation.

| Consumer | Budget | Result | Rows | Batches | Bytes read | Peak bytes | Retained bytes |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Hold every batch | 5,144 | EOF | 256 | 128 | 524,288 | 5,144 | 5,120 |
| Hold every batch | 5,143 | Refused | 254 | 127 | 522,240 | 5,104 | 5,080 |
| Pin one validity byte | 104 | EOF | 256 | 128 | 524,288 | 104 | 40 |
| Pin one validity byte | 103 | Refused | 2 | 1 | 4,432 | 64 | 40 |

The first page needs one complete scan for left value 0 and 14 chunks to reach right value 41 for left value 1. That costs `2,048 + 14 × 24 = 2,384` bytes. The next page starts by looking for a third output before requesting another slab. At 103 bytes that lookup brought the read total to `2 × 2,048 + 14 × 24 = 4,432` bytes before the slab was denied. Likewise the 5,143-byte run finished scanning for left value 254 before the final allocation failed. It returned 211 null-padded rows among its 254 results. No denied allocation reached the backend. In both cases the next poll returned EOF after the error.

#### Sharing a scan across left rows

The block nested loop keeps one match bit per left position in the same managed allocation as the I/O buffer. For each right value it compares all the left rows in the current block. It emits every match, including duplicates. After the last right value, the clear bits identify which left rows need null padding. A cursor into the host batches lets a block span multiple batches without copying the left rows. This traversal changes row order. The SQL has no `ORDER BY` and the checked nested loop [preserves neither input order](../../datafusion/physical-plan/src/joins/nested_loop_join.rs#L440).

All four layouts peaked at 64 managed bytes. The bitmap and file buffer together consume the space left after reserving one output slab. Each run wrote 2,048 bytes once and returned 256 rows with 213 nulls.

| I/O bytes | Bitmap bytes | Output bytes | Left rows per scan | Batches | Write chunks | Read chunks | Bytes read | Bytes read by first output |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 8 | 40 | 64 | 128 | 128 | 512 | 8,192 | 16 |
| 8 | 16 | 40 | 128 | 128 | 256 | 512 | 4,096 | 16 |
| 24 | 16 | 24 | 128 | 256 | 86 | 172 | 4,096 | 24 |
| 8 | 32 | 24 | 256 | 256 | 256 | 256 | 2,048 | 8 |

With two rows per output, dividing the 24 workspace bytes into 8 for I/O and 16 for the bitmap reduced reads from 524,288 to **4,096 bytes**. The same 65,536 comparisons still ran. Doubling the bitmap to 32 bytes allowed a single scan. It also reduced the output capacity to one row, doubling the number of batches to 256. The fewest read chunks came from a different layout, with 24 bytes for I/O and two scans.

Keeping the 40-byte slab and a 24-byte total workspace preserved all four retention thresholds in the preceding table. With the 16-byte bitmap the short hold had already read 4,096 bytes by the time it refused the final page. The short pin refused after just three 8-byte reads. The first two matching right values were 0 and 1. Reading 2 found a candidate for the next batch. The host received two rows and retained a 40-byte charge after the error.

Increasing just the query limit from 103 to 104 with the pool still at 103 moved that refusal to the pool. It rejected the 40-byte request twice with 64 bytes reserved, once before and once after a reclaim attempt. The query-limited run recorded zero pool refusals. Both runs raised one terminal error and released all but the 40 bytes owned by the pin.

With a one-byte bitmap, the first block contains left values 0–7. Its first two matches are `(7, 35)` and `(6, 36)`, reached after 296 bytes of reads. Finding `(5, 37)` brought that to 304 bytes. The pinned first page and workspace occupied 49 bytes, leaving only 39 of 88 for the next page. Only the first two pairs reached the host. This case checks the order of partial results when the matches span more than one block.

#### Process allocation costs

The [observer](src/bin/probe/meter.rs) starts after table construction, physical planning and specialization. Its window includes stream creation, validation and releasing retained results. Rust Δ is the peak increase in live requested bytes. Positive growth adds each successful allocation and each positive resize increment across the window. Freeing a page lowers the live count without subtracting from cumulative growth. Both metrics include runtime and control allocations in this process.

| Case | Batches | Managed peak | Rust Δ | Positive growth |
| --- | ---: | ---: | ---: | ---: |
| `resident-p40` | 128 | 40 | 14,094 | 72,526 |
| `p40-i24` | 128 | 64 | 14,670 | 225,046 |
| `tile-i8-m16` | 128 | 64 | 14,670 | 225,046 |
| `tile-p24-m32` | 256 | 64 | 14,670 | 429,862 |
| `tile-hold-m16-exact` | 128 | 5,144 | 66,435 | 230,166 |
| `p40-i24-query63` | 0 | 0 | 14,670 | 15,239 |

Both allocators gave the same medians here. At the same page size, cumulative growth stayed constant as the scan count fell from 256 to two. A single scan with one-row pages nearly doubled growth. Even a pre-allocation refusal showed 14,670 bytes of peak Rust growth. The 64-byte bound applies only to the specified managed payload.

**Temporary directory sensitivity.** A fresh run with the default temporary directory changed some allocation medians. A [paired rerun](evidence/disk-tmpdir.csv) changed only the temporary directory setting, from the 77-byte absolute path used for the archive to the four-byte `/tmp` default. Both directories were on the same Btrfs mount. In all 190 pairs where the checked stream created a file, the shorter setting reduced cumulative growth by 73 bytes and left peak Rust Δ unchanged. The 80 pairs with no file, including resident controls and early denials, had identical growth and peak deltas. In the 20 native pairs the shorter setting reduced growth by 1,173 bytes and the peak delta by 219 bytes, with three more reallocations. All result, admission and I/O counters agreed. Path handling contributes to the process measurements even when the managed payload is identical. These exact deltas apply to the two settings on this machine.

#### Protection between polls and during cancellation

The [stream tests](src/gate/tests/disk.rs) also exercise a ten-row input with duplicate matches and a projection with two rows per page. These use smaller inputs than the process measurements.

- **Between polls.** After the host drops the first join page, a 24-byte workspace and a 64-byte protected lease remain. The projection needs 2,064 bytes for two rows. With both streams open, a pool of 2,128 admits the projection. At 2,127 the projection fails before its first batch. The join can still produce its next page. After the host closes the join, a fresh execution of the projection returns all eight rows. The same idle reclaim that worked for the resident join cannot take the protected 40 bytes.
- **Cancellation.** The test pauses a worker immediately after it checks permission to read a chunk. Dropping the polling task retires the query. The unused 40 bytes return immediately. The worker still owns 24 bytes in the tiled run or 8 bytes in the one-row run. On release, one 8-byte read finishes and the remaining nine are skipped. Charges return to zero. The worker checks for cancellation between file operations and during computation. A blocked I/O operation can still delay cleanup.
- **Cancellation while building a page.** Nine copies of 21 all match. A one-byte slice pins the first 40-byte page. The second page already contains a match when the next read pauses. Cancelling the polling task leaves all 104 bytes charged, including the pinned page, the page under construction and 24 bytes for I/O. Once that read returns, only the pinned 40 bytes remain. The slice still contains the same validity bits. Dropping it returns the final charge.
- **Truncation.** After publishing one page, the test truncates the file at the next read. Matches already available from the first chunk can still produce another page. The unsatisfied read terminates the stream with an I/O error. The retained first page still contains two copies of `(41, 1)` and keeps its 40-byte charge until drop.
- **Validity across words.** A separate 67-row input produced 4,225 matches and two null-extended results. A 65-row slab costs 1,056 bytes including two validity words. With a 24-byte buffer and an 8-byte bitmap, peak backing was 1,088 bytes. All 65 full pages had a valid 65th result. The partial final page contained just the two nulls. Both scans together read 1,072 bytes in 46 chunks.

## Correctness checks

| Evidence | Scope actually exercised |
| --- | --- |
| [Ledger tests](src/budget/tests.rs) | 512 seeded ownership traces with up to 128 operations, checked against a map of distinct owners. Capacity and layout overflow, zero bytes, full-overlap grow and shrink, pending failure, unwind, cancellation during backing, alias drop on another thread, queued and blocked send cancellation. Eight queries contend for four pages for 100 rounds. Eight fixed-grant workers cancel mid-allocation. |
| [Loom](src/budget/tests.rs) | The same direct `Ledger` transition functions with a Loom mutex, one shared unit, two queries and concurrent retirement. Does not instrument std, Arrow or the production ledger. |
| [Pipeline tests](src/pipeline/tests.rs) | 128 seeded vectors of length 0–499 and one to four alignment units per page. All three reference paths compared against ordinary Rust outputs. Separate real DataFusion SQL differentials include extreme i64 values and duplicate keys. Short reads, no pre-read on denial, I/O cancellation, worker panic, skew and one blocking thread. |
| [Expression tests](src/repeat.rs) | 256 seeded nullable Int64 vectors. Counts include negatives and zero. Validate exact backing and one-byte-short refusal, oversized rows, checked offset overflow, SQL value equality and retaining only a null bitmap across a denied next poll. Literal `'x'` and regular UTF8 output only. |
| [File join tests](src/gate/tests/disk.rs) | Native SQL multiset comparison with duplicate and wrapping matches, empty and sliced batches, admission before file creation, final-page retention, one-byte pins, protected grants, cancelled reads and a truncated file. |
| [FFI](tests/ffi_owner.rs) | Aligned i64 Arrow C Data export/import preserved the pointer and charge through an imported slice after the original query retired. No arbitrary foreign implementation was tested. |
| [Bounded models](evidence/model.json) | 1,828 direct, 342 lease, 19 progress states. All have a cleanup path. Nine intentionally broken rules produced counterexamples. [Limits of the search](model.md) apply. |
| [Checkout tests](scripts/checkout.sh) | 66 pool tests, two common managed-vector tests, 12 managed integration tests, three spilled outer/anti join tests and 22 single/final aggregate stream tests. All 105 passed. This is a targeted selection. |

The independent lab ran 53 unit tests and one FFI integration test in both debug and release with all features. [Recorded test names](evidence/tests.txt) are separate from the production tests. The lab denies unsafe code in its library. The observers, branch backend adapters and C Data integration test use small audited unsafe interfaces.

## Timing

[Criterion driver](benches/overhead.rs) · [raw iterations and times](evidence/bench-samples.csv) · [medians and 95% bootstrap intervals](evidence/bench-estimates.csv) · [separate local main comparison](fixtures/compare.rs) · [comparison samples](evidence/compare-samples.csv) · [comparison intervals](evidence/compare-estimates.csv)

Release build, System allocator, no GlobalAlloc observer. The allocation, contention and initial branch comparison benchmarks use 40 samples, 700 ms warmup and a target measurement time of two seconds. The [matched SQL suites](#matched-sql-timings) use the separate 20-sample protocol described below. Runs use forward and reverse order of variants within each comparison. Allocation and SQL execution were pinned to CPU 3. The contention group used a CPU set of 0–7, without binding specific workers to particular cores. Timing includes destruction. The tables use Criterion **medians**. Percentages are ratios of medians. Confidence intervals apply to individual estimates. All 3,200 iteration/time pairs from the initial benchmarks are retained.

### Allocation, initialization, freeze and drop

Compare the exact ledger with the same plain MutableBuffer → Bytes owner → Arrow path. Compare the checkout's managed Vec with a normal Vec and Arrow conversion. The managed Vec includes its custom-owner conversion. These are whole operation costs, not just lock latency. Values are nanoseconds, given in forward / reverse order.

| Payload | Plain owner | Exact ledger | Vec | Checkout lease |
| ---: | ---: | ---: | ---: | ---: |
| 128 | 60.5 / 60.9 | 104.2 / 106.6 | 23.4 / 23.3 | 96.8 / 97.2 |
| 4,096 | 87.1 / 85.8 | 132.8 / 129.6 | 42.6 / 42.1 | 115.9 / 115.7 |
| 65,536 | 675.4 / 654.9 | 722.0 / 710.8 | 628.8 / 625.3 | 708.6 / 689.3 |
| 1,048,576 | 11,501 / 11,465 | 11,574 / 11,349 | 11,458 / 11,245 | 11,561 / 11,407 |

For 128-byte blocks the direct overhead was about 44–46 ns. In forward order the exact estimate was 104.24 ns with a 103.83–106.43 ns interval versus 60.47 ns with a 60.18–60.51 ns interval. For 1 MiB even the sign of the exact-minus-plain difference changed with order. Repeated zero initialization, hot allocator state, memory bandwidth and compiler behavior limit inference about other workloads.

### Contention and a single common cap

Each worker allocates and drops 512 zeroed 128-byte blocks per round, without freezing. Worker setup and fixed grant admission occur outside the measured interval. Timing uses a start/end barrier per Criterion sample. Unit is **wall-clock µs per whole round**, forward / reverse. The independent-root control has no common authority. The other two have one 64 MiB node.

| Workers | Separate roots | One lock per node | Fixed grants under one root |
| ---: | ---: | ---: | ---: |
| 1 | 27.4 / 27.4 | 27.5 / 27.5 | 29.9 / 27.4 |
| 4 | 100.6 / 28.0 | 836.2 / 798.7 | 30.7 / 109.5 |
| 8 | 108.8 / 42.9 | 2,166.3 / 2,257.2 | 31.0 / 85.9 |

The shared mutex dominated this small-block workload. At eight workers the reverse-order 95% interval was 2,235.5–2,265.0 µs for shared and 68.1–97.6 µs for fixed. Scheduling variability is substantial, even between independent roots. No reliable ranking of separate and fixed follows. The measurements do not include the cost of repeated refill/reclaim, idle fragmentation or fairness under pressure. This motivates coarse local grants and measuring their utilization before introducing dynamic lease complexity.

### SQL and branch comparison

Each iteration clones a prepared DataFrame and calls `collect`, including physical plan creation, root lifecycle, execution and result collection. Registration, initial SQL parsing and correctness checks are outside the timed loop. One partition, 131,072 rows, 4,096-row batches, 64 MiB limits, no forced spill. On the checkout, managed versus legacy changed median time by +7.80% / +4.71% for identity, +0.88% / +0.86% for 128 cyclic keys and −3.65% / −3.45% for 65,536 cyclic keys. This is the checkout's existing opt-in aggregation, not the experimental allocator applied to a whole SQL engine.

To check branch effects, [compare.sh](scripts/compare.sh) also builds the same SQL driver against a local `git archive` of `55de86155` and the working checkout. Both binaries use Rust 1.100 and their generated manifests start from the lab lockfile. Main is the local parent baseline, not the newer remote tip. The clustered case uses 128 contiguous groups. A deterministic generator with seed 50,505 produces 56,683 groups in the random case. The driver validates every key and sum before timing. Values are µs per query, forward / reverse.

| Workload | Local main | Checkout legacy | Checkout managed | Managed vs checkout legacy |
| --- | ---: | ---: | ---: | ---: |
| Identity | 31.75 / 31.46 | 32.15 / 31.02 | 33.95 / 34.00 | +5.61% / +9.63% |
| Clustered keys | 597.40 / 606.81 | 613.19 / 616.43 | 614.60 / 625.40 | +0.23% / +1.46% |
| Random keys | 2,244.56 / 2,295.53 | 2,322.28 / 2,325.84 | 2,349.25 / 2,395.30 | +1.16% / +2.99% |

For random keys, managed versus local main was +4.66% / +4.35%. Some of that difference already exists with managed mode off. Cross-binary code layout, hash seeds, frequency, scheduling and compilation can affect timings. Two orders on one host do not isolate causes or support a universal overhead estimate. In particular, do not extrapolate the repeating-key result to a fully mediated plan. Missing performance evidence includes multi-query throughput and tails, real codec workspaces, spill amplification, foreign consumers and memory-constrained workload mixes.

### Matched SQL timings

[Shared benchmark](benches/bounded/engine.rs) · [checkout adapter](benches/bounded.rs) · [local main adapter](fixtures/bounded_main.rs) · [driver](scripts/matched.sh) · [raw samples](evidence/matched-samples.csv) · [medians and 95% intervals](evidence/matched-estimates.csv)

The [first 12 estimates](evidence/bounded-bench.csv) included SQL planning on the native side alone. They remain a historical record. The second run compares identical timing windows.

- **End to end** starts at `ctx.sql`, builds a physical plan, checks it for the managed path, opens a new execution and drains the results.
- **Prepared** starts with the same unexecuted physical plan or its prevalidated specialization. Native execution calls `reset_plan_states` inside each iteration to avoid sharing a completed join build. Each managed execution acquires a fresh lease.
- The host constructs the table and session outside both windows. Before timing, the driver checks the full output once end to end and twice from prepared plans, including join multiplicities and nulls, and checks that the pool drains. Timed calls consume every batch and verify the row count.
- Both builds have a finite 64 MiB pool. The checkout enables the managed node and sets a 64 MiB query budget on both paths. Local `main` lacks that API. The benchmark uses resident input, ordinary streaming consumption and a System allocator without the allocation observer. The checked join replays resident rows. These are different implementations of the same two SQL shapes.

Each cell gives **forward / reverse median microseconds** on CPU 3. The second pass reverses the build, scope and case order. Criterion used 20 samples per cell per order, 500 ms warmup and a one-second target. The 124 estimates cover 2,480 raw samples. Each confidence interval describes one median.

The number after `/` in the workload column is the input row count. The projection's full page is 4,212,740 bytes. At a 64 KiB target the ascending projection takes up to 64,800 bytes per slab. The join has a 64-row batch cap, so the same target needs just 1,032 bytes. Join pages of 56 and 24 bytes hold three rows and one row respectively.

| Scope | Workload | Main native | Checkout native | Checked full page | Checked 64 KiB target | Checked 56 B | Checked 24 B |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| End to end | `control/65536` | 34.5 / 34.8 | 35.4 / 36.1 | — | — | — | — |
| End to end | `wide/8192` | 655.4 / 629.8 | 637.5 / 635.1 | 573.9 / 560.1 | 414.5 / 415.0 | — | — |
| End to end | `wide/65536` | 3,792.9 / 3,826.7 | 3,908.7 / 3,858.1 | 3,237.1 / 3,295.8 | 2,384.8 / 2,369.5 | — | — |
| End to end | `nlj/64` | 278.0 / 277.1 | 280.9 / 281.8 | — | 201.8 / 203.1 | — | 219.8 / 222.4 |
| End to end | `nlj/256` | 840.0 / 841.2 | 842.7 / 845.7 | — | 272.5 / 272.5 | 293.2 / 295.1 | 340.3 / 343.3 |
| End to end | `wide-grouped/8192` | 615.7 / 621.9 | 646.9 / 620.1 | — | 414.9 / 418.5 | — | — |
| End to end | `nlj-grouped/256` | 1,012.5 / 1,017.2 | 1,014.9 / 1,017.4 | — | 474.1 / 465.4 | — | — |
| End to end | `wide-shuffled/8192` | 635.8 / 632.0 | 659.4 / 639.1 | — | 414.7 / 415.6 | — | — |
| End to end | `nlj-shuffled/256` | 1,128.3 / 1,138.3 | 1,133.7 / 1,136.3 | — | 482.1 / 471.0 | — | — |
| Prepared | `control/65536` | 6.8 / 6.8 | 7.3 / 7.2 | — | — | — | — |
| Prepared | `wide/8192` | 456.0 / 454.7 | 484.7 / 457.0 | 384.1 / 382.6 | 287.9 / 279.2 | — | — |
| Prepared | `wide/65536` | 3,583.9 / 3,581.0 | 3,817.9 / 3,595.6 | 3,005.1 / 3,007.7 | 2,274.9 / 2,205.0 | — | — |
| Prepared | `nlj/64` | 62.5 / 62.2 | 63.0 / 62.6 | — | 10.4 / 10.3 | — | 27.9 / 28.3 |
| Prepared | `nlj/256` | 615.0 / 612.7 | 616.1 / 614.0 | — | 80.4 / 77.8 | 102.3 / 100.0 | 149.4 / 149.6 |
| Prepared | `wide-grouped/8192` | 439.1 / 471.6 | 477.7 / 447.2 | — | 282.8 / 280.6 | — | — |
| Prepared | `nlj-grouped/256` | 781.1 / 788.3 | 779.1 / 785.7 | — | 265.7 / 267.4 | — | — |
| Prepared | `wide-shuffled/8192` | 458.0 / 461.0 | 483.3 / 456.8 | — | 281.0 / 281.3 | — | — |
| Prepared | `nlj-shuffled/256` | 894.5 / 889.6 | 891.5 / 892.6 | — | 273.0 / 273.1 | — | — |

The grouped and shuffled cases both contain equal counts of 21 and 90. A fixed-seed shuffle changes the order. In both join cases a multiset check requires 16,384 matches of (21, 21) and 128 null-extended rows. The checkout's native prepared join took 779–786 µs grouped and 892–893 µs shuffled. The checked projection at 8,192 rows stayed around 281 µs in the two layouts with a 64 KiB target. No hardware branch events were measured.

An independent repetition used the same two orders and produced a further [2,480 samples](evidence/matched-repeat-samples.csv) and [124 estimates](evidence/matched-repeat-estimates.csv). Across the 124 matching build, order, scope and workload combinations, the absolute relative change from the first pass had median 0.85% and maximum 8.60%. The largest change was the prepared local main projection with 8,192 grouped inputs. The table retains the full first pass. No timing was selected according to its rank.

For the ascending 256-row join, a 56-byte page produced 86 batches. End-to-end medians were 293–295 µs, versus 100–102 µs with a prepared plan. The two timing windows answer different questions. The 64 KiB target on the 65,536-row projection needed 1,056 batches yet ran faster than 16 full pages in both orders. Batch counts alone do not predict elapsed time. The specialized kernels, different task guards and independent binaries prevent attributing these differences solely to the cost of memory accounting.

### File replay timings

[First samples](evidence/replay-samples.csv) · [estimates and intervals](evidence/replay-estimates.csv) · [repeat samples](evidence/replay-repeat-samples.csv) · [repeat estimates](evidence/replay-repeat-estimates.csv)

The [matched driver](scripts/matched.sh) with `--replay` uses the same two timing windows, inputs, CPU, compiler settings and 20-sample protocol as the preceding comparison. Both builds give each join a **64-byte greedy pool**. The checkout also sets a 64-byte managed query limit. The identity control retains 64 MiB. Untimed runs check every output pair and its multiplicity, execute the prepared plan twice, check pool cleanup and confirm native spills on both builds. The [process measurements](#file-backed-left-join) explain how native execution can still reserve more than 64 bytes.

Each file-backed iteration creates its own file, writes the right column, reads it back, drains the result and closes the file. The host table remains resident. Planning is included only in the end-to-end window. Timing includes the stream's own logical I/O counters. The process allocation observer is disabled. A [separate preflight](evidence/file-preflight.txt) checks every file configuration in this timing run and the following page-size comparison, including actual charges, output batch counts and file traffic.

Cells show forward / reverse medians in **microseconds**. The three checked columns all use 40-byte slabs holding two rows. Row replay uses a 24-byte I/O buffer. Block replay uses 8 bytes for I/O and 16 for the match bitmap.

| Scope | Workload | Main native | Checkout native | Resident | Row replay | Block replay |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| End to end | `control/65536` | 35.4 / 35.2 | 35.8 / 35.7 | — | — | — |
| End to end | `nlj/256` | 1,025.2 / 1,024.3 | 1,038.6 / 1,046.6 | 300.1 / 295.0 | 3,339.6 / 3,362.5 | 980.1 / 976.6 |
| End to end | `nlj-grouped/256` | 1,191.8 / 1,194.5 | 1,201.3 / 1,212.1 | 2,563.5 / 2,577.7 | 32,825.3 / 32,958.1 | 30,847.7 / 30,674.4 |
| End to end | `nlj-shuffled/256` | 1,307.3 / 1,310.0 | 1,319.3 / 1,327.0 | 2,597.3 / 2,607.9 | 32,915.6 / 32,907.4 | 31,110.9 / 30,988.9 |
| Prepared | `control/65536` | 8.5 / 8.6 | 8.9 / 9.0 | — | — | — |
| Prepared | `nlj/256` | 714.9 / 712.9 | 729.1 / 737.0 | 102.9 / 108.1 | 3,049.4 / 3,059.6 | 680.7 / 689.9 |
| Prepared | `nlj-grouped/256` | 874.1 / 878.6 | 888.3 / 897.8 | 2,370.9 / 2,393.1 | 32,616.2 / 32,200.9 | 30,835.0 / 30,116.7 |
| Prepared | `nlj-shuffled/256` | 993.0 / 993.9 | 1,003.9 / 1,013.6 | 2,412.7 / 2,419.1 | 33,205.6 / 32,900.4 | 30,972.2 / 30,456.8 |

On ascending input, the ratio of row to block time was 3.41 / 3.44 end to end and 4.48 / 4.43 with a prepared plan. Both layouts made the same 65,536 comparisons. The 128-fold reduction in logical bytes translated into a smaller change in elapsed time.

Both duplicate-heavy inputs produced 16,512 rows. Each checked implementation now emitted 8,256 batches, up from 128. The row and block methods still read 524,288 and 4,096 bytes respectively. The end-to-end ratios narrowed to 1.06 / 1.07 grouped and 1.06 / 1.06 shuffled. Even the faster file method took over 30 ms, against about 1.2–1.3 ms natively. Each file-backed pull submits work to a blocking thread, including a final check for EOF. The difference includes scheduling, slab allocation, Arrow batch construction and draining. These measurements cannot isolate the cost of any one of those operations.

The following sweep uses the same 256 ascending input values with both limits fixed at 64 bytes. The three numbers in the first column give the I/O, bitmap and output bytes. A zero bitmap selects one scan per left row.

| Layout | Batches | Read chunks | End to end | Prepared |
| --- | ---: | ---: | ---: | ---: |
| `24 + 0 + 40` | 128 | 22,016 | 3,339.6 / 3,362.5 | 3,049.4 / 3,059.6 |
| `40 + 0 + 24` | 256 | 13,312 | 2,771.8 / 2,776.6 | 2,450.4 / 2,414.5 |
| `16 + 8 + 40` | 128 | 512 | 920.1 / 919.8 | 640.1 / 637.8 |
| `8 + 16 + 40` | 128 | 512 | 980.1 / 976.6 | 680.7 / 689.9 |
| `24 + 16 + 24` | 256 | 172 | 1,337.1 / 1,335.8 | 1,050.9 / 1,046.4 |
| `8 + 32 + 24` | 256 | 256 | 1,424.0 / 1,419.3 | 1,128.3 / 1,123.5 |

The fastest measured end-to-end layout in both orders used four scans and two rows per page. It read twice as many bytes as the two-scan, two-row layout, with the same 512 read chunks and half the write chunks. The one-scan variant yielded only one row per batch and took about 1.42 ms. Minimizing bytes read or read calls alone would have selected different layouts.

Each pass recorded 1,680 sample pairs across 84 estimates. Comparing the two passes, the absolute relative change had median 0.45% and maximum 4.50%. The largest change was for the prepared resident join with ascending input. All four measurements of the four-scan layout, across orders and passes, fell between 919 and 924 µs end to end. The six file layouts kept the same ranking on this host. These short, cache-sensitive runs give no general ordering for larger files or other devices.

### Output page size at fixed file traffic

[First samples](evidence/pages-samples.csv) · [estimates and intervals](evidence/pages-estimates.csv) · [repeat samples](evidence/pages-repeat-samples.csv) · [repeat estimates](evidence/pages-repeat-estimates.csv)

Why did the benefit of fewer scans shrink on the two duplicate-heavy inputs? The [`--pages` run](scripts/matched.sh) fixes the greedy pool and checkout query limit at **1,056 bytes** for every join, including the narrow-page controls. The same 8-byte file buffer and 16-byte match bitmap work with either output size. Every checked file execution writes 2,048 bytes in 256 chunks, then reads 4,096 bytes in 512 chunks over two scans. Both native builds still reported two spills per join in preflight. The identity control retains its 64 MiB pool.

The 40-byte slab holds two rows. The 1,032-byte slab holds 64 rows, with 128 value words and one validity word. Adding the 24-byte workspace brings the respective file layouts to **64 and 1,056 managed bytes**. The wider slab cuts the number of pages by a factor of 32, from 128 to 4 for the ascending input and from 8,256 to 258 for each duplicate-heavy input. The resident measurements use the same two output widths without a file workspace.

Values are forward / reverse median microseconds under the same timing protocol. Column suffixes give slab size in bytes.

| Scope | Workload | Main native | Checkout native | Resident 40 | Resident 1,032 | Block 40 | Block 1,032 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| End to end | `control/65536` | 35.4 / 35.0 | 36.1 / 35.8 | — | — | — | — |
| End to end | `nlj/256` | 1,025.1 / 1,021.2 | 1,028.3 / 1,037.9 | 298.8 / 298.4 | 268.2 / 269.1 | 973.1 / 984.1 | 516.6 / 518.0 |
| End to end | `nlj-grouped/256` | 1,191.7 / 1,185.8 | 1,198.5 / 1,202.2 | 2,585.8 / 2,577.8 | 438.3 / 442.8 | 30,965.9 / 30,758.9 | 1,625.5 / 1,612.0 |
| End to end | `nlj-shuffled/256` | 1,301.0 / 1,300.3 | 1,319.9 / 1,311.6 | 2,609.9 / 2,599.2 | 447.4 / 452.0 | 31,060.1 / 30,754.7 | 1,632.9 / 1,623.9 |
| Prepared | `control/65536` | 8.6 / 8.7 | 8.7 / 9.1 | — | — | — | — |
| Prepared | `nlj/256` | 712.3 / 709.3 | 724.5 / 725.8 | 104.7 / 104.6 | 74.0 / 74.8 | 680.9 / 677.8 | 256.7 / 255.8 |
| Prepared | `nlj-grouped/256` | 870.2 / 871.6 | 892.1 / 897.3 | 2,378.4 / 2,378.2 | 251.0 / 251.3 | 30,376.4 / 29,662.5 | 1,329.3 / 1,289.0 |
| Prepared | `nlj-shuffled/256` | 991.9 / 983.4 | 1,006.8 / 992.5 | 2,406.7 / 2,397.8 | 257.0 / 257.6 | 30,564.2 / 29,927.1 | 1,317.3 / 1,309.7 |

The ratio of narrow to wide end-to-end time on the file path was 1.88–1.90 for ascending input and 18.94–19.08 for the two duplicate-heavy inputs. On the latter two, the resident ratios were 5.75–5.90. Fewer batches also saved time without a file or blocking task. The file path saved about 29 ms on those inputs while reading exactly the same right values. Increasing page width still left the file variant slower than the native join on both duplicate-heavy inputs.

Each pass retained 1,600 sample pairs and 80 median estimates. The absolute relative change across matching estimates had median 0.53% and maximum 7.73%. The largest change was the narrow grouped file join, which rose to 33.36 ms in the second forward run. Across both passes and both orders, the two duplicate-heavy inputs took 30.63–33.36 ms with small file-backed pages and 1.61–1.63 ms with large pages. The time ratios ranged from 18.88 to 20.65.

For this stream, first reserve the I/O buffer, match state and a complete output page. With sufficient room and many expected results, increasing output capacity can repay its extra 992 bytes. Reserving just 64 bytes remains useful for establishing feasibility. The timings depend on the host table, one process pinned to a single CPU, immediate file rereads without a cache reset and the choice to hand off each page to a worker. The wider layout requires the larger grant throughout execution, even between successive polls.

### Final driver check

The final driver uses a separate local main executable for each suite and checks the charge and reserved grant of every file-backed page before timing. Each run rebuilt the corresponding main adapter and ran the matrix in both orders on CPU 3. The original resident suite now uses the same harness as the file experiments. All three suites retain the end-to-end and prepared windows defined [above](#matched-sql-timings).

The following table compares the final run to the first run using the absolute relative change of each corresponding median. The preceding tables retain their original observations. The final check remains separate from the same-version repetition.

| Suite | Matched medians | Final sample pairs | Median change | Maximum change |
| --- | ---: | ---: | ---: | ---: |
| `--matched` | 124 | 2,480 | 5.11% | 10.85% |
| `--replay` | 84 | 1,680 | 0.50% | 3.64% |
| `--pages` | 80 | 1,600 | 0.59% | 5.48% |

The following end-to-end medians in **microseconds** compare the checkout's native path with two checked layouts on the same input and budget. Each cell gives forward / reverse. The layout names match the raw records. `managed` gives the resident page target, `row` gives the file buffer and output bytes, and `tile` gives the file buffer, match bitmap and output bytes in that order.

| Suite | Workload | Layout A | Layout B | Native | A | B |
| --- | --- | --- | --- | ---: | ---: | ---: |
| `--matched` | `wide/65536` | `managed-4m` | `managed-64k` | 3,569.2 / 3,598.3 | 3,014.8 / 2,996.2 | 2,238.9 / 2,249.7 |
| `--matched` | `nlj/256` | `managed-56` | `managed-64k` | 802.3 / 801.9 | 286.8 / 288.9 | 265.5 / 264.4 |
| `--replay` | `nlj/256` | `row-24-40` | `tile-16-8-40` | 1,033.8 / 1,031.0 | 3,349.9 / 3,350.5 | 918.1 / 923.1 |
| `--pages` | `nlj-grouped/256` | `tile-8-16-40` | `tile-8-16-1032` | 1,215.4 / 1,210.0 | 31,068.9 / 30,912.7 | 1,618.6 / 1,615.3 |
| `--pages` | `nlj-shuffled/256` | `tile-8-16-40` | `tile-8-16-1032` | 1,323.4 / 1,316.2 | 31,027.5 / 31,168.6 | 1,631.6 / 1,634.9 |

In the resident suite, 113 of 124 medians fell. The checkout's unchanged identity query went from 35.4 / 36.1 µs to 32.9 / 33.1 µs. The largest change went in the other direction. The prepared native projection of 65,536 rows on local main rose from 3.58 to 3.97 ms in reverse order. These shifts also affect paths without managed allocations. Compare layouts within a run. With a 64 MiB pool, the 64 KiB target still took less time than the full page for the projection and the three-row page for the join.

At 64 bytes, all six file layouts kept their earlier ranking. The fastest layout read 8,192 bytes in four scans. The layout with the fewest bytes read needed one scan but produced twice as many output pages. At 1,056 bytes the two layouts in the last two rows read the same 4,096 bytes. Changing just the output capacity reduced end-to-end time by a factor of 19.02–19.20 across those four comparisons. Native execution remained faster on both duplicate-heavy inputs.

[Final resident samples](evidence/matched-final-samples.csv) · [resident estimates](evidence/matched-final-estimates.csv) · [final replay samples](evidence/replay-final-samples.csv) · [replay estimates](evidence/replay-final-estimates.csv) · [final page samples](evidence/pages-final-samples.csv) · [page estimates](evidence/pages-final-estimates.csv)
