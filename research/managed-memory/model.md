<!-- SPDX-License-Identifier: Apache-2.0 -->

# Managed capacity model

This is the contract proposed for strict execution. [The reference implementation](src/budget.rs) tests the direct and fixed-share cases. [The bounded model](scripts/model.py) checks selected transitions. Neither establishes coverage of the production engine.

## What the number buys

One authority controls a finite node budget `B`. Every execution gets its own finite budget `Bq` under that authority. Concurrent query limits can sum to more than `B`. A node cache or host result store can be another account with its own cap. Distinct authorities with independent limits do not enforce a common cap.

An **allocation** is a backing object, identified by ownership, independent of its current address, view, logical length, partition or batch. Let `c(a)` be a deterministic conservative upper bound on the payload capacity the selected backend will expose for the layout, including padding and unused capacity. Record it in a private permit. For the reference backend `c(n) = checked_round_up(n, ALIGNMENT)`, followed by a checked Rust `Layout`. Here `ALIGNMENT = 128`. A zero-size request is allowed and has no payload. Zero-length arrays may still own nonzero capacity.

The backing interval starts when storage is obtained and ends only after deallocation returns. An arena charges its entire extent once. A suballocation consumes a nonoverlapping part of that extent. Returning a part does not release the extent to the node. For an allocator whose actual usable size may exceed the request, expose only the contracted capacity or require an advance size-class bound. Rounding, bookkeeping and private memory that the backend keeps for itself stay in the host's headroom. In particular, this contract does **not** bound allocator residence or RSS.

Let `Aq` be the set of distinct live managed backings sponsored by account `q`. A permit can also cover an in-flight attempt with no storage yet, or a completed deallocation whose refund has not linearized. Let `Pq` count all these authorized bytes including the live ones, `Iq` be reserved idle capacity, and `Gq` the account grant. Summations use mathematical integers. Implementations reject unrepresentable layouts, products, sums, and offsets before any mutation.

```text
Lq = sum(c(a) for a in Aq)
0 <= Lq <= Pq <= Gq = Pq + Iq <= Bq
0 <= L = sum(Lq) <= sum(Gq) <= B
Aq and Ar are disjoint for q != r
```

With delegation, replace a parent permit for a child grant by the child's breakdown when computing `Pq` and `Iq`. Equivalently, sum the direct pending/live charges and the full grants of immediate children at each parent. **Never add a child's used bytes on top of its grant.** A separately accounted legacy envelope or dedicated control arena, if present, is a sibling debited once from `B`. An unbounded external allocation cannot be justified with an estimated envelope.

The observable counters are deliberately distinct.

| Quantity | Meaning | How it can diverge |
| --- | --- | --- |
| Logical length | Rows, visible bytes, selected ranges | A one-row slice can pin a whole slab. |
| Logical reservation `R` | A claim made by an operator or policy pool | May be an estimate, a duplicate, late, idle, or absent. No universal inequality to `L`. |
| Authorized `G` | A hard commitment for a direct attempt or delegated capacity | May include idle grants and protected workspace. |
| Live requested bytes | Successful layouts still owned, counted once | Includes ordinary Rust allocations when measured process-wide. A realloc hook sees only the returned net change. |
| Allocator allocated, active, resident | Allocator-specific in-use sizes, pages and resident estimate | Includes rounding, caching and metadata according to allocator semantics. |
| RSS and high-water RSS | OS snapshots for the whole process | Code, shared mappings, stacks, allocator retention, faults, unrelated work and setup all matter. |

A useful diagnostic is `D(t) = A_rust(t) - R(t)` with a matched baseline, event order and scope. It can be negative. `max D(t)` generally differs from `max A_rust(t) - max R(t)`. An independent payload observer measures a different fact again. See [measurements](measurements.md).

## Transitions and invariants

| Operation | Precondition and linearization | Effect |
| --- | --- | --- |
| Admit | Account open, layout valid, single critical section checks `n <= Bq - Gq` and `n <= B - sum(Gq)`. For a local grant, check `n <= available` under its own lock. | Install a unique pending permit and debit capacity **before** calling the backend. No callback, allocation, blocking I/O or await while holding this lock. Refusal has no effect. |
| Back | The attempt owns a pending permit. | Call a sealed fallible backend outside locks. The returned capacity must respect `c`. On failure, destroy any private partial payload before dropping its permit. |
| Publish | Under the same account lock, recheck open. | Move storage and permit into a single private owner. If closed, destroy storage before rollback. A race won by publish can leave an already authorized output alive after close. |
| Share | Clone, slice, enqueue, cache, export or project an existing owner. | Extend its lifetime. Change neither grant nor sponsor. A detached deep copy is a fresh attempt. An address map or batch wrapper is insufficient. |
| Replace | Validate the whole new layout. Retain the old owner. | Authorize the **entire** new block, allocate, copy initialized data, swap, drop the old reference. Errors preserve the old contents. A moving shrink also needs overlap. A verified in-place-only backend may charge just growth and refund shrink after it succeeds. |
| Close | Last root EOF/drop, error, explicit cancellation or unwinding of the execution guard. | Reject new draws. Cancel dependents. Return only unused grants. Already backed bytes, attempts, file writes and foreign results stay charged. Keep the account reachable for late frees. |
| Free | Last owner gone and no outstanding backend operation. | Finish payload destruction first, then return its private permit once. Return capacity to an active lease as idle or directly up the tree on retirement. |
| Reclaim | Only idle bytes above a protected floor are eligible. | Atomically remove those bytes before reissuing them. Requesting spill, eviction or cancellation frees zero bytes by itself. |

A consumer evaluating a replacement cannot decrement the old owner while it is still in use. With old capacity 64, new 96 and a limit of 128, the final size fits but a moving resize needs 160. Refusal is correct. A logical shrink or truncate can simply retain the old charge.

### Leases and rollback

For a lease let `C` be capacity and `U` all charged bytes, **including attempts**. Let `F` be its installed floor while active and zero once retired. Enforce `C >= max(U,F)`. A floor limits reclamation. It is not a second copy of the grant and does not guarantee `F` free bytes if other state uses them. Dedicated emergency pages must be disjoint from ordinary data.

A failed allocation may have increased capacity by `g`. Another worker can have reused or reclaimed that capacity meanwhile. Under the lease lock first remove this attempt's charge, then compute

```text
keep = max(U_after, active_floor)
idle = C - keep
refund = idle if retired else min(g, idle)
C_after = C - refund
```

The checkout's active rollback uses `min(g, C - U_after)`. A 64-byte floor, 65-byte request, growth by 64, concurrent reclaim of 63 and backend failure leave `C=1`. The corrected rule returns one byte at rollback, leaving 64. Neither rule needs to invent a grant to get back to the former state. [Witness](src/bin/witness.rs) and [bounded lease search](evidence/model.json) cover this race independently. This is a proposed fix, not a change to the checkout.

### Two queries sharing a finite greedy pool

For the controlled [two-query experiment](measurements.md#sharing-one-node-across-two-queries), assume two zero-floor leases, no competing work, exact charges, and a fresh second query. Let `P` be the pool limit, `Q` the second query's limit, `L` the first query's live backing and `C` its cached grant. The second query asks for one slab of `B` bytes.

- If `B > Q`, the [query check](../../datafusion/execution/src/memory_pool/managed/ledger.rs) fails before the pool sees a request. Dropping the first query's results cannot make that request fit.
- If `B <= Q` and `C + B <= P`, the request fits immediately.
- If `C + B > P` but `L + B <= P`, a pool refusal can prompt the manager to reclaim idle capacity. In this schedule the idle lease is available to reclaim, so a retry can succeed.
- If `L + B > P`, the live allocation prevents admission. A one-byte Arrow slice can keep `L` equal to the full slab after the producing query retires.

This argument depends on having no other consumers, an available lease lock, and no rounding beyond the measured layout. Concurrent execution can make idle capacity unavailable to the reclaim pass. A stream already in a terminal error state cannot be resumed by dropping a competing owner. A retry in the experiment starts a new execution after zero published rows.

### A protected file replay workspace

The [file-backed left join](src/gate/managed/disk.rs) makes one change to that admission argument. An active lease can protect an output slot between polls even when the consumer has dropped the last batch. With floor `F`, reclaim must leave at least `max(L, F)` bytes in the lease. After retirement only live charges remain.

For the checked self-join let `n` be the number of non-null Int64 input rows. The right file contains `D = 8n` bytes. The host owns the immutable left input. Let `I` be a positive multiple of eight for the reusable file buffer, `M` the bytes of match state in managed storage and `A` the capacity of one result slab. For a page target `p` and batch limit `b`, use the largest legal row count `r` satisfying both constraints.

```text
1 <= r <= b
A = 8 × (2r + ceil(r / 64)) <= p
F = I + M + A
```

For nonempty input, require room for `D` in the file quota and obtain `F` in a single floor request before creating the file or requesting backing. Empty input needs neither. The same bytes serve writes and reads in succession. While scanning, `k` distinct live output slabs, including a slab under construction, require `I + M + kA` backing bytes. The floor covers the first slab. Each additional live slab needs its own space. A one-byte slice can keep a whole slab live.

With `z > 0` output rows, retaining every result requires `I + M + ceil(z / r) × A` bytes. The partial last batch still owns a full slab. The stream looks for the next result before allocating a slab so an exact-fit final batch can reach EOF. A denied allocation can therefore follow additional reads. The stream terminates on denial and never publishes the candidate row. At EOF or error the file buffer and match state are released, leaving only retained slabs. A cancelled worker may continue to own its workspace until its blocking operation returns.

With `M = 0`, one scalar flag covers a single left row, so `T = 1`. With `M > 0`, a bitmap holds one bit per left position and `T = 8M`. The cursor resets the bits for each block of up to `T` rows. Equal values at different positions have independent bits. A set bit records that the left row matched at least once. It suppresses only null padding, never further matches. Once a scan ends, each remaining clear bit in the current block produces exactly one unmatched row. This traversal may reorder the results. It depends on a plan with no required output ordering.

The full join writes `D` bytes once and reads `D × ceil(n / T)` bytes. Each scan makes `ceil(D / I)` successful logical chunk reads including a possible short final chunk. Grouping left rows reduces rescans. It leaves the `n²` comparisons intact. These counts describe logical file operations and exclude the filesystem cache, control objects, runtime stacks and the preloaded table.

For a successful nonempty drain the [file stream](src/gate/managed/disk.rs) submits `ceil(z / r) + 1` blocking jobs. The first job materializes the right side and produces the first page. Each remaining page takes another job and the final poll checks for EOF. These job counts follow from this implementation. A job can consume many chunks, or emit rows already available without reading a new chunk.

This separates two costs. The number of scans depends on the left input size and bitmap. The number of output pages depends on result cardinality and slab capacity. In the [fixed-traffic comparison](measurements.md#output-page-size-at-fixed-file-traffic), 128 copies each of 21 and 90 produced `128² + 128 = 16,512` rows. Two scans sufficed at both page sizes. Changing the page capacity from two to 64 rows reduced blocking submissions from 8,257 to 259. The same change also reduced allocations and transfers to the consumer.

### Direct and delegated reference implementation

[Node](src/budget.rs) preallocates account slots. Authorization and publication are distinct mutex operations. The private pending permit is built immediately after successful authorization with no fallible intervening work. Before publication Rust drops the later-created local buffer first on error. After publication `Block` declares the payload before its permit so fields drop in that order. `Bytes::from_owner` keeps that same object under Arrow. No raw ledger mutation or resizing interface escapes. The optional `Stats.live` measures directly **published** blocks. It omits backed, unpublished attempts and can conservatively include a just-freed block. `held` includes them and bounds the payload.

`Run::partition` consumes a root guard. One atomic request reserves the checked sum of all shares and closes the direct account. A pending balance splits into one parent permit per worker. Earlier direct results can still exist. There is no second delegation level. Worker operations use local admission. Their parent permits stay fixed until worker retirement, when idle capacity is returned immediately. Subsequent local destruction returns an equal amount to the parent. The root sees the grants, not a cross-thread increment on every publication. Only child-to-parent locking is possible. The owning coordinator must close **all** worker guards on cancellation. Merely keeping a clone of a worker heap cannot keep that worker open.

## Why the bound follows under the contract

Start with no grants. Successful admission is the only transition that can increase root commitment and its check and increment are indivisible. A delegation partitions existing capacity, so summing over the tree preserves the inequalities. Backing can add at most the amount of an existing permit. Sharing adds no backing. Replacement is composition of admission, backing and release. Drop and rollback cannot release a permit for which backing exists. Reclamation removes only slack under the same serialization as use. Retirement can shrink slack or reject new work but cannot erase a live liability. These facts give an inductive safety argument for the transitions, including arbitrary interleavings at their linearization points.

This argument assumes correct checked arithmetic, a truthful backend with no hidden payload allocations, non-panicking finalizers, no escaping mutable owner, and complete mediation of the claimed paths. The prototype tests unwind before and after publication. It cannot recover from abort, an allocator contract violation, arbitrary unsafe code, `mem::forget`, cycles that never drop or a leaked foreign release callback. There is no safe timeout that can make retained storage free. Ordinary limits must be signaled as errors before allocator pressure. OS exhaustion outside the envelope is a separate operational risk.

## Progress contract

An allocation attempt never waits for another allocation to die. Locks serialize finite bookkeeping only. Operators can retry **outside** those locks after an observable release, a strictly smaller legal request, or a bounded spill step. Limit retries and select a controlled error if the request still cannot fit. Avoid waiting for sibling progress when the scheduler has not started all siblings. Workers must be cancellable while sending and release queued owners on shutdown. Never poll another input or replay a volatile expression to compensate for a failed output grant.

For an external sort with page size `p`, the experiment obtains `3p` before reading, uses two input pages and one output page, then drops all three before streaming one output page per poll. Each merge halves the remaining run count up to rounding. For finite input, completing I/O and fair scheduling this terminates. A pinned result can block another draw, which returns a terminal resource error. Disallowing memory waits avoids a class of resource cycles. Liveness of arbitrary channel graphs, distributed task barriers, host-held results and hung I/O requires the additional execution protocol in the [RFC](RFC.md).

## Executable checks and scope

Run `python3 scripts/model.py --check evidence/model.json`. Breadth-first search checks all reachable states of these finite machines and computes reverse reachability to fully drained states.

| Machine | Bounds | States | Directed transitions | States with a cleanup path |
| --- | --- | ---: | ---: | ---: |
| Direct | Root 4, accounts 3 and 2. Four fixed slots of size 1, 2, 1, 2. At most two references per backing. | 1,828 | 8,452 | 1,828 |
| Lease | Capacity at most 4, active floor and quantum 2, two attempts, sizes 1 through 4, reclaim and retirement | 342 | 1,465 | 342 |
| Fail fast | Two tasks, two pages, each needs an input and a second work page | 19 | 22 | 19 |

The direct machine separates authorization, acquisition, publication, aliasing, last drop, backend free and refund. Old, replacement and workspace slots may coexist, and slot reuse is allowed. The lease machine tests the corrected refund rule and retains conservative admission for racing completion. The work machine tests failure instead of an indefinite wait while owning an input. The nine [negative controls](evidence/model.json) catch stale checks for each limit, charging only a moving delta, double charging an alias, refund on first alias drop, refund before actual free, refund at retirement, losing a floor and a two-task wait cycle. The output includes shortest violating action sequences for these mutations.

Cleanup reachability establishes **existence** of a cleanup schedule, not inevitable cleanup. These are abstract machines, not model extraction from Rust. They omit memory ordering, unbounded sizes, backend internals, allocator residency, arbitrary pipeline graphs and dynamic registration. [Loom and property tests](src/budget/tests.rs) complement them by running the direct ledger transitions under Loom synchronization and real Arrow ownership under randomized traces. Fixed grants have separate real-thread tests, not exhaustive interleaving coverage.
