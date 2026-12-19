<!-- SPDX-License-Identifier: Apache-2.0 -->

# RFC — Enforce managed capacity at allocation time

**Status — research proposal.** No production files changed. The reference paths are intentionally small. Native DataFusion does not yet provide the end-to-end guarantee below.

## Decision

Introduce one finite, authoritative capacity ledger per managed node, shared by executions and node-owned storage. Couple its permits to backing allocations. Give operators fallible allocation and page operations plus explicit scope for spill workspace. Use the existing `MemoryPool` for compatible policy and diagnostics during migration. It cannot by itself confer a hard guarantee on an arbitrary plan.

A strict execution either establishes support for **every** covered path before opening it or reports why it cannot run strictly. A supported execution can still return `ResourcesExhausted` when an authorized progress step is impossible. A successful strict execution guarantees that the sum of live managed backing capacities it sponsors never exceeded its configured query budget, including transient overlaps. All executions under the same root also satisfy its aggregate budget. The [memory model](model.md) defines these totals, assumptions and transitions.

This contract can be implemented incrementally. It does not rely on a replacement global allocator, a fixed overhead percentage, allocator failure, a post-batch size check, or killing a query after overshoot. RSS and allocator residence remain host concerns. The node in this proposal is a shared authority, normally one process. Independent executors on different hosts need separately issued, nonoverlapping grants to claim a cluster-wide bound.

## Evidence behind the decision

- With a one-byte pool and a one-byte managed limit, an ordinary wide projection reserved zero. Retaining output raised the measured Rust allocation peak by 67,468,236 bytes over setup. An aggregate first sought an additional 232,192 bytes when requested Rust bytes had already risen by 248,795 against a 65,536-byte pool. Source review confirms the mutation before reconciliation.
- Even a logical pool can overfill. Two fallible fair-share paths reached 146 and 200 against 100. A real spilling nested-loop join completed at 648 reserved against 64. Better estimates cannot make infallible emergency growth safe.
- Ownership works where implemented. The branch's grouped sum kept 131,072 bytes of managed values through EOF. A one-value custom array showed eight visible bytes and retained 8,192. Scope and lifetime must follow the backing into results.
- An ordinary Arrow take copied a 4.2 MB managed result outside the prototype grant. LZ4 spill read added 12,882,428 peak requested Rust bytes on a 17,312-byte file. Routing only the source, consumer or spill file through a pool leaves intermediate storage unfunded.
- The exact ledger was simple to test and highly contended for tiny concurrent allocations. Pre-authorizing fixed worker shares preserved one root check while moving hot-path accounting off the shared mutex. Fixed shares can strand capacity. Start with exact admission, add delegation where justified, measure fragmentation and refusal rates as well as time.

[Measurements and caveats](measurements.md) · [inventory](inventory.md) · [upstream state](upstream.md) · [other engines](systems.md)

## Scope and modes

| Mode | Admission behavior | What may be advertised |
| --- | --- | --- |
| Existing | Existing operator reservations, configured pools, spill and diagnostics | Cooperative reporting and pressure control for participating consumers. |
| Mixed | A finite ledger governs an explicit set of owners. Other paths continue under current contracts. Report the enabled paths and exclusions for this execution. | A hard bound only on the identified managed domain. A legacy limit, managed query limit and process footprint have separate meanings. |
| Strict | Validate a concrete physical plan and environment. All input-dependent query payloads and workspaces use the authority. Reject unsupported operators, types, encodings, extensions and fallbacks. | The managed capacity bound for the declared scope. Errors can refuse work before allocation. No universal RSS guarantee. |

Do not auto-downgrade strict to mixed. Keep existing behavior for callers who never enable the new mode. Adopting a mode is an execution decision. Reusing a logical or physical plan must not reuse an old execution's authority.

**Included.** Query-created backing stores for Arrow buffers, intermediate arrays, hash/row/index structures, strings and nested elements, selections, group and window state, message bodies, queues carrying data, I/O data buffers, dictionaries, compression and decompression workspaces, spill read/write and output until final release. Input-dependent metadata such as run directories, partition maps and growing descriptor arrays must also be managed or replaced by fixed bounded structures. New query-owned copies of externally supplied data are included.

**Declared separately.** Existing host objects, caller-provided tables, mapped files, shared catalog/cache input under another sponsor, and host results after an explicit handoff. A host borrowing contract must describe source lifetime, immutability, extent and concurrency. Unknown input is rejected or copied into a funded destination with the original recorded as external. An ordinary query cannot call its own freshly allocated storage “external” to evade the cap.

**Control costs.** A strict implementation must bound the number of tasks, streams, descriptors, owner records, error slots, queue cells and in-flight requests before starting. Preallocate a fixed control arena under the node budget, or publish a distinct finite host allowance and maximum execution concurrency. Account input-dependent growth under the managed budget. The lab excludes its Rust/Arrow control objects, schema, Tokio bookkeeping, file objects, final error strings and host/test fixtures. It consequently validates a payload contract only. It does not yet implement a bounded control arena.

**Outside an execution payload promise.** Planning and optimizer work before this execution, stacks, runtime internals, OS page cache, shared libraries, allocator-private overhead, unrelated host activity and the original external footprint. If a codec, extension or transport uses opaque workspace for query data it is not eligible just because it happens to be native code. Require a funded allocator or a verified finite workspace contract. A host that needs isolation should separately enforce admission concurrency and memory headroom and observe OS pressure. It must choose a managed limit below its operational memory envelope based on measured workloads and host risks.

## Alternatives

| Design | Strength | Decisive limitation or cost |
| --- | --- | --- |
| Improve estimates, make every `MemoryPool` request fallible, add transfer and drift monitoring | Low disruption. Helps fairness, migration and large retained states. | A reservation can precede or follow an allocation and has no identity binding to its backing. Cannot cover hidden kernel growth, input expansion or late aliases. |
| Redesign `MemoryPool` as the sole allocator and replace all existing pools | One apparent entry point. Some policy interfaces could be retained. | Requires changing callers, implementations, wrappers, FFI and Arrow anyway. A compatible default cannot turn infallible growth into a refusal or certify third-party behavior. |
| Attach existing Arrow claims or permits to finished batches | Integrates with Arrow reporting, cheap for opaque results. | Claim can be replaced and happens after allocation. A batch wrapper dies when someone extracts one column. Cannot govern uncharged scratch or escaped child buffers. |
| Interpose `GlobalAlloc` with thread/task attribution | Broad instrumentation, useful for detecting bypasses and regressions. | Infallible Rust growth can abort on refusal. Task migration, shared pools, callbacks, reentrancy, native memory and uncertain realloc peaks make this unsuitable as the enforcement interface for a library. |
| Prepartition all memory into one arena per query | Strong backing cap, predictable exhaustion and low contention. Useful for fixed-shape tasks. | Static grants strand space under skew. Coarse storage can stay pinned by small outputs. General Arrow and third-party code still need adapters. |
| Owner-backed blocks and pages with a finite hierarchical ledger | Direct safety argument, portable starting point, zero-copy ownership, incremental opt-in, optional grants. | Requires changing materialization paths, controlling codecs and testing compatibility. Per-allocation locking and page fragmentation cost real time and capacity. **Recommended.** |

These choices are composable. Use estimates for policy, instrumentation for discovery, and arenas for known workspaces. The hard decision belongs to the module that creates and owns backing storage.
## Proposed modules

```text
Host
  Node authority B
    fixed control capacity, cache and other declared node accounts
    execution q with cap Bq
      direct attempts + direct owners
      worker/page grants, including protected I/O and spill workspace
        pending attempt -> initialized backing -> shared Arrow/Bytes owner
    execution r with cap Br
  Policy, metrics and OS pressure signals observe the authority

Each parent accounts a child grant once. An alias carries the same owner.
```

### Capacity authority

The minimally sufficient interface is a one-shot execution guard, a clonable allocation context and private backing owners. The following is a proposed shape, not an API already available in DataFusion.

```rust
let run = node.try_start(query_limit, validated_requirements)?;
let heap = run.heap();
let mut block = heap.try_block(layout, purpose)?;
fill_initialized_bytes(&mut block)?;
let buffer = block.freeze();
```

- `try_start` rejects invalid limits, reserves a bounded slot and any declared progress set, and binds the execution to one root. Do not silently treat unknown capacity as unlimited. A reused slot needs a generation or a fresh non-reusable account identity until its final liability is gone.
- `try_block` checks arithmetic, authority and physical layout, installs the pending charge, then calls a sealed backend. A refusal returns a small typed reason. Defer string formatting, tracing and policy callbacks until outside critical sections. Never expose a way for an operator to uncharge a live block, allocate via an infallible Vec operation or forge a backing from a byte count.
- `freeze` preserves ownership across buffers, arrays, child data, record batches, channels, dictionary reuse and supported export. The allocation owner knows its capacity even when Arrow reports a smaller one. Support mutable in-place reuse only with uniqueness and a verified contract. For general replacement keep the old charge and fund the new block in full.
- `Run` retirement invalidates subsequent allocations and releases idle grants. A request already in the backend can finish and must recheck publication. Post-EOF results retain the closed account until actual disposal. Reference cycles, foreign non-release and hanging I/O require reporting and containment, never a fictitious refund.

**Locking.** Begin with short ledger critical sections. Allocate fixed account metadata during setup. Check account and root limits together. Do not hold the lock through a backend, arbitrary `MemoryPool` implementation, callback, destructor, I/O or await. Under contention, issue checked disjoint grants. The [fixed-share prototype](src/budget.rs) has one child-to-parent lock order, no recursion and no shared root writes on local use. For elastic grants, reserve from the parent before attaching capacity to a child, keep an RAII guard over unattached capacity, and recheck child generation and retirement. Reclaim by removing idle credit under the child lock, then refund up the tree. Charge capacity in transit exactly once. Never wait on a child while holding a parent lock. If a nonblocking scan cannot acquire a lock, skip it and allow controlled refusal.

**Policy integration.** Keep an optional policy decision before hard admission, or encode fair shares under the authority lock using bounded built-in state. A policy can deny or prioritize. It cannot grant bytes above capacity. If external policy reserves first, make that a reversible provisional claim with independent rollback. Report the actual root total once. During mixed migration, either isolate legacy work in its own published domain or reserve a separately bounded envelope under the root and ensure allocation mediation inside that envelope. An existing unrestricted pool cannot meet the latter condition. Do not add delegated bytes, `MemoryReservation` reporting and backing bytes together.

### Sponsorship, import and output

Use original-sponsor charging by default. A page sponsored by execution A and sliced by B remains on A, including after A ends. B can have a separate **pin limit** for fairness, measured as reachable unique retained extents. It must not add another physical charge at the common root. Declare whether an execution limit covers sponsorship or retained access. For a host requiring both, enforce both limits separately and reject an import without trustworthy extent identity. The first strict release should reject unapproved cross-execution imports.

A node cache can allocate under its own account. Inserting a query result initially keeps the original charge. A later transfer is optional. It requires an owner-wide synchronization point, the same authority, validation of destination capacity, an atomic debit/credit with no interval of undercharge, and an agreed policy for old aliases. Start by allowing transfer only for unique ownership. If transfer is impossible, leave the original owner or authorize a full copy. A different authority cannot atomically move a charge without a protocol common to both.

Return SQL results as ordinary Arrow values whose payload owner survives column extraction. `collect` must account its retained payload and variable metadata or use an explicit host-result contract. At full capacity, a streaming consumer retaining entire pages can receive a terminal resource error on the next poll. It must not silently receive a truncated successful result. Dropping a slice after such an error releases its backing normally.

### Execution and capability checks

Build a support description during physical planning and validate it after the final rewrites, before starting any payload-producing work. Bind the same account into task clones, all root partitions, scalar subqueries, blocking work and spawned futures. One error retires the root, stops further draws and cancels dependents. Root guards must also cover direct physical-plan execution, partitioned entry points and error paths during stream construction. Per-operator EOF never retires the enclosing query.

| Validation input | Required evidence | Failure behavior |
| --- | --- | --- |
| Concrete operator, mode, batch strategy, data types and expression tree | Every reachable kernel and fallback has an allocator-aware implementation or uses exclusively shared existing owners | Report the unsupported path before execution. |
| File type, page header, codec, dictionary and extension | Bounded header parsing and charged workspaces. Unknown properties can be discovered by a funded probe. | Refuse before invoking the unsupported reader or allocating the advertised body. |
| Pipeline topology, fan-in, channels, partitions, schedule and disk | An admitted progress set or a finite failure path with cancellation | Reduce safe concurrency or reject the stage before opening a cyclic dependency. |
| Extension, UDF, FFI or external transport | Explicit supported version and audited contract. Detecting a callback or matching a function name alone is insufficient. | Decline strict execution. A mixed execution requires explicit caller choice. |
| Output ownership and input sponsorship | Known origin, lifetime and quota for imports, results, cache and export | Charge a new controlled copy or refuse. |

Use default-unsupported trait methods or a separate internal registry before widening public traits. Require evidence for dynamic dispatch and optimizer-introduced nodes. A plan object can be cloned or cached. Never capture a prior query's heap in a reusable UDF or physical expression. The test UDF deliberately uses a one-execution registration because the ordinary invocation does not provide this capability. An explicit execution-scoped evaluator or a context-aware method with compatibility defaults is preferable to thread-local state.

Rust's type system cannot stop arbitrary safe third-party code from calling `Vec::with_capacity` or forgetting an owner. Strict support is an audited implementation property. Enforce it with a small set of constructors, visibility, review, negative tests and allocation-event probes. Runtime observations and static searches are useful regression detectors. Neither certifies an arbitrary binary.
## Scheduling, pressure and spill

**Admission precedes progress.** For a stage, count concurrently active partitions. For each, include its minimum state, largest allowed indivisible row or tile, required cursor/input pages, output, pending channel sends, bounded read-ahead, codec and spill workspace. Count shared backings once. A protected workspace cannot be spent on unrelated state. Compute products and sums with checked arithmetic. Obtain a single bundle or release partial draws before waiting or opening input. If the bundle will never fit, reduce fan-in, page size or parallelism only when the physical contract permits it. Otherwise fail explicitly.

The allocation interface itself never spills, blocks for memory, raises limits, or retries an allocation after allocator failure. Policy operates at a point where the operator can still make a correct choice.

1. Choose an exact layout, including a replacement's overlap. If an optional geometric request fails, retry the known minimum once.
2. If the necessary draw fails, surrender genuinely idle grants and unused prefetch. Select an eligible bounded victim outside the ledger. A local lease scan is finite and skips busy locks. Do not revoke a live permit.
3. Spill or compact only using preauthorized workspace. Finish the write before discarding the state it protects. A spill that creates an additional result buffer without a permit is ineligible. Pinned slices can prevent recovery even after a successful write.
4. Retry with an observable reduction in live state, fewer runs, a smaller legal unit, or a finite retry budget. Treat a wake-up as a hint and reacquire atomically. If no progress is possible, return an actionable resource error, cancel dependent work and drain or drop pending owners. A disk quota error remains a disk error.
5. Do not hold any ledger, registry or operator mutex across an await. Do not synchronously block a worker that must run a receiver, canceller or pressure handler. Make cancellation independent of the availability of a data queue slot.

**Channels and barriers.** A message needs a queue slot and already funded backing. Queue credits regulate backpressure independently from owner charges. Include the producer's unsent message and any prefetched item in the progress calculation. An accepted send moves references. Aborted sends and dropped queues release their references. Dequeue transfers the owner. Neither point itself frees payload. Drive all participants of a bounded cycle together or break the dependency with funded spill. If a distributed scheduler cannot promise that all participants of a join barrier can run, reject that execution shape or use a non-barrier algorithm. A finite timeout can trigger cancellation, never early byte reuse. Hung storage and foreign code can keep charges outstanding.

**I/O.** Cap total outstanding range capacity, including coalesced gaps, reply queues and retries. Pass a funded buffer to the reader or require an allocator-aware transport. Charge response headers and footer parsing before trusting declared lengths. Bound compressed bytes, expanded bytes, dictionary lifetime, page indices, decoded outputs, alignment repair and any transient overlap. Grant the codec's worst-case workspace or require a verified streaming codec. With no supported path, reject. A small on-disk file can have a large working set.

**Spill.** Use a separate disk-content and descriptor quota. Reserve pages under the same node/query limits for both writing and rereading. Keep each page pinned until all writes and readers using it finish, including detached I/O. Failed writes must leave the prior valid run intact or terminate the operation. No partial result becomes a successful result. Select merge degree so at least two inputs, an output, cursors and codec state fit. Bound run descriptors by storing them on disk or using implicit runs. Require later passes to reduce the run count. Never accept a first batch over budget solely to guarantee forward motion.

### Validated example

[Range exchange](src/pipeline/exchange.rs) executes the semantics of `SELECT v+1 AS w FROM t WHERE v%2=0 ORDER BY w` for finite non-null native-endian i64 input. It pre-authorizes `5p` for pages of capacity `p` and checks a separate conservative disk-content bound of `3 × input_bytes`. At most one producer, two one-slot queues and two writes need payload simultaneously. Mixed-sign pages are partitioned in place and each destination gets an Arrow slice of the same backing. Async consumers are polled with the producer. Blocking workers only read, compute or write. After the barrier, sort each partition sequentially in `3p` and read the negative run followed by the nonnegative run one page per poll. ORDER BY requires consuming the input before the first result. [A separate projection](src/pipeline.rs) demonstrates demand-driven execution without that barrier.

The conservative grant is larger than the payload peak observed on this workload. A too-small budget refuses before reading, a short input fails, a cancellation while reading returns idle capacity immediately and holds the worker's page, and retained results can cause a terminal error. [Measurements](measurements.md) report all cases. This is neither a general shuffle implementation nor evidence for unmodified IPC, network, arbitrary data types or a distributed scheduler.

### Checked SQL examples

The [projection and self-join](measurements.md#bounded-end-to-end-sql-shapes) distinguish the minimum working set from the cost of keeping results. A projection that emits one 4,212,740-byte slab at a time needs 67,403,840 bytes to retain 16 slabs. Any surviving Arrow slice keeps its full backing charged. A consumer that plans to collect or pin results must budget for that overlap or accept a terminal refusal.

For the [file-backed left join](measurements.md#file-backed-left-join), protect the I/O buffer, match bitmap and first output slab as a unit. With the host supplying immutable left rows, 8 + 16 + 40 bytes let the operator compare 128 left rows per right-file scan. Between polls the workspace still owns 24 bytes. The idle 40 bytes remain protected so the next step can produce its result. A pin can consume that slot, in which case the next result needs a separate grant.

Choose a legal layout before optimizing its cost. The [timing sweep](measurements.md#file-replay-timings) found that the layout with the least file traffic also halved output capacity. Account for output cardinality, calls per scan and per-batch work when choosing among feasible layouts. Estimates can inform that choice without weakening admission. An order-sensitive query would also have to pay for any required reordering or use a different traversal.

## SQL behavior and recovery

- Preserve nullability, precision and overflow behavior, collation and comparator semantics, sort direction and null order, required partitioning, dictionary semantics and output schema. A byte decision cannot silently reduce cardinality, alter a window frame, reorder a required stream, duplicate state updates or drop unmatched rows.
- Perform a sizing pass only over immutable, already evaluated data. Do not reevaluate volatile UDFs, non-replayable inputs, side effects or a partially applied aggregate. Process an input prefix transactionally, retain already evaluated arguments, and commit cursor progress once. If a transformation lacks such a point, stop on refusal.
- Admission errors preserve the old owner, including when shrinking. If a page can be split at a semantic boundary, establish progress at the smaller size. Fail an oversized indivisible row or required dictionary with a useful typed reason. Offset overflow and invalid input remain expression/data errors.
- Demand-driven operators should await input only when the downstream consumer polls or within an explicit bounded prefetch contract. Blocking operators keep their required semantics. After a terminal error a root stream must not later report additional successful rows. Previously released results stay valid.
- Cancel on error, unwind or dropped root. A queued blocking job may be aborted. Already running blocking work retains its pages and stops at the next safe point. The authority outlives all such users. Do not advertise cleanup under process abort, arbitrary memory leaks or indefinitely retained foreign buffers.

## Compatibility and adoption

The branch's `ManagedVec`, primitive accumulator hook and root stream guard provide useful implementation experience. Retain their successful semantics, repair rollback and panic safety, and avoid relying on the parent pool's advertised cap. The branch's custom Vec allocator compiled with Rust 1.100. The [compiler check](evidence/compat.txt) failed on 1.95, which the reviewed upstream DataFusion snapshot still declares. The safe fixed-block owner worked there with Arrow 60.1 and 60.2. Start with that path or an equivalently audited storage abstraction. A later allocator-generic implementation can be an optimization after an MSRV decision.

Preserve existing `MemoryPool` implementors and ordinary execution. Keep the hard authority private until the contract and compatibility surface stabilize. Do not retrofit hard admission onto an Arrow `claim` or change existing C ABI structures. The next [roadmap](roadmap.md) specifies independent changes, test gates and outstanding policy choices.
