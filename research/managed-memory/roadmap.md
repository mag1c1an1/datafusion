<!-- SPDX-License-Identifier: Apache-2.0 -->

# Upstream implementation roadmap

**Proposed sequence for human review.** The [RFC](RFC.md) specifies the contract. The [inventory](inventory.md) identifies migration sites. The [differences from Apache main](upstream.md) matter to the sequence below. This lab neither changes production behavior nor proposes that the local branch be merged wholesale.

Each increment should be independently reviewable. Stabilize behavior and negative tests before exposing a public API. A change that only improves accuracy is still worth landing in the existing mode. It earns no strict coverage by itself. Keep separate release notes for policy fixes, managed coverage and host memory guidance.

## 0. Establish a reproducible baseline and fix local defects

**Start here, independent of the architecture decision.**

1. Rebase the [characterizations](src/bin/witness.rs) onto the target commit. Convert each known failure into a minimal expected-success test for its fix. Recheck [#28189](https://github.com/apache/datafusion/pull/28189) before working on fair admission, and account for merged [#28316](https://github.com/apache/datafusion/pull/28316) in transfer and wrapper tests. Revalidate the Arrow claim experiments on the selected dependency version.
2. In [pool.rs](../../datafusion/execution/src/memory_pool/pool.rs), check the aggregate remaining capacity as well as the current consumer share. Use checked subtraction or addition. Exercise late registration, sibling reservations, concurrent spills, zero capacity, transfer, oversized increments and mixed spillability in optimized builds. An infallible `grow` has no refusal channel. Classify each caller and remove it from any prospective hard path.
3. **Local branch only.** In [ledger.rs](../../datafusion/execution/src/memory_pool/managed/ledger.rs) retain the active floor during rollback using the [refund rule](model.md). In [allocator.rs](../../datafusion/common/src/managed_memory/allocator.rs) keep a pending RAII guard across backing creation. Add interleavings with ordinary failure, unwind, reclaim, retirement and a late drop. Remove external access to manual charge mutation from the trusted interface. These modules do not exist in the reviewed Apache main.
4. Provide an opt-in lab or test driver with separate logical, managed, allocator and OS observations. Keep instrumentation out of the production allocation hot path. Reproduce [the wide projection, forced spill and late denial](measurements.md) on every target branch before comparing behavior.

**Exit gate.** Fallible built-in pool operations preserve their finite logical limit starting from a valid state, including in release tests. All branch-specific regressions have targeted tests. Reproduce the managed-state tests with no regressions. Document the remaining gap from reservations to allocation control.

## 1. Introduce the smallest enforceable authority

**Owners for review** include DataFusion common, execution and Arrow buffer maintainers. This increment can proceed alongside step 0 if it uses an independent root.

- Add a private finite root, account guard and execution heap in the execution layer. Put a sealed, fallible block abstraction below physical expressions. Keep the dependency direction acyclic. Begin with one checked transition for node and account, fixed account slots, exact direct charging and no reclaim callbacks.
- Choose a portable fixed-size aligned backing with an immutable owner. Validate with [the MSRV experiment](scripts/compat.sh). A generic Vec allocator is a separate compiler-policy choice. Limit implicit conversions and test empty buffers, padding, reallocation, aliasing, nulls, nested children, cross-thread drop and export. Reserve the entire moving replacement.
- Specify the control allowance. Cap active accounts, error records, queue cells, descriptors and outstanding tasks. Reserve metadata space at admission and keep it until the final owner drops. Test slot reuse with late results and cancellation. Reject a second independent authority presented as the same root.
- Add bounded metrics for pending bytes, published direct bytes, idle grants, protected workspace, retired-but-live accounts, refusal reasons and lifecycle. A policy pool may deny a request. Only the hard ledger can grant it. Preserve existing custom pool implementations.

**Exit gate.** Independent allocation-event tests cover every backend entry and rollback. Property traces, model mutants, concurrency schedules and panic injection agree on the invariants. The smallest limit errors before the allocator runs. The final owner returns the full charge after teardown. No dependency on a changed Arrow ABI or Rust toolchain is needed for the initial implementation.

## 2. Ship one explicitly scoped execution path

**Depends on step 1.** Wire [task creation](../../datafusion/execution/src/task.rs), root stream entry points, plan validation and physical execution together.

- Begin with an internal allowlist of concrete source, expression, type and output combinations. Build the support description after optimization. Deny unknown extension plans and dynamic fallback. Validate before opening the source. Report the physical node and reason for the first unsupported path.
- Use one fresh account per root execution, including direct, partitioned and scalar-subquery entry points. Coordinate all partitions. Close on final EOF, drop or first error while retaining in-flight and returned buffers. Regression-test concurrent reuse of the same plan.
- Start with a bounded local read into a funded page and one primitive filter/projection. Validate host-owned input explicitly. Preserve the output schema and ordering. Retaining a single extracted column must keep its original charge. Test denied next polls, non-replayable sources, zero input and no prefetch after cancellation. Use [the page pipeline](src/pipeline.rs) as a small reference.
- Keep `collect` ineligible until its result metadata and retained outputs have a budget or an explicit host transfer contract. Provide an opt-in stream first. Default callers retain existing behavior.

**Exit gate.** A supported plan passes SQL differential tests and the allocation audit over the complete advertised path. Unsupported plans cannot run application code, open I/O, silently change mode or fall through to ordinary allocating kernels. Verify the original failure cases with exact-fit and one-byte-short limits. Document precisely which memory is still external.

The [two checked SQL shapes](measurements.md#bounded-end-to-end-sql-shapes) now demonstrate final-plan validation and output ownership for a single-partition host table. The [shared-pool runs](measurements.md#sharing-one-node-across-two-queries) distinguish query denial, node denial and successful idle reclaim. Preserve that distinction in diagnostics. Before restarting at a smaller page, require a replayable source and zero published rows or an explicit continuation point. Parallel partitions, arbitrary kernels and host result metadata still need coverage.

## 3. Expand the kernel and aggregate surface

**Depends on steps 1–2.** Coordinate with Arrow Rust on caller-provided destinations, checked builders and allocator-aware constructors. Avoid a permanent second implementation of every Arrow kernel inside DataFusion.

- First cover arithmetic, comparisons, validity, scalar handling, filter, take and concat. Add UTF8 offsets, values, views and scratch next, then dictionary and nested representations. Audit type specialization, alignment repair, conversion and error paths. The [repeat experiment](src/repeat.rs) and [format probes](src/bin/probe/stages.rs) show where one controlled buffer stops being sufficient.
- Inject the execution context into the evaluator. Keep existing UDFs working in ordinary mode. Require explicit audited support for strict UDFs. Tests must cover repeated plan execution, null propagation, casts, volatile arguments evaluated once, overflow and oversized individual values.
- For grouping, admit key storage, buckets, control bytes, indices, nulls, accumulator state and output overlap as a unit. Start with one primitive key and accumulator in one mode. Add partial, final, single and ordered shapes independently. Track committed input prefixes across split and spill. Align this work with [#28119](https://github.com/apache/datafusion/issues/28119) and the current state of [#27343](https://github.com/apache/datafusion/pull/27343).
- Keep spill-disabled cases eligible only when they can terminate with a resource error. Spill-enabled claims depend on step 4. Extend the capability matrix only with successful and rejected test plans.

**Exit gate.** Correct results match SQL across partitions, nulls, skew, all-distinct input, nested aliases and cancellation at each allocation site. No double update on retry. No unfunded array or scratch allocation in eligible specializations. Publish coverage at the level of mode, type and kernel.

## 4. Fund spill, exchange and blocking operators

**Depends on steps 1–2 and the kernels used.** Treat disk space, execution slots and payload as separate resources.

1. Add a protected spill workspace and disk/descriptor quotas. Count all active readers, writers, outstanding sends and codec scratch under the execution limit. Start with uncompressed pages, bounded run metadata and a binary merge. Admit a complete progress set before input. Validate short reads, interrupted writes, filesystem exhaustion, pinning and late task completion.
2. Move [sort](../../datafusion/physical-plan/src/sorts/sort.rs) to page-based run generation and funded merge. Include cursor, permutation, gather, lookahead and output. Recheck newer sort and transfer changes before modifying handoff. Verify that each merge reduces the number of runs.
3. Give [exchange](../../datafusion/physical-plan/src/repartition/mod.rs) separate slot and owner accounting. Bound coalescing, pending sends and file queues. Exercise a stalled sink, extreme skew, dropped partitions and a single available blocking thread. [The two-range experiment](src/pipeline/exchange.rs) is a starting schedule, with no general distributed guarantee.
4. Integrate aggregate spill. Then migrate joins and windows independently. For nested loops pre-admit a legal replay tile and its match state or return a controlled error. For hash join fund shared build and probe work separately. Check duplicate matches, null handling, outer and anti results, frame peers and sortedness under spill. A barrier that requires unscheduled work is ineligible.

The [file replay experiment](measurements.md#file-backed-left-join) provides a narrow starting point for nested loops. The [workspace calculation](model.md#a-protected-file-replay-workspace) includes the input buffer, match bitmap and output slab. A real planner must also account for any stored left block, concurrent disk users, file descriptors, workers, format overhead and required ordering. The experiment can borrow the left input and use one raw file because the plan validator accepts one particular self-join. Extending it to two independent streams would change the minimum workspace.

Compare feasible layouts at both low and high output multiplicity. Record scan bytes, chunk counts, rows per output page and time to the first page as separate measures. The [fixed-traffic runs](measurements.md#output-page-size-at-fixed-file-traffic) show that spending more of a grant on output can reduce total time even with identical file reads. For larger data, vary file size relative to the page cache and measure actual device activity before recommending a block size.

**Exit gate.** Forced spill keeps the same byte invariants as normal execution. At each pressure point the operator either completes a funded step, makes measurable progress with a bounded retry count or returns a terminal error. The smallest supported bundle works. A smaller bundle refuses safely. Cancellation cannot depend on enqueueing a data message. No existing successful stream becomes a truncated success.

## 5. Add formats, storage and interoperability

**Depends on step 1 and the corresponding step 3 kernels.** Parallelize this work by implementation and codec. Each format needs a positive matrix of encodings and workspaces.

- Start with caller-owned file ranges and bounded metadata parsing. For Parquet, handle compressed and expanded page overlap, dictionary lifetime, definition and repetition levels, reverse buffering and output. Validate untrusted lengths before allocation. Add writer encoders, in-flight row groups, demultiplexing and multipart upload separately. Require cancellation and abort semantics for pending writes.
- Audit network, object store, compression and encryption backends for hidden buffers. Provide a controlled destination or a verified finite allocation contract. Exercise highly compressible, incompressible, corrupt, truncated and oversized input with constrained concurrency. An encoded-length multiplier alone is insufficient.
- Put shared caches on a node account. Check eviction while a reader still holds the backing. Begin with original-sponsor retention. Add unique-owner transfer or pin quotas only after policy review.
- Negotiate a versioned capability with FFI and remote execution. Preserve existing layouts. Charge any alignment repair and keep foreign owners alive through the release callback. For a cluster limit, issue disjoint grants to executors and define fencing, failure and acknowledgment before reissuing bytes. A process-local root cannot implement this alone.

**Exit gate.** Every advertised path has versioned reader/writer, codec, transport and ownership tests. Unsupported formats and foreign extensions are rejected before their unbounded work begins. Late or missing release is observable and cannot cause early reuse.

## 6. Optimize and roll out under measured limits

1. Run default-mode compatibility tests on the supported toolchains, SQL logic suites, downstream pool implementations, FFI and feature combinations. Benchmark a local baseline and the rebased target with the same lockfile and settings. Include an untouched control, predictable and randomized keys, high expansion, shared slices and forced spill.
2. Measure throughput, latency distribution, bytes per row, admission contention, utilization, denials, stranded grants, spill amplification and residual process headroom. Test mixed short/long queries and cancellation storms. [The small-block results](measurements.md) justify investigating coarse grants. They cannot set a production performance threshold.
3. Introduce fixed worker shares first where they help. Add elastic refill and reclaim only with the floor and rollback tests, a bound on work per scan, lock-order review and measurements under skew. Re-run adverse schedules with each optimization.
4. Expose explicit modes with a plan coverage explanation and per-execution diagnostics. Roll out opt-in by operator family. A rollback disables new admissions for the affected family and drains outstanding owners normally. Never turn off enforcement mid-execution or switch strict queries silently to mixed mode.

**Release decisions still needed.** Maintainers and hosts must choose whether query limits include cross-account pins in addition to sponsorship, who owns returned results, the control-memory allowance, acceptable unsupported-plan behavior at the public API, and performance targets on representative deployments. The [RFC](RFC.md) suggests conservative defaults. No upstream agreement, full-operator guarantee or universal safe ratio of managed memory to RSS is assumed.
