<!-- SPDX-License-Identifier: Apache-2.0 -->

# DataFusion managed-memory research

**Recommendation.** Put a finite node and query check before backing allocation. Keep the permit in the owner until the backing is freed, including after a stream ends. Give spill and I/O their own funded workspaces inside that same limit. Make strict execution opt-in and reject unsupported paths before they can allocate. Keep the existing pool useful for policy and diagnostics.

This is an isolated investigation of DataFusion `6927c22aaa6b6753fc6789415f30e2b29ea1227e` with Arrow and Parquet 60.1.0. The checkout already includes managed allocation and selected aggregate state changes absent from the reviewed Apache main. **No production code has changed.** The prototypes enforce a defined payload contract on narrow paths. There is no whole-engine guarantee or absolute RSS bound.

## What we found

- A real spilling left join returned the right 256 rows while reserving **648 bytes against 64**. Raising its managed query limit from one byte to 64 left that peak unchanged. The native operator used legacy reservations. Two fair-pool examples using only fallible requests reached 146 and 200 against 100.
- With one-byte limits a wide projection reserved zero. The median increase in peak live Rust requests was **4,270,916 bytes** streamed and **67,468,236 bytes** retaining outputs. A late aggregate refusal occurred after Rust requests had already risen by 248,795 against a 65,536-byte pool. These are process observations above a matched baseline.
- The [checked projection and join](measurements.md#bounded-end-to-end-sql-shapes) charged output ownership to the last Arrow slice. Keeping 16 full projection batches required **67,403,840 bytes**. At one byte less, the stream refused batch 16 while the first 15 retained **63,191,100 bytes**. Keeping all 86 three-row join pages required **4,816 bytes**.
- With [two accounts on one node](measurements.md#sharing-one-node-across-two-queries), a pinned output and the other query's page fit at **64,856 bytes**. One byte less blocked the second query before backing allocation. Dropping the pin freed room. A smaller page also worked while the pin was live. Idle grants were reclaimable.
- A [file-backed replay of the checked left join](measurements.md#file-backed-left-join) returned 256 rows with 213 unmatched rows. Within **64 bytes**, using 16 bytes to track matches, 8 for I/O and 40 for output reduced logical reads from 524,288 to **4,096 bytes** at the same two rows per batch. On ascending input [end-to-end time](measurements.md#file-replay-timings) fell from about 3.35 to 0.98 ms. Swapping the buffer and bitmap sizes read 8,192 bytes but took only **0.92 ms**, the fastest of six layouts on this host. The smallest working file layout used 32 bytes.
- [Output width mattered more for the larger result](measurements.md#output-page-size-at-fixed-file-traffic). With the pool fixed at **1,056 bytes**, using an extra 992 bytes for the output slab reduced 8,256 batches to 258. End-to-end time dropped to 1.61–1.63 ms while maintaining the same two file scans. The native join on this host still completed those inputs in about 1.2–1.3 ms.
- The checkout's managed grouped sum kept 131,072 value bytes charged through EOF. The managed coverage did not extend to every key, kernel, scratch allocation or output. A native Arrow take on one experimental managed array produced another 4.2 MB of Rust requests outside its grant.
- A narrow external sort streamed 152,144 rows with three funded pages totaling **14,208 bytes**. A two-range exchange and sort admitted five pages, refused a grant one byte smaller before reading input, and returned a terminal resource error when retained slices pinned all five pages. An independent allocation observer checked the chosen page layout.

## Reading guide

| Question | Deliverable |
| --- | --- |
| Where does memory come from today? | [Allocation inventory](inventory.md) and [machine-generated census](evidence/census.csv) |
| Which failures and costs were observed? | [Measurements, counterexamples, correctness and overhead](measurements.md) with [raw evidence](evidence/) |
| What should change and which alternatives were considered? | [Architectural RFC](RFC.md), [upstream status](upstream.md) and [comparisons with six systems](systems.md) |
| What exactly must always hold? | [Model, transition rules, proof assumptions and limits](model.md) and [bounded state exploration](evidence/model.json) |
| How can the assumptions be tested? | [Reference ledger](src/budget.rs), [streaming and external sort](src/pipeline.rs), [range exchange](src/pipeline/exchange.rs), [SQL expression](src/repeat.rs) and [verification scripts](scripts/) |
| What do the two checked SQL plans cover? | [Plan validation](src/gate.rs), [wide projection](src/gate/managed.rs), [resident join](src/gate/managed/join.rs), [file replay](src/gate/managed/disk.rs) and [per-page accounting](measurements.md#bounded-end-to-end-sql-shapes) |
| How could this reach upstream? | [Incremental roadmap and decision points](roadmap.md) |
| What failed or changed along the way? | [Research log](LOG.md) |

## Reproduce

Start at the repository root. The fast pass uses the Python standard library, checked-out source and archived evidence. It replays the finite models, checks the query and phase data, reconstructs timing medians and verifies local report references. Leave Python assertions enabled.

```bash
cd research/managed-memory
source env.sh
python3 scripts/verify.py
```

The Rust lab is a standalone Cargo workspace with a separate lockfile. Source `env.sh` **in this directory** in each new shell. It sets local build directories and defaults to six jobs. Use Linux x86-64 with Rust 1.100, Clippy, Rustfmt, a C/C++ build toolchain for dependencies, GNU coreutils, Bash and Python 3.10+ with Linux `pidfd_open`, `wait4` and `/proc`. See [the recorded environment](evidence/environment.txt). This system used Python 3.13, Arrow alignment 128 and a 64-bit `usize`. Some exact witness values are target-specific. Allow tens of GB of build storage for running every configuration and space for temporary spill files. Initial builds require crate access or a populated cache. Set `CARGO_NET_OFFLINE=true` only when all required dependencies are available.

```bash
bash scripts/check.sh
bash scripts/checkout.sh
python3 scripts/measure.py
python3 scripts/bounded.py
python3 scripts/shared.py
python3 scripts/disk.py
```

- [check.sh](scripts/check.sh) runs formatting, Clippy, debug and release lab tests with all features, release witnesses, page probes, the source census and evidence checks. The injected backend panic prints to stderr and is caught. A successful run exits zero. This script produces fresh JSONL under `target/check/` and all review sites in `target/census/sites.tsv`.
- [checkout.sh](scripts/checkout.sh) runs the targeted production tests on this revision. The selection and lab test names are in [tests.txt](evidence/tests.txt).
- [measure.py](scripts/measure.py) runs five repetitions of each case for each allocator. It writes `target/measure/{plans.json,samples.csv,medians.csv,stages.csv}`, outside the archive. Use `--repeats 1` for a smoke run. Validate an existing run with the matching `--repeats` and `--check`. The driver checks outcomes and lifecycle, without requiring fresh RSS or timing values to match this machine.
- [bounded.py](scripts/bounded.py) runs the 15 exact-fit, one-byte-short, retained-output and pinned-slice cases across the wide projection and left join. It writes `bounded.csv`, `bounded-plans.json` and `bounded-medians.csv` under `target/bounded/` by default. Use `--check --output evidence` to validate the [75 saved observations](evidence/bounded.csv) without rebuilding.
- [shared.py](scripts/shared.py) runs eight controlled two-query schedules under System and jemalloc. It checks both admission limits, first-output ownership, idle reclamation and retries after zero output. Results go to `target/shared/`. Use `--repeats 1` for a smoke run or `--check --output evidence` to validate the [archive](evidence/shared-summary.csv).
- [disk.py](scripts/disk.py) runs 29 configurations of the native, checked resident and file-backed joins under both allocators. It checks the query and pool limits separately, file traffic, workspace admission and output lifetimes. Results go to `target/disk/`. Use `--repeats 1` for a smoke run or `--check --output evidence` to validate [290 fresh processes](evidence/disk.jsonl). Use `--check --output evidence/disk-repeat` for the [independent repetition](evidence/disk-repeat/disk.jsonl).

For the [directory comparison](measurements.md#process-allocation-costs), use the following commands. The [paired CSV](evidence/disk-tmpdir.csv) aligns the `positive_growth`, `rust_peak_delta` and `reallocs` fields of each process summary by allocator, case and run. The absolute directory name was 77 bytes on this host. Local path lengths can change those allocation figures.

```bash
mkdir -p target/disk/crossover/tmp
TMPDIR="$PWD/target/disk/crossover/tmp" python3 scripts/disk.py --output target/disk/tmpdir-review/long
env -u TMPDIR python3 scripts/disk.py --output target/disk/tmpdir-review/default
```

For single-case inspection and independent checks, run any of the following from the same shell.

```bash
cargo run --locked --release --features claims --bin witness
cargo run --locked --release --bin probe -- wide_collect
cargo run --locked --release --features resident --bin probe -- nlj_spill
cargo run --locked --release --bin probe -- shared wide pool_short
cargo run --locked --release --bin probe -- bounded nlj_spill native stream 64 64 40
cargo run --locked --release --bin probe -- bounded nlj_spill disk stream 64 64 40 24 2048
cargo run --locked --release --bin probe -- bounded nlj_spill disk stream 64 64 40 8 2048 16
cargo run --locked --release --bin probe -- stages
cargo run --locked --release --bin spill
python3 scripts/model.py --check evidence/model.json
python3 scripts/routing.py --check evidence/routing.json
python3 scripts/gate.py
bash scripts/repair.sh
bash scripts/compat.sh
bash scripts/bench.sh
bash scripts/compare.sh
bash scripts/matched.sh
bash scripts/matched.sh --replay
bash scripts/matched.sh --pages
```

- The `bounded nlj_spill disk` examples specify the consumer, pool limit, query limit, output target, I/O size, file content quota and optional match bitmap size in that order. All sizes are bytes. Omitting the bitmap selects one scan per left row. The host provides the left input in both cases.
- [Gate](scripts/gate.py) compares 75 native and checked filter/project/sort observations under `target/gate/`. [Routing](scripts/routing.py) replays the finite exchange schedules.
- [Isolated repair](scripts/repair.sh) extracts local Git object `6927c22aaa6b6753fc6789415f30e2b29ea1227e` into `target/repair/`, applies [the candidate patch](fixtures/repairs.diff) there with `patch`, reruns the targeted tests and checks both residual SQL cases. Run the drivers sequentially. Each may rebuild the probe binary in the shared target directory.
- [Compatibility](scripts/compat.sh) needs rustup toolchains 1.95 and 1.100 plus Arrow 60.1.0 and 60.2.0. It expects the allocator API example to fail with E0658 on 1.95. The owner example must succeed on both Arrow versions with 1.95.
- [Benchmark](scripts/bench.sh) and [branch comparison](scripts/compare.sh) use `taskset`. Override `SINGLE_CPU=3` and `CPU_SET=0-7` with allowed logical CPU IDs if needed. Run timing separately on a quiet machine. The comparison requires local Git object `55de8615567c58403010273b057de962ab3c214e` and extracts it under `target/compare/`. Compatibility and comparison create temporary Cargo manifests and resolve their locks from the lab lockfile.
- Timing outputs are `target/{overhead,compare}/{samples,estimates}.csv` and Criterion data under each order's directory. [Archived estimates](evidence/bench-estimates.csv) are medians with individual bootstrap intervals. Workloads, controls and limitations are described in [measurements.md](measurements.md).
- [Matched SQL timing](scripts/matched.sh) uses that same local main revision and the [shared harness](benches/bounded/engine.rs) on one CPU. It writes `target/matched/{samples,estimates}.csv`. Compare [two timing windows](measurements.md#matched-sql-timings) for the projection, join, and unchanged identity control. The [final comparison](measurements.md#final-driver-check) lists end-to-end medians from all three suites and links to the raw samples. Use `cargo bench --locked --bench bounded -- --test` for just the checkout's result checks.
- The `--replay` variant compares native joins, checked resident execution and [six file layouts](measurements.md#file-replay-timings) with a 64-byte pool. Results go to `target/replay/`. Use `REPLAY_BENCH=1 cargo bench --locked --bench bounded -- --test` for the checkout's preflight alone.
- The `--pages` variant [holds file traffic fixed](measurements.md#output-page-size-at-fixed-file-traffic) and compares two-row and 64-row pages in a 1,056-byte pool. Results go to `target/pages/`. Use `REPLAY_BENCH=pages cargo bench --locked --bench bounded -- --test` for the checkout's preflight. Each full driver run replaces its own timing output. Copy it elsewhere before repeating.
- The [16 file preflight records](evidence/file-preflight.txt) are the lines starting with `file preflight` on stderr from the checkout's `--test` runs for `REPLAY_BENCH=1` and `REPLAY_BENCH=pages`, in that order. These checks run outside Criterion's timed loops.
- [Upstream metadata](evidence/upstream.tsv) is a dated selection. The verifier checks its structure offline. It does not contact GitHub or assert that the recorded states still hold on a later date.

## Limits to carry forward

The experiments assume truthful backing sizes, finite input, completing I/O, cooperative cancellation and eventual release by foreign or host owners. They exclude most control objects, allocator internals, OS caches, runtime stacks and preloaded host inputs. Native kernels, codecs, transport and arbitrary extensions need their own mediation. Neither static matches nor a successful state search establish that production paths meet the contract. The [roadmap](roadmap.md) lists the evidence needed for each additional capability.
