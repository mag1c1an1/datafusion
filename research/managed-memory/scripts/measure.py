#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fresh-process measurements. Run from the lab directory after sourcing env.sh."""

import argparse
import csv
import json
import os
from pathlib import Path
import random
import select
import statistics
import subprocess
import tempfile

CASES = """identity project collect wide wide_collect filter window parquet join nlj_spill
legacy legacy_deny group partitioned group_spill group_deny shuffle shuffle_spill
sort sort_spill""".split()
ALLOCATORS = ("system", "jemalloc")
STAGES = """deny slab slice take ipc_write ipc_read lz4_write lz4_read
zstd_write zstd_read plain_write plain_read dict_write dict_read""".split()
METRICS = (
    "pool_peak",
    "grant_peak",
    "backend_peak",
    "rust_peak_delta",
    "drift_peak_delta",
    "drift_min_delta",
    "execution_rss_hwm",
    "exit_peak_rss",
    "released_resident",
    "spill_count",
    "spilled_bytes",
)


def run_process(command):
    """Collect per-child wait4 ru_maxrss on Linux, including process teardown."""
    with (
        tempfile.TemporaryFile() as output,
        subprocess.Popen(command, stdout=output) as child,
    ):
        fd = os.pidfd_open(child.pid)
        try:
            if not select.select([fd], [], [], 30)[0]:
                child.kill()
                raise subprocess.TimeoutExpired(command, 30)
            _, status, usage = os.wait4(child.pid, 0)
            child.returncode = os.waitstatus_to_exitcode(status)
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, command)
        finally:
            os.close(fd)
        output.seek(0)
        return json.load(output), usage.ru_maxrss * 1024


def extract(report, allocator, run):
    case = report["case"]
    outcome = "exhausted" if report["error"] else "ok"
    meta = {
        k: report[k]
        for k in (
            "sql",
            "plan",
            "limit",
            "query_max",
            "retained",
            "input",
            "batch_size",
            "error",
        )
    }
    row = dict(allocator=allocator, case=case, run=run, outcome=outcome)
    for key in (
        "rows",
        "batches",
        "max_output_buffer_sum",
        "eof_charged",
        "spill_count",
        "spilled_bytes",
    ):
        row[key] = report[key]
    summary = report["summary"]
    refused = summary.pop("first_denied")
    row.update(summary)
    for key in ("pool", "requested", "rust_delta"):
        row[f"denied_{key}"] = refused[key] if refused else None
    for point in ("before", "first", "complete", "released", "teardown"):
        data = report[point]
        for key in (
            "rust_live",
            "pool",
            "managed_grant",
            "backend_live",
            "drift",
            "rss",
            "rss_hwm",
        ):
            row[f"{point}_{key}"] = data[key] if data else None
        for key in ("allocated", "active", "resident"):
            row[f"{point}_{key}"] = (
                data["jemalloc"][key] if data and data["jemalloc"] else None
            )
    row["execution_rss_hwm"] = max(
        row[f"{point}_rss_hwm"] or 0
        for point in ("before", "first", "complete", "released")
    )
    return row, meta


def write_csv(path, rows):
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def measure(directory, repeats):
    rows, stages, meta = [], [], {}
    for allocator in ALLOCATORS:
        cmd = ["cargo", "build", "--locked", "--release", "--bin", "probe"]
        if allocator == "jemalloc":
            cmd.extend(["--features", "resident"])
        subprocess.run(cmd, check=True)
        binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release/probe"
        for run in range(1, repeats + 1):
            cases = CASES.copy()
            random.Random(run).shuffle(cases)
            for name in cases:
                report, peak_rss = run_process([binary, name])
                row, plan = extract(report, allocator, run)
                row["exit_peak_rss"] = peak_rss
                assert row["case"] == name
                assert meta.setdefault(name, plan) == plan, (name, plan, meta[name])
                rows.append(row)
            result = subprocess.check_output([binary, "stages"], timeout=30)
            stages.extend(
                dict(allocator=allocator, run=run, **json.loads(line))
                for line in result.splitlines()
            )
            print(allocator, run, "passed", len(cases), "cases")
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "plans.json").write_text(
        json.dumps(meta, indent=2, sort_keys=True) + "\n"
    )
    write_csv(directory / "samples.csv", rows)
    write_csv(directory / "stages.csv", stages)


def verify_stages(directory, repeats):
    with (directory / "stages.csv").open() as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == len(ALLOCATORS) * repeats * len(STAGES)
    for a in ALLOCATORS:
        for run in range(1, repeats + 1):
            group = [r for r in rows if r["allocator"] == a and int(r["run"]) == run]
            assert [r["stage"] for r in group] == STAGES
            charge = int(group[1]["held_out"])
            logical_size = 4 * (4096 + 1) + 4096 * 1024 + 4096 // 2
            assert logical_size <= charge < logical_size + 256
            for i, r in enumerate(group):
                assert int(r["pool_peak"]) == 0
                assert int(r["held_in"]) == (charge if i >= 2 else 0)
                assert int(r["held_out"]) == (charge if i >= 1 else 0)
                if i in (0, 2):
                    assert int(r["rust_peak_delta"]) < 4096
                elif i in (1, 3) or r["stage"].endswith("_read"):
                    assert int(r["rust_peak_delta"]) >= 4 * 1024 * 1024
                if r["stage"].endswith("_read"):
                    assert int(r["file_bytes"]) == int(group[i - 1]["file_bytes"]) > 0
    print(f"Verified {len(rows)} phase observations")


def verify(directory, repeats):
    with (directory / "samples.csv").open() as f:
        rows = list(csv.DictReader(f))
    plans = json.loads((directory / "plans.json").read_text())
    assert len(rows) == repeats * len(CASES) * len(ALLOCATORS)
    assert set(plans) == set(CASES)
    for r in rows:
        n, a = r["case"], r["allocator"]
        p = plans[n]
        assert r["outcome"] == ("exhausted" if n.endswith("_deny") else "ok")
        assert int(r["teardown_pool"]) == int(r["teardown_backend_live"]) == 0
        assert int(r["before_pool"]) == int(r["before_backend_live"]) == 0
        if n == "nlj_spill":
            assert "NestedLoopJoinExec" in p["plan"]
            assert int(r["pool_peak"]) > p["limit"]
            assert int(r["infallible_bytes"]) > 0 and int(r["pool_refusals"]) > 0
        else:
            assert int(r["pool_peak"]) <= p["limit"]
        assert int(r["backend_peak"]) <= int(r["grant_peak"]) <= (p["query_max"] or 0)
        assert bool(r["before_resident"]) == (a == "jemalloc")
        assert int(r["exit_peak_rss"]) > 0
        assert int(r["execution_rss_hwm"]) == max(
            int(r[f"{point}_rss_hwm"] or 0)
            for point in ("before", "first", "complete", "released")
        )
        assert int(r["rust_peak"]) - int(r["before_rust_live"]) == int(
            r["rust_peak_delta"]
        )
        assert int(r["drift_peak"]) - int(r["before_drift"]) == int(
            r["drift_peak_delta"]
        )
        if n in ("wide", "wide_collect", "window", "parquet", "project"):
            assert int(r["pool_peak"]) == 0 and int(r["rust_peak_delta"]) > 1024
        if n in ("group", "partitioned", "group_spill", "group_deny"):
            assert int(r["backend_peak"]) > 0
        if n == "group":
            assert (
                int(r["eof_charged"]) == 16384 * 8
                and int(r["released_backend_live"]) == 0
            )
        if n.endswith("_spill"):
            assert int(r["spill_count"]) > 0 and int(r["spilled_bytes"]) > 0
        if n == "legacy_deny":
            assert int(r["denied_rust_delta"]) > p["limit"]
    medians = []
    for a in ALLOCATORS:
        for name in CASES:
            group = [r for r in rows if r["case"] == name and r["allocator"] == a]
            assert sorted(int(r["run"]) for r in group) == list(range(1, repeats + 1))
            summary = dict(allocator=a, case=name)
            for key in METRICS:
                values = [int(r[key]) for r in group if r[key]]
                summary[key] = statistics.median(values) if values else ""
            medians.append(summary)
    return medians


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("target/measure"))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument(
        "--check", action="store_true", help="only validate existing evidence"
    )
    args = parser.parse_args()
    if not args.check:
        measure(args.output, args.repeats)
    verify_stages(args.output, args.repeats)
    summary_rows = verify(args.output, args.repeats)
    medians_file = args.output / "medians.csv"
    if not args.check:
        write_csv(medians_file, summary_rows)
    with medians_file.open() as f:
        assert list(csv.DictReader(f)) == [
            {k: str(v) for k, v in r.items()} for r in summary_rows
        ]
    print(f"Verified {len(summary_rows) * args.repeats} samples")
