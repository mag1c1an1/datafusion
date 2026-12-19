#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Measure native and checked execution of the same physical SQL shapes."""

import argparse
import csv
import json
import os
from pathlib import Path
import random
from statistics import median
import subprocess
from measure import run_process, write_csv

CASES = (
    [
        (op, path, count, layout)
        for op in ("project", "order")
        for path in ("lab", "native")
        for count, layout in [(32, "single"), (1024, "single"), (1024, "tiny")]
    ]
    + [(op, "short", 32, "single") for op in ("project", "order")]
    + [("order", "native_small", 32, "single")]
)
REPEATS = 5


def execute(out):
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "--bin", "probe"], check=True
    )
    binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release/probe"
    rows = []
    physical = {}
    for i in range(REPEATS):
        cases = CASES.copy()
        random.Random(200 + i).shuffle(cases)
        for op, path, count, layout in cases:
            report, peak = run_process([binary, "gate", path, op, str(count), layout])
            row = {
                key: report[key]
                for key in (
                    "op",
                    "path",
                    "pages",
                    "layout",
                    "input_rows",
                    "input_batches",
                    "output_rows",
                    "output_batches",
                    "page_bytes",
                    "limit",
                    "grant_peak",
                    "after",
                    "admitted",
                )
            }
            assert (row["op"], row["path"], row["pages"], row["layout"]) == (
                op,
                path,
                count,
                layout,
            )
            row.update(
                {
                    key: report["summary"][key]
                    for key in (
                        "pool_peak",
                        "pool_refusals",
                        "rust_peak_delta",
                        "drift_peak_delta",
                        "positive_growth",
                        "infallible_bytes",
                    )
                }
            )
            row.update(
                run=i + 1,
                exit_peak_rss=peak,
                before_live=report["before"]["rust_live"],
                end_live=report["complete"]["rust_live"],
                outcome="exhausted" if report["error"] else "ok",
            )
            meta = {field: report[field] for field in ("sql", "plan", "error")}
            name = f"{op}/{path}/{count}/{layout}"
            assert physical.setdefault(name, meta) == meta
            rows.append(row)
        print("Gate pass", i + 1)
    out.mkdir(exist_ok=True, parents=True)
    write_csv(out / "gate.csv", rows)
    (out / "gate-plans.json").write_text(
        json.dumps(physical, indent=2, sort_keys=True) + "\n"
    )


def verify(out):
    with (out / "gate.csv").open() as f:
        rows = list(csv.DictReader(f))
    physical = json.loads((out / "gate-plans.json").read_text())
    assert len(rows) == len(CASES) * REPEATS and len(physical) == len(CASES)
    summary = []
    for op, path, count, layout in CASES:
        group = [
            r
            for r in rows
            if (r["op"], r["path"], int(r["pages"]), r["layout"])
            == (op, path, count, layout)
        ]
        assert sorted(int(r["run"]) for r in group) == list(range(1, REPEATS + 1))
        name = f"{op}/{path}/{count}/{layout}"
        info = physical[name]
        assert info["plan"] == physical[f"{op}/lab/{count}/{layout}"]["plan"]
        assert ("SortExec:" in info["plan"]) == (op == "order")
        failed = path in {"short", "native_small"}
        assert bool(info["error"]) == failed
        for r in group:
            page = int(r["page_bytes"])
            expected = page * (5 if op == "order" else 1)
            assert int(r["limit"]) == (
                64 * 1024 * 1024
                if path == "native" and op == "order"
                else expected - int(path == "short")
            )
            assert int(r["exit_peak_rss"]) > 0
            assert int(r["input_rows"]) == count * page // 8
            assert int(r["input_batches"]) == (
                1 if layout == "single" else count * page // 8 // 64
            )
            assert int(r["output_rows"]) == (0 if failed else count * page // 16)
            assert r["outcome"] == ("exhausted" if failed else "ok")
            assert int(r["grant_peak"]) == (expected if path == "lab" else 0)
            assert int(r["after"]) == 0
            if path in ("lab", "short") or op == "project":
                assert int(r["pool_peak"]) == 0
            assert int(r["admitted"]) == (
                (1 if op == "order" else count) if path == "lab" else 0
            )
        summary.append(
            dict(
                case=name,
                **{
                    k: median(int(r[k]) for r in group)
                    for k in (
                        "limit",
                        "pool_peak",
                        "grant_peak",
                        "rust_peak_delta",
                        "drift_peak_delta",
                        "exit_peak_rss",
                        "positive_growth",
                    )
                },
            )
        )
    print(f"Checked {len(rows)} gated-plan and native observations")
    return summary


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("target/gate"))
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if not args.check:
        execute(args.output)
    summary = verify(args.output)
    dest = args.output / "gate-medians.csv"
    if not args.check:
        write_csv(dest, summary)
    with dest.open() as f:
        assert list(csv.DictReader(f)) == [
            {k: str(v) for k, v in r.items()} for r in summary
        ]
