#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check exact-fit, one-byte-short, retained-output and pinned-slice boundaries."""

import argparse
import csv
import json
import os
from pathlib import Path
import random
from statistics import median
import subprocess
from measure import run_process, write_csv

MIB = 1 << 20
WIDE_PAGE = 4 * 1024 * 1024 + 2048 + 4 * 4097  # 4,212,740 for 4,096 rows
WIDE_TOTAL = 16 * WIDE_PAGE
JOIN_PAGE = 56  # three rows: 6 value words plus one validity word
JOIN_TOTAL = 86 * JOIN_PAGE  # 256 rows across 86 charged pages of three rows
REPEATS = 5

CASES = [
    dict(
        case="wide",
        path="native",
        usage="hold",
        limit=1,
        query=1,
        page=WIDE_PAGE,
        expect=dict(rows=65536, batches=16, error=None, at_end=0, backend_calls=0),
        bypass=True,
    ),
    dict(
        case="wide",
        path="managed",
        usage="hold",
        limit=1,
        query=1,
        page=WIDE_PAGE,
        expect=dict(rows=0, batches=0, at_end=0, backend_calls=0),
        error="requested 4212740 bytes with 0 of 1 bytes granted",
    ),
    dict(
        case="wide",
        path="managed",
        usage="stream",
        limit=WIDE_PAGE,
        query=WIDE_PAGE,
        page=WIDE_PAGE,
        expect=dict(rows=65536, batches=16, error=None, at_end=0, backend_calls=16),
    ),
    dict(
        case="wide",
        path="managed",
        usage="hold",
        limit=WIDE_TOTAL,
        query=WIDE_TOTAL,
        page=WIDE_PAGE,
        expect=dict(
            rows=65536, batches=16, error=None, at_end=WIDE_TOTAL, backend_calls=16
        ),
    ),
    dict(
        case="wide",
        path="managed",
        usage="hold",
        limit=WIDE_TOTAL - 1,
        query=WIDE_TOTAL - 1,
        page=WIDE_PAGE,
        expect=dict(
            rows=61440, batches=15, at_end=WIDE_TOTAL - WIDE_PAGE, backend_calls=15
        ),
        error=(
            "requested 4212740 bytes with 63191100 of 67403839 bytes granted"
        ),
    ),
    dict(
        case="wide",
        path="managed",
        usage="pin",
        limit=WIDE_TOTAL,
        query=WIDE_TOTAL,
        page=WIDE_PAGE,
        expect=dict(rows=65536, batches=16, error=None, at_end=WIDE_PAGE, backend_calls=16),
        peak=2 * WIDE_PAGE,
    ),
    dict(
        case="wide",
        path="managed",
        usage="pin",
        limit=65536,
        query=65536,
        page=65536,
        expect=dict(rows=63, batches=1, at_end=64800, backend_calls=1),
        error="requested 64800 bytes with 64800 of 65536 bytes granted",
    ),
    dict(
        case="nlj_spill",
        path="native",
        usage="stream",
        limit=64,
        query=1,
        page=64,
        expect=dict(rows=256, batches=4, error=None, at_end=0),
        overfill=True,
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="stream",
        limit=1,
        query=1,
        page=64,
        expect=dict(rows=0, batches=0, at_end=0, backend_calls=0),
        error="requested 56 bytes with 0 of 1 bytes granted",
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="stream",
        limit=24,
        query=24,
        page=24,
        expect=dict(rows=256, batches=256, error=None, at_end=0, backend_calls=256),
        peak=24,
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="stream",
        limit=64,
        query=64,
        page=64,
        expect=dict(rows=256, batches=86, error=None, at_end=0, backend_calls=86),
        peak=56,
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="hold",
        limit=JOIN_TOTAL,
        query=JOIN_TOTAL,
        page=JOIN_PAGE,
        expect=dict(
            rows=256, batches=86, error=None, at_end=JOIN_TOTAL, backend_calls=86
        ),
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="hold",
        limit=JOIN_TOTAL - 1,
        query=JOIN_TOTAL - 1,
        page=JOIN_PAGE,
        expect=dict(
            rows=255,
            batches=85,
            at_end=85 * JOIN_PAGE,
            backend_calls=85,
        ),
        error="requested 56 bytes with 4760 of 4815 bytes granted",
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="pin",
        limit=2 * JOIN_PAGE,
        query=2 * JOIN_PAGE,
        page=JOIN_PAGE,
        expect=dict(rows=256, batches=86, error=None, at_end=JOIN_PAGE, backend_calls=86),
        peak=2 * JOIN_PAGE,
    ),
    dict(
        case="nlj_spill",
        path="managed",
        usage="pin",
        limit=2 * JOIN_PAGE - 1,
        query=2 * JOIN_PAGE - 1,
        page=JOIN_PAGE,
        expect=dict(rows=3, batches=1, at_end=JOIN_PAGE, backend_calls=1),
        error="requested 56 bytes with 56 of 111 bytes granted",
    ),
]


def key(spec):
    return (
        f"{spec['case']}/{spec['path']}/{spec['usage']}/"
        f"{spec['limit']}/{spec['query']}/{spec['page']}"
    )


def execute(out, repeats):
    subprocess.run(
        ["cargo", "build", "--release", "--locked", "--bin", "probe"], check=True
    )
    binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release/probe"
    rows = []
    physical = {}
    for run in range(1, repeats + 1):
        cases = CASES.copy()
        random.Random(700 + run).shuffle(cases)
        for spec in cases:
            command = [
                binary,
                "bounded",
                spec["case"],
                spec["path"],
                spec["usage"],
                str(spec["limit"]),
                str(spec["query"]),
                str(spec["page"]),
            ]
            report, peak = run_process(command)
            assert report["name"] == spec["case"]
            assert report["path"] == spec["path"]
            assert report["usage"] == spec["usage"]
            assert (report["limit"], report["query_max"], report["page"]) == (
                spec["limit"],
                spec["query"],
                spec["page"],
            )
            row = {
                k: report[k]
                for k in (
                    "name",
                    "path",
                    "usage",
                    "limit",
                    "query_max",
                    "page",
                    "rows",
                    "batches",
                    "nulls",
                    "error",
                    "spills",
                    "at_end",
                    "at_end_reserved",
                    "after",
                    "after_reserved",
                    "uncovered",
                )
            }
            summary = report["summary"]
            row.update(
                run=run,
                exit_peak_rss=peak,
                **{
                    k: summary[k]
                    for k in (
                        "pool_peak",
                        "grant_peak",
                        "backend_peak",
                        "backend_calls",
                        "pool_refusals",
                        "infallible_bytes",
                        "rust_peak_delta",
                        "drift_peak_delta",
                        "positive_growth",
                    )
                },
            )
            meta = {
                k: report[k] for k in ("sql", "plan", "error")
            }
            assert physical.setdefault(key(spec), meta) == meta
            rows.append(row)
        print("Bounded pass", run)
    out.mkdir(exist_ok=True, parents=True)
    write_csv(out / "bounded.csv", rows)
    (out / "bounded-plans.json").write_text(
        json.dumps(physical, indent=2, sort_keys=True) + "\n"
    )


def verify(out, repeats):
    with (out / "bounded.csv").open() as f:
        rows = list(csv.DictReader(f))
    physical = json.loads((out / "bounded-plans.json").read_text())
    assert len(rows) == len(CASES) * repeats
    assert len(physical) == len(CASES)
    plans = {}
    for spec in CASES:
        info = physical[key(spec)]
        identity = (info["sql"], info["plan"])
        plans.setdefault(spec["case"], identity)
        assert identity == plans[spec["case"]]
    assert len(plans) == 2
    assert "repeat(x, v@0 % 2 + 1024) as w" in plans["wide"][1]
    assert "NestedLoopJoinExec" in plans["nlj_spill"][1]
    summary = []
    for spec in CASES:
        group = [r for r in rows if key_of_row(r) == key(spec)]
        assert sorted(int(r["run"]) for r in group) == list(range(1, repeats + 1))
        info = physical[key(spec)]
        assert (info["sql"], info["plan"]) == plans[spec["case"]]
        expected = spec["expect"]
        for r in group:
            assert int(r["rows"]) == expected["rows"], (key(spec), r)
            assert int(r["batches"]) == expected["batches"]
            assert int(r["at_end"]) == expected["at_end"]
            assert int(r["after"]) == 0
            assert int(r["after_reserved"]) == 0
            assert int(r["uncovered"]) == 0
            assert int(r["exit_peak_rss"]) > 0
            err = r["error"]
            if spec.get("error"):
                assert "Resources exhausted:" in err, (key(spec), err)
                assert spec["error"] in err, (key(spec), err)
            else:
                assert err == ""
            if spec["case"] == "wide" and spec["path"] == "native":
                assert int(r["pool_peak"]) == 0
                assert int(r["grant_peak"]) == 0
                assert int(r["backend_peak"]) == 0
            elif spec["case"] == "wide":
                assert int(r["nulls"]) == 0
            if spec["case"] == "nlj_spill":
                if spec["path"] == "native" or not spec.get("error"):
                    assert int(r["nulls"]) == 213
            if spec["path"] == "managed":
                assert int(r["at_end_reserved"]) == int(r["at_end"])
                assert int(r["infallible_bytes"]) == 0
                assert int(r["spills"]) == 0
                assert int(r["backend_calls"]) == expected["backend_calls"]
                assert int(r["backend_peak"]) <= int(r["grant_peak"])
                assert int(r["grant_peak"]) <= spec["query"]
                assert int(r["pool_peak"]) <= spec["limit"]
                if spec.get("peak") is not None:
                    assert int(r["backend_peak"]) == spec["peak"]
                    assert int(r["grant_peak"]) == spec["peak"]
                    assert int(r["pool_peak"]) == spec["peak"]
                if spec["usage"] == "stream" and not spec.get("error"):
                    assert int(r["at_end"]) == 0
            if spec.get("bypass"):
                assert int(r["rust_peak_delta"]) > 64 * MIB
            if spec.get("overfill"):
                assert int(r["pool_peak"]) == 648 > spec["limit"]
                assert int(r["infallible_bytes"]) > 0
                assert int(r["spills"]) > 0
        summary.append(
            dict(
                case=key(spec),
                **{
                    k: median(int(r[k]) for r in group)
                    for k in (
                        "limit",
                        "query_max",
                        "page",
                        "rows",
                        "batches",
                        "nulls",
                        "at_end",
                        "after",
                        "pool_peak",
                        "grant_peak",
                        "backend_peak",
                        "backend_calls",
                        "rust_peak_delta",
                        "positive_growth",
                        "exit_peak_rss",
                    )
                },
            )
        )
    print(f"Checked {len(rows)} bounded execution observations")
    return summary


def key_of_row(r):
    return (
        f"{r['name']}/{r['path']}/{r['usage']}/"
        f"{r['limit']}/{r['query_max']}/{r['page']}"
    )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("target/bounded"))
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if not args.check:
        execute(args.output, args.repeats)
    summary = verify(args.output, args.repeats)
    dest = args.output / "bounded-medians.csv"
    if not args.check:
        write_csv(dest, summary)
    with dest.open() as f:
        assert list(csv.DictReader(f)) == [
            {k: str(v) for k, v in r.items()} for r in summary
        ]
