#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Measure two checked SQL executions sharing one node ledger."""

import argparse
import csv
import json
import os
from pathlib import Path
import random
from statistics import median
import subprocess
from measure import run_process, write_csv

ALLOCATORS = ("system", "jemalloc")
FIRST = ("wide", "nlj_spill")
SCENARIOS = ("exact", "pool_short", "query_short", "idle")
CASES = [(a, scenario) for a in FIRST for scenario in SCENARIOS]
REPEATS = 5
LIMITS = {
    "exact": 64856,
    "pool_short": 64855,
    "query_short": 64856,
    "idle": 64855,
}
SHAPES = {
    "wide": dict(
        rows=65536,
        page=65536,
        slab=64800,
        batches=1056,
        first_rows=63,
        max_rows=63,
        nulls=0,
        reduced_page=64000,
        reduced_slab=63772,
        reduced_batches=1072,
        reduced_max_rows=62,
    ),
    "nlj_spill": dict(
        rows=256,
        page=64,
        slab=56,
        batches=86,
        first_rows=3,
        max_rows=3,
        nulls=213,
        reduced_page=40,
        reduced_slab=40,
        reduced_batches=128,
        reduced_max_rows=2,
    ),
}
SQL = {
    "wide": "SELECT repeat('x', v % 2 + 1024) AS w FROM t",
    "nlj_spill": (
        "SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42"
    ),
}


def other(name):
    return "nlj_spill" if name == "wide" else "wide"


def expected(a, scenario):
    b = other(a)
    sa, sb = SHAPES[a]["slab"], SHAPES[b]["slab"]
    red = SHAPES[b]["reduced_slab"]
    fb = SHAPES[b]["batches"]
    rb = SHAPES[b]["reduced_batches"]
    fa = SHAPES[a]["batches"]
    if scenario == "exact":
        return sa + sb, 1 + fb, 0, False
    if scenario == "pool_short":
        return max(sa + red, sb), 1 + rb + fb, 1, True
    if scenario == "query_short":
        return sa + red, 1 + rb, 0, False
    return max(sa, sb), fa + fb, 1, True


def execute(out, repeats):
    rows = []
    for allocator in ALLOCATORS:
        cmd = ["cargo", "build", "--release", "--locked", "--bin", "probe"]
        if allocator == "jemalloc":
            cmd.extend(["--features", "resident"])
        subprocess.run(cmd, check=True)
        binary = Path(os.environ["CARGO_TARGET_DIR"]) / "release/probe"
        for run in range(1, repeats + 1):
            cases = CASES.copy()
            random.Random(300 + run).shuffle(cases)
            for a, scenario in cases:
                report, _ = run_process(
                    [binary, "shared", a, scenario]
                )
                assert report["a"]["case"] == a
                assert report["b"]["case"] == other(a)
                assert report["scenario"] == scenario
                assert report["observer"] == allocator
                report["allocator"] = allocator
                report["run"] = run
                rows.append(report)
            print("Shared pass", allocator, run, len(cases), "cases")
    plans = {}
    for r in rows:
        for side in ("a", "b"):
            name = r[side]["case"]
            info = {"sql": r[side]["sql"], "plan": r[side]["plan"]}
            assert plans.setdefault(name, info) == info
    out.mkdir(parents=True, exist_ok=True)
    (out / "shared.jsonl").write_text(
        "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows)
    )
    (out / "shared-plans.json").write_text(
        json.dumps(plans, indent=2, sort_keys=True) + "\n"
    )


def check_checkpoint(c, limit, label):
    assert c["label"] == label
    charged, reserved, pool = c["charged"], c["reserved"], c["pool"]
    assert 0 <= charged <= reserved <= limit, (label, c)
    assert pool == reserved, (label, c)
    point = c["point"]
    assert point["pool"] == pool, (label, point)
    assert point["managed_grant"] == reserved, (label, point)
    assert point["backend_live"] == charged, (label, point)


def assert_success(a, name, batches, first_rows, first_slab, max_rows):
    shape = SHAPES[name]
    assert a["error"] is None
    assert a["rows"] == shape["rows"]
    assert a["batches"] == batches
    assert a["nulls"] == shape["nulls"]
    assert a["seen_all"] is True
    assert a["first_rows"] == first_rows
    assert a["first_slab"] == first_slab
    assert a["max_rows"] == max_rows
    assert a["backend_calls"] == batches


def assert_failure(a, needle, metadata, budget):
    assert (a["rows"], a["batches"], a["nulls"]) == (0, 0, 0)
    err = a["error"]
    assert isinstance(err, str), err
    assert err.startswith("Resources exhausted:"), err
    assert needle in err, err
    assert metadata in err, err
    assert a["first_rows"] is None
    assert a["first_slab"] is None
    assert a["max_rows"] == 0
    assert a["backend_calls"] == 0
    assert a["seen_all"] is False
    assert a["end_charged"] == budget
    assert a["end_reserved"] == budget
    assert a["end_pool"] == budget


def check_row(r, allocator):
    a = r["a"]["case"]
    b = r["b"]["case"]
    scenario = r["scenario"]
    assert b == other(a)
    assert r["allocator"] == allocator
    assert r["observer"] == allocator
    assert bool(r["before"]["jemalloc"]) == (allocator == "jemalloc")
    assert (
        bool(r["teardown"]["point"]["jemalloc"])
        == (allocator == "jemalloc")
    )
    shape_a, shape_b = SHAPES[a], SHAPES[b]
    sa, sb = shape_a["slab"], shape_b["slab"]
    limit = LIMITS[scenario]
    max_b = sb - (1 if scenario == "query_short" else 0)
    assert r["limit"] == limit
    assert r["query_max_a"] == sa
    assert r["query_max_b"] == max_b
    assert r["pin"] == (scenario != "idle")
    assert r["a"]["sql"] == SQL[a] and r["b"]["sql"] == SQL[b]
    assert r["a"]["plan"] != r["b"]["plan"]

    af = r["a_first"]
    assert af["page"] == shape_a["page"]
    assert af["rows"] == shape_a["first_rows"]
    assert af["batches"] == 1
    assert af["nulls"] == 0
    assert af["slab"] == sa
    assert af["error"] is None

    after_a_drop = r["after_a_drop"]
    check_checkpoint(after_a_drop, limit, "after_a_drop")
    expected_drop = (0, sa, sa) if scenario == "idle" else (sa, sa, sa)
    assert (
        after_a_drop["charged"],
        after_a_drop["reserved"],
        after_a_drop["pool"],
    ) == expected_drop
    if scenario == "idle":
        assert after_a_drop["point"]["backend_live"] == 0
        assert after_a_drop["point"]["managed_grant"] == sa

    b0 = r["b_initial"]
    assert b0["page"] == shape_b["page"]
    br = r["b_reduced"]
    b2 = r["b_retry"]
    ar = r["a_resume"]

    if scenario == "exact":
        assert_success(
            b0,
            b,
            shape_b["batches"],
            shape_b["first_rows"],
            sb,
            shape_b["max_rows"],
        )
        assert b0["pool_refusals"] == 0
        both = sa + sb
        assert (b0["max_charged"], b0["max_reserved"], b0["max_pool"]) == (
            both,
            both,
            both,
        )
        assert (b0["end_charged"], b0["end_reserved"], b0["end_pool"]) == (
            sa,
            sa,
            sa,
        )
        assert br is None and b2 is None and ar is None
        assert r["after_b_reduced"] is None
        assert r["after_b_retry"] is None
        after_b = r["after_b"]
        assert (
            after_b["charged"],
            after_b["reserved"],
            after_b["pool"],
        ) == (sa, sa, sa)
    elif scenario in ("pool_short", "query_short"):
        if scenario == "pool_short":
            metadata = (
                f"requested {sb} bytes with {sa} of {limit} bytes reserved"
            )
            assert_failure(
                b0, "pool capacity unavailable", metadata, sa
            )
            assert b0["pool_refusals"] >= 1
        else:
            metadata = f"requested {sb} bytes with 0 of {max_b} bytes granted"
            assert_failure(b0, "query limit exceeded", metadata, sa)
            assert b0["pool_refusals"] == 0
        assert (b0["max_charged"], b0["max_reserved"], b0["max_pool"]) == (
            sa,
            sa,
            sa,
        )
        after_b = r["after_b"]
        assert (
            after_b["charged"],
            after_b["reserved"],
            after_b["pool"],
        ) == (sa, sa, sa)
        assert br is not None and ar is None
        assert br["page"] == shape_b["reduced_page"]
        assert_success(
            br,
            b,
            shape_b["reduced_batches"],
            shape_b["reduced_max_rows"],
            shape_b["reduced_slab"],
            shape_b["reduced_max_rows"],
        )
        assert br["pool_refusals"] == 0
        reduced = sa + shape_b["reduced_slab"]
        assert (
            br["max_charged"],
            br["max_reserved"],
            br["max_pool"],
        ) == (reduced, reduced, reduced)
        assert (br["end_charged"], br["end_reserved"], br["end_pool"]) == (
            sa,
            sa,
            sa,
        )
        after_reduced = r["after_b_reduced"]
        check_checkpoint(after_reduced, limit, "after_b_reduced")
        assert (
            after_reduced["charged"],
            after_reduced["reserved"],
            after_reduced["pool"],
        ) == (sa, sa, sa)
        after_release = r["after_a_release"]
        assert (
            after_release["charged"],
            after_release["reserved"],
            after_release["pool"],
        ) == (0, 0, 0)
        assert b2 is not None
        assert b2["page"] == shape_b["page"]
        if scenario == "pool_short":
            assert_success(
                b2,
                b,
                shape_b["batches"],
                shape_b["first_rows"],
                sb,
                shape_b["max_rows"],
            )
            assert b2["pool_refusals"] == 0
            assert (
                b2["max_charged"],
                b2["max_reserved"],
                b2["max_pool"],
            ) == (sb, sb, sb)
            assert (
                b2["end_charged"],
                b2["end_reserved"],
                b2["end_pool"],
            ) == (0, 0, 0)
        else:
            assert_failure(b2, "query limit exceeded", metadata, 0)
            assert b2["pool_refusals"] == 0
            assert (
                b2["max_charged"],
                b2["max_reserved"],
                b2["max_pool"],
            ) == (0, 0, 0)
        after_retry = r["after_b_retry"]
        assert (
            after_retry["charged"],
            after_retry["reserved"],
            after_retry["pool"],
        ) == (0, 0, 0)
    else:
        assert scenario == "idle"
        assert_success(
            b0,
            b,
            shape_b["batches"],
            shape_b["first_rows"],
            sb,
            shape_b["max_rows"],
        )
        assert b0["pool_refusals"] >= 1
        peak = max(sa, sb)
        assert (b0["max_charged"], b0["max_reserved"], b0["max_pool"]) == (
            sb,
            peak,
            peak,
        )
        assert (b0["end_charged"], b0["end_reserved"], b0["end_pool"]) == (
            0,
            0,
            0,
        )
        after_b = r["after_b"]
        assert (
            after_b["charged"],
            after_b["reserved"],
            after_b["pool"],
        ) == (0, 0, 0)
        assert br is None and b2 is None and ar is not None
        assert r["after_b_reduced"] is None
        assert r["after_b_retry"] is None
        assert ar["page"] == shape_a["page"]
        assert ar["rows"] == shape_a["rows"] - shape_a["first_rows"]
        assert ar["batches"] == shape_a["batches"] - 1
        assert ar["nulls"] == shape_a["nulls"] - af["nulls"]
        assert ar["total_rows"] == shape_a["rows"]
        assert ar["total_batches"] == shape_a["batches"]
        assert ar["total_nulls"] == shape_a["nulls"]
        assert ar["seen_all"] is True
        assert ar["error"] is None
        assert ar["max_rows"] == shape_a["max_rows"]
        assert (
            ar["max_charged"],
            ar["max_reserved"],
            ar["max_pool"],
        ) == (sa, sa, sa)
        assert ar["backend_calls"] == shape_a["batches"] - 1
        assert ar["pool_refusals"] == 0
        assert ar["end_charged"] == ar["end_reserved"] == ar["end_pool"] == 0
        after_release = r["after_a_release"]
        assert (
            after_release["charged"],
            after_release["reserved"],
            after_release["pool"],
        ) == (0, 0, 0)

    for name in (
        "after_a_drop",
        "after_b",
        "after_b_reduced",
        "after_a_release",
        "after_b_retry",
        "after_all_releases",
        "teardown",
    ):
        c = r.get(name)
        if c is not None:
            check_checkpoint(c, limit, name)
    for name in ("after_all_releases", "teardown"):
        c = r[name]
        assert (c["charged"], c["reserved"], c["pool"]) == (0, 0, 0)
        assert c["point"]["backend_live"] == 0

    s = r["summary"]
    peak, calls, min_refusals, denied = expected(a, scenario)
    assert s["infallible_bytes"] == 0
    assert r["uncovered"] == 0
    assert s["pool_peak"] == peak
    assert s["grant_peak"] == peak
    assert s["backend_peak"] == peak
    assert s["backend_calls"] == calls
    attempts = [b0]
    for item in (br, b2, ar):
        if item is not None:
            attempts.append(item)
    assert s["backend_calls"] == 1 + sum(
        x["backend_calls"] for x in attempts
    )
    assert s["pool_refusals"] == sum(x["pool_refusals"] for x in attempts)
    if denied:
        assert s["pool_refusals"] >= min_refusals
        first = s["first_denied"]
        assert first is not None
        assert (first["pool"], first["requested"]) == (sa, sb)
    else:
        assert s["pool_refusals"] == 0
        assert s["first_denied"] is None


def summary_rows(rows, repeats):
    result = []
    columns = (
        "limit",
        "query_max_a",
        "query_max_b",
        "a_first_rows",
        "a_first_slab",
        "b_initial_rows",
        "b_initial_batches",
        "b_initial_pool_refusals",
        "b_reduced_rows",
        "b_reduced_batches",
        "b_retry_rows",
        "b_retry_batches",
        "a_resume_rows",
        "a_resume_batches",
        "pool_peak",
        "grant_peak",
        "backend_peak",
        "backend_calls",
        "pool_refusals",
        "infallible_bytes",
        "uncovered",
        "after_all_charged",
        "after_all_reserved",
        "after_all_pool",
    )

    def values(r, column):
        if column in ("limit", "query_max_a", "query_max_b"):
            return r[column]
        if column == "uncovered":
            return r["uncovered"]
        if column == "a_first_rows":
            return r["a_first"]["rows"]
        if column == "a_first_slab":
            return r["a_first"]["slab"]
        if column.startswith("b_initial_"):
            field = column.removeprefix("b_initial_")
            return r["b_initial"][field]
        if column.startswith("b_reduced_"):
            field = column.removeprefix("b_reduced_")
            item = r["b_reduced"]
            return None if item is None else item[field]
        if column.startswith("b_retry_"):
            field = column.removeprefix("b_retry_")
            item = r["b_retry"]
            return None if item is None else item[field]
        if column.startswith("a_resume_"):
            field = column.removeprefix("a_resume_")
            item = r["a_resume"]
            return None if item is None else item[field]
        if column.startswith("after_all_"):
            field = column.removeprefix("after_all_")
            return r["after_all_releases"][field]
        return r["summary"][column]

    for allocator in ALLOCATORS:
        for a, scenario in CASES:
            key = f"{a}/{scenario}"
            group = [
                r
                for r in rows
                if r["allocator"] == allocator
                and r["a"]["case"] == a
                and r["scenario"] == scenario
            ]
            assert sorted(r["run"] for r in group) == list(
                range(1, repeats + 1)
            )
            row = dict(allocator=allocator, case=key, repeats=repeats)
            for column in columns:
                vals = [
                    v
                    for v in (values(r, column) for r in group)
                    if v is not None
                ]
                row[column] = median(vals) if vals else ""
            result.append(row)
    return result


def verify(out, repeats):
    raw = [
        json.loads(line)
        for line in (out / "shared.jsonl").read_text().splitlines()
        if line.strip()
    ]
    plans = json.loads((out / "shared-plans.json").read_text())
    assert len(raw) == len(CASES) * repeats * len(ALLOCATORS)
    derived = {}
    for r in raw:
        for side in ("a", "b"):
            name = r[side]["case"]
            info = {"sql": r[side]["sql"], "plan": r[side]["plan"]}
            assert derived.setdefault(name, info) == info
    assert derived == plans
    assert set(plans) == set(FIRST)
    for name in FIRST:
        assert plans[name]["sql"] == SQL[name]
    assert "repeat(x, v@0 % 2 + 1024) as w" in plans["wide"]["plan"]
    assert "NestedLoopJoinExec" in plans["nlj_spill"]["plan"]
    assert "v@0 + v@1 = 42" in plans["nlj_spill"]["plan"]

    for allocator in ALLOCATORS:
        for run in range(1, repeats + 1):
            group = [
                r
                for r in raw
                if r["allocator"] == allocator and r["run"] == run
            ]
            keys = sorted((r["a"]["case"], r["scenario"]) for r in group)
            assert keys == sorted(CASES), (allocator, run, keys)
        for r in (x for x in raw if x["allocator"] == allocator):
            check_row(r, allocator)
    summary = summary_rows(raw, repeats)
    print(f"Checked {len(raw)} shared execution observations")
    return summary


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, default=Path("target/shared")
    )
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if not args.check:
        execute(args.output, args.repeats)
    summary = verify(args.output, args.repeats)
    dest = args.output / "shared-summary.csv"
    if not args.check:
        write_csv(dest, summary)
    with dest.open() as f:
        assert list(csv.DictReader(f)) == [
            {k: str(v) for k, v in r.items()} for r in summary
        ]
