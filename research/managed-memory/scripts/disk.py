#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Fresh-process measurements for the checked disk-backed left join replay."""

from __future__ import annotations

import argparse
import csv
import json
import os
import random
import subprocess
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from statistics import median

from measure import run_process, write_csv

ALLOCATORS = ("system", "jemalloc")
REPEATS = 5
ROWS = 256
BATCH_SIZE = 64
VALUE_BYTES = 8
ROWS_PER_MATCH_BYTE = 8
CONTENT_BYTES = ROWS * VALUE_BYTES
MATCHED_ROWS = 43
SQL = "SELECT a.v, b.v AS rhs FROM t a LEFT JOIN t b ON a.v + b.v = 42"
IO_FIELDS = ("files", "writes", "reads", "bytes_written", "bytes_read")


@dataclass(frozen=True)
class Case:
    case: str
    path: str
    usage: str = "stream"
    pool: int = 64
    query: int = 64
    page: int = 40
    io: int | None = None
    match_bytes: int = 0
    quota: int | None = None


def disk(case: str, **overrides) -> Case:
    values: dict = {
        "path": "disk",
        "usage": "stream",
        "pool": 64,
        "page": 40,
        "io": 24,
        "match_bytes": 0,
        "quota": CONTENT_BYTES,
    }
    values.update(overrides)
    if "query" not in overrides:
        values["query"] = values["pool"]
    return Case(case=case, **values)


def tiled(case: str, match_bytes: int, **overrides) -> Case:
    overrides.setdefault("io", 8)
    return disk(case, match_bytes=match_bytes, **overrides)


CASES = (
    Case("resident-p40", "managed", pool=64, query=64, page=40),
    disk("p56-i8", page=56, io=8),
    disk("p40-i24", page=40, io=24),
    disk("p24-i40", page=24, io=40),
    disk("p24-i8-pool32", pool=32, page=24, io=8),
    disk("p24-i8-pool31", pool=31, page=24, io=8),
    disk("p40-i24-query63", query=63, io=24),
    disk("p40-i24-pool63", pool=63, query=64, io=24),
    disk("p40-i24-quota2047", io=24, quota=2047),
    disk("p40-i2048", pool=2088, io=2048),
    disk("hold-p40-i24-exact", usage="hold", pool=5144),
    disk("hold-p40-i24-short", usage="hold", pool=5143),
    disk("pin-p40-i24-exact", usage="pin", pool=104),
    disk("pin-p40-i24-short", usage="pin", pool=103),
    tiled("tile-i16-m8", 8, io=16),
    tiled("tile-i8-m16", 16),
    tiled("tile-p24-i24-m16", 16, page=24, io=24),
    tiled("tile-p24-m32", 32, page=24),
    tiled("tile-query63-m16", 16, query=63),
    tiled("tile-pool63-pin-m16", 16, usage="pin", pool=63, query=64),
    tiled("tile-hold-m16-exact", 16, usage="hold", pool=5144),
    tiled("tile-hold-m16-short", 16, usage="hold", pool=5143),
    tiled("tile-pin-m16-exact", 16, usage="pin", pool=104),
    tiled("tile-pin-m16-short", 16, usage="pin", pool=103),
    tiled("tile-pin-p40-i8-m1-short", 1, usage="pin", pool=88),
    tiled("tile-pin-late-pool-m16", 16, usage="pin", pool=103, query=104),
    Case("native-query1", "native", pool=64, query=1, page=40),
    Case("native-query64", "native", pool=64, query=64, page=40),
    tiled("tile-query1-m16", 16, query=1),
)

SUMMARY_COLUMNS = """rows batches nulls limit query_max page io match_bytes quota
files writes reads bytes_written bytes_read first_io_reads first_io_bytes_read
at_end at_end_reserved after after_reserved pool_peak grant_peak backend_peak
backend_calls pool_refusals infallible_bytes uncovered spills rust_peak_delta
positive_growth exit_peak_rss""".split()


def ceil_div(numerator: int, denominator: int) -> int:
    return (numerator + denominator - 1) // denominator


def page_capacity(page_bytes: int) -> int:
    return min(((page_bytes // 8) * 64) // 129, BATCH_SIZE)


def slab_bytes(page_bytes: int) -> int:
    capacity = page_capacity(page_bytes)
    return (2 * capacity + ceil_div(capacity, 64)) * VALUE_BYTES


def chunks_for_total(io: int) -> int:
    return ceil_div(CONTENT_BYTES, io)


def output_io(case: Case, ordinal: int) -> tuple[int, int]:
    """Cumulative reads and bytes after pulling output ordinal `ordinal`."""
    if case.path == "managed":
        return 0, 0
    assert case.io is not None
    io = case.io
    width = max(1, case.match_bytes * ROWS_PER_MATCH_BYTE)
    start = (ordinal // width) * width
    if ordinal < MATCHED_ROWS:
        left = start + min(start + width, MATCHED_ROWS) - 1 - ordinal
    else:
        left = ordinal
    reads = (ordinal // width) * chunks_for_total(io)
    bytes_read = (ordinal // width) * CONTENT_BYTES
    offset = (
        (MATCHED_ROWS - left) * VALUE_BYTES if left < MATCHED_ROWS else CONTENT_BYTES
    )
    scan_reads = ceil_div(offset, io)
    reads += scan_reads
    bytes_read += min(scan_reads * io, CONTENT_BYTES)
    return reads, bytes_read


def denial_needles(kind: str, requested: int, granted: int, limit: int, wrapped: bool):
    if kind == "query":
        detail = "query limit exceeded"
        metadata = (
            f"requested {requested} bytes with {granted} of {limit} bytes granted"
        )
    else:
        detail = "pool capacity unavailable"
        metadata = (
            f"requested {requested} bytes with {granted} of {limit} bytes reserved"
        )
    if wrapped:
        return ("join workspace admission refused", detail, metadata)
    return (detail, metadata)


@lru_cache(maxsize=None)
def expected(case: Case) -> dict:
    capacity = page_capacity(case.page)
    slab = slab_bytes(case.page)
    workspace = (case.io or 0) + case.match_bytes
    error = None
    pool_refusals = 0
    denied_requested = None
    denied_pool = None

    if case.path == "disk":
        assert case.quota is not None
        if CONTENT_BYTES > case.quota:
            error = (
                "disk quota exceeded",
                f"join requires {CONTENT_BYTES} bytes with {case.quota} bytes allowed",
            )

    peak = retained = rows = batches = 0
    while error is None and rows < ROWS:
        need = workspace + retained + slab
        additional = need - peak
        wrapped = case.path == "disk" and batches == 0
        if need > case.query:
            error = denial_needles("query", additional, peak, case.query, wrapped)
            break
        if need > case.pool:
            pool_refusals = 2
            denied_requested = additional
            denied_pool = peak
            error = denial_needles("pool", additional, peak, case.pool, wrapped)
            break
        peak = max(peak, need)
        batches += 1
        rows += min(capacity, ROWS - rows)
        if case.usage == "hold":
            retained += slab
        elif case.usage == "pin" and batches == 1:
            retained = slab

    files = writes = reads = bytes_written = bytes_read = 0
    first_io = None
    if case.path == "disk" and batches > 0:
        assert case.io is not None
        files = 1
        writes = chunks_for_total(case.io)
        bytes_written = CONTENT_BYTES
        first_reads, first_bytes = output_io(case, capacity - 1)
        first_io = {
            "files": 1,
            "writes": writes,
            "reads": first_reads,
            "bytes_written": CONTENT_BYTES,
            "bytes_read": first_bytes,
        }
        produced = ROWS - 1 if error is None else rows
        reads, bytes_read = output_io(case, produced)

    calls = batches + (1 if case.path == "disk" and batches > 0 else 0)
    return {
        "rows": rows,
        "batches": batches,
        "nulls": max(0, rows - MATCHED_ROWS),
        "error": error,
        "at_end": retained,
        "files": files,
        "writes": writes,
        "reads": reads,
        "bytes_written": bytes_written,
        "bytes_read": bytes_read,
        "first_io": first_io,
        "pool_peak": peak,
        "grant_peak": peak,
        "backend_peak": peak,
        "backend_calls": calls,
        "pool_refusals": pool_refusals,
        "first_denied_requested": denied_requested,
        "first_denied_pool": denied_pool,
    }


def command_for(binary: str, case: Case) -> list[str]:
    command = [
        binary,
        "bounded",
        "nlj_spill",
        case.path,
        case.usage,
        str(case.pool),
        str(case.query),
        str(case.page),
    ]
    if case.path == "disk":
        assert case.io is not None and case.quota is not None
        command.extend([str(case.io), str(case.quota)])
        if case.match_bytes:
            command.append(str(case.match_bytes))
    return command


def check_common(row: dict, case: Case, allocator: str) -> None:
    name = case.case
    assert row["name"] == "nlj_spill"
    assert row["path"] == case.path, (name, row["path"])
    assert row["usage"] == case.usage, (name, row["usage"])
    assert row["limit"] == case.pool, (name, row["limit"])
    assert row["query_max"] == case.query, (name, row["query_max"])
    assert row["page"] == case.page, (name, row["page"])
    assert row["io"] == case.io, (name, row["io"])
    assert row["quota"] == case.quota, (name, row["quota"])
    assert row["match_bytes"] == case.match_bytes, (name, row["match_bytes"])
    assert row["observer"] == allocator, (name, row["observer"])
    assert row["input"] == ROWS and row["batch_size"] == BATCH_SIZE
    assert row["sql"] == SQL, (name, row["sql"])
    assert "NestedLoopJoinExec" in row["plan"], (name, row["plan"])
    assert row["after"] == 0 and row["after_reserved"] == 0, name
    assert row["uncovered"] == 0, (name, row["uncovered"])
    assert row["exit_peak_rss"] > 0, (name, row["exit_peak_rss"])


def verify_native(row: dict, case: Case) -> None:
    name = case.case
    assert row["rows"] == ROWS and row["batches"] == 4, (name, row["rows"])
    assert row["nulls"] == 213, (name, row["nulls"])
    assert row["error"] is None, (name, row["error"])
    assert row["spills"] == 2, (name, "spills", row["spills"])
    for field in IO_FIELDS:
        assert row[field] == 0, (name, field, row[field])
    assert row["first_io"] is None, (name, row["first_io"])
    assert row["at_end"] == 0 and row["at_end_reserved"] == 0, name
    summary = row["summary"]
    assert summary["backend_calls"] == 0, (name, summary["backend_calls"])
    assert summary["backend_peak"] == 0, (name, summary["backend_peak"])
    assert summary["grant_peak"] == 0, (name, summary["grant_peak"])
    assert summary["pool_peak"] == 648, (name, summary["pool_peak"])
    assert summary["infallible_bytes"] == 2528, (name, summary["infallible_bytes"])
    assert summary["pool_refusals"] == 10, (name, summary["pool_refusals"])
    denied = summary["first_denied"]
    assert denied is not None, name
    assert denied["requested"] == 608 and denied["pool"] == 0, (name, denied)


def verify_managed(row: dict, case: Case) -> None:
    name = case.case
    exp = expected(case)
    for field in ("rows", "batches", "nulls"):
        assert row[field] == exp[field], (name, field, row[field], exp[field])
    error = row["error"]
    if exp["error"] is None:
        assert error is None, (name, error)
    else:
        assert isinstance(error, str) and error.startswith("Resources exhausted:"), (
            name,
            error,
        )
        for needle in exp["error"]:
            assert needle in error, (name, needle, error)
    for field in IO_FIELDS:
        assert row[field] == exp[field], (name, field, row[field], exp[field])
    assert row["first_io"] == exp["first_io"], (name, row["first_io"])
    assert row["at_end"] == exp["at_end"], (name, "at_end", row["at_end"])
    assert row["at_end_reserved"] == exp["at_end"], (
        name,
        "at_end_reserved",
        row["at_end_reserved"],
    )
    assert row["spills"] == 0, (name, "spills", row["spills"])
    summary = row["summary"]
    for key in ("pool_peak", "grant_peak", "backend_peak"):
        assert summary[key] == exp[key], (name, key, summary[key])
    assert summary["backend_calls"] == exp["backend_calls"], (
        name,
        "backend_calls",
        summary["backend_calls"],
    )
    assert summary["infallible_bytes"] == 0, (name, summary["infallible_bytes"])
    assert summary["pool_refusals"] == exp["pool_refusals"], (
        name,
        "pool_refusals",
        summary["pool_refusals"],
    )
    denied = summary["first_denied"]
    if exp["first_denied_requested"] is None:
        assert denied is None, (name, denied)
    else:
        assert exp["pool_refusals"] == 2, name
        assert denied is not None, name
        assert denied["requested"] == exp["first_denied_requested"], (name, denied)
        assert denied["pool"] == exp["first_denied_pool"], (name, denied)


def verify_report(row: dict, case: Case, allocator: str) -> None:
    check_common(row, case, allocator)
    if case.path == "native":
        verify_native(row, case)
    else:
        verify_managed(row, case)


def metric(row: dict, name: str) -> int | None:
    if name in ("first_io_reads", "first_io_bytes_read"):
        first = row["first_io"]
        if first is None:
            return None
        return first["reads" if name == "first_io_reads" else "bytes_read"]
    if name in (
        "pool_peak",
        "grant_peak",
        "backend_peak",
        "backend_calls",
        "pool_refusals",
        "infallible_bytes",
        "rust_peak_delta",
        "positive_growth",
    ):
        return row["summary"][name]
    if name in row:
        return row[name]
    raise KeyError(name)


def summary_rows(rows: list[dict], repeats: int) -> list[dict]:
    result = []
    for allocator in ALLOCATORS:
        for case in CASES:
            group = [
                row
                for row in rows
                if row["allocator"] == allocator and row["case"] == case.case
            ]
            assert sorted(int(row["run"]) for row in group) == list(
                range(1, repeats + 1)
            )
            out: dict = {"allocator": allocator, "case": case.case}
            for column in SUMMARY_COLUMNS:
                values = [metric(row, column) for row in group]
                values = [value for value in values if value is not None]
                out[column] = median(values) if values else ""
            result.append(out)
    return result


def execute(out: Path, repeats: int) -> None:
    assert len(CASES) == len({case.case for case in CASES}) == 29
    rows = []
    for allocator in ALLOCATORS:
        command = ["cargo", "build", "--release", "--locked", "--bin", "probe"]
        if allocator == "jemalloc":
            command.extend(["--features", "resident"])
        subprocess.run(command, check=True)
        binary = str(Path(os.environ["CARGO_TARGET_DIR"]) / "release/probe")
        for run in range(1, repeats + 1):
            order = list(CASES)
            random.Random(900 + run).shuffle(order)
            for case in order:
                report, peak_rss = run_process(command_for(binary, case))
                row = dict(report)
                row.update(
                    run=run,
                    case=case.case,
                    allocator=allocator,
                    exit_peak_rss=peak_rss,
                )
                verify_report(row, case, allocator)
                rows.append(row)
            print("Disk pass", allocator, run, len(order), "cases")
    out.mkdir(parents=True, exist_ok=True)
    (out / "disk.jsonl").write_text(
        "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows)
    )


def verify(directory: Path, repeats: int) -> list[dict]:
    cases = {case.case: case for case in CASES}
    with (directory / "disk.jsonl").open() as f:
        rows = [json.loads(line) for line in f if line.strip()]
    expected_keys = {
        (allocator, case.case, run)
        for allocator in ALLOCATORS
        for case in CASES
        for run in range(1, repeats + 1)
    }
    seen_keys = set()
    plans = set()
    for row in rows:
        key = (row["allocator"], row["case"], row["run"])
        assert key in expected_keys and key not in seen_keys, key
        seen_keys.add(key)
        assert row["allocator"] in ALLOCATORS
        verify_report(row, cases[row["case"]], row["allocator"])
        plans.add((row["sql"], row["plan"]))
    assert seen_keys == expected_keys, len(seen_keys)
    assert len(rows) == len(CASES) * len(ALLOCATORS) * repeats
    assert len(plans) == 1, plans
    return summary_rows(rows, repeats)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("target/disk"))
    parser.add_argument("--repeats", type=int, default=REPEATS)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be at least 1")
    if not args.check:
        execute(args.output, args.repeats)
    summary = verify(args.output, args.repeats)
    medians_file = args.output / "disk-summary.csv"
    if not args.check:
        write_csv(medians_file, summary)
    with medians_file.open() as f:
        assert list(csv.DictReader(f)) == [
            {key: str(value) for key, value in row.items()} for row in summary
        ]
    print(
        f"Verified {len(summary) * args.repeats} observations across {len(CASES)} cases"
    )
