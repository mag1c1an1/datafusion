#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Validate the archived evidence without Rust builds or network access."""

import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from urllib.parse import unquote

from bounded import key_of_row

EVIDENCE = Path("evidence")
DISK_RUNS = (EVIDENCE, EVIDENCE / "disk-repeat")
SCOPES = (("End to end", "bounded_end_to_end"), ("Prepared", "bounded_prepared"))


def records(name, delimiter=","):
    with (EVIDENCE / name).open() as f:
        return list(csv.DictReader(f, delimiter=delimiter))


def json_lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def timings(prefix, expected, sample_count=40, benchmarks=None):
    samples = defaultdict(list)
    for r in records(f"{prefix}-samples.csv"):
        key = r["order"], r["benchmark"]
        elapsed, iterations = float(r["elapsed_ns"]), int(r["iterations"])
        assert iterations > 0 and math.isfinite(elapsed) and elapsed > 0, key
        samples[key].append(elapsed / iterations)
    estimates = records(f"{prefix}-estimates.csv")
    assert len(estimates) == len(samples) == 2 * expected
    if benchmarks is None:
        benchmarks = {k[1] for k in samples if k[0] == "forward"}
    assert set(samples) == {
        (order, name) for order in ("forward", "reverse") for name in benchmarks
    }, prefix
    for r in estimates:
        data = samples.pop((r["order"], r["benchmark"]))
        assert len(data) == int(r["samples"]) == sample_count
        n = float(r["median_ns"])
        assert 0 < float(r["lower_ns"]) <= n <= float(r["upper_ns"]) < math.inf
        assert abs(n - median(data)) < 0.000501
    assert not samples
    print(f"Recomputed {len(estimates)} {prefix} medians")
    return {(r["order"], r["benchmark"]): float(r["median_ns"]) for r in estimates}


def matched_rows():
    modes = {
        "control/65536": (),
        "wide/8192": ("4m", "64k"),
        "wide/65536": ("4m", "64k"),
        "nlj/64": ("64k", "24"),
        "nlj/256": ("64k", "24", "56"),
    }
    for layout in ("grouped", "shuffled"):
        modes[f"wide-{layout}/8192"] = ("64k",)
        modes[f"nlj-{layout}/256"] = ("64k",)
    for label, scope in SCOPES:
        for case, pages in modes.items():
            columns = [f"{build}/{scope}/{case}/native" for build in ("main", "branch")]
            for page in ("4m", "64k", "56", "24"):
                name = f"branch/{scope}/{case}/managed-{page}"
                columns.append(name if page in pages else None)
            yield [label, f"`{case}`"], columns


def join_rows(modes):
    for label, scope in SCOPES:
        for case in ("control/65536", "nlj/256", "nlj-grouped/256", "nlj-shuffled/256"):
            columns = [f"{build}/{scope}/{case}/native" for build in ("main", "branch")]
            for mode in modes:
                columns.append(
                    f"branch/{scope}/{case}/{mode}" if case.startswith("nlj") else None
                )
            yield [label, f"`{case}`"], columns


def pages_rows():
    return join_rows(("managed-40", "managed-1032", "tile-8-16-40", "tile-8-16-1032"))


def replay_rows():
    yield from join_rows(("managed-40", "row-24-40", "tile-8-16-40"))

    # Tie each file layout in the ascending timing sweep to its process probe.
    for r in records("disk-summary.csv"):
        if r["allocator"] != "system" or r["case"] not in {
            "p40-i24",
            "p24-i40",
            "tile-i16-m8",
            "tile-i8-m16",
            "tile-p24-i24-m16",
            "tile-p24-m32",
        }:
            continue
        io, bitmap, page = (int(r[k]) for k in ("io", "match_bytes", "page"))
        assert io + bitmap + page == int(r["backend_peak"]) == 64
        mode = f"tile-{io}-{bitmap}-{page}" if bitmap else f"row-{io}-{page}"
        cells = [f"`{io} + {bitmap} + {page}`", r["batches"], f"{int(r['reads']):,}"]
        yield cells, [f"branch/{scope}/nlj/256/{mode}" for _, scope in SCOPES]


def timing_table(values, rows):
    for labels, columns in rows:
        cells = list(labels)
        for name in columns:
            if name is None:
                cells.append("—")
            else:
                pair = (values[o, name] / 1000 for o in ("forward", "reverse"))
                cells.append(" / ".join(f"{us:,.1f}" for us in pair))
        yield "| " + " | ".join(cells) + " |"


def final_rows(suite):
    """Use only end-to-end measurements from the checkout for the final comparison."""
    cases = {
        "matched": [
            ("wide/65536", "managed-4m", "managed-64k"),
            ("nlj/256", "managed-56", "managed-64k"),
        ],
        "replay": [("nlj/256", "row-24-40", "tile-16-8-40")],
        "pages": [
            ("nlj-grouped/256", "tile-8-16-40", "tile-8-16-1032"),
            ("nlj-shuffled/256", "tile-8-16-40", "tile-8-16-1032"),
        ],
    }
    for case, a, b in cases[suite]:
        labels = [f"`--{suite}`", f"`{case}`", f"`{a}`", f"`{b}`"]
        base = f"branch/bounded_end_to_end/{case}"
        yield labels, [f"{base}/{mode}" for mode in ("native", a, b)]


def file_preflight():
    """Check every file mode from the timed matrices against its untimed run."""
    expected = []
    for suite, matrix in (("replay", replay_rows), ("pages", pages_rows)):
        names = {name for _, columns in matrix() for name in columns if name}
        for name in names:
            build, scope, workload, count, mode = name.split("/")
            if build != "branch" or scope != "bounded_end_to_end":
                continue
            if not mode.startswith(("row-", "tile-")):
                continue
            assert int(count) == 256
            layout = [int(v) for v in mode.split("-")[1:]]
            io, page = layout[0], layout[-1]
            bitmap = layout[1] if len(layout) == 3 else 0
            rows = 256 if workload == "nlj" else 128 * 128 + 128
            capacity = {24: 1, 40: 2, 1032: 64}[page]
            batches = math.ceil(rows / capacity)
            charge = io + bitmap + page
            assert charge <= (64 if suite == "replay" else 1056)
            scans = math.ceil(256 / max(1, bitmap * 8))
            writes = math.ceil(2048 / io)
            expected.append(
                f"file preflight suite={suite} workload={workload}/256 "
                f"layout=page:{page} io:{io} bitmap:{bitmap} rows={rows} "
                f"batches={batches} charge={charge} files=1 writes={writes} "
                f"written=2048 reads={scans * writes} read={scans * 2048}"
            )
    saved = (EVIDENCE / "file-preflight.txt").read_text().splitlines()
    assert len(expected) == 16 and sorted(saved) == sorted(expected)
    print("Checked the 16 file layouts and workloads used in timing")


def matched_timings():
    report = Path("measurements.md").read_text()
    final_tables = report.split("### Final driver check\n", 1)[1]
    expected = []
    for prefix, title, count, matrix in (
        ("matched", "Matched SQL timings", 62, matched_rows),
        ("replay", "File replay timings", 42, replay_rows),
        ("pages", "Output page size at fixed file traffic", 40, pages_rows),
    ):
        section = report.split(f"### {title}\n", 1)[1].split("\n### ", 1)[0]
        names = {key for _, columns in matrix() for key in columns if key}
        first = timings(prefix, count, 20, names)
        repeat = timings(f"{prefix}-repeat", count, 20, names)
        changes = [abs(repeat[k] / v - 1) * 100 for k, v in first.items()]
        spread = f"median {median(changes):.2f}% and maximum {max(changes):.2f}%"
        assert spread in section, (prefix, spread)
        rows = [
            " | ".join(cell.strip() for cell in line.split("|")).strip()
            for line in section.splitlines()
            if re.match(r"^\|\s*(?:End to end\s*\||Prepared\s*\||`)", line)
        ]
        assert rows == list(timing_table(first, matrix())), prefix
        final = timings(f"{prefix}-final", count, 20, names)
        changes = [abs(final[k] / v - 1) * 100 for k, v in first.items()]
        expected.append(
            f"| `--{prefix}` | {len(final)} | {20 * len(final):,} | "
            f"{median(changes):.2f}% | {max(changes):.2f}% |"
        )
        expected.extend(timing_table(final, final_rows(prefix)))
    actual = [line for line in final_tables.splitlines() if line.startswith("| `--")]
    assert sorted(actual) == sorted(expected), "final timing tables"


def docs():
    count = 0
    for source in Path(".").glob("*.md"):
        for target in re.findall(r"\]\(([^)\s]+)\)", source.read_text()):
            if target.startswith(("https://", "http://", "#")):
                continue
            name, _, anchor = target.partition("#")
            dest = source.parent / unquote(name)
            assert dest.exists(), (source, dest)
            if anchor.startswith("L"):
                assert 0 < int(anchor[1:]) <= len(dest.read_text().splitlines()), (
                    dest,
                    anchor,
                )
            elif anchor and dest.suffix == ".md":
                headings = re.findall(r"^#+ (.+)$", dest.read_text(), re.MULTILINE)
                assert anchor in {
                    re.sub(r"[^\w -]", "", h.lower()).replace(" ", "-")
                    for h in headings
                }, (dest, anchor)
            count += 1
    table = {}
    for line in Path("measurements.md").read_text().splitlines():
        fields = [s.strip() for s in line.strip("|").split("|")]
        if len(fields) == 10 and fields[0].startswith("`"):
            table[fields[0].strip("`")] = [
                int(x.replace(",", "")) if x != "off" else None for x in fields[1:]
            ]
    plans = json.loads((EVIDENCE / "plans.json").read_text())
    assert table.keys() == plans.keys()
    for r in records("medians.csv"):
        if r["allocator"] == "system":
            case = r["case"]
            p = plans[case]
            assert table[case] == [
                p["limit"],
                p["query_max"],
                *(
                    int(r[k])
                    for k in (
                        "pool_peak",
                        "grant_peak",
                        "backend_peak",
                        "rust_peak_delta",
                        "drift_peak_delta",
                        "exit_peak_rss",
                        "spill_count",
                    )
                ),
            ], case
    print(f"Checked {count} local document links and all System rows in the report")


def bounded_bench():
    with (EVIDENCE / "bounded-bench.csv").open() as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 12
    assert len({r["benchmark"] for r in rows}) == 12
    for r in rows:
        median_ns = float(r["median_ns"])
        assert 0 < float(r["lower_ns"]) <= median_ns <= float(r["upper_ns"])
        assert int(r["samples"]) == 20
    print("Checked 12 bounded benchmark medians")


def tempdir_costs():
    """Recheck the targeted allocator observations from the paired directory runs."""
    baseline = {(r["allocator"], r["case"]): r for r in records("disk-summary.csv")}
    pending = {(*key, run) for key in baseline for run in range(1, 6)}
    metrics = ("positive_growth", "rust_peak_delta", "reallocs")
    groups = defaultdict(list)
    for row in records("disk-tmpdir.csv"):
        key = row["allocator"], row["case"]
        pending.remove((*key, int(row["run"])))
        large = [int(row[f"long_{m}"]) for m in metrics]
        small = [int(row[f"default_{m}"]) for m in metrics]
        assert min(*large, *small) >= 0
        delta = tuple(a - b for a, b in zip(large, small))
        if row["case"].startswith("native-"):
            assert delta == (1173, 219, -3), key
        else:
            assert delta == (73 * int(baseline[key]["files"]), 0, 0), key
        groups[key].append(large)
    assert not pending
    for key, observations in groups.items():
        for i, metric in enumerate(metrics[:2]):
            assert median(r[i] for r in observations) == int(baseline[key][metric])
    print("Checked 290 pairs of allocator observations with two temporary directories")


def replay_tables():
    """Every process in a layout must agree with its row in the report."""
    report = Path("measurements.md").read_text()
    primary = records("disk-summary.csv")
    repeat = records("disk-repeat/disk-summary.csv")
    for a, b in zip(primary, repeat, strict=True):
        # Exit RSS includes process startup, shared mappings and allocator state.
        assert a.keys() == b.keys()
        assert all(a[k] == b[k] for k in a if k != "exit_peak_rss"), a["case"]
    controls = Counter()
    scans = Counter()
    tiles = Counter()
    retained = Counter()
    for r in json_lines(EVIDENCE / "disk.jsonl"):
        if r["case"] in {
            "native-query1",
            "native-query64",
            "tile-query1-m16",
            "tile-i8-m16",
        }:
            assert r["limit"] == 64
            controls[
                (
                    "Native" if r["path"] == "native" else "Checked file replay",
                    r["query_max"],
                    r["rows"],
                    r["batches"],
                    r["summary"]["pool_peak"],
                    r["summary"]["grant_peak"],
                    r["summary"]["pool_refusals"],
                    r["spills"],
                )
            ] += 1
        if r["path"] != "disk" or not r["rows"]:
            continue
        peak = r["summary"]["backend_peak"]
        if r["match_bytes"]:
            if r["usage"] != "stream":
                continue
            assert peak == 64
            tiles[
                (
                    r["io"],
                    r["match_bytes"],
                    r["page"],
                    8 * r["match_bytes"],
                    r["batches"],
                    r["writes"],
                    r["reads"],
                    r["bytes_read"],
                    r["first_io"]["bytes_read"],
                )
            ] += 1
        elif r["usage"] == "stream":
            scans[
                (
                    r["io"],
                    r["page"],
                    peak,
                    r["batches"],
                    r["writes"],
                    r["reads"],
                    r["first_io"]["bytes_read"],
                )
            ] += 1
        else:
            label = {"hold": "Hold every batch", "pin": "Pin one validity byte"}
            retained[
                (
                    label[r["usage"]],
                    r["limit"],
                    "Refused" if r["error"] else "EOF",
                    r["rows"],
                    r["batches"],
                    r["bytes_read"],
                    peak,
                    r["at_end"],
                )
            ] += 1

    cost_rows = Counter()
    costs = {
        "resident-p40",
        "p40-i24",
        "tile-i8-m16",
        "tile-p24-m32",
        "tile-hold-m16-exact",
        "p40-i24-query63",
    }
    for r in primary:
        if r["case"] in costs:
            values = ("batches", "backend_peak", "rust_peak_delta", "positive_growth")
            cost_rows[(f"`{r['case']}`", *(int(r[k]) for k in values))] += 1
    assert len(cost_rows) == len(costs)
    for title, data, count in (
        ("### File-backed left join", controls, 10),
        ("#### One left row per scan", scans, 10),
        ("#### Retained results", retained, 10),
        ("#### Sharing a scan across left rows", tiles, 10),
        ("#### Process allocation costs", cost_rows, 2),
    ):
        section = report.split(f"{title}\n", 1)[1].split("\n#", 1)[0]
        table = [line for line in section.splitlines() if line.startswith("|")]
        assert data and set(data.values()) == {count}, title
        expected = set()
        for row in data:
            cells = [f"{x:,}" if isinstance(x, int) else x for x in row]
            expected.add("| " + " | ".join(cells) + " |")
        assert sorted(table[2:]) == sorted(expected), title
    print("Matched file replay tables and both runs under both allocators")


def sql_shapes():
    """Tie all follow-up observations to the two original optimized SQL trees."""
    baseline = json.loads((EVIDENCE / "plans.json").read_text())
    bounded = json.loads((EVIDENCE / "bounded-plans.json").read_text())

    def check(name, plan):
        assert name in {"wide", "nlj_spill"}
        for field in ("sql", "plan"):
            assert plan[field] == baseline[name][field], (name, field)

    for row in records("bounded.csv"):
        plan = bounded[key_of_row(row)]
        check(row["name"], plan)
        assert row["error"] == (plan["error"] or "")
        if row["path"] == "managed":
            assert row["limit"] == row["query_max"]
            assert int(row["pool_refusals"]) == 0
            if row["error"]:
                assert "query limit exceeded" in row["error"]
            rows = int(row["rows"])
            nulls = max(0, rows - 43) if row["name"] == "nlj_spill" else 0
            assert int(row["nulls"]) == nulls
    shared = json.loads((EVIDENCE / "shared-plans.json").read_text())
    for name, plan in shared.items():
        check(name, plan)
    refusals = {"exact": 0, "pool_short": 2, "query_short": 0, "idle": 1}
    for row in json_lines(EVIDENCE / "shared.jsonl"):
        assert row["b_initial"]["pool_refusals"] == refusals[row["scenario"]]
    for directory in DISK_RUNS:
        subprocess.run(
            [sys.executable, "scripts/disk.py", "--check", "--output", directory],
            check=True,
        )
        for row in json_lines(directory / "disk.jsonl"):
            check("nlj_spill", row)
            assert row["input"] == baseline["nlj_spill"]["input"]
            assert row["batch_size"] == baseline["nlj_spill"]["batch_size"]
    print("Matched SQL, plans, partial results, shared-pool and file replay outcomes")


def inventory():
    groups = records("census.csv")
    totals = groups.pop()
    assert totals["source"] == "total" and int(totals["files"]) == 1546
    assert (
        sum(int(v) for k, v in totals.items() if k not in {"source", "files"}) == 17746
    )
    for k in totals.keys() - {"source"}:
        assert sum(int(g[k]) for g in groups) == int(totals[k])
    upstream = records("upstream.tsv", "\t")
    assert Counter(r["kind"] for r in upstream) == {"pr": 39, "issue": 40}
    assert len(set(r["url"] for r in upstream)) == len(upstream)
    for r in upstream:
        assert bool(r["merged_at"]) == bool(r["merge_commit_if_merged"])
        if r["merged_at"]:
            assert r["kind"] == "pr" and re.fullmatch(
                "[a-f0-9]{40}", r["merge_commit_if_merged"]
            )
    print("Checked census arithmetic and the upstream snapshot structure")


def repairs(observed):
    """Compare the isolated candidate with the corresponding checkout cases."""
    original = {r["case"]: r for r in observed}
    changes = {
        "fair_late": {"b": (50, 0), "reserved": (146, 96)},
        "fair_sibling": {"reserved": (200, 100)},
        "greedy_wrap": {"b": (2**64 - 1, 0), "reserved": (0, 1)},
        "floor_rollback": {"after": (1, 64)},
        "backend_unwind": {"after_retirement": (64, 0), "reserved": (64, 0)},
    }
    for name, fields in changes.items():
        expected = original[name].copy()
        for key, (before, after) in fields.items():
            assert expected[key] == before, (name, key)
            expected[key] = after
        original[name] = expected
    assert list(original.values()) == json_lines(EVIDENCE / "repairs.jsonl")

    plans = json.loads((EVIDENCE / "plans.json").read_text())
    join, wide = json_lines(EVIDENCE / "repair-queries.jsonl")
    for report, name in [(join, "nlj_spill"), (wide, "wide_collect")]:
        assert report["case"] == name and report["error"] is None
        assert all(report[k] == v for k, v in plans[name].items()), name
        assert report["rows"] == report["input"]
        assert report["teardown"]["pool"] == report["teardown"]["backend_live"] == 0
    assert join["summary"]["pool_peak"] == 648 > join["limit"]
    assert join["spill_count"] == 2
    assert wide["summary"]["pool_peak"] == 0
    assert wide["summary"]["rust_peak_delta"] > 64 * 1024 * 1024
    print("Checked isolated repair deltas and both remaining SQL cases")


def runs(replay):
    observed = json_lines(EVIDENCE / "witness.jsonl")
    assert len(observed) == 10
    assert {r["case"] for r in observed} == {
        "fair_late",
        "fair_sibling",
        "legacy_grow",
        "greedy_wrap",
        "two_slices",
        "custom_owner",
        "floor_rollback",
        "backend_unwind",
        "arrow_claim",
        "arrow_shrink_empty",
    }
    repairs(observed)
    spill = json_lines(EVIDENCE / "spill.jsonl")
    assert [r["case"] for r in spill] == [
        "too_small",
        "stream",
        "retained",
        "exchange_small",
        "exchange",
        "exchange_retained",
    ]
    for r in spill:
        assert r["after_drop"] == 0
        assert r["layout_peak"] <= r["ledger_peak"] <= r["limit"]
        assert r["refused"] == (r["output_rows"] < r["input_rows"])
        if r["case"].endswith("small"):
            assert r["reads"] == 0
    tests = (EVIDENCE / "tests.txt").read_text().splitlines()
    names = [
        match[1]
        for line in tests
        if (match := re.fullmatch(r"\s+2 (test .* \.\.\. ok)", line))
    ]
    assert len(names) == len(set(names))
    assert "test c_data_release_keeps_the_original_charge ... ok" in names
    assert (
        f"ran {len(names) - 1} unit tests and one FFI integration test"
        in Path("measurements.md").read_text()
    )
    checkout = [t for t in tests if t.startswith("test ") and t.endswith(" ... ok")]
    assert len(checkout) == len(set(checkout)) == 105
    if replay:
        for profile in ("debug", "release"):
            log = (replay / f"{profile}.log").read_text().splitlines()
            actual = [t for t in log if t.startswith("test ") and t.endswith(" ... ok")]
            assert sorted(actual) == sorted(names), (profile, set(actual) ^ set(names))
        assert observed == json_lines(replay / "witness.jsonl")
        current = json_lines(replay / "spill.jsonl")
        for rows in (current, spill):
            for r in rows:
                if r["case"] in ("exchange", "exchange_retained"):
                    # The number of concurrent pages during routing depends on scheduling.
                    assert r["layout_peak"] <= r["ledger_peak"] <= r["limit"]
                    r.pop("layout_peak")
                    assert r["spill"].pop("before_output_charge_peak") <= r["limit"]
        assert current == spill
    print("Checked characterization, spill results and test inventory")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("run without Python optimization to enable assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--replay", type=Path, help="also compare fresh witness and spill JSONL files"
    )
    args = parser.parse_args()
    for driver in ("measure", "bounded", "gate", "shared"):
        subprocess.run(
            [sys.executable, f"scripts/{driver}.py", "--check", "--output", EVIDENCE],
            check=True,
        )
    for model in ("model", "routing"):
        subprocess.run(
            [
                sys.executable,
                f"scripts/{model}.py",
                "--check",
                EVIDENCE / f"{model}.json",
            ],
            check=True,
        )
    timings("bench", 31)
    timings("compare", 9)
    matched_timings()
    file_preflight()
    bounded_bench()
    sql_shapes()
    replay_tables()
    tempdir_costs()
    inventory()
    runs(args.replay)
    docs()
