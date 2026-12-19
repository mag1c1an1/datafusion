#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Collect candidate sites within a stable list of source trees."""

import argparse
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, default=Path("target/census"))
args = parser.parse_args()
directory = args.output
directory.mkdir(exist_ok=True, parents=True)
root = Path("../..").resolve()
trees = [
    (f"datafusion/{p.parent.name}", p)
    for p in (root / "datafusion").glob("*/src")
    if p.parent.name not in ("fuzz", "sqllogictest", "wasmtest", "proto-models")
]
meta = json.loads(
    subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1"])
)
for pkg in meta["packages"]:
    name = pkg["name"]
    if name.startswith("arrow-") or name in {
        "arrow",
        "parquet",
        "object_store",
        "bytes",
    }:
        trees.append(
            (name + "-" + pkg["version"], Path(pkg["manifest_path"]).parent / "src")
        )
paths = {}
groups = {}
skip = {"tests", "test_util", "test_utils", "test", "benches", "benchmarks"}
for label, tree in trees:
    for p in tree.rglob("*.rs"):
        rel = p.relative_to(tree)
        if set(rel.parts) & skip or p.stem in skip or p.stem.endswith("_tests"):
            continue
        key = f"{label}/src/{rel}"
        paths[key] = str(p)
        group = label
        if label == "datafusion/physical-plan" and len(rel.parts) > 1:
            group += "/" + rel.parts[0]
        groups[key] = group
pairs = "".join(f"{k}\t{p}\n" for k, p in sorted(paths.items()))
with (directory / "sites.tsv").open("w") as f:
    subprocess.run(
        ["cargo", "run", "--release", "--locked", "--example", "census"],
        input=pairs,
        text=True,
        stdout=f,
        check=True,
    )
counts = defaultdict(Counter)
for name in groups.values():
    counts[name]["files"] += 1
kinds = set()
with (directory / "sites.tsv").open() as f:
    for site in csv.DictReader(f, delimiter="\t"):
        counts[groups[site["file"]]][site["kind"]] += 1
        kinds.add(site["kind"])
with (directory / "census.csv").open("w") as f:
    writer = csv.writer(f, lineterminator="\n")
    cols = ["files", *sorted(kinds)]
    writer.writerow(["source", *cols])
    for name, count in sorted(counts.items()):
        writer.writerow([name, *(count[c] for c in cols)])
    writer.writerow(["total", *(sum(x[c] for x in counts.values()) for c in cols)])
print(f"Parsed {len(paths)} files across {len(trees)} trees")
