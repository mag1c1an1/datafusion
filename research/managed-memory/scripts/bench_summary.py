#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Save Criterion medians, bootstrap intervals and original sample pairs."""

import argparse
import csv
import json
import os
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
modes = parser.add_mutually_exclusive_group()
modes.add_argument("--matched", action="store_true")
modes.add_argument("--compare", action="store_true")
modes.add_argument("--replay", action="store_true")
modes.add_argument("--pages", action="store_true")
args = parser.parse_args()

if args.matched or args.replay or args.pages:
    if args.matched:
        root_name, expected = "matched", 62
    elif args.replay:
        root_name, expected = "replay", 42
    else:
        root_name, expected = "pages", 40
    sample_count = 20
    prefixed = True
else:
    root_name = "compare" if args.compare else "overhead"
    expected = 9 if args.compare else 31
    sample_count = 40
    prefixed = False
root = Path(os.environ["CARGO_TARGET_DIR"]) / root_name

with (
    (root / "estimates.csv").open("w") as estimates,
    (root / "samples.csv").open("w") as samples,
):
    summary = csv.writer(estimates, lineterminator="\n")
    detailed = csv.writer(samples, lineterminator="\n")
    summary.writerow(
        ["order", "benchmark", "median_ns", "lower_ns", "upper_ns", "samples"]
    )
    detailed.writerow(["order", "benchmark", "iterations", "elapsed_ns"])
    for order in ("forward", "reverse"):
        paths = sorted((root / order).glob("**/new/estimates.json"))
        assert len(paths) == expected, len(paths)
        entries = []
        for path in paths:
            folder = path.parent
            name = json.loads((folder / "benchmark.json").read_text())["full_id"]
            if prefixed:
                variant = folder.relative_to(root / order).parts[0]
                assert variant in ("main", "branch"), variant
                name = f"{variant}/{name}"
            entries.append((folder, name))
        assert len({name for _, name in entries}) == expected
        for folder, name in entries:
            estimate = json.loads((folder / "estimates.json").read_text())["median"]
            interval = estimate["confidence_interval"]
            assert interval["confidence_level"] == 0.95
            sample = json.loads((folder / "sample.json").read_text())
            assert len(sample["iters"]) == len(sample["times"]) == sample_count
            summary.writerow(
                [
                    order,
                    name,
                    *(
                        round(v, 3)
                        for v in (
                            estimate["point_estimate"],
                            interval["lower_bound"],
                            interval["upper_bound"],
                        )
                    ),
                    sample_count,
                ]
            )
            detailed.writerows(
                (order, name, int(n), t)
                for n, t in zip(sample["iters"], sample["times"])
            )
print(root / "estimates.csv")
