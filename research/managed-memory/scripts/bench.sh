#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Source env.sh first. All timed processes use the ordinary System allocator.
set -euo pipefail
cargo bench --locked --bench overhead --no-run
for order in forward reverse; do
    export CRITERION_HOME="$CARGO_TARGET_DIR/overhead/$order"
    mkdir -p "$CRITERION_HOME"
    if [[ $order == reverse ]]; then export REVERSE=1; else unset REVERSE; fi
    taskset -c "${SINGLE_CPU:-3}" cargo bench --locked --bench overhead -- '^(payload|sql)/'
    taskset -c "${CPU_SET:-0-7}" cargo bench --locked --bench overhead -- '^contention/'
done
python3 scripts/bench_summary.py
