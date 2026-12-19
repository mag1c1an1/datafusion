#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# All experimental edits and builds stay inside the lab target directory.
set -euo pipefail
: "${CARGO_TARGET_DIR:?source env.sh first}"
test "$CARGO_TARGET_DIR" = "$PWD/target"
base=6927c22aaa6b6753fc6789415f30e2b29ea1227e
lab="$PWD"
out="$CARGO_TARGET_DIR/repair"
tree="$out/tree"
driver="$tree/research/managed-memory"
mkdir -p "$driver"
git -C ../.. archive "$base" | tar -xf - -C "$tree"
patch --batch --forward --fuzz=0 -p1 -d "$tree" < fixtures/repairs.diff
rustfmt --edition 2024 --check \
    "$tree/datafusion/common/src/managed_memory/allocator.rs" \
    "$tree/datafusion/execution/src/memory_pool/"{pool,managed/ledger}.rs
cp -r Cargo.toml Cargo.lock src benches "$driver/"
cd "$driver"
bash "$lab/scripts/checkout.sh" 2>&1 | tee "$out/tests.log"
diff -u <(grep '^test .* \.\.\. ok$' "$lab/evidence/tests.txt" | LC_ALL=C sort) \
    <(grep '^test .* \.\.\. ok$' "$out/tests.log" | LC_ALL=C sort)
cargo build --release --locked --features claims --bin witness --bin probe
timeout 60 "$CARGO_TARGET_DIR/release/witness" --expect-repair > "$out/repairs.jsonl"
diff -u "$lab/evidence/repairs.jsonl" "$out/repairs.jsonl"
for case_name in nlj_spill wide_collect; do
    timeout 60 "$CARGO_TARGET_DIR/release/probe" "$case_name"
done > "$out/remaining.jsonl"
python3 - "$out/remaining.jsonl" <<'PY'
import json
import sys
with open(sys.argv[1]) as f:
    join, project = map(json.loads, f)
assert join["summary"]["pool_peak"] == 648 > join["limit"]
assert project["summary"]["pool_peak"] == 0
assert project["summary"]["rust_peak_delta"] > 64 * 1024 * 1024
print("Reproduced candidate fixes, residual join overfill and projection bypass")
PY
