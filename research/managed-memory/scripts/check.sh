#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Run from the lab root with env.sh sourced. Never overwrite archived data.
set -euo pipefail
: "${CARGO_TARGET_DIR:?source env.sh first}"
export PYTHONDONTWRITEBYTECODE=1
out="$CARGO_TARGET_DIR/check"
mkdir -p "$out"
cargo fmt --all -- --check
rustfmt --edition 2024 --check fixtures/compare.rs fixtures/bounded_main.rs
bash -n scripts/matched.sh
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --all-features --locked | tee "$out/debug.log"
cargo test --release --all-features --locked | tee "$out/release.log"
cargo build --release --locked --features claims --bin witness
timeout 60 "$CARGO_TARGET_DIR/release/witness" > "$out/witness.jsonl"
cargo build --release --locked --bin spill
timeout 60 "$CARGO_TARGET_DIR/release/spill" > "$out/spill.jsonl"
python3 scripts/census.py
diff -u evidence/census.csv target/census/census.csv
python3 scripts/verify.py --replay "$out"
