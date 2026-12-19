#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Build identical SQL drivers against local main and this checkout.
set -euo pipefail
base=55de8615567c58403010273b057de962ab3c214e
checkout=$(git rev-parse --show-toplevel)
root="$CARGO_TARGET_DIR/compare"
tree="$root/$base"
mkdir -p "$tree"
git -C "$checkout" archive "$base" | tar -xf - -C "$tree"
for version in main branch; do
    src=$tree
    features=""
    if [[ $version == branch ]]; then src=$checkout; features='"branch"'; fi
    dir="$root/driver-$version"
    mkdir -p "$dir/src"
    cp fixtures/compare.rs "$dir/src/main.rs"
    cp Cargo.lock "$dir/Cargo.lock"
    cat > "$dir/Cargo.toml" <<TOML
[workspace]
resolver = "3"
[package]
name = "driver-$version"
version = "0.1.0"
edition = "2024"
[features]
default = [$features]
branch = []
[dependencies]
datafusion = { path = "$src/datafusion/core", default-features = false, features = ["sql", "parquet", "string_expressions"] }
tokio = { version = "=1.54.1", features = ["macros","rt","sync","time"] }
criterion = { version = "=0.8.2", default-features = false }
[profile.release]
debug = 0
opt-level = 3
codegen-units = 16
lto = false
TOML
    cargo build --release --manifest-path "$dir/Cargo.toml"
done
for order in forward reverse; do
    export CRITERION_HOME="$root/$order"
    mkdir -p "$CRITERION_HOME"
    modes=(main legacy managed)
    if [[ $order == reverse ]]; then modes=(managed legacy main); fi
    for mode in "${modes[@]}"; do
        bin=driver-branch
        if [[ $mode == main ]]; then bin=driver-main; fi
        MODE="$mode" taskset -c "${SINGLE_CPU:-3}" "$CARGO_TARGET_DIR/release/$bin" --bench
    done
done
python3 scripts/bench_summary.py --compare
