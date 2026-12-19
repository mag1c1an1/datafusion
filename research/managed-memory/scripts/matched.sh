#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Build and run identical native bounded harnesses on archived main and the checkout.
set -euo pipefail
: "${CARGO_TARGET_DIR:?source env.sh first}"
lab=$(cd "$(dirname "$0")/.." && pwd)
cd "$lab"
if [[ $# -gt 1 ]]; then
    echo "usage: $0 [--matched|--replay|--pages]" >&2
    exit 2
fi
base=55de8615567c58403010273b057de962ab3c214e
checkout=$(git rev-parse --show-toplevel)
case "${1:-}" in
    "" | --matched)
        root="$CARGO_TARGET_DIR/matched"
        driver_name=bounded-main
        unset REPLAY_BENCH
        summary=(--matched)
        ;;
    --replay)
        root="$CARGO_TARGET_DIR/replay"
        driver_name=bounded-replay-main
        export REPLAY_BENCH=1
        summary=(--replay)
        ;;
    --pages)
        root="$CARGO_TARGET_DIR/pages"
        driver_name=bounded-pages-main
        export REPLAY_BENCH=pages
        summary=(--pages)
        ;;
    *)
        echo "usage: $0 [--matched|--replay|--pages]" >&2
        exit 2
        ;;
esac
tree="$CARGO_TARGET_DIR/compare/$base"
if [[ ! -d "$tree/datafusion/core" ]]; then
    mkdir -p "$tree"
    git -C "$checkout" archive "$base" | tar -xf - -C "$tree"
fi

cargo bench --locked --bench bounded --no-run

driver="$root/driver-main"
rm -rf "$driver"
mkdir -p "$driver/src" "$driver/benches/bounded"
cp fixtures/bounded_main.rs "$driver/src/main.rs"
cp benches/bounded/engine.rs "$driver/benches/bounded/engine.rs"
cp Cargo.lock "$driver/Cargo.lock"
cat > "$driver/Cargo.toml" <<TOML
[workspace]
resolver = "3"
[package]
name = "$driver_name"
version = "0.1.0"
edition = "2024"
[dependencies]
datafusion = { path = "$tree/datafusion/core", default-features = false, features = ["sql", "parquet", "string_expressions"] }
arrow = "=60.1.0"
futures = "=0.3.34"
tokio = { version = "=1.54.1", features = ["macros", "rt", "sync", "time"] }
criterion = { version = "=0.8.2", default-features = false }
[profile.release]
debug = 0
opt-level = 3
codegen-units = 16
lto = false
TOML
cargo build --release --manifest-path "$driver/Cargo.toml"

rm -rf "$root/forward" "$root/reverse"
cpu="${SINGLE_CPU:-3}"
for order in forward reverse; do
    if [[ $order == reverse ]]; then
        export REVERSE=1
        variants=(branch main)
    else
        unset REVERSE
        variants=(main branch)
    fi
    for variant in "${variants[@]}"; do
        home="$root/$order/$variant"
        mkdir -p "$home"
        if [[ $variant == main ]]; then
            CRITERION_HOME="$home" taskset -c "$cpu" \
                "$CARGO_TARGET_DIR/release/$driver_name" --bench
        else
            CRITERION_HOME="$home" taskset -c "$cpu" \
                cargo bench --locked --bench bounded
        fi
    done
done
python3 scripts/bench_summary.py "${summary[@]}"
