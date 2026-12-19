#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Read-only checkout tests. Keep Cargo's output under this research workspace.
set -euo pipefail
export CARGO_TARGET_DIR="$CARGO_TARGET_DIR/checkout"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
mkdir -p "$CARGO_TARGET_DIR"
cd ../..
cargo test --profile ci --locked -p datafusion-execution --lib -- memory_pool::
cargo test --profile ci --locked -p datafusion-common --lib -- managed_memory::
cargo test --profile ci --locked -p datafusion --test core_integration -- memory_limit::managed_memory
cargo test --profile ci --locked -p datafusion --test core_integration -- memory_limit::nlj_spill_unmatched
cargo test --profile ci --locked -p datafusion-physical-plan --lib -- aggregates::single_stream:: aggregates::hash_stream::
