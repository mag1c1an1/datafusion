# SPDX-License-Identifier: Apache-2.0
# Source from research/managed-memory. Keep all build products local to this lab.
export CARGO_TARGET_DIR="$PWD/target"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-6}"
