#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Keep compatibility checks independent of this branch's Rust 1.100 workspace.
set -euo pipefail
root=$PWD
mkdir -p target/compat
export CARGO_TARGET_DIR="$root/target/compat/build"
export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR"
cd target/compat
cat > allocator.rs <<'RUST'
fn main() {
    let _: Vec<u64, std::alloc::Global> = Vec::new_in(std::alloc::Global);
}
RUST
for version in 1.95 1.100; do
    rustup run "$version" rustc --version
    if rustup run "$version" rustc --edition 2024 --emit=metadata allocator.rs 2>compile.log; then
        echo 'allocator_api snippet compiled'
        test "$version" = 1.100
    else
        grep -m1 'E0658.*allocator_api' compile.log
        test "$version" = 1.95
    fi
done
for arrow in 60.1.0 60.2.0; do
    mkdir -p "$arrow/src"
    cat > "$arrow/Cargo.toml" <<TOML
[workspace]
[package]
name = "budget-compat"
version = "0.0.0"
edition = "2024"
rust-version = "1.95"
[dependencies]
arrow-buffer = { version = "=$arrow", features = ["pool"] }
bytes = "=1.12.1"
TOML
    cp "$root/Cargo.lock" "$arrow/Cargo.lock"
    cp "$root/src/budget.rs" "$arrow/src/budget.rs"
    cat > "$arrow/src/main.rs" <<'RUST'
#![forbid(unsafe_code)]
#[allow(dead_code)]
mod budget;
use arrow_buffer::{Buffer, MutableBuffer, TrackingMemoryPool};
use budget::{Node, UNIT};
fn main() {
    let (node,runs)=Node::start(UNIT,&[UNIT]);
    let buf=runs[0].heap().block(7).unwrap().freeze();
    let tail=buf.slice_with_length(6,1);
    drop((runs,buf));
    assert_eq!(node.stats().held,UNIT);
    drop(tail);
    assert_eq!(node.stats().held,0);
    let pool=TrackingMemoryPool::default();
    let mut buf=MutableBuffer::try_with_capacity(65).unwrap();
    buf.claim(&pool);
    buf.try_resize(129,0).unwrap();
    println!("safe owner passed, resized capacity {} claim {}",buf.capacity(),pool.allocated());
    drop(buf);
    assert_eq!(pool.allocated(),0);
    let buf=MutableBuffer::try_with_capacity(64).unwrap();
    buf.claim(&pool);
    let mut buf=buf;
    buf.try_shrink_to_fit().unwrap();
    println!("empty capacity {} claim {}",buf.capacity(),pool.allocated());
    drop(buf);
    assert_eq!(pool.allocated(),0);
    let buf=Buffer::from_vec(vec![17_u8;64]);
    buf.claim(&pool);
    let v=buf.into_vec::<u8>().unwrap();
    println!("after Buffer::into_vec {}, after dropping Vec {}",pool.allocated(),{
        drop(v);
        pool.allocated()
    });
}
RUST
    echo "arrow-buffer $arrow, Rust 1.95"
    rustup run 1.95 cargo run --quiet --manifest-path "$arrow/Cargo.toml"
done
