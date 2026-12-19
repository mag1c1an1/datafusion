// SPDX-License-Identifier: Apache-2.0
//! Aligned primitive round trip in one address space. No foreign code.
#![cfg(feature = "ffi")]
use arrow::array::{Array, Int64Array};
use arrow::ffi::{from_ffi, to_ffi};
use arrow_buffer::ScalarBuffer;
use memory_lab::budget::{Node, UNIT};

#[test]
fn c_data_release_keeps_the_original_charge() {
    let (node, runs) = Node::start(UNIT, &[UNIT]);
    let mut block = runs[0].heap().block(UNIT).unwrap();
    block.as_mut()[8..16].copy_from_slice(&42_i64.to_ne_bytes());
    let array = Int64Array::new(ScalarBuffer::new(block.freeze(), 0, UNIT / 8), None);
    let ptr = array.values().as_ptr();
    let (ffi, schema) = to_ffi(&array.to_data()).unwrap();
    drop((array, runs));
    assert_eq!(node.stats().held, UNIT);
    // SAFETY: untouched array and matching schema just exported by arrow-rs.
    let data = unsafe { from_ffi(ffi, &schema) }.unwrap();
    let imported = Int64Array::from(data);
    assert_eq!(imported.values().as_ptr(), ptr);
    let slice = imported.slice(1, 1);
    drop((imported, schema));
    assert_eq!(slice.value(0), 42);
    assert_eq!(node.stats().held, UNIT);
    drop(slice);
    assert_eq!(node.stats().held, 0);
}
