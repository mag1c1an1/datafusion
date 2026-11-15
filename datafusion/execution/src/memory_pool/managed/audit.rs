// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Test backend that records real allocations independently of the ledger
//! and checks the ledger against that record at every backend call.

use std::alloc::{AllocError, Allocator, Global, Layout};
use std::collections::HashMap;
use std::ptr::NonNull;
use std::sync::{OnceLock, Weak};

use parking_lot::Mutex;

use super::ledger::{NodeMemoryManager, RootInner};
use datafusion_common::managed_memory::ManagedBackend;

#[derive(Debug, Default)]
pub(super) struct AuditBackend {
    state: Mutex<AuditState>,
    root: OnceLock<Weak<RootInner>>,
}

#[derive(Debug, Default)]
struct AuditState {
    /// Address → charged bytes of every block the backend has handed out.
    blocks: HashMap<usize, usize>,
    live_bytes: usize,
    peak_bytes: usize,
    attempts: u64,
    allocations: u64,
    deallocations: u64,
    fail_attempt: Option<u64>,
    violations: Vec<String>,
}

impl AuditBackend {
    /// Compares every subsequent backend call against `node`'s ledger.
    pub(super) fn attach(&self, node: &NodeMemoryManager) {
        self.root
            .set(std::sync::Arc::downgrade(&node.inner))
            .expect("audit backend attached twice");
    }

    /// Makes the allocation attempt with this zero-based ordinal fail.
    pub(super) fn fail_attempt(&self, ordinal: u64) {
        self.state.lock().fail_attempt = Some(ordinal);
    }

    pub(super) fn attempts(&self) -> u64 {
        self.state.lock().attempts
    }

    pub(super) fn allocations(&self) -> u64 {
        self.state.lock().allocations
    }

    pub(super) fn deallocations(&self) -> u64 {
        self.state.lock().deallocations
    }

    pub(super) fn live_bytes(&self) -> usize {
        self.state.lock().live_bytes
    }

    pub(super) fn peak_bytes(&self) -> usize {
        self.state.lock().peak_bytes
    }

    pub(super) fn violations(&self) -> Vec<String> {
        self.state.lock().violations.clone()
    }

    /// Records a violation if live backing bytes are not covered by charges,
    /// or if grants exceed the root cap.
    ///
    /// Sound under concurrency: a block's charge is added before the backend
    /// records it and removed only after it leaves `blocks` under this lock.
    /// `charged <= reserved` is not checked here because the two counters are
    /// separate atomics with no consistent snapshot.
    fn check_ledger(&self, state: &mut AuditState, event: &str) {
        let Some(root) = self.root.get().and_then(Weak::upgrade) else {
            return;
        };
        let (charged, reserved, cap) = (root.charged(), root.reserved(), root.cap());
        let live = state.live_bytes;
        if live > charged {
            state.violations.push(format!(
                "{event}: {live} live backing bytes but only {charged} charged"
            ));
        }
        if reserved > cap {
            state
                .violations
                .push(format!("{event}: reserved {reserved} exceeds cap {cap}"));
        }
    }
}

// SAFETY: delegates to `Global`, which returns fitting blocks or `AllocError`;
// injected failures return `AllocError` without allocating.
unsafe impl ManagedBackend for AuditBackend {
    fn charge(&self, layout: Layout) -> Option<usize> {
        Some(layout.pad_to_align().size())
    }

    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let mut state = self.state.lock();
        let attempt = state.attempts;
        state.attempts += 1;
        if state.fail_attempt == Some(attempt) {
            return Err(AllocError);
        }
        let block = Global.allocate(layout)?;
        let size = self.charge(layout).ok_or(AllocError)?;
        if layout.size() != 0 {
            state.blocks.insert(block.addr().get(), size);
            state.live_bytes += size;
            state.peak_bytes = state.peak_bytes.max(state.live_bytes);
        }
        state.allocations += 1;
        self.check_ledger(&mut state, &format!("allocate #{attempt} ({size} bytes)"));
        Ok(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        let mut state = self.state.lock();
        // Checked before removal: a charge released ahead of its block shows here.
        self.check_ledger(&mut state, "deallocate");
        if layout.size() != 0 {
            let expected = self.charge(layout).unwrap_or(usize::MAX);
            match state.blocks.remove(&ptr.addr().get()) {
                Some(size) if size == expected => state.live_bytes -= size,
                Some(size) => {
                    state.live_bytes -= size;
                    state.violations.push(format!(
                        "deallocate: block of {size} bytes freed as {expected} bytes"
                    ));
                }
                None => state
                    .violations
                    .push("deallocate: unknown or already freed block".to_string()),
            }
        }
        state.deallocations += 1;
        // SAFETY: forwarded from the caller's contract.
        unsafe { Global.deallocate(ptr, layout) }
    }
}
