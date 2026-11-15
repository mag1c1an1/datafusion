// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::mem::size_of;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, BooleanArray, PrimitiveArray};
use arrow::buffer::{NullBuffer, ScalarBuffer};
use arrow::compute;
use arrow::datatypes::ArrowPrimitiveType;
use arrow::datatypes::{ArrowNativeType, DataType};
use datafusion_common::managed_memory::{LedgerAllocator, ManagedVec};
use datafusion_common::{DataFusionError, Result, internal_datafusion_err};
use datafusion_expr_common::groups_accumulator::{
    EmitTo, GroupSelection, GroupsAccumulator,
};

use super::accumulate::NullState;

/// An accumulator that implements a single operation over
/// [`ArrowPrimitiveType`] where the accumulated state is the same as
/// the input type (such as `Sum`)
///
/// F: The function to apply to two elements. The first argument is
/// the existing value and should be updated with the second value
/// (e.g. [`BitAndAssign`] style).
///
/// [`BitAndAssign`]: std::ops::BitAndAssign
#[derive(Debug)]
pub struct PrimitiveGroupsAccumulator<T, F>
where
    T: ArrowPrimitiveType + Send,
    F: Fn(&mut T::Native, T::Native) + Send + Sync + 'static,
{
    /// values per group, stored as the native type
    values: GroupValues<T::Native>,

    /// The output type (needed for Decimal precision and scale)
    data_type: DataType,

    /// The starting value for new groups
    starting_value: T::Native,

    /// Track nulls in the input / filters
    null_state: NullState,

    /// Function that computes the primitive result
    prim_fn: F,
}

impl<T, F> PrimitiveGroupsAccumulator<T, F>
where
    T: ArrowPrimitiveType + Send,
    F: Fn(&mut T::Native, T::Native) + Send + Sync + 'static,
{
    pub fn new(data_type: &DataType, prim_fn: F) -> Self {
        Self {
            values: GroupValues::Unmanaged(vec![]),
            data_type: data_type.clone(),
            null_state: NullState::new(),
            starting_value: T::default_value(),
            prim_fn,
        }
    }

    /// Set the starting values for new groups
    pub fn with_starting_value(mut self, starting_value: T::Native) -> Self {
        self.starting_value = starting_value;
        self
    }
}

impl<T, F> GroupsAccumulator for PrimitiveGroupsAccumulator<T, F>
where
    T: ArrowPrimitiveType + Send,
    F: Fn(&mut T::Native, T::Native) + Send + Sync + 'static,
{
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        assert_eq!(values.len(), 1, "single argument to update_batch");
        let values = values[0].as_primitive::<T>();

        // update values
        self.values.resize(total_num_groups, self.starting_value)?;
        let group_values = self.values.as_mut_slice();
        let prim_fn = &self.prim_fn;

        // NullState dispatches / handles tracking nulls and groups that saw no values
        self.null_state.accumulate(
            group_indices,
            values,
            opt_filter,
            total_num_groups,
            |group_index, new_value| {
                // SAFETY: group_index is guaranteed to be in bounds
                let value = unsafe { group_values.get_unchecked_mut(group_index) };
                prim_fn(value, new_value);
            },
        );

        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let values = self.values.take(emit_to)?;
        let nulls = self.null_state.build(emit_to);
        let values = PrimitiveArray::<T>::new(values, nulls) // no copy
            .with_data_type(self.data_type.clone());
        Ok(Arc::new(values))
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        let group_values = self.values.as_slice();
        selection.validate_num_groups(group_values.len())?;
        let values: Vec<T::Native> =
            selection.iter().map(|index| group_values[index]).collect();
        let nulls = self.null_state.build_preserving(selection)?;
        let values = PrimitiveArray::<T>::new(values.into(), nulls)
            .with_data_type(self.data_type.clone());
        Ok(Arc::new(values))
    }

    fn supports_evaluate_preserving(&self) -> bool {
        true
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.evaluate(emit_to).map(|arr| vec![arr])
    }

    fn state_preserving(
        &mut self,
        selection: GroupSelection<'_>,
    ) -> Result<Vec<ArrayRef>> {
        self.evaluate_preserving(selection).map(|arr| vec![arr])
    }

    fn supports_state_preserving(&self) -> bool {
        true
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        // update / merge are the same
        self.update_batch(values, group_indices, None, total_num_groups)
    }

    /// Converts an input batch directly to a state batch
    ///
    /// The state is:
    /// - self.prim_fn for all non null, non filtered values
    /// - null otherwise
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        opt_filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = values[0].as_primitive::<T>().clone();

        // Initializing state with starting values
        let initial_state =
            PrimitiveArray::<T>::from_value(self.starting_value, values.len());

        // Recalculating values in case there is filter
        let values = match opt_filter {
            None => values,
            Some(filter) => {
                let (filter_values, filter_nulls) = filter.clone().into_parts();
                // Calculating filter mask as a result of bitand of filter, and converting it to null buffer
                let filter_bool = match filter_nulls {
                    Some(filter_nulls) => filter_nulls.inner() & &filter_values,
                    None => filter_values,
                };
                let filter_nulls = NullBuffer::from(filter_bool);

                // Rebuilding input values with a new nulls mask, which is equal to
                // the union of original nulls and filter mask
                let (dt, values_buf, original_nulls) = values.into_parts();
                let nulls_buf =
                    NullBuffer::union(original_nulls.as_ref(), Some(&filter_nulls));
                PrimitiveArray::<T>::new(values_buf, nulls_buf).with_data_type(dt)
            }
        };

        let state_values = compute::binary_mut(initial_state, &values, |mut x, y| {
            (self.prim_fn)(&mut x, y);
            x
        });
        let state_values = state_values
            .map_err(|_| {
                internal_datafusion_err!(
                    "initial_values underlying buffer must not be shared"
                )
            })?
            .map_err(DataFusionError::from)?
            .with_data_type(self.data_type.clone());

        Ok(vec![Arc::new(state_values)])
    }
    fn size(&self) -> usize {
        self.values.unmanaged_size() + self.null_state.size()
    }

    fn try_use_allocator(&mut self, allocator: &LedgerAllocator) -> bool {
        if let GroupValues::Unmanaged(values) = &self.values
            && values.capacity() == 0
        {
            self.values = GroupValues::Managed(ManagedVec::new_in(allocator.clone()));
        }
        matches!(self.values, GroupValues::Managed(_))
    }

    fn try_reserve_groups(&mut self, total_num_groups: usize) -> Result<()> {
        match &mut self.values {
            GroupValues::Unmanaged(_) => Ok(()),
            GroupValues::Managed(values) => {
                values.try_reserve(total_num_groups.saturating_sub(values.len()))
            }
        }
    }
}

/// Per-group values: owned and reported through
/// [`GroupsAccumulator::size`], or charged to a managed ledger.
#[derive(Debug)]
enum GroupValues<T> {
    Unmanaged(Vec<T>),
    Managed(ManagedVec<T>),
}

impl<T: ArrowNativeType> GroupValues<T> {
    fn as_slice(&self) -> &[T] {
        match self {
            Self::Unmanaged(values) => values,
            Self::Managed(values) => values,
        }
    }

    fn as_mut_slice(&mut self) -> &mut [T] {
        match self {
            Self::Unmanaged(values) => values,
            Self::Managed(values) => values,
        }
    }

    fn resize(&mut self, new_len: usize, value: T) -> Result<()> {
        match self {
            Self::Unmanaged(values) => {
                values.resize(new_len, value);
                Ok(())
            }
            Self::Managed(values) => values.try_resize(new_len, value),
        }
    }

    /// Removes the groups `emit_to` selects without copying them; managed
    /// values stay charged until the returned buffer is dropped.
    fn take(&mut self, emit_to: EmitTo) -> Result<ScalarBuffer<T>> {
        match self {
            Self::Unmanaged(values) => Ok(emit_to.take_needed(values).into()),
            Self::Managed(values) => {
                let taken = match emit_to {
                    EmitTo::All => values.try_take_first(values.len())?,
                    EmitTo::First(n) => values.try_take_first(n)?,
                };
                Ok(taken.into_scalar_buffer())
            }
        }
    }

    fn unmanaged_size(&self) -> usize {
        match self {
            Self::Unmanaged(values) => values.capacity() * size_of::<T>(),
            Self::Managed(_) => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::Int64Type;
    use datafusion_common::assert_contains;
    use datafusion_common::managed_memory::{
        AllocationLedger, Denial, GlobalBackend, ManagedBackend,
    };
    use std::sync::Mutex;

    /// Ledger with a fixed byte cap.
    #[derive(Debug)]
    struct CappedLedger {
        cap: usize,
        used: Mutex<usize>,
    }

    impl CappedLedger {
        fn new(cap: usize) -> Arc<Self> {
            Arc::new(Self {
                cap,
                used: Mutex::new(0),
            })
        }

        fn used(&self) -> usize {
            *self.used.lock().unwrap()
        }
    }

    // SAFETY: always returns the same `GlobalBackend`.
    unsafe impl AllocationLedger for CappedLedger {
        fn backend(&self) -> &dyn ManagedBackend {
            &GlobalBackend
        }

        fn try_charge(&self, bytes: usize) -> Result<usize, Denial> {
            let mut used = self.used.lock().unwrap();
            match (*used)
                .checked_add(bytes)
                .filter(|&total| total <= self.cap)
            {
                Some(total) => {
                    *used = total;
                    Ok(0)
                }
                None => Err(Denial::PoolCapacityUnavailable {
                    query_id: 0,
                    requested: bytes,
                    reserved: *used,
                    cap: self.cap,
                }),
            }
        }

        fn rollback(&self, bytes: usize, _grown: usize) {
            self.uncharge(bytes);
        }

        fn uncharge(&self, bytes: usize) {
            *self.used.lock().unwrap() -= bytes;
        }
    }

    fn sum_accumulator() -> PrimitiveGroupsAccumulator<Int64Type, fn(&mut i64, i64)> {
        PrimitiveGroupsAccumulator::new(&DataType::Int64, |current, value| {
            *current += value
        })
    }

    #[test]
    fn managed_values_match_unmanaged_and_are_not_reported_by_size() -> Result<()> {
        let ledger = CappedLedger::new(1 << 20);
        let mut managed = sum_accumulator();
        assert!(managed.try_use_allocator(&LedgerAllocator::new(
            Arc::clone(&ledger) as Arc<dyn AllocationLedger>
        )));
        let mut unmanaged = sum_accumulator();

        for acc in [&mut managed, &mut unmanaged] {
            acc.try_reserve_groups(5)?;
            let values =
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
            acc.update_batch(&[values], &[0, 1, 4, 0], None, 5)?;
        }
        assert_eq!(ledger.used(), managed.values.as_slice().len() * 8);
        assert_eq!(
            unmanaged.size() - managed.size(),
            unmanaged.values.unmanaged_size()
        );

        let first = managed.evaluate(EmitTo::First(2))?;
        assert_eq!(&first, &unmanaged.evaluate(EmitTo::First(2))?);
        let rest = managed.evaluate(EmitTo::All)?;
        assert_eq!(&rest, &unmanaged.evaluate(EmitTo::All)?);
        assert_eq!(
            rest.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![None, None, Some(3)])
        );

        // Emitted arrays keep their groups charged until they are dropped.
        assert!(ledger.used() > 0);
        drop((first, rest, managed));
        assert_eq!(ledger.used(), 0);
        Ok(())
    }

    #[test]
    fn refused_growth_leaves_groups_unchanged() -> Result<()> {
        let ledger = CappedLedger::new(64);
        let mut acc = sum_accumulator();
        assert!(acc.try_use_allocator(&LedgerAllocator::new(
            Arc::clone(&ledger) as Arc<dyn AllocationLedger>
        )));
        acc.try_reserve_groups(4)?;
        let values = Arc::new(Int64Array::from(vec![10, 20]));
        acc.update_batch(&[values], &[0, 3], None, 4)?;

        let err = acc.try_reserve_groups(100).unwrap_err();
        assert!(matches!(err, DataFusionError::ResourcesExhausted(_)));
        assert_contains!(err.to_string(), "pool capacity unavailable");
        let values = Arc::new(Int64Array::from(vec![1]));
        let err = acc.update_batch(&[values], &[99], None, 100).unwrap_err();
        assert!(matches!(err, DataFusionError::ResourcesExhausted(_)));

        let actual = acc.evaluate(EmitTo::All)?;
        assert_eq!(
            actual.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(10), None, None, Some(20)])
        );
        drop((actual, acc));
        assert_eq!(ledger.used(), 0);
        Ok(())
    }

    #[test]
    fn allocator_is_only_accepted_before_state_exists() -> Result<()> {
        let ledger = CappedLedger::new(1 << 20);
        let allocator =
            LedgerAllocator::new(Arc::clone(&ledger) as Arc<dyn AllocationLedger>);
        let mut acc = sum_accumulator();
        let values = Arc::new(Int64Array::from(vec![1]));
        acc.update_batch(&[values], &[0], None, 1)?;
        assert!(!acc.try_use_allocator(&allocator));
        assert_eq!(ledger.used(), 0);
        Ok(())
    }

    #[test]
    fn preserving_reads_do_not_change_accumulator_state() -> Result<()> {
        let mut accumulator = PrimitiveGroupsAccumulator::<Int64Type, _>::new(
            &DataType::Int64,
            |current, value| *current += value,
        );
        let values = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
        accumulator.update_batch(&[values], &[0, 1, 2], None, 4)?;

        let selection = GroupSelection::try_from_indices(&[3, 0, 1, 1], 4)?;
        let expected = Int64Array::from(vec![None, Some(1), None, None]);
        for _ in 0..2 {
            let actual = accumulator.evaluate_preserving(selection)?;
            assert_eq!(actual.as_primitive::<Int64Type>(), &expected);
            let state = accumulator.state_preserving(selection)?;
            assert_eq!(state[0].as_primitive::<Int64Type>(), &expected);
        }

        // Group indices and unselected state remain valid after repeated reads.
        let values = Arc::new(Int64Array::from(vec![5, 7]));
        accumulator.update_batch(&[values], &[1, 3], None, 4)?;
        let expected = Int64Array::from(vec![Some(1), Some(5), Some(3), Some(7)]);
        let actual = accumulator.evaluate_preserving(GroupSelection::all(4))?;
        assert_eq!(actual.as_primitive::<Int64Type>(), &expected);

        // A destructive read still sees all state after preserving reads.
        let actual = accumulator.evaluate(EmitTo::All)?;
        assert_eq!(actual.as_primitive::<Int64Type>(), &expected);
        assert!(accumulator.supports_evaluate_preserving());
        assert!(accumulator.supports_state_preserving());
        Ok(())
    }
}
