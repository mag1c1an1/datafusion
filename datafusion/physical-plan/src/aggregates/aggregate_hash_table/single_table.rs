// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use arrow::array::ArrayRef;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion_common::{DataFusionError, Result};

use crate::aggregates::AggregateExec;
use crate::aggregates::group_values::AccumulatorPhase;

use super::common::{
    AggregateHashTable, CompactedAccumulatorArgs, HashAggregateAccumulator, SingleMarker,
};

/// Implementation specific to single aggregation, where the table stores final
/// aggregate values and the input rows are raw rows.
///
/// Example: `AVG(x) GROUP BY k`
///
/// - Aggregate table stores: `k, avg(x)`
/// - Input rows: `k, x`
impl AggregateHashTable<SingleMarker> {
    pub(in crate::aggregates) fn new(
        agg: &AggregateExec,
        partition: usize,
        output_schema: SchemaRef,
        state_schema: SchemaRef,
        batch_size: usize,
    ) -> Result<Self> {
        Self::new_with_filters(
            agg,
            partition,
            output_schema,
            state_schema,
            batch_size,
            agg.filter_expr().to_vec(),
        )
    }

    /// Emits the next batch of aggregated group keys and final aggregate values.
    ///
    /// The output batch size is determined by `self.batch_size`.
    ///
    /// Returns `Some(batch)` for each emitted batch, `None` when output is
    /// exhausted, and an internal error if polled in the `Building` state.
    pub(in crate::aggregates) fn next_output_batch(
        &mut self,
    ) -> Result<Option<RecordBatch>> {
        self.next_output_batch_inner(
            HashAggregateAccumulator::evaluate_to_columns,
            AccumulatorPhase::Evaluate,
        )
    }

    /// Single aggregation consumes raw input rows and updates the table's
    /// final-value accumulators.
    pub(in crate::aggregates) fn aggregate_batch(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<()> {
        self.aggregate_batch_inner(
            batch,
            HashAggregateAccumulator::update_batch,
            AccumulatorPhase::Update,
        )
    }

    /// Reserves managed state after interning each grouping set, before updating
    /// any accumulator. A refusal spills only previously aggregated groups and
    /// retries the current grouping set, not input already applied to earlier sets.
    /// If the rows still do not fit in an empty table, they are split in half
    /// and each half is aggregated, spilling in between, down to a single row.
    pub(in crate::aggregates) fn aggregate_batch_managed(
        &mut self,
        batch: &RecordBatch,
        mut spill: impl FnMut(&mut Self, usize, DataFusionError) -> Result<()>,
    ) -> Result<()> {
        let evaluated_batch = self.evaluate_batch(batch)?;
        for group_values in &evaluated_batch.grouping_set_args {
            self.aggregate_rows_managed(
                group_values,
                &evaluated_batch.accumulator_args,
                batch.num_rows(),
                &mut spill,
            )?;
        }
        Ok(())
    }

    fn aggregate_rows_managed(
        &mut self,
        group_values: &[ArrayRef],
        accumulator_args: &[CompactedAccumulatorArgs],
        num_rows: usize,
        spill: &mut impl FnMut(&mut Self, usize, DataFusionError) -> Result<()>,
    ) -> Result<()> {
        let aggregated_groups = self.building_group_count();
        self.intern_groups(group_values)?;
        let oom = match self.try_reserve_groups() {
            Ok(()) => {
                return self.aggregate_interned_groups(
                    accumulator_args,
                    HashAggregateAccumulator::update_batch,
                    AccumulatorPhase::Update,
                );
            }
            Err(oom @ DataFusionError::ResourcesExhausted(_)) => oom,
            Err(e) => return Err(e),
        };
        if aggregated_groups > 0 {
            spill(self, aggregated_groups, oom)?;
            return self.aggregate_rows_managed(
                group_values,
                accumulator_args,
                num_rows,
                spill,
            );
        }
        if num_rows <= 1 {
            return Err(oom);
        }
        self.discard_unaggregated_groups()?;
        let mid = num_rows / 2;
        for (offset, len) in [(0, mid), (mid, num_rows - mid)] {
            let group_values = group_values
                .iter()
                .map(|values| values.slice(offset, len))
                .collect::<Vec<_>>();
            let accumulator_args = accumulator_args
                .iter()
                .map(|args| args.slice(offset, len))
                .collect::<Vec<_>>();
            self.aggregate_rows_managed(&group_values, &accumulator_args, len, spill)?;
        }
        Ok(())
    }

    pub(in crate::aggregates) fn start_output(&mut self) -> Result<()> {
        self.init_empty_grouping_sets()?;
        self.start_outputting();
        Ok(())
    }
}
