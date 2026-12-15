// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Defines physical expressions that can evaluated at runtime during query execution

use std::mem::size_of_val;

use arrow::array::Array;
use arrow::array::ArrayRef;
use arrow::array::BooleanArray;
use arrow::datatypes::Field;
use arrow::datatypes::{DataType, FieldRef};

use datafusion_common::{Result, ScalarValue};
use datafusion_common::{downcast_value, not_impl_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::{AggregateOrderSensitivity, format_state_name};
use datafusion_expr::{
    Accumulator, AggregateUDFImpl, Documentation, GroupsAccumulator, ReversedUDAF,
    Signature, Volatility,
};

use datafusion_functions_aggregate_common::aggregate::groups_accumulator::bool_op::BooleanGroupsAccumulator;
use datafusion_macros::user_doc;

make_udaf_expr_and_func!(
    BoolAnd,
    bool_and,
    expression,
    "The values to combine with `AND`",
    bool_and_udaf
);

make_udaf_expr_and_func!(
    BoolOr,
    bool_or,
    expression,
    "The values to combine with `OR`",
    bool_or_udaf
);

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns true if all non-null input values are true, otherwise false.",
    syntax_example = "bool_and(expression)",
    sql_example = r#"```sql
> SELECT bool_and(column_name) FROM table_name;
+----------------------------+
| bool_and(column_name)       |
+----------------------------+
| true                        |
+----------------------------+
```"#,
    standard_argument(name = "expression", prefix = "The")
)]
/// BOOL_AND aggregate expression
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct BoolAnd {
    signature: Signature,
}

impl BoolAnd {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
        }
    }
}

impl Default for BoolAnd {
    fn default() -> Self {
        Self::new()
    }
}

impl AggregateUDFImpl for BoolAnd {
    fn name(&self) -> &str {
        "bool_and"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::<BoolAndAccumulator>::default())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, self.name()),
                DataType::Boolean,
                true,
            )
            .into(),
        ])
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        match args.return_field.data_type() {
            DataType::Boolean => {
                Ok(Box::new(BooleanGroupsAccumulator::new(|x, y| x && y, true)))
            }
            _ => not_impl_err!(
                "GroupsAccumulator not supported for {} with {}",
                args.name,
                args.return_field.data_type()
            ),
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

#[derive(Debug, Default)]
struct BoolAndAccumulator {
    /// Number of non-null `true` values currently in the accumulator.
    true_count: u64,
    /// Number of non-null `false` values currently in the accumulator.
    false_count: u64,
}

impl BoolAndAccumulator {
    fn value_counts(values: &ArrayRef) -> Result<(u64, u64)> {
        let array = downcast_value!(values, BooleanArray);
        let non_null = (array.len() - array.null_count()) as u64;
        let true_count = array.true_count() as u64;
        Ok((true_count, non_null - true_count))
    }
}

impl Accumulator for BoolAndAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (true_count, false_count) = Self::value_counts(&values[0])?;
        self.true_count += true_count;
        self.false_count += false_count;
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let non_null = self.true_count + self.false_count;
        // PostgreSQL returns NULL when the frame has no non-null input.
        Ok(ScalarValue::Boolean(
            (non_null > 0).then_some(self.false_count == 0),
        ))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (true_count, false_count) = Self::value_counts(&values[0])?;
        self.true_count = self.true_count.saturating_sub(true_count);
        self.false_count = self.false_count.saturating_sub(false_count);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

#[user_doc(
    doc_section(label = "General Functions"),
    description = "Returns true if all non-null input values are true, otherwise false.",
    syntax_example = "bool_and(expression)",
    sql_example = r#"```sql
> SELECT bool_and(column_name) FROM table_name;
+----------------------------+
| bool_and(column_name)       |
+----------------------------+
| true                        |
+----------------------------+
```"#,
    standard_argument(name = "expression", prefix = "The")
)]
/// BOOL_OR aggregate expression
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BoolOr {
    signature: Signature,
}

impl BoolOr {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
        }
    }
}

impl Default for BoolOr {
    fn default() -> Self {
        Self::new()
    }
}

impl AggregateUDFImpl for BoolOr {
    fn name(&self) -> &str {
        "bool_or"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::<BoolOrAccumulator>::default())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, self.name()),
                DataType::Boolean,
                true,
            )
            .into(),
        ])
    }

    fn groups_accumulator_supported(&self, _args: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        match args.return_field.data_type() {
            DataType::Boolean => Ok(Box::new(BooleanGroupsAccumulator::new(
                |x, y| x || y,
                false,
            ))),
            _ => not_impl_err!(
                "GroupsAccumulator not supported for {} with {}",
                args.name,
                args.return_field.data_type()
            ),
        }
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        AggregateOrderSensitivity::Insensitive
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

#[derive(Debug, Default)]
struct BoolOrAccumulator {
    /// Number of non-null `true` values currently in the accumulator.
    true_count: u64,
    /// Number of non-null `false` values currently in the accumulator.
    false_count: u64,
}

impl BoolOrAccumulator {
    fn value_counts(values: &ArrayRef) -> Result<(u64, u64)> {
        let array = downcast_value!(values, BooleanArray);
        let non_null = (array.len() - array.null_count()) as u64;
        let true_count = array.true_count() as u64;
        Ok((true_count, non_null - true_count))
    }
}

impl Accumulator for BoolOrAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (true_count, false_count) = Self::value_counts(&values[0])?;
        self.true_count += true_count;
        self.false_count += false_count;
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let non_null = self.true_count + self.false_count;
        // PostgreSQL returns NULL when the frame has no non-null input.
        Ok(ScalarValue::Boolean(
            (non_null > 0).then_some(self.true_count > 0),
        ))
    }

    fn size(&self) -> usize {
        size_of_val(self)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (true_count, false_count) = Self::value_counts(&values[0])?;
        self.true_count = self.true_count.saturating_sub(true_count);
        self.false_count = self.false_count.saturating_sub(false_count);
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn bools(values: Vec<Option<bool>>) -> ArrayRef {
        Arc::new(BooleanArray::from(values))
    }

    #[test]
    fn bool_and_retracts_and_ignores_nulls() -> Result<()> {
        let mut acc = BoolAndAccumulator::default();
        assert!(acc.supports_retract_batch());
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(None));

        acc.update_batch(&[bools(vec![Some(true), None, Some(true)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(true)));

        acc.update_batch(&[bools(vec![Some(false), Some(true)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(false)));

        acc.retract_batch(&[bools(vec![Some(false), Some(true)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(true)));

        acc.retract_batch(&[bools(vec![Some(true), None, Some(true)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(None));
        Ok(())
    }

    #[test]
    fn bool_or_retracts_and_ignores_nulls() -> Result<()> {
        let mut acc = BoolOrAccumulator::default();
        assert!(acc.supports_retract_batch());
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(None));

        acc.update_batch(&[bools(vec![Some(false), None, Some(false)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(false)));

        acc.update_batch(&[bools(vec![Some(true), Some(false)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(true)));

        acc.retract_batch(&[bools(vec![Some(true), Some(false)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(Some(false)));

        acc.retract_batch(&[bools(vec![Some(false), None, Some(false)])])?;
        assert_eq!(acc.evaluate()?, ScalarValue::Boolean(None));
        Ok(())
    }

    #[test]
    fn bool_aggregates_merge_boolean_states() -> Result<()> {
        let states = bools(vec![Some(true), Some(false), None]);

        let mut and = BoolAndAccumulator::default();
        and.merge_batch(std::slice::from_ref(&states))?;
        assert_eq!(and.evaluate()?, ScalarValue::Boolean(Some(false)));

        let mut or = BoolOrAccumulator::default();
        or.merge_batch(std::slice::from_ref(&states))?;
        assert_eq!(or.evaluate()?, ScalarValue::Boolean(Some(true)));

        let empty_states = bools(vec![None]);
        let mut empty = BoolAndAccumulator::default();
        empty.merge_batch(&[empty_states])?;
        assert_eq!(empty.evaluate()?, ScalarValue::Boolean(None));
        Ok(())
    }
}
