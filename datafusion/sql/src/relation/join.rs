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

use crate::planner::{ContextProvider, PlannerContext, SqlToRel};
use arrow::datatypes::DataType;
use datafusion_common::ExprSchema;
use datafusion_common::JoinConstraint as PlanJoinConstraint;
use datafusion_common::{
    Column, Result, TableReference, USING_MERGED_KEY_QUALIFIER_PREFIX,
    is_using_merged_key_qualifier, not_impl_err, plan_datafusion_err,
};
use datafusion_expr::logical_plan::Projection;
use datafusion_expr::type_coercion::binary::type_union_resolution;
use datafusion_expr::utils::expand_wildcard;
use datafusion_expr::{Expr, JoinType, LogicalPlan, LogicalPlanBuilder, cast, when};
use sqlparser::ast::{
    Join, JoinConstraint, JoinOperator, ObjectName, TableFactor, TableWithJoins,
};
use std::collections::HashSet;
use std::sync::Arc;

impl<S: ContextProvider> SqlToRel<'_, S> {
    pub(crate) fn plan_table_with_joins(
        &self,
        t: TableWithJoins,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let mut left = if is_lateral(&t.relation) {
            self.create_relation_subquery(t.relation, planner_context)?
        } else {
            self.create_relation(t.relation, planner_context)?
        };
        let old_outer_from_schema = planner_context.outer_from_schema();
        for join in t.joins {
            planner_context.extend_outer_from_schema(left.schema())?;
            left = self.parse_relation_join(left, join, planner_context)?;
        }
        planner_context.set_outer_from_schema(old_outer_from_schema);
        Ok(left)
    }

    pub(crate) fn parse_relation_join(
        &self,
        left: LogicalPlan,
        join: Join,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let right = if is_lateral_join(&join)? {
            self.create_relation_subquery(join.relation, planner_context)?
        } else {
            self.create_relation(join.relation, planner_context)?
        };
        match join.join_operator {
            JoinOperator::LeftOuter(constraint) | JoinOperator::Left(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Left, planner_context)
            }
            JoinOperator::RightOuter(constraint) | JoinOperator::Right(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Right, planner_context)
            }
            JoinOperator::Inner(constraint) | JoinOperator::Join(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Inner, planner_context)
            }
            JoinOperator::LeftSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftSemi,
                planner_context,
            ),
            JoinOperator::RightSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightSemi,
                planner_context,
            ),
            JoinOperator::LeftAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftAnti,
                planner_context,
            ),
            JoinOperator::RightAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightAnti,
                planner_context,
            ),
            JoinOperator::FullOuter(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Full, planner_context)
            }
            JoinOperator::CrossJoin(JoinConstraint::None) => {
                self.parse_cross_join(left, right)
            }
            other => not_impl_err!("Unsupported JOIN operator {other:?}"),
        }
    }

    fn parse_cross_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(left).cross_join(right)?.build()
    }

    fn parse_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        constraint: JoinConstraint,
        join_type: JoinType,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match constraint {
            JoinConstraint::On(sql_expr) => {
                let join_schema = left.schema().join(right.schema())?;
                // parse ON expression
                self.warn_on_null_equality_predicate(&sql_expr);
                let expr = self.sql_to_expr(sql_expr, &join_schema, planner_context)?;
                LogicalPlanBuilder::from(left)
                    .join_on(right, join_type, Some(expr))?
                    .build()
            }
            JoinConstraint::Using(object_names) => {
                let keys = object_names
                    .into_iter()
                    .map(|object_name| {
                        let ObjectName(mut object_names) = object_name;
                        if object_names.len() != 1 {
                            not_impl_err!(
                                "Invalid identifier in USING clause. Expected single identifier, got {}", ObjectName(object_names)
                            )
                        } else {
                            let id = object_names.swap_remove(0);
                            id.as_ident()
                                .ok_or_else(|| {
                                    plan_datafusion_err!(
                                        "Expected identifier in USING clause"
                                    )
                                })
                                .map(|ident| Column::from_name(self.ident_normalizer.normalize(ident.clone())))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;

                let plan = LogicalPlanBuilder::from(left)
                    .join_using(right, join_type, keys)?
                    .build()?;
                merge_using_keys(plan, planner_context)
            }
            JoinConstraint::Natural => {
                // The common columns in the left input's order, as PostgreSQL
                // lists them (LakeSoul patch); each name once, though a
                // merged key and the keys it was merged from share it.
                let right_cols: HashSet<&String> =
                    right.schema().fields().iter().map(|f| f.name()).collect();
                let mut seen = HashSet::new();
                let keys: Vec<Column> = left
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name())
                    .filter(|f| right_cols.contains(f) && seen.insert(*f))
                    .map(Column::from_name)
                    .collect();
                if keys.is_empty() {
                    self.parse_cross_join(left, right)
                } else {
                    let plan = LogicalPlanBuilder::from(left)
                        .join_using(right, join_type, keys)?
                        .build()?;
                    merge_using_keys(plan, planner_context)
                }
            }
            JoinConstraint::None => LogicalPlanBuilder::from(left)
                .join_on(right, join_type, [])?
                .build(),
        }
    }
}

/// Projects a `USING` / `NATURAL` join the way PostgreSQL defines its output
/// (LakeSoul patch).
///
/// Each join key becomes one merged column: the left key for `INNER` and
/// `LEFT` joins, the right key for `RIGHT` joins, and `COALESCE(left, right)`
/// for `FULL` joins, where either side can be NULL-padded. The merged columns
/// come first, in key order, under a reserved qualifier
/// (`__using_join_<n>`, see [`USING_MERGED_KEY_QUALIFIER_PREFIX`]): an
/// unqualified name resolves to them, and an unqualified wildcard lists them in
/// place of the key columns. Every input column follows unchanged, so
/// `a.k`-style references keep their own side's value, except a merged key of
/// an inner `USING` join that this join merges again.
///
/// Semi and anti joins output one side only and are left as they are, and so
/// is a key pair `join_using` could not plan as an equi-join.
fn merge_using_keys(
    plan: LogicalPlan,
    planner_context: &PlannerContext,
) -> Result<LogicalPlan> {
    let LogicalPlan::Join(join) = &plan else {
        return Ok(plan);
    };
    if join.join_constraint != PlanJoinConstraint::Using
        || !matches!(
            join.join_type,
            JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
        )
    {
        return Ok(plan);
    }
    let mut keys = Vec::with_capacity(join.on.len());
    for (l, r) in &join.on {
        let (Some(l), Some(r)) = (l.get_as_join_column(), r.get_as_join_column()) else {
            return Ok(plan);
        };
        // `join_using` may list a pair's right key first.
        if join.left.schema().has_column(l) {
            keys.push((l.clone(), r.clone()));
        } else {
            keys.push((r.clone(), l.clone()));
        }
    }
    let qualifier = TableReference::bare(format!(
        "{USING_MERGED_KEY_QUALIFIER_PREFIX}{}",
        planner_context.next_using_join_id()
    ));
    let mut names = HashSet::new();
    let mut exprs = Vec::with_capacity(keys.len() + join.schema.fields().len());
    for (l, r) in keys {
        // PostgreSQL resolves the merged key to the keys' common type, as for
        // UNION.
        let left_type = join
            .left
            .schema()
            .field_from_column(&l)?
            .data_type()
            .clone();
        let right_type = join
            .right
            .schema()
            .field_from_column(&r)?
            .data_type()
            .clone();
        let common = type_union_resolution(&[left_type.clone(), right_type.clone()]);
        let to_common = |expr: Expr, data_type: &DataType| match &common {
            Some(common) if common != data_type => cast(expr, common.clone()),
            _ => expr,
        };
        let left = to_common(Expr::Column(l.clone()), &left_type);
        let right = to_common(Expr::Column(r), &right_type);
        let merged = match join.join_type {
            JoinType::Right => right,
            JoinType::Full => when(left.clone().is_not_null(), left).otherwise(right)?,
            _ => left,
        };
        exprs.push(merged.alias_qualified(Some(qualifier.clone()), &l.name));
        names.insert(l.name);
    }
    exprs.extend(
        join.schema
            .iter()
            .filter(|(q, f)| {
                !(q.is_some_and(is_using_merged_key_qualifier)
                    && names.contains(f.name()))
            })
            .map(|field| Expr::Column(Column::from(field))),
    );
    Ok(LogicalPlan::Projection(Projection::try_new(
        exprs,
        Arc::new(plan),
    )?))
}

/// Projects an aliased join to the columns its unqualified wildcard lists when
/// it has merged `USING` keys (LakeSoul patch): `(a JOIN b USING (k)) AS j`
/// exposes `j.k` and each side's other columns, as in PostgreSQL, not the
/// key columns the merged keys hide.
pub(crate) fn project_merged_using_join(plan: LogicalPlan) -> Result<LogicalPlan> {
    let merged = plan
        .schema()
        .iter()
        .any(|(qualifier, _)| qualifier.is_some_and(is_using_merged_key_qualifier));
    if !merged {
        return Ok(plan);
    }
    let columns = expand_wildcard(plan.schema(), &plan, None)?;
    LogicalPlanBuilder::from(plan).project(columns)?.build()
}

/// Returns `true` if the given [`TableFactor`] is lateral.
pub(crate) fn is_lateral(factor: &TableFactor) -> bool {
    match factor {
        TableFactor::Derived { lateral, .. } => *lateral,
        TableFactor::Function { lateral, .. } => *lateral,
        TableFactor::UNNEST { .. } => true,
        _ => false,
    }
}

/// Returns `true` if the given [`Join`] is lateral.
pub(crate) fn is_lateral_join(join: &Join) -> Result<bool> {
    let is_lateral_syntax = is_lateral(&join.relation);
    let is_apply_syntax = match join.join_operator {
        JoinOperator::FullOuter(..)
        | JoinOperator::Right(..)
        | JoinOperator::RightOuter(..)
        | JoinOperator::RightAnti(..)
        | JoinOperator::RightSemi(..)
            if is_lateral_syntax =>
        {
            return not_impl_err!(
                "LATERAL syntax is not supported for \
                 FULL OUTER and RIGHT [OUTER | ANTI | SEMI] joins"
            );
        }
        JoinOperator::CrossApply | JoinOperator::OuterApply => true,
        _ => false,
    };
    Ok(is_lateral_syntax || is_apply_syntax)
}
