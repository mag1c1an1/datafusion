<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache DataFusion Common

[Apache DataFusion] is an extensible query execution framework, written in Rust, that uses [Apache Arrow] as its in-memory format.

This crate is a submodule of DataFusion that provides common data types and utilities.

Most projects should use the [`datafusion`] crate directly, which re-exports
this module. If you are already using the [`datafusion`] crate, there is no
reason to use this crate directly in your project as well.

## LakeSoul 55.2.0 patch branch

The `feature/lakesoul-55.2` branch patches this crate together with
`datafusion-sql` and `datafusion-physical-plan`; see the `datafusion-sql`
README for the branch layout. This crate carries:

- `USING_MERGED_KEY_QUALIFIER_PREFIX` and `is_using_merged_key_qualifier`: the
  reserved qualifier `__using_join_<n>` of the merged key columns the SQL
  planner projects for a `USING` / `NATURAL` join (a schema cannot hold an
  unqualified `k` next to the qualified `a.k`).
- Name resolution prefers one merged key: when an unqualified name matches a
  single field under that qualifier and other fields,
  `DFSchema::qualified_field_with_unqualified_name` and
  `Column::normalize_with_schemas_and_ambiguity_check` return the merged key.
  Two merged keys of the same name stay ambiguous.

Like the other patched crates, the manifest uses the published 55.2.0 registry
dependency layout, so the consuming application keeps one shared set of
DataFusion types from crates.io. The patch can be dropped together with the
`datafusion-sql` `USING` / `NATURAL` join patch.

[apache arrow]: https://arrow.apache.org/
[apache datafusion]: https://datafusion.apache.org/
[`datafusion`]: https://crates.io/crates/datafusion
