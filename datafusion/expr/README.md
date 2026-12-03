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

# Apache DataFusion Logical Plan and Expressions

[Apache DataFusion] is an extensible query execution framework, written in Rust, that uses [Apache Arrow] as its in-memory format.

This crate is a submodule of DataFusion that provides data types and utilities for logical plans and expressions.

Most projects should use the [`datafusion`] crate directly, which re-exports
this module. If you are already using the [`datafusion`] crate, there is no
reason to use this crate directly in your project as well.

## LakeSoul 55.2.0 patch branch

The `feature/lakesoul-55.2` branch patches this crate together with
`datafusion-sql` and `datafusion-physical-plan`; see the `datafusion-sql`
README for the branch layout. This crate carries:

- An unqualified wildcard over a `USING` / `NATURAL` join whose merged keys are
  projected (`__using_join_<n>`, see `datafusion-common`) lists each merged key
  without the key columns it was merged from
  (`expand_wildcard` / `exclude_using_columns`). Plans without merged keys are
  unchanged.

Like the other patched crates, the manifest uses the published 55.2.0 registry
dependency layout, so the consuming application keeps one shared set of
DataFusion types from crates.io. The patch can be dropped together with the
`datafusion-sql` `USING` / `NATURAL` join patch.

[apache arrow]: https://arrow.apache.org/
[apache datafusion]: https://datafusion.apache.org/
[`datafusion`]: https://crates.io/crates/datafusion
