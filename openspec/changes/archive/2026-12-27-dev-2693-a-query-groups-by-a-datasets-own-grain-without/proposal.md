## Why

`partition_by=D.*` groups an aggregate by a dataset's key without naming it (DEV-2619), but a query or a stage cannot group its own rows that way: `"dimensions": ["orders.customers.*"]` is refused, so the agent must know the key field and gets it in the output (GitHub issue 579). The same gap hides a bug: `partition_by=s1.*` over a stage grouped by one dimension is refused as keyless.

## What Changes

- A `dimensions` entry `D.*` (or `A.<route>.*`) groups by `D`'s row identity and shows no column; a bare dataset there is read as its star form with the `DATASET_PARTITION_KEY` warning.
- A dataset's row identity is one definition — its primary key, else a key unique by construction — read by `partition_by=D.*`, by dataset dimensions and by joined relations. A one-dimension stage is therefore a valid `S.*`.
- A stage grouped by a dataset is keyed by it and inherits its edge to that dataset; the key is no field a later stage can name.
- A query without `order` sorts by its shown dimensions, then by each dataset dimension's row identity.
- SLayer SQL accepts `GROUP BY <relation>.*` under the default conformance.
- Typed refusals: a keyless dataset, an alias or label on a dataset dimension, raw-row mode, an outermost result with no column.
- A key that is no declared field stays unsupported (Ossie: `primary_key` names dataset fields); a `hidden` key field is the documented answer.

## Capabilities

### New Capabilities
- `queries/dataset-dimensions`: a dataset written as a query dimension — grouping by its row identity, the bare form, refusals, and the stage it keys.

### Modified Capabilities
- `queries/partitioned-aggregates`: a dataset partition key stands for the dataset's row identity (primary key, else a key unique by construction); the relative-grain requirement names row identity.
- `queries/multi-stage`: a dataset dimension's key columns are pass-throughs for edge inheritance.
- `queries/result-order`: the default order appends each dataset dimension's row identity.
- `lang/conformance`: `GROUP BY <relation>.*` under the default conformance.

## Impact

- `slayer/core` (query validation, the Mode B reader, the dataset model), `slayer/engine` (binding, bind inputs, the checker, compile, stage edges, population inference), `slayer/ir` (stage dataset), `slayer/lang` (grouping keys), `architecture/semantics.arc42.md` (Axioms 5 and 13).
- Query surface: one new dimension spelling; no new query field. Docs, help topics and the query tool's `dimensions` description.
- No storage format change: a saved query keeps the text `D.*`.
