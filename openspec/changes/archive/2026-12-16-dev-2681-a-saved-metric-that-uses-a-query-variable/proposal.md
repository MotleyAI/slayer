## Why

A saved metric that uses a query variable is refused when it is read through a relationship. This happens whenever another surface of its dataset lacks a value: the engine substitutes neither the query's value nor the dataset's default, and raises the unresolved-placeholder error. With the placeholder inside quotes, it returns a wrong value silently. The cause is that dataset binding is all-or-nothing:
- at the population, one metric's missing variable refuses every query, even one that never reads that metric;
- at a joined dataset, the same failure leaves the whole dataset unbound;
- a query-backed dataset's own saved metrics never bind.

GraphQL (PR 768) mirrors that limit in its `variables` input.

## What Changes

- Each saved metric, and each query-extension metric, binds on its own on every dataset a statement reads: the population, a joined dataset, a stage's source, a spliced stage, and a query-backed dataset's own metrics. It binds under its dataset's defaults, overridden by the query's variables. An extension metric keeps the query's variable layers.
- A metric whose variables all have values binds whatever the dataset's other metrics or Mode-A surfaces need.
- A metric with a variable that has no value is refused with the undefined-variable error only when the statement reads it. An unread metric never refuses a query, at the population too. A quoted placeholder read without a value is refused, not compared as text.
- A query-backed splice's variable footprint counts a saved metric's variables only when the splice reads that metric.
- The unresolved-placeholder suggestion no longer says a metric read through a relationship is not substituted.
- Saving a query-backed dataset is no longer refused for a variable of a source metric that its stages do not read.
- GraphQL follows the engine:
  - The root `variables` input gains nullable fields for the saved-metric variables of datasets reached through relationships.
  - A root variable that only saved metrics read becomes nullable.
  - A metric whose undefaulted variable GraphQL cannot name is skipped as a member, and its dataset stays exposed.
  - The save warning names the metric that is left out.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/variables`: saved metrics bind per metric on every dataset a statement reads, and a missing value is refused only when the metric is read (replacing the stale "a saved measure reached through a join SHALL NOT substitute"); the query-backed save checks only the surfaces it reads.
- `graphql/schema`: the root `variables` input holds the reached datasets' metric variables, and a variable that only saved metrics read is nullable; a metric whose variable GraphQL cannot name is skipped as a member, not with its dataset.
- `graphql/requests`: a root field that reads a metric with a variable through a relationship gets the `POST /query` rows, and a root field that reads no metric needing a missing variable runs.

## Impact

- Engine: `slayer/ir/variables.py` (per-metric binding), `slayer/engine/plan.py` (dataset binding, query-backed metrics, splice footprint), `slayer/engine/binding.py` (read-time refusal), `slayer/core/models.py` (the carried binding failure), `slayer/core/errors.py` (suggestion text).
- GraphQL: `slayer/graphql/catalog.py`, `slayer/graphql/names.py`, `slayer/graphql/types.py`.
- Docs: `docs/concepts/datasets.md`, `docs/reference/graphql.md`.
- Shares its binding mechanism (a `_binding_error` carried on the bound object) with DEV-2680, which covers the Mode-A surfaces. The second of the two to land reconciles the overlapping `graphql/*` and `queries/variables` deltas.
