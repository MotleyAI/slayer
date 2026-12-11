## Why

Three names agents write naturally don't resolve: a metric reading another metric's alias, a filter reading a time
dimension's alias, and `partition_by=` naming a dataset. Each forces a workaround (repeated expressions, inexact
partition keys). The first two share one structural cause: the names a query's entries declare are one namespace in
the design (semantics Axiom 13, Law 4; engine P4), but the binder assembles a separate lookup table per position, each
with its own membership, and binds metrics in declaration order. The third lacks one rule: a dataset named as a grain
key is its row identity.

## What Changes

- One query namespace, built once per query object and read by every position: metric, dimension and time-dimension
  entries, `main_time_dimension`, filters, order keys and `partition_by=`. An entry never reads its own name; names are
  never read through a cycle (refused with `MetricCycleError`). Entries bind in dependency order, so forward references
  resolve.
- A name is an entry's explicit name (an alias, a computed dimension's name, a time dimension's name) or its derived
  result key when that key is not itself a reference (`lineitem.quantity_sum`, `lineitem._count`). A name reads its
  entry's projected value; a time dimension's name reads its bucket.
- A spelling two entries with different values declare is refused where read (`NameCollisionError`).
- Root-relative short forms filters and order accept today (`quantity_sum`, order's `count`) convert through the
  pre-2.0 legacy conversion in every position, with a `deprecated_input` warning (removal in 3.0).
- `partition_by=X.*` / `partition_by=X.<route>.*` names the reached dataset's primary-key fields; the slack spellings
  `X` and `a.X` rewrite to the star form with a `DATASET_PARTITION_KEY` normalization warning; a dataset with no
  primary key is refused with `PartitionKeyWithoutPrimaryKeyError`.
- `architecture/semantics.arc42.md` §4 Principle 1 states the rule; a law test enforces it.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/references`: the bare-name rule becomes one namespace read alike in every position; the pre-2.0 conversion
  also converts root-relative result-key short forms.
- `queries/model-scoped-metrics`: a bare name resolves to a name the query declares, then a model-scoped metric.
- `queries/partitioned-aggregates`: a dataset as a partition key is its row identity.

## Impact

- `slayer/engine/bind_inputs.py`, `slayer/engine/binding.py`: the per-position alias tables give way to one namespace;
  dependency-ordered entry binding; dataset partition keys.
- `slayer/engine/legacy_references.py`, `slayer/core/query.py`, `slayer/engine/extensions.py`: one static membership
  function shared by the legacy converter and the binder.
- `slayer/engine/elaborate_env.py`: the keyless partition-key refusal; `slayer/engine/normalization.py`: the new rule id.
- Docs: `docs/concepts/queries.md`, `docs/concepts/expressions.md`, `partition_by=` docs, the query tool's field
  descriptions, `help.queries` / `help.aggregations`.
- `architecture/semantics.arc42.md` §4 Principle 1 (approved wording).
