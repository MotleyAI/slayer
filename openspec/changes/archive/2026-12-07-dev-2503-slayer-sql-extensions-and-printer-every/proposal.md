## Why

SLayer SQL (DEV-1768) reads Ossie Layer 2 statements, but much of a native `SlayerQuery` has no SQL spelling: time
dimension ranges, query settings, query-scoped extensions, item metadata, root-less queries, the query's name. And
nothing turns a native query into SLayer SQL. This change makes SLayer SQL total over `SlayerQuery`: every valid
query has a canonical spelling, and it converts back to an equivalent query (G2).

## What Changes

- Statement extensions, all syntax Layer 2 leaves undefined and all refused under `ossie-l2`:
  - trailing `WITH (k = v, …)` per query: `name`, `main_time_dimension`, `whole_periods_only`,
    `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`, `population_inferred`, `native_names`;
  - item metadata `<expr> [AS alias] WITH (…)`: `label`, `description`, `type`, `meta`, `date_range`;
  - `WITH EXTEND <dataset> (METRIC …, RELATIONSHIP …)` query-scoped extensions;
  - `NULLS DEFAULT` on an order item;
  - statements with no `FROM` (the native omitted population);
  - value literals with `[…]` lists and `(k = v)` maps.
- The converter keeps what a statement writes: aliases only where written, stages named by their CTEs, field-only
  CTEs as stages; under `slayer`, a name no SQL scope resolves reads as a native query reads it, and an aggregate
  with `partition_by=` is a grouping key.
- `native_names = TRUE` makes a `SELECT` read every expression as a native query does.
- The printer: `slayer.lang.to_slayer_sql(query_or_stages)`, pure and catalog-free.
- The round trip: `convert(print(q))` generates the same SQL as `q`, up to `AND`/`OR` operand order.

## Capabilities

### New Capabilities
- `lang/extensions`: the statement extensions — trailing settings, item metadata, `WITH EXTEND`, `NULLS DEFAULT`,
  root-less statements, `native_names`, value literals, and where a `WITH (…)` attaches.
- `lang/printer`: `to_slayer_sql`, the canonical printed form, and the round trip.

### Modified Capabilities
- `lang/statements`: the grammar gains the extensions; `with` and the extension keywords reserve no identifier; a
  statement with no `FROM` is refused only under `ossie-l2`.
- `lang/relations`: names no SQL scope resolves read as a native query reads them, aliases in every clause
  included; under `native_names` a CTE's columns are its stage's native columns.
- `lang/conformance`: the default conformance accepts the remaining native forms (`count(<dataset>.*)`,
  joined-dataset references, a `partition_by=` aggregate as a grouping key); `ossie-l2` refuses every extension.
- `lang/query-results`: `NULLS DEFAULT` places NULLs as a native query with no placement does.
- `queries/date-range`: a `date_range` returns the rows of its equivalent filter.

## Impact

- `slayer/core/syntax.py`: statement grammar extensions, value literals, the one SLayer SQL renderer.
- `slayer/lang/`: lowering changes, the extensions, the printer.
- `slayer/engine/slayer_sql.py`: result relabelling by native result keys.
- `architecture/system.arc42.md`: principles 4 and 8 (approved wording).
- Tests: grammar, converter, printer goldens, generative round trips (new test dependency `hypothesis`), a docs and
  golden-fixture round trip, an env-var harvest plugin and its CI workflow, the `date_range` equivalence matrix;
  DEV-1768 tests pinning the old lowering are aligned.
- Docs: the SLayer SQL page.
