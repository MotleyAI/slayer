## Why

Two independent namers derive the name of an unaliased entry — one from its bound key (unfiltered aggregates and
every internal SQL alias), one from its parsed text (everything else) — and they disagree: `sum(orders.amount - 1)`
is `amount_1_sum` from one and `sum_amount_1` from the other, and an aggregate inside a name is spelled three ways
(`amount_sum`, `sum_amount`, `sum_amount_by_…`). Static pre-binding mirrors copy the engine's naming by hand, a time
bucket inside a name drops its grain (month and year partition keys collide), and an aggregate-valued parameter drops
its source and filter (`weight=sum(amount * 2)` and `weight=sum(id * 3)` collide).

## What Changes

- **BREAKING** One namer derives every derived name — public result keys, computed-dimension names, stage output
  names and internal SQL aliases — compositionally: a part of a name is named as that part's own column, at every
  depth. Aggregates are `<source>_<agg>…` everywhere (no `sum_amount` / `sum_amount_by_…` forms).
- **BREAKING** A filtered aggregate is spelled `_filter_<predicate>` (was `_filter_where_<predicate>` in public keys).
- **BREAKING** A time bucket inside a name carries its grain (`created_at_month`); a top-level time bucket of a field
  keeps its reference key.
- **BREAKING** Names are composed in full; every emitted name longer than 48 characters is folded once, at the end,
  to `<head28>_<hash8>_<tail8>` over the full name — never a hash inside a name.
- A saved metric written inside an expression is named by its name (`orders.rev * 2` → `orders.rev_2`).
- The month/year partition-key collision disappears, and aggregate-valued parameters differing in their source or
  filter no longer collide; formulas differing only in an operator still collide loudly, like any derived name.
- Static (pre-binding) names equal bound names, routes included, wherever datasets are available.
- An old derived name keeps resolving as a deprecated spelling: stored documents are migrated to the new names;
  fresh input falls back to an old name only when it does not resolve, with warnings, until SLayer 3.0.
- `core` no longer derives names; distinct computed dimensions deriving one name are refused at binding.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `queries/measure-naming`: one namer at every depth; aggregate, filter, parameter, time-bucket and saved-metric
  spellings; folding once at 48; old derived names as deprecated spellings.
- `aggregations/functional-form`: filtered-aggregate result keys and the unchanged-keys scenario follow the one namer.
- `aggregations/expression-aggregation`: nested aggregate, nested transform and bucketed operands are named as their
  own columns; folding replaces the per-segment cap.
- `queries/variables`: template-derived names follow the one namer, a placeholder named by its variable.
- `queries/time-dimensions`: an unnamed expression time dimension is named by the one namer, and a collision of a
  derived name fails at binding.

## Impact

- Code: `slayer/sql/naming.py` (the namer, both front ends, folding), `slayer/engine/bind_inputs.py` (one path for
  every unaliased entry), `slayer/engine/binding.py` (written view records saved-metric sites),
  `slayer/engine/extensions.py`, `slayer/engine/legacy_references.py`, `slayer/engine/slayer_sql.py`,
  `slayer/storage/qualified_references.py`, `slayer/storage/extension_fields.py`, a new stored-only migration,
  `slayer/core/query.py` and `slayer/core/refs.py` (naming removed), `slayer/facade/translator.py`.
- Public result keys and dry-run SQL aliases of the renamed shapes change; SQL golden baselines are re-blessed.
- Stored queries, query-backed models and memories gain a version step.
- Docs: `docs/concepts/expressions.md`, `docs/examples/07_aggregations/aggregations.md` and every page showing a
  renamed key.
