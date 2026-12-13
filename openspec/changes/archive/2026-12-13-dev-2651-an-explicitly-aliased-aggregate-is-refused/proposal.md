## Why

A query that names a population refuses an aggregate with `CanonicalAliasShadowsFieldError` once it is aliased or read through a saved metric, whenever the population has a field named like the aggregate's derived name (`amount_sum`, `_count`). The refused name is the formula's derived name, which an aliased or saved entry never declares, so nothing can read it and nothing is ambiguous. The GraphQL API aliases every column, so there the refusal hits every such aggregate.

## What Changes

- An aggregate runs beside a field of its derived name, whether it is aliased, read through a saved metric or unaliased, and under any population.
- The engine stops recording a formula name for aliased and saved-metric entries. It reserved and checked that name, but no reference ever read it.
- `CanonicalAliasShadowsFieldError` is no longer raised. It and its 1.x name `CanonicalAliasShadowsColumnError` stay importable and catchable as deprecated names. Each lookup warns once, and both are scheduled for removal in SLayer 3.0.
- The filters guide drops the two stale "enrichment-time validations" it still lists.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/measure-naming`: adds that a field never blocks an aggregate named after it, and that an aliased or saved entry declares no name for its formula.
- `queries/type-errors`: `NameCollisionError` keeps only `DuplicateMetricNameError` beneath it.
- `compatibility/removal-tripwire`: adds the retired shadowing error's two names to the marked workarounds that are removed in 3.0.

## Impact

- Code: `slayer/engine/bind_inputs.py` (metric naming), `slayer/ir/bound.py` (`DeclaredMetric`), `slayer/engine/compile/projection.py` (`ValueRegistry`, `ProjectionPlanner`), `slayer/engine/compile/stages.py`, `slayer/engine/elaborate_env.py`, `slayer/core/scope.py`, `slayer/core/errors.py`.
- API: queries that were refused now run. Code that catches the retired error keeps working, with one `FutureWarning` per lookup.
- Docs: `docs/concepts/filters.md`, plus wherever deprecated error names are documented.
- The GraphQL API (in progress on another branch) inherits the fix through the engine.
