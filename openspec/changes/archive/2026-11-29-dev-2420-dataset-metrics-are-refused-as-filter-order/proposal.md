## Why

A dataset metric is a name for an expression, yet its name is refused in every query position except a metric expression and a computed-dimension expression, while the expression written out in the same place works (DEV-2420, absorbing DEV-2387). That contradicts closure (semantics Axiom 9) and position parity (Axiom 13, Law 4), and one refusal accounts for 812 of 1,452 refused runs in a 912-expression probe grid.

## What Changes

- A reference that resolves to a dataset metric is legal wherever its expression is, and means what the expression means there: filter, order key, aggregation source, aggregation and transform arguments, partition key, plain dimension entry, time dimension field, in root-less queries, downstream stages and stored metric expressions.
- The rule covers every spelling of the reference: `d.m`, `AGG(d.m)`, a cross-dataset `path.m`, the deprecated bare `m`, and a model-scoped metric's bare name.
- Where the expression is refused, the name is refused with the same typed error. The "saved metric … may be referenced only in a metric expression or a computed dimension expression" error is removed.
- **BREAKING**: queries that relied on the refusal now execute. `sum(customers.aov)` evaluates as the aggregation of the metric's expression; an order key or filter naming an unselected metric evaluates it.
- Cycle and depth limits apply in every position.
- Docs and MCP help text stop stating the two-position rule.
- `architecture/semantics.arc42.md` gains an `[enforced: …]` tag on Axiom 9 and Law 4.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/saved-measures`: "Position eligibility and resolution order" is removed and "Position parity and resolution order" added in its place; "Bare-name resolution on the host model" covers every query expression.
- `queries/model-scoped-metrics`: a model-scoped metric and `AGG(d.m)` are usable in every position.

## Impact

- `slayer/engine/binding.py`, `slayer/engine/bind_inputs.py`: reference resolution, aggregation source and frame, dimension and time-dimension entries, the raw-row check.
- Other readers of the position rule found by the implementation sweep (`slayer/engine/population/`, `slayer/core/recommend.py`, `slayer/facade/`, `slayer/memories/help_seed.py`, `slayer/mcp/server.py`).
- Tests: new `tests/test_dev2420_metric_name_parity.py`; twelve existing tests aligned; two strict xfail markers removed.
- Docs: `docs/concepts/expressions.md`, `references.md`, `datasets.md`, `terminology.md`.
- No storage format, API shape or dependency change.
