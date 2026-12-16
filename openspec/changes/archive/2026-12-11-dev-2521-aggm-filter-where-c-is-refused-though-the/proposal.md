## Why

A dataset metric is a name for an expression, but `AGG(m) FILTER (WHERE c)` and `m FILTER (WHERE c)` are refused while `m`'s expression written out with the same `FILTER` answers. Agents then drop the governed metric to filter it (TPC-H benchmark, year-over-year questions). The same benchmark found a crash on a cohort query rooted at a joined dataset and a false `associated` warning on a time bucket of an aggregate.

## What Changes

- `FILTER (WHERE c)` follows any aggregate-valued operand — a metric reference, `AGG(m)`, a parenthesised expression, a transform, a query alias of another metric — and restricts by `c` every row each aggregation inside it reads; in queries, stored dataset metrics, model-scoped metrics and SLayer SQL (under `slayer`; refused under `ossie-l2`).
- **BREAKING (refusal lifted):** the typed refusal "AGG takes no FILTER clause" is removed; a stored definition using the form is kept in its entity's `SLAYER` extension.
- Under `ossie-l3`, an `AGG` call's `FILTER`, or an enclosing `FILTER` over a model-scoped metric's components, is judged like any aggregate's `FILTER`.
- A `first()` of a joined dataset's aggregate under an aggregate time dimension no longer crashes when the population is not the aggregate's dataset.
- A time bucket of an aggregate is attributed by the aggregate's grain: no false `associated` warning, no association SQL, and an answer under `to_many_handling='error'`.
- Docs: `FILTER` on measures, empty input under `FILTER` vs `sum(iif(…))`, `time_shift` of `cumsum` is prior year-to-date, `percentile` is continuous.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `aggregations/functional-form`: `FILTER (WHERE …)` applies to every aggregate-valued term, distributing over its aggregations.
- `queries/model-scoped-metrics`: `AGG(d.m) FILTER (WHERE …)` is accepted.
- `queries/ossie-l3-binding`: an `AGG` call's or enclosing `FILTER` is judged per component.
- `lang/measures`: `AGG(m) FILTER (WHERE …)` leaves the refused-under-every-conformance list.
- `lang/conformance`: `slayer` accepts `FILTER` on a measure; `ossie-l2` refuses it.
- `queries/time-dimensions`: a time bucket of an aggregate is attributed by the aggregate's grain.
- `queries/semantics`: `first` / `last` over a joined dataset's aggregate answer from any population.

## Impact

- `slayer/core/syntax.py` (new `Filtered` node), `slayer/engine/binding.py` (one distribution path), `slayer/storage/model_metric_rules.py`, `slayer/storage/semantic_models.py`, `slayer/engine/ossie_l3.py`, `slayer/lang/` (bind, lower, printer).
- `slayer/engine/relationship_safety.py` (one determination walk), `slayer/core/keys.py` + `slayer/engine/compile/` (one phase policy, one answer-slot record).
- Help memories, `docs/concepts/`, the `metrics` field description.
- arc42: `enforced` tags only (semantics Axioms 7 and 9, engine P4).
