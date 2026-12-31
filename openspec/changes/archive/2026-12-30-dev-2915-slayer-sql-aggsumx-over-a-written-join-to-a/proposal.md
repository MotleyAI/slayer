## Why

An aggregation homed on one alias of a written join (`AGG(SUM(o.amount))`, `AGG(o.revenue)`) and grouped by a field
of another alias carries an `associated` warning, and is refused under `to_many_handling: "error"`, even when the
join gives each of its rows at most one row of that alias. The rows are right; the warning tells an agent to distrust
them (DEV-2915, found by the slayer-evals cohort task).

The join's key equalities are recorded once, as the relation's repetition rules, but only the `repeated_rows`
warning reads them. Attribution judges hops one at a time, and the step from an alias's rows back into the joined
relation always fans, so semantics Axiom 7 (attributable iff the home determines it) is not honoured over a joined
relation.

## What Changes

- Over a joined relation, a set of aliases **pins** an alias of which the relation provably holds at most one row
  per combination of their rows, transitively. The proof is the one `repeated_rows` uses today.
- An aggregation homed on an alias's rows, or on the joint rows of several aliases, is determined in every field of
  an alias those aliases pin: no `associated` warning, no refusal under `"error"`, and the same typing as a field
  over a declared to-one relationship wherever determination is asked.
- Such a dimension is still evaluated by association over the distinct home rows; result rows do not change.
- An alias that is not pinned keeps associating, warned, and refused under `"error"`.
- `architecture/semantics.arc42.md` Axiom 16 states pinning (approved wording in design.md).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/joined-relations`: the requirement "A field of an alias is determined by that alias" extends to the
  aliases an aggregation's aliases pin.

## Impact

- `slayer/core/models.py` (`RowRepetition`), `slayer/engine/cardinality/` (hop-chain judgement),
  `slayer/engine/compile/stages.py` (producer synthesis), `slayer/engine/repeated_rows.py` (caller of the closure).
- `architecture/semantics.arc42.md` Axiom 16.
- New `tests/test_joined_relations_pinned_aliases.py`; existing tests pinning the old warning for a pinned alias are
  aligned with user approval per file.
- No API, storage or documentation change. The direct lowering over the joined relation is DEV-2925.
