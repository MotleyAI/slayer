## Why

A query reference whose path returns to a dataset is refused as circular depending on where the walk starts:
`customers.orders.payer_id` is refused under `population: "orders"` and in an inferred query, yet runs under
`population: "customers"` and under a twin dataset over the same table. The verdict depends on the population, on
whether a leg was typed or inferred, and on the position (an aggregation's home executes what the population
refuses); the ambiguous-anchor error even recommends a spelling the rule then refuses (DEV-2808, with the four
junction repros handed over from DEV-2525).

## What Changes

- **BREAKING** A relationship path typed in a query is never judged for revisits: it is followed as written, each
  dataset it returns to a separate occurrence. Queries that were refused with the circular error now return rows,
  under every population and in every position.
- A reference read as a field whose path crosses a relationship and straight back over it carries a new permanent
  notice, `returning_reference`, naming the spelling that reads the row it started from.
- Definitions are unchanged: a field's expression or filter, a dataset filter, a saved metric's formula and a
  definition default are still judged from their declaring dataset and refused on a revisit, at save and at query
  time. GraphQL's own refusal of revisiting selections is unchanged.
- `architecture/semantics.arc42.md` Axiom 1, Axiom 2.4 and Principle 1 are reworded to say so (wording approved,
  quoted in `design.md`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/references`: adds "A written route is taken as written" and "A route straight back over one relationship
  is announced".
- `queries/semantics`: "Home dataset of a row-level aggregation source" — a query-typed revisiting source runs, homed
  on its terminal dataset.
- `models/column-definitions`: "Revisits are frame-local" — only definitions are judged; a query path is taken as
  written.

## Impact

- `slayer/core/relationship_walker.py` (the revisit judgement becomes a property of the frame, separate from token
  resolution), `slayer/engine/binding.py`, `slayer/engine/bind_inputs.py`, `slayer/engine/extensions.py`,
  `slayer/engine/population/inference.py`, `slayer/memories/resolver.py`, `slayer/sql/naming.py`,
  `slayer/core/warnings.py`, `slayer/engine/query_engine.py`.
- `architecture/semantics.arc42.md`; `docs/` pages describing references and warnings.
- Tests pinning the query-typed refusal are aligned (listed in `tasks.md`); new `tests/test_written_route_revisits.py`.
- No stored-format change, no new dependency.
