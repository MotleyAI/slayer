## Why

Combining aggregates whose grain members the join graph connects, but no single dataset determines, is accepted as a
query metric under a named population and refused everywhere else — an inferred population, a re-aggregation's operand
whatever the population — with an error advising to name a population, which does not help a re-aggregation. The
dimension anchor (semantics Axiom 12.2) is undefined for such a connected group, and every position that needs it
reads it through one rule.

## What Changes

- A connected group of dimension (grain) members no dataset determines gets a defined dimension anchor, its
  **linkage**: the distinct member-value tuples of the inner join along the one join path linking the members'
  anchors. This applies alike to the inferred population and to a second-order aggregation's operand dataset, so
  `sum(O * S)` with `O`, `S` grained on such members executes under every population.
- Members linked by more than one join path fail closed with a new typed population-inference reason listing the
  paths; a member spelled along an explicit route fixes its own path.
- A linkage factor composes with unconnected groups as a product (Axiom 3.1) and with the time spine as
  `time_spine × P`, a linkage having no axis of its own.
- The reported `population` of a linkage is its path's datasets, sorted, joined by ` join `; a product parenthesizes a
  linkage factor beside `×`. `row_sources` lists the path's datasets.
- Only a single-dataset dimension anchor is pinned when a query-backed model is saved.
- `recommend_population` keeps recommending no root for linked items and warns that omitting `population` reads their
  linkage.
- Raw-row mode, the `to_many_handling` modes, and every case a dataset determines are unchanged.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/population`: the dimension anchor of a connected group no dataset determines is its linkage; inference
  fails closed on an ambiguous linkage; reporting, save pinning and root recommendation cover a linkage.

## Impact

- `slayer/engine/population/inference.py` (dimension anchor and its linkage part), `slayer/core/errors.py` (new
  reason), `slayer/ir/source_bundle.py` (stage anchor), `slayer/engine/compile/row_supply.py` and
  `slayer/engine/compile/stages.py` (supply rule and cells planning with inner linkage hops),
  `slayer/engine/query_engine.py` (metric-less rows, reporting, recommendation).
- `architecture/semantics.arc42.md` Axiom 12.2 (approved wording) and its enforcement tag.
- Response field `population` gains the ` join ` display; no input syntax changes.
- Docs: `docs/concepts/queries.md` (Population).
