## Why

Two join-path behaviours stop agents from writing TPC-H questions as one query (DEV-2618). Rooted at `lineitem`,
`count_distinct(lineitem.part.brand)` grouped by `customer.market_segment` is refused: the aggregation's home `part`
routes the query's dimension and filters on its own, ignoring the `lineitem` its source was read from, and the
spellings the error suggests fail from the query's root. And `part.brand` from `lineitem` is refused although
`lineitem → part` and `lineitem → partsupp → part` provably reach the same `part` row, because route counting counts
spellings, not the rows they reach.

## What Changes

- An aggregation's **source anchor** (its frame: the population when the source is spelled from it, else the
  source's own anchor) reads the query references in its grain and in the filters restricting it; the home reaches
  each back along the source's path, the shared prefix cancelling where walking it back is provably to-one. A home no longer routes a query reference on
  its own (the time spine apart: a home still reaches it by its nearest axis).
- **Path identity**: join paths whose key equalities, substituted hop by hop, select the same rows are one path.
  Every rule that counts paths — anchor routing, determination, source frames, population inference, linkage and
  error suggestions — counts them up to path identity, taking each path by its shortest member; two equally short
  members stay ambiguous. A written route is taken as written. The strict `ossie-l3` binding still raises
  `E_AMBIGUOUS_PATH`.
- An ambiguity met while a frame other than the population reads a reference names the aggregation's source spelled
  from the query's root; every spelling an ambiguity names binds from the root.
- **BREAKING** (announced): a home that reaches back to its source anchor across a fanning hop now reads a query
  reference as the source anchor does, not by its own route. Where the two differ, the response carries a
  response-only notice naming the reference, the path taken and the path taken before; the notice is removed in 3.0.
- `architecture/semantics.arc42.md`: new Axiom 3.4 (Path identity) and the Principle 1 readers and path counting
  (wording approved in design.md).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/references`: "The anchor is reached by its only to-one path" — the source anchor reads grain and filters,
  paths are counted up to path identity, suggestions are query spellings; the scenario "Two spellings of one column
  are each routed from the home" keeps its title and now executes. New requirement "Paths that select the same rows
  are one path". "A reference whose meaning changed announces it" gains the home-reading notice.
- `queries/dotted-dimension-routing`: "Fan-out-free tie-break among ambiguous routes" counts routes up to path
  identity.

## Impact

- `slayer/core/relationship_search.py`: row terms and route classes in `routes` / `count_routes`.
- `slayer/engine/population/home_reading.py`: frame reading with prefix cancellation; `_product_anchor`.
- `slayer/engine/population/anchors.py`, `dimension_routing.py`, `inference.py`: suggestions as query spellings,
  class-aware determination and spellings.
- `slayer/engine/compile/stages.py`, `slayer/engine/compile/row_supply.py`: callers of `home_reach`; the notice.
- `tests/test_dev2212_home_routing.py::test_each_spelling_of_a_column_is_routed_from_the_home` is aligned (user
  approval recorded in design.md).
- Docs: `docs/concepts/references.md`, `docs/concepts/queries.md`.
- `architecture/semantics.arc42.md` (approved wording); no model or `.c4` change.
