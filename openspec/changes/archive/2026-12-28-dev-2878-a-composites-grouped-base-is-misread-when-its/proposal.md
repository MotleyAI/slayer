## Why

A `base` composite misreads a grouped base. Its reading also fails in three other ways: when a grain written in
another case is not found, when a base field takes an internal name, and when a composite sits on its route. Each
failure comes from a structural cause. The composite works out a grain's names again from query text instead of reading
the key its stage's schema gave it. It hard-codes internal names and reads roles from them. And it reads a composite on
its route by its stored name, not through its reading.

## What Changes

- A grouped base's row key is the key its save derived from its last stage's grain, whatever the label (primary or
  unique key). A grain written in any case, or holding an unnamed entry, is found under the names the dataset has. A
  grain of several columns keeps its NULL group.
- Every name the composite reading generates is minted, distinct from every declared name it can meet. A flattened
  field, or a dataset, named like one of them reads as itself. A member copy's role is data, never read from its name.
- A composite as a `base` composite's base, a composite a join reaches, and a plain copy of a composite member are
  each read through that composite's own reading. A composite base then joins members like any base.
- A `base` join from a name of a composite that is no column of its rows is refused at save. Today it saves and
  then fails every read.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/composite-datasets`: a `base` composite's base is told apart by its grouping columns as the dataset names
  them; any dataset, a composite included, may be the base; a join from a composite's non-column name is refused at
  save.
- `queries/composite-datasets`: a composite as the base and as an inner member reads its matching base rows; a
  composite's reading takes no declared name.

## Impact

- `slayer/core/composite.py`: `grain_key`, `row_key`, copy and boundary names, the copy role, the join-side check.
- `slayer/engine/composite_reading.py`: the base reading's grain, every generated column and edge name, the private
  readings of composites on the row stage's route and of plain copies.
- `slayer/engine/composite_queries.py`, `slayer/engine/composite_checks.py`, `slayer/core/relationship_search.py`,
  `slayer/engine/population/inference.py`, `slayer/engine/query_engine.py`: generated names minted, the copy role read
  as data.
- `slayer/core/models.py`: a runtime-only copy marker on a dataset, never stored.
- `docs/concepts/composite-datasets.md`: the base may be any dataset.
- No stored-format change. The non-composite `_slayer_` names and the repo-wide law are DEV-2879.
