## Why

An associated aggregation over a query-backed dataset or a sibling stage with a composite grain leaves out every row
holding a NULL in a grain column (DEV-2986), though the same aggregation over the dataset's own rows, read forwards, or
over a table holding the same rows counts them. The association producer is rooted at its home, so every row it reads
is an entity, yet it keeps a row only when every part of the entity key is non-NULL: presence is read from a key's
values. A grain identifies its rows with NULL as a value (semantics Axiom 6), so its NULL rows are dropped.

## What Changes

- An association never tests an entity key for NULL: every row of the home is an entity, whatever its key holds.
- An association tells a home's rows apart by the home's row identity (semantics Axiom 5: its primary key, else a key
  unique by construction), and only a home with neither by the per-query row number. A stage's grain identifies its
  rows whether it has one field or several; a single-field-grain stage is no longer numbered.
- A table whose declared primary key holds a NULL in its data has that row counted in an association (it was dropped).
- semantics Axiom 8 states the rule for a keyed home; Axiom 16 refers to Axiom 5's row identity instead of restating it.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/attribution-modes`: the three requirements that dedupe an association's entities "by the primary key, else
  the per-query row identity" dedupe by the home's row identity, a key with a NULL part still identifying its row.

## Impact

- `slayer/sql/generator.py`: the association producer's level 1 and the ranked association path lose the entity-key
  NULL filters.
- `slayer/engine/compile/stages.py`: the association's entity keys are the home's row identity.
- `architecture/semantics.arc42.md`: Axioms 8 and 16 (approved wording in design.md).
- Emitted SQL changes for every associated aggregation (the filter lines go) and for an association over a
  single-field-grain stage (no numbering pass); golden SQL is re-blessed. No values change except the rows this fixes.
- Element principles that apply: sql P9 (fail closed), sql P10 (one composition primitive), engine P5 (stages compose
  only through schemas), system P4 (SQL built as AST).
