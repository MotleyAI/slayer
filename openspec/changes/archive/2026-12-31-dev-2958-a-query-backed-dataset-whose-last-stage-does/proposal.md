## Why

A query-backed dataset gets a key only when its last stage groups. A last stage that is a projection of a keyed
dataset, or that dataset joined to-one to other stages, gives the dataset no key, and a declared key is refused
("its backing query does not determine it"). No composite can then stand on the dataset (DEV-2958, found on 2.7.0
while building composites over the rentman marts, DEV-2959).

This is an implementation gap. Axiom 12.5 (a raw-row stage lists one row per row of its population) and Axiom 16
(aliases pin an alias) already imply the keys of a stage that does not group; a stage's schema just records no key
but its grouping grain.

## What Changes

- A raw-row stage **derives keys**: over one dataset or stage, each cell key of it the stage shows unchanged; over a
  joined relation, for each smallest set of aliases that identifies the relation, one cell key per alias of the set.
- Derived keys pass down a chain of stages, survive filters, limits, ordering, window functions and joins that only
  remove rows, and count NULL (a null-padded part) as one value.
- A derived key is a unique key of the stage's dataset, never a primary key, and is a cell key. It is trusted only
  when every key it rests on is enforced by the database or unique by construction.
- Saving a query-backed dataset infers these keys and accepts a declared one; a key the query does not prove is still
  refused, and the refusal now names what stops it (the member not shown unchanged, the join that may repeat rows, or
  the relation with no key).
- A `base` composite and a `key` composite stand on such a dataset; an inherited edge's stage side is "one" when its
  key columns cover any key of the stage.
- Typing change, no value change: a join onto a keyed raw-row sibling stage becomes provably to-one, so it no longer
  raises a broadcast or `associated` warning and runs under `to_many_handling: "error"`.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `models/join-cardinality`: *Stage outputs carry their provable uniqueness* (derived keys of a raw-row stage),
  *Trusted hops* (when a derived key is trusted), *A grain determines a dataset only through a cell key* (a derived
  key is a cell key).
- `queries/multi-stage`: *Inherited edges re-derive their cardinality from the stage grain* (any key of the stage),
  *A stage is read as the dataset its schema defines* (derived keys are keys of that dataset).
- `models/composite-datasets`: *A composite by base* (a base whose last stage does not group), *A composite by key*
  (a member keyed by an ungrouped backing query).
- `models/save-validation`: *A query-backed dataset's keys come from its backing query* (inferred and accepted keys,
  the refusal names its cause).

## Impact

- `slayer/core/scope.py` (`StageSchema`), `slayer/ir/source_bundle.py` (`dataset_from_stage_schema`),
  `slayer/engine/plan.py`, `slayer/engine/joined.py`, `slayer/engine/stage_edges.py`, the population-inference
  stand-in, `slayer/engine/query_engine.py` (save path, refusal), `slayer/core/composite.py` (base key),
  `slayer/core/errors.py` (`DatasetKeyError` cause).
- Stored query-backed datasets whose last stage does not group gain unique keys when next saved.
- Docs: `docs/concepts/` pages on query-backed datasets, composites and SLayer SQL.
- No arc42 edit: semantics Axioms 5, 12.5 and 16 and engine P5 already cover the rule.
