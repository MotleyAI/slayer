## Why

Population inference reads a sibling stage, and a stored query-backed dataset, differently from how binding reads it:
a sibling's stand-in has no key on its grain, and a stored query-backed dataset has no inherited edges. So the same
edge gets two answers — a stage grouped by `customer_id` steps to `customers` both ways when it inherits the edge, one
way when an extension repeats it — and a root-less query over a stored query-backed dataset finds no join path that a
named one follows. Ossie's two-way one-to-one step (DEV-2463) exposed it.

## What Changes

- Population inference reads every stage-backed dataset — a sibling stage of the query list, and a stored query-backed
  dataset's final stage — as the dataset its schema defines, built by the one stage-to-dataset construction binding
  uses: its grain is a key of it, and it has the inherited edges and (for a stored dataset) the saved relationships
  binding gives it.
- The grain inference reads statically follows the compiled rule: dimension and time-dimension positions of a
  distinct stage, none for a raw-row stage or a set query.
- Root-less queries that only differed by how a stage edge was declared now agree: where the edge is one-to-one, both
  are refused as a tie (Ossie's step rule), as the inherited form already was. A root-less query over a stored
  query-backed dataset now follows its inherited edges.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/multi-stage`: a stage's grain is a key of the dataset it is read as, and every reading of a stage agrees on
  its keys and inherited edges.
- `queries/population`: a sibling stage or stored query-backed dataset stands in for inference as the dataset its schema
  defines.

## Impact

- `slayer/engine/population/inference.py` (sibling stand-ins, stored query-backed datasets), `slayer/engine/query_engine.py`
  (static sibling reading, grain rule), `slayer/engine/extensions.py` (`stage_view` hosts), `slayer/ir/source_bundle.py`
  (the one builder, unchanged in role).
- `architecture/python.engine.arc42.md` P5 gains an `[enforced: test:…]` tag (text unchanged).
- Tests: one-to-one variants of the DEV-2219 / DEV-2476 inheritance tests; a parity law test.
