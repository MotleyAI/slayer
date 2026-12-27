## Why

An inferred query is bound under a host dataset, and today that host follows its metrics' homes: the stage is bound once to find the homes and again under the host its rows pick (DEV-2524). A host that follows the homes is an emission choice written as a planning decision (semantics Axiom 2.9), and it breaks a query whose measure is homed across one of several parallel relationships: the query's dimension is then resolved from the measure's home, where it is ambiguous.

## What Changes

- The host of an inferred stage is read from its dimensions and the datasets it names, and never moves: its dimension anchor's first listed dataset, else the first dataset a metric, then a filter, names.
- An inferred stage is bound once. The typing bind, the second bind and the re-rooting of the stage's bundle are removed.
- The SQL a single-home query gets today, planned straight from its home, is produced by a lowering (semantics Law 6): after the bind, compile emits the statement from the home and re-reads the bound keys there.
- A query reference the host cannot route is bound by its anchored spelling; its routing error is raised only when the host's own rows are read.
- A measure homed across one of several parallel relationships runs without a named population.
- Rows, values, column names, `row_sources`, the reported population and the stage schema are unchanged for every query that runs today; a warning names a dimension as the query writes it. Golden SQL is unchanged for every single-home query.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/population`: a new requirement states that an inferred query's host is independent of its metrics, with the parallel-relationship and unroutable-reference scenarios.

## Impact

- `slayer/engine/plan.py`: `_StagePlanner._attempt` binds once; the re-root callbacks go.
- `slayer/engine/elaborate.py`: `typing_bind` goes.
- `slayer/engine/compile/row_supply.py`, `slayer/engine/compile/stages.py`: the row plan picks an emission base, not a host; the statement is emitted from a home by re-reading bound keys.
- `slayer/engine/binding.py`: a reference the host cannot route binds anchored, its error deferred.
- `slayer/engine/population/inference.py`, `slayer/engine/query_engine.py`, `slayer/memories/resolver.py`, `slayer/ir/source_bundle.py`, `slayer/ir/planned.py`: the provisional host is renamed as the host.
- `tests/test_dev2524_row_plan_host.py` is realigned; `tests/test_conditioned_relationships.py` (arriving with DEV-2738) loses one `xfail` and has its expected values corrected.
- No API, storage or documentation change. No arc42 or `.c4` edit.
