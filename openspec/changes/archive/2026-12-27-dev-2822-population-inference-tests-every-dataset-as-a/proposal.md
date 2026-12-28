## Why

A query omitting `population` probes every dataset of its dimensions' connected component as a candidate
dimension anchor, so its cost grows with the catalog, not the query. Almost all of it is spent on datasets that
cannot determine the dimensions at all: on a 60-dataset star catalog, 44 such probes took 5.9 s (up to 1.7 s
each, in route enumeration), the 16 viable ones 53 ms, anchor selection 1 ms.

## What Changes

- Population inference probes only the **possible determiners**: the candidates that reach every determination
  item's anchor along hops satisfying the viability hop rule, found by one reverse walk per item anchor, plus the
  candidates that resolve an item's first segment differently as its reader. The viable and ambiguity-blocked
  candidates are all among them, so the chosen population, ties and refusal reasons are unchanged.
- A connected group no candidate determines tries its linkage before any refusal is built.
- A refusal that reaches the caller is built, as today, from the full component, so its reason, candidates and
  detail are byte-identical.
- No behaviour change: no spec delta (`skip_specs: true`).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

None — the candidate set is an implementation detail of `queries/population` › Dimension-determined default,
whose outcomes are unchanged.

## Impact

- `slayer/engine/population/inference.py`: new `possible_determiners`; `_choose_anchor` / `_group_anchor`
  reordered so the refusal is built after the linkage attempt.
- Tests: new `tests/test_population_possible_determiners.py`; the existing population-inference suite pins the
  unchanged outcomes.
- No API, storage, docs or dependency change.
