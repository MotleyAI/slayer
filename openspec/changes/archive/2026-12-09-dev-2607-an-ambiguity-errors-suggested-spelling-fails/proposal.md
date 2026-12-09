## Why

An ambiguity error on an aggregation's source names spellings such as `a.sx.mv` that fail when written, because a
sibling stage enters a query's graph only when the query names it as a population, in an extension or as a first
segment, never by a hop. What a hop means therefore depends on what the query's other terms name: `a.sx.mv` fails
alone and runs beside `max(sx.mv)`, and `a.y.w` reads the dataset `y` alone and is captured by a stage named `y`
beside `max(y.mv)`. That breaks semantics Laws 3 and 7 and the `queries/references` promise that an ambiguity names
only executable spellings (DEV-2607).

## What Changes

- A hop that names a sibling stage, and that no relationship incident to the dataset it leaves spells, reads that
  stage: the stage joins the query's graph, the query is ordered after it, and the hop walks the stage's own
  relationship. This holds in every position and for the private stages of a stored query-backed dataset.
- **BREAKING** A relationship incident to the dataset a hop leaves always precedes a same-named sibling stage. `a.y.w`
  reads the dataset `y` whatever else the query names; `a.y.mv`, which reached the stage `y` only beside a term naming
  it by a first segment, is refused. Anchor the read at the stage (`y.mv`) or rename the stage.
- Stage ordering follows hop reads. A hop leaving a stage is judged against that stage's schema, so reads are settled
  as stages are planned; cycles, self-reads and reads of the root are refused as today.
- A stage that omits `population` and reaches a sibling by a hop fails closed with the sibling-stage diagnostic, as a
  sibling anchor does today.
- The ambiguity error itself is unchanged; every spelling it names now executes.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/multi-stage`: "Stages are ordered by every sibling reference" counts a hop into a sibling as a reference;
  the scenario "A route hop is no sibling reference" keeps its name and now describes a hop a relationship spells
  (a MODIFIED requirement cannot drop a scenario), the old `customers.z_ev.ne` case moving to its own scenario.
- `queries/references`: "A query reference is anchored at its first segment" defines a hop spelled by a sibling
  stage's name and its precedence; "The anchor is reached by its only to-one path" gains the scenarios that an
  ambiguity's spellings execute.
- `queries/population`: "Inference fails closed" covers a hop into a sibling stage.

## Impact

- `slayer/engine/stage_ordering.py`, `slayer/engine/plan.py`: sibling reads by hop, ordering settled during planning.
- `slayer/core/relationship_walker.py`: hop precedence.
- `slayer/engine/population/inference.py`: the sibling-stage refusal for a hop.
- `slayer/storage/qualified_references.py`: no code change expected; covered by a new test.
- `tests/test_dev2219_stage_ordering.py::TestReferenceHeads::test_a_route_hop_is_no_sibling_read` is aligned (user
  approval recorded in design.md).
- Docs: `docs/concepts/saved-and-multistage-queries.md`, `docs/concepts/references.md`.
- No arc42 or model change; no new capability.
