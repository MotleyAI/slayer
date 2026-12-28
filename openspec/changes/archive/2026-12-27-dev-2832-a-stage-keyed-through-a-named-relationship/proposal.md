## Why

A stage keyed through a named relationship cannot be left. `orders` relates to `customers` by the relationship
`buyer`; stage `s1` groups `orders` by `orders.buyer.id`; the next stage's `s1.customers.region`, `s1.buyer.region` and
`s1.orders.status` are all refused as ambiguous, and the error shows the internal `__slayer_stage_s1`. With the
relationship unnamed the same stages work.

The walker matches an edge name in either direction and uses it as the hop's canonical spelling, which is sound only
when names are unique among a dataset's edges. Save guarantees that for stored datasets. A stage gathers its inherited
edges from several positions, each under its source name, and nothing guarantees it there: the stage holds the forward
and the reverse copy of one relationship under one name, or two different relationships that share a name.

## What Changes

- Among the edges a stage inherits, a name names at most one. Where several carry the same source name, the one
  inherited in its declared direction keeps it when it is the only such edge; every other is inherited unnamed and
  spelled by its target dataset.
- A hop out of a stage spelled by a name no inherited edge kept is refused as ambiguous, naming each edge that carried
  it.
- A conditioned edge inherited unnamed has its condition written with the name it keeps.
- The ambiguous-hop error names a stage as the query spells it, at every place it is raised; its dataset identities
  stay readable by callers.
- Hops into a stage, unnamed relationships, stages with no name clash, and the result keys of every query that works
  today are unchanged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `queries/multi-stage`: "Stages inherit edges on pass-through keys" — an inherited edge keeps its source name unless
  another inherited edge of the stage carries it.
- `queries/extensions`: "Extensions are scoped to their query object" — an edge inherited from an extension's
  relationship is named as `queries/multi-stage` defines, no longer always by that relationship's name.

## Impact

- `slayer/engine/stage_edges.py` (names of inherited edges, the condition's qualifier), `slayer/core/scope.py` and
  `slayer/core/models.py` (the lost name as data), `slayer/core/relationship_walker.py` (the lost-name refusal),
  `slayer/core/errors.py` and the five raise sites of `AmbiguousRelationshipPathError`.
- New `tests/test_inherited_edge_names.py`; one sentence in `docs/concepts/saved-and-multistage-queries.md`.
- Built on `egor/dev-2723-datasets-composed-from-several-sources` (PR #857), whose into-the-stage sentence and
  scenario this change's delta carries unchanged.
- Out of scope, each with its own issue: parallel inherited edges into a stage (DEV-2847); a hop into a stored
  query-backed dataset (DEV-2848).
