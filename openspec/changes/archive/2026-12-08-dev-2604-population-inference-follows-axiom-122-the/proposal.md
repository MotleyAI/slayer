## Why

Population inference picks the dimension anchor by fewest relationship hops, while the semantics (Axiom 12.2) and an
aggregation's source anchor (Axiom 2.6, `source_frame`) take the closest determining dataset and refuse a tie. So the
same expression is accepted as a dimension and refused inside an aggregation, and when it is accepted between two
datasets neither of which determines the other, the anchor is a guess that relates the values differently.

## What Changes

- **BREAKING** The dimension anchor of a query omitting `population` is the anchor Ossie qualifies, else the
  **closest** viable candidate — the one every other viable candidate determines, i.e. that determines no other
  viable candidate. Several closest candidates, or one-to-one twins among them, are refused with the tie error
  naming them. Hop counts no longer decide. A legacy stored stage without `population` follows the same rule.
- `recommend_population` runs the same selection, Ossie precedence included, over its valid roots; no closest root
  recommends no root. Its `root_hint`, attachments, coverage and lenient paths are unchanged.
- One helper computes the closest candidates for both the dimension anchor and an aggregation's source anchor; the
  latter keeps its behaviour (provably to-one hops only).
- The stored-query upgrade to qualified references keeps reconstructing the pre-2.0 reading of a root-less stage.
- One wording everywhere — specs, docs, help, tool descriptions, error text: "closest", never "smallest" or
  "fewest hops".

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/population`: the dimension anchor and root recommendation follow the closest rule; ties are refused.
- `queries/extensions`: an extension relationship changes which candidate is closest, not which has fewest hops.
- `queries/semantics`: the aggregation-source anchor rule is worded as "closest".
- `queries/window-functions`: a row-level window's meeting dataset is worded as "closest".
- `mcp/tool-surface`: the `population` field guidance says "closest".

## Impact

- `slayer/engine/population/anchors.py`, `inference.py`, `home.py`; `slayer/engine/query_engine.py`
  (`recommend_population`); `slayer/core/errors.py` (tie summary); `slayer/mcp/server.py`.
- Docs: `docs/concepts/queries.md`, `cross-dataset-queries.md`, `references.md`, `docs/upgrading/2.0.md`,
  `slayer/memories/help_content/06_relationships.md`.
- Behaviour change for root-less queries whose dimensions two non-comparable datasets determine: refused, naming the
  candidates; naming the population keeps the old answer.
