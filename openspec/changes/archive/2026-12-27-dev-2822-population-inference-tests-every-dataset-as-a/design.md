## Context

See proposal.md › Why. `items_anchor` passes every dataset of a dimension group's component (stages excepted) to
`_choose_anchor`, which runs `evaluate_candidates` (one `probe_item` per candidate × item) and then
`select_anchor` on the viable ones. A probe of a dataset with no to-one path to the item's anchor is the expensive
case: `anchor_route` counts full-graph routes, finds several, enumerates explicit spellings, and the probe
then checks `safe_route_reachable` — all to return unreachable. With no viable candidate, `_group_anchor` catches
the `NO_VIABLE_CANDIDATE` refusal (whose detail lists `item_blockers` over every candidate's unreachable items) and
tries the linkage.

Principles that apply: `system.arc42.md` §3 #6 (Pydantic, never dataclasses), #17 (refusals unchanged, naming
fields as written); `python.engine.arc42.md` §3 #3 (resolution is pure: the filter is a pure function of the
datasets-by-name map). No new cross-node import (`engine.population` already imports `core.relationship_walker`);
no arc42 or `.c4` edit.

## Goals / Non-Goals

**Goals:**
- The candidates probed depend on the datasets related to the query's dimensions, not on the catalog size.
- The chosen population, ties, refusal reasons, candidates and detail are byte-identical to today's.

**Non-Goals:**
- Faster refusals: a refusal that reaches the caller still probes the full component (decision 2).
- A cache across queries (decision 3).
- Reworking `probe_item`, `anchor_route`, `select_anchor` or `_linkage`.

## Decisions

1. **The candidates are the possible determiners (default).** New pure
   `possible_determiners(*, items, candidates, datasets_by_name, associate) -> list[str]` in
   `slayer/engine/population/inference.py`, an order-preserving filter of `candidates`. A candidate is kept iff
   for every item one holds:
   - (a) it reaches the item's anchor (`find_anchor(head, quoted=False, reader=None, …)`) along oriented hops each
     `provably_to_one`, or with `associate` `_associates` — the hop rule of `_walk_to_one`, judged over the same
     universe (`with_list_children`), the hops being each dataset's `neighbors` (the same edges `walk` resolves).
     One reverse BFS per distinct item anchor; a dataset reaches itself.
   - (b) it resolves the item's first segment differently as its reader: the segment matches one of its
     `joined_aliases`, its spelling or its name.
   - (c) the item's explicit route after its anchor (`parts[1:-1]`) raises `AmbiguousRelationshipPathError` when
     walked from the anchor: such an item filters nothing.

   **Invariant:** every candidate whose full-probe verdict is viable or ambiguity-blocked is kept. Viable needs an
   admissible chain to the anchor (a). An ambiguous verdict comes from `anchor_route` failing while
   `safe_route_reachable` holds — a to-one route, admissible (a) — or from ambiguity on the explicit route, which
   is walked from the anchor whatever the reader (c). A reader-specific anchor is (b). Hence the viable set, the
   ambiguity-blocked set, the refusal reason and the linkage decision are exact on the filtered set.

   The walk deliberately ignores addressability and route resolution (rejected (codex): make it match
   `anchor_route`/`walk`). The filter only has to keep a superset: an extra candidate costs one probe, never a
   result. Matching addressability would drop ambiguity-blocked candidates that reach the anchor only over an
   unaddressable parallel pair (the `shipment`/`depot` refusal) and change the refusal reason. The opposite
   direction — `walk` crossing an edge `neighbors` does not list — cannot make a candidate viable: `anchor_route`'s
   routes are drawn from the `neighbors` graph and `walk` re-resolves canonical tokens through `neighbors`
   (`resolve_hop` → `matching_edges`); its only other edges, anchor and product hops, make the anchor `unrelated`
   (unreachable); minted list children are covered by walking over `with_list_children`.

   Rejected (codex): also validate the explicit route after the anchor in the filter. That suffix is walked from the
   anchor, so its outcome is the same for every candidate: a failing one makes every candidate unreachable, sending
   the query to the exact refusal path whatever the filter keeps.

2. **Refusals stay exact (user).** `_choose_anchor` evaluates only the possible determiners. With a viable one,
   `select_anchor` runs unchanged on the identical viable set. With none: an ambiguity-blocked candidate makes the
   refusal `AMBIGUOUS_PATH`; otherwise `_group_anchor` tries `_linkage` first (outside raw rows) and returns it
   without further probing. Only a refusal actually raised runs today's refusal code over `evaluate_candidates` on
   the full component candidate list, so its reason, candidates and detail are byte-identical. Rejected: build the
   refusal from the possible determiners only — fast, but its detail drops blocking pairs and, when an explicit
   route is ambiguous, its candidates or reason can change, against the issue's "refusals are unchanged".

3. **No cross-query cache (user).** The reverse walk runs per query inside the existing
   `relationship_graph_memo`; it is linear in the catalog's relationships, small beside the probing it replaces.
   Rejected: a cache keyed on the catalog — storage has no change signal, a stale key silently picks wrong
   populations, and per-query extensions and stages change the graph.

4. **No spec delta (default).** Specified behaviour is unchanged: `queries/population` says only that viability is
   probed per candidate, and the refusal payload is unchanged. `.openspec.yaml` sets `skip_specs: true`.

5. **The probe count is the candidates passed to `evaluate_candidates` (codex).** `select_anchor` →
   `_reads_through` calls `probe_item` again per viable non-anchor candidate, so counting `probe_item` calls does
   not measure the candidates probed. The count test spies on `evaluate_candidates`' `candidates` argument.

6. **Tests at small n, counting, never timing (default).** No slow scale tests; the before/after timing is a scratch
   benchmark recorded in the PR description.

7. **The invariant test covers the risky shapes (codex).** Besides the existing fixture catalogs: a query extension
   and a joined alias (reader-specific heads), a sibling stage and a stored query-backed dataset (inherited stage
   edges), a list-child field, a time-spine dimension beside another, unconnected groups (product), a routed item
   (`dataset.rel.field`), and an unknown-cardinality hop under raw rows (not kept as associating) — each under both
   `associate` values.

## Risks / Trade-offs

- [The invariant has a path the analysis missed] → The property test (decision 7) compares the filter with full
  `evaluate_candidates` verdicts over every fixture shape; the existing population suite pins outcomes end to end.
- [A refusal on a large catalog stays slow] → Accepted (decision 2); unchanged from today.
- [A dense component where every dataset determines the items (each fact joined to the dimension) keeps every
  candidate] → Those are all related to the query and viable. Each probe still costs route counting over the whole
  component (about 50 ms per candidate at 200 datasets); that cost belongs to binding, not inference, and is left to
  its own issue.
