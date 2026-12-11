## Context

Reproduced on `main` at `5b9a4ca38` with the issue's `tpch_repro.py` (TPC-H sf=0.01, DuckDB): the three short-path
part-1 queries fail from `part`, the suggested spelling `part.lineitem.orders.customer.market_segment` fails from
`lineitem`, the root-anchored spelling returns 5 rows (25 brands per segment, `associated` warning), and `part.brand`
from `lineitem` is refused naming `lineitem.part.brand` and `lineitem.partsupp.part.brand`.

Three structural causes, judged against `architecture/semantics.arc42.md`:

| Symptom | Structural cause | Grounding |
|---|---|---|
| a joined dataset's aggregate cannot read the query's dimension or filters | the home routes the grain and filters on its own (`home_reading._read_leaf` → `anchor_route(reader=home)`); the aggregation's source anchor is consulted only for references anchored at it (`_read_from_frame`) | Axioms 2.6, 6; Principle 4 (an Ossie metric's frame is its home) |
| `part.brand` from `lineitem` is refused | the one route search (`core/relationship_search`) counts spellings, not the rows they reach, and every rule that counts paths inherits it | Principle 1; Axiom 1; new Axiom 3.4 |
| suggestions fail from the root | an ambiguity is spelled from whichever reader failed, not as a query spelling | `queries/references`: every spelling an ambiguity names executes |

Principles that apply: semantics Axioms 1, 2.4–2.9, 3 (3.3, new 3.4), 6, 7, 8, 12.2, 15; Principles 1 and 4; system
Principles 2 (model truth: no new import edges expected), 11 (untouched) and 14.

## Goals / Non-Goals

**Goals:**

- One reader per aggregation for the query references in its grain and filters: its source anchor; the home only
  composes back along the source's path.
- One definition of path identity, in the one route search, so every rule that counts paths agrees.
- Every spelling an ambiguity names binds from the query's population and executes.
- Every running query whose value changes announces it.

**Non-Goals:**

- A model-level preferred path (the issue rejects it: an author-maintained choice that would pick where paths
  differ).
- Rewriting written routes by path identity (decision 1).
- Any change to the strict `ossie-l3` binding.
- Any change to how a home reaches the time spine (Axiom 15).

## Decisions

1. **Written routes are not rewritten.** Path identity applies only where the query leaves the route open (anchor
   routing, determination, inference, source frames, suggestions); a written route such as
   `lineitem.partsupp.part.brand` runs as written, its intermediate rows required. Option B (rewrite every path to its
   class's shortest member) was rejected: it silently drops a written route's intermediate and its dataset filters
   (Axiom 3.3), changes running queries and removes a way to force a route. (user)
2. **Aligning `tests/test_dev2212_home_routing.py::test_each_spelling_of_a_column_is_routed_from_the_home`** and its
   scenario "Two spellings of one column are each routed from the home" (title kept, OpenSpec cannot rename a
   scenario under MODIFIED): both parametrizations execute with rows (`mia`, `mia`, 150) and (`max`, `max`, 300); the
   test is renamed `test_each_spelling_of_a_column_is_read_through_the_source_anchor`. (user)
3. **arc42 wording** for `architecture/semantics.arc42.md`. (user, approved wording)
   - Axiom 3, new sub-item after 3.3, before Axiom 3's closing `[enforced: …]` lines:
     "   - **3.4 Path identity.** Join paths between the same two datasets whose key equalities, substituted hop by hop, select the same rows are one path (`a.c ≡ a.b.c` when `b → c` joins on a column that `a → b` equates with `a`'s). [enforced: test:tests/test_dev2618_path_identity.py]"
   - Principle 1, from: "Each dataset reading the reference — the population; an aggregation's source anchor (Axiom 2.6), for its source; its home, for its grain and filters — reaches the anchor over declared relationships, an inherited one counting only beside a declared one between the same two datasets: by its sole Ossie path (Ossie precedence, Principle 4), else its only to-one path, else its only route, else the reference is refused as ambiguous."
     to: "Each dataset reading the reference — the population; an aggregation's source anchor (Axiom 2.6), for its source, grain and filters, its home reaching them back along the source's path (`a.b.a ≡ a`) — reaches the anchor over declared relationships, an inherited one counting only beside a declared one between the same two datasets: by its sole Ossie path (Ossie precedence, Principle 4), else its only to-one path, else its only route, else the reference is refused as ambiguous. Paths are counted up to path identity (Axiom 3.4), each taken by its shortest member, two equally short members leaving it ambiguous; a written route is taken as written."
     and Principle 1's tag list gains `[enforced: test:tests/test_dev2618_source_anchor_reads.py]`.
4. **The meaning change is announced.** A response-only informational notice, never a `FutureWarning`, marked for
   removal in 3.0, names the aggregation's reference, the path taken and the path taken before. Option B (no notice,
   old reading treated as a bug) was rejected: the old reading was what the spec said. (user)
5. **The notice covers both former readings**: the home's own route (decision 4) and, for a reference anchored at the
   source anchor, the former full back-read without partial-prefix cancellation (verified at `5b9a4ca38`: population
   `orders`, dimension `orders.lineitem.supplier.name`, `count_distinct(orders.lineitem.part.brand)` gives 25/25/25
   today, 24/25/23 over the same line). The old readings are computed beside the new one only for the comparison,
   until 3.0. (user)
6. **The source anchor reads, not the population.** Reading "through the root" would make an aggregate's value depend
   on the population (Axiom 6) and reroute Ossie metrics, whose frame is their own home (Principle 4). The issue's
   "back through the root" is the case where the source is spelled from the population, which then is the source
   anchor. (default)
7. **Equally short members of a class stay ambiguous**, following the closest-dataset ruling (ties refused) and
   DEV-2219 (named parallel edges on the same keys stay parallel). (default)
8. **A non-population source anchor's ambiguity names the source spelled from the population** over each of the
   population's path classes to that anchor; every named spelling is checked to bind from the population. A dimension
   spelling anchored at the source anchor would change the population's own reading, so it is never suggested.
   (default)
9. **Ossie-valid input is unchanged**: a sole Ossie path is one class, an Ossie metric's source anchor is its home,
   and the strict binder keeps its own path walk. The existing Ossie gate suite is the Principle 4 check. (default)
10. **Row terms do not carry intermediate presence.** A route's identity is the target rows its key equalities
    select; the shortest member is the one taken, and a written route keeps its intermediate (decision 1). Codex
    proposed match-presence predicates in the term — rejected: it would make `lineitem.part` and
    `lineitem.partsupp.part` differ, defeating the issue. NULL keys select nothing on either path.
    rejected (codex)
11. **Derived key fields compare by field identity.** A term binds (row term, field name); a derived field is a
    function of its dataset's row (Axiom 1), so the same row and field give the same value. Codex's call for
    semantic expression equivalence is rejected; a derived-key test is folded in. rejected (codex), test folded
12. **Cancellation is over oriented relationships**: the home's path from the source anchor and the source anchor's
    route to the reference cancel their longest common prefix of relationships, each compared with its traversal
    orientation (never token strings): source `A → B → C`, route `A → B → D` reads `C → B → D`. A shared relationship cancels only while its reverse is provably to-one, so no source-anchor row is dropped: a `regions` home reading the filter `orders.billing_customer.tier` keeps `regions ← customers ← orders → customers`; a reference whose path passes through the home reads the home row. (codex; amended in pr-implement: tests/test_dev1853_pushdown.py)
13. **The frame read inherits Axiom 3.3 from the normal joins**; a differential test pins the short spelling against
    the root-anchored one with a dataset filter on the frame-side intermediate. (codex)
14. **No restriction of path identity to to-one chains.** Classes form within each tier of the cascade (Ossie, to-one,
    any), so a to-one class holds only to-one members and wins first; among fanning routes association counts distinct
    home rows (Axiom 8), so multiplicity cannot change a value. A two-fanning-routes test is folded in.
    rejected (codex), test folded
15. **A hop with no key equality is opaque**: a list child's lateral hop, a product hop and a spine hop are identified
    by the row term they leave from and their own relationship, so routes through them merge only when they reach
    the same rows before them and take the same hop. Stage and inherited edges use their key pairs; unaddressable
    edges are never routed. (codex; amended in pr-review: a prefix-dependent term made the bounded search unsound)
16. **Bounded class search.** The search stops at the cap of distinct classes; a state (dataset, row term, visited set,
    length) is pruned when a state with the same dataset and term, a visited subset and no greater length exists, an
    equal-length prune marking the class tied. A fast test bounds the routes expanded. (codex)
17. **Determination, source frames and closest-dataset choices use the same class relation**; hop distance is never
    consulted (closest = determination order). (codex)
18. **The notice is collected at the response boundary**, keyed by (aggregation, reference), only for fresh queries
    naming a population; repeated planning reads announce once. (codex)
19. **Extra tests**: a time dimension still reaches the spine over the home's nearest axis. Second-order aggregations
    and joined relations stay covered by their existing suites. (codex)
20. **No new Ossie corpus test**: the vendored-corpus gate (`tests/test_ossie_gate_*`,
    `tests/test_dev2217_ossie_precedence.py`) runs in the local scope as the Principle 4 check.
    rejected (codex)
21. **Existing tests aligned in pr-implement** (each approved per test):
    `tests/test_dev2277_routing.py::TestInheritedRelationships._detour` joins the detour's `qb → customers` on `qb.id`
    so it reaches another customer and stays a second path; `tests/test_dev2388_own_anchor.py::
    test_two_spellings_in_one_expression_are_each_read_through_the_source_anchor` executes with (`maxmax`, 300),
    (`miamia`, 150); `tests/test_dev1836_reverse_hop_reroot.py::TestSiblingFilterBindsTheHostInstance` reads both
    `party.code` and `policy.party.code` as POL-1 → 300; `tests/test_sql_generator.py::TestCrossModelRerootedSubquery::
    test_rerooted_cte_includes_reachable_and_sibling_filters` asserts the producer CTE for both spellings of
    `agreement_party_role`. (user)

## Approach

- `slayer/core/relationship_search.py`: a pure row-term builder over `OrientedRelationship.column_pairs`, routes
  grouped into classes in `routes` / `count_routes` (each class reporting its shortest member and whether it is
  tied), the bounded search of decision 16. Callers (`dimension_routing.resolve_route`, `anchors._determines`,
  `to_one_route`, `source_frame`, `explicit_spellings`, inference's linkage and candidates) consume classes.
- `slayer/engine/population/home_reading.py`: `_read_leaf` reads every non-spine reference through the frame
  (`home_frame`): the frame's `anchor_route` to the anchor, then composition with the reverse of the home's path,
  cancelling the oriented common prefix (decision 12); `_read_from_frame` becomes that general case; `_product_anchor`
  reads through the frame too. The former readings for the notice are computed alongside (decision 5).
- `slayer/engine/population/anchors.py`: an ambiguity met by a non-population reader names the source spelled from the
  population (decision 8), each candidate checked by the same anchor resolution from the population.
- The notice is a structured response warning collected once per (aggregation, reference) where `home_reach` results
  are gathered (`slayer/engine/compile/stages.py`, `row_supply.py`).
- `architecture/semantics.arc42.md` edits verbatim per decision 3.

## Risks / Trade-offs

- [Class search cost on large cyclic graphs] → bounded search and early exit at the cap (decision 16); the fast
  expansion-count test catches regressions.
- [Path identity can turn a previously distinct candidate into a determining one, changing a closest-dataset choice
  for a query that runs today] → any existing test whose value changes is a plan contradiction: pr-implement stops
  and asks (tasks.md 6.2).
- [The shortest member may cross a filtered or missing intermediate that a longer member avoids] → accepted by the
  issue ("the shortest one is used"); written routes stay as written for authors who need a particular intermediate.
- [Legacy comparison code until 3.0] → isolated beside the notice and marked by the removal tripwire.
