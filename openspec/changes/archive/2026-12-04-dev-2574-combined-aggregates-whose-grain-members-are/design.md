## Context

Every position that needs the dimension anchor reads it through `items_anchor`
(`slayer/engine/population/inference.py`): an inferred stage's rows (`_inferred_rows`, `stage_branches`) and a
second-order aggregation's operand rows (`SupplyTyping.anchor` in `slayer/engine/compile/row_supply.py`). Today a
`DimensionAnchor` is a tuple of dataset names (several for a product) or an error; `StageAnchor`, `CellsSpec` and
`RowSupply` read every multi-dataset anchor as a product. A named population works for the motivating query only
because it never reads the anchor; a re-aggregation's operand reads it whatever the population (Axiom 2.9).

Principles that bind the change: `architecture/semantics.arc42.md` Axioms 2.4, 2.9, 3, 3.1, 3.3, 6, 8, 10,
12.2–12.5, 14, 15, Laws 3, 5, 7, 8, 11, Principles 1 and 4 (Ossie raises `E_NO_ANCHOR` here, so the linkage only
gives meaning to input that was refused); `architecture/python.engine.arc42.md` P3, P6, P8, P9;
`architecture/system.arc42.md` P4, P5, P6. The spec home is the existing cross-cutting `queries` group.

## Goals / Non-Goals

**Goals:**
- One definition of the linkage, in the anchor representation, consumed by every position — no per-position patch.
- Root-independent cells, so the dataset the cells are planned from never shows in the result.

**Non-Goals:**
- Raw-row mode (Axiom 12.5) and the `to_many_handling` modes are unchanged.
- The product symbol `×` stays; only a linkage gets the ASCII ` join ` display.
- A linkage is never pinned at save, and a saved stage whose relationships change between save and run is re-inferred
  like an unpinned product stage — no new versioning.
- The Jaffle Shop demo is checked on DuckDB only, against its SQL oracle on the shared demo, not against the literal
  1-year numbers of the tracker issue.
- `first` / `last` and windows over a linkage are covered by the existing operand path and its tests, not by new
  linkage-specific tests.

## Decisions

**Symptom → structural cause.** The symptom is position-dependent legality; the cause is Axiom 12.2 leaving `A`
undefined for a connected group no dataset determines, read through one function by every position. The fix defines
`A` once, as a typed linkage part of the anchor. (default)

**1. Cells are the linked combinations, an inner join.** Options: linked combinations only (inner) / every member
value kept, NULL-padded (full outer over the path). Taken: inner — root-independent, the tracker oracle's
`JOIN … SELECT DISTINCT`, Ossie's Layer-2 relational reading (compliance B8a's spine is `SELECT DISTINCT` over an
inner-joined relation), and lowered as the existing association chain with INNER hops. A member value nothing links is
not a cell, as today's anchor drops member values its carrier rows never reach. (user)

**2. No single-root reading.** A null-extended read from one chosen dataset was rejected: on the demo `items` and
`supplies` tie on every ranking (fanning hops, total hops, members determined) and give different NULL cells, so no
canonical root exists. (default)

**3. Reporting.** Options: every path dataset joined / only the member datasets / `null`. Taken: the path's
datasets, sorted, joined by ASCII ` join `; a product keeps `×` and parenthesizes a linkage factor; `row_sources` lists
the path's datasets. The display is only reported — never stored nor parsed — and the intermediate datasets' filters
and matches decide which cells exist. Changing `×` to ASCII was ruled out of scope: it would break every existing
product and spine report. (user)

**4. Axiom 12.2 wording (user, approved wording):** "a connected group no dataset determines is its **linkage**, the
combinations of its members' values that rows along the join path between them link (`a ⋈ b`, an inner join);
dimension groups no join path connects take the product of their anchors (Axiom 3.1); with no dimensions `A` is the
**unit**, one row. Tied minimal candidates, or members linked by more than one join path, leave `A` undefined."

**5. Axiom 12.2 enforcement tag (user, approved wording):** `[enforced: test:tests/test_linked_dimension_anchor.py]`,
on its own line after the clause.

**6. Acceptance test shape.** Options: exact values on a hand fixture on both engines plus one demo check against the
oracle on DuckDB / the literal 1-year demo numbers on DuckDB and a SQLite copy. Taken: the former — every behaviour
pinned exactly on both engines, fast, and the demo still tied to the oracle; the literal 623,410.07 / 512,226 are not
asserted and the demo is not run on SQLite (approved simplification). (user)

**7. `recommend_population`.** Options: no root plus a warning naming the linkage / no root only / a dataset on the
path. Taken: no root plus the warning (approved extension); the "cannot disagree" clause narrows to single-dataset
anchors; the warning is advisory and never offers a path dataset as a root. (user)

**8. Representation.** A typed `LinkageAnchor` part — its reader dataset, its path datasets, its route occurrences
with their canonical aliases — beside the plain dataset part, carried by `DimensionAnchor`, `StageAnchor`,
`CellsSpec` and `RowSupply`. Every consumer (supply rule, row plan, metric-less rows, spine framing, display,
`row_sources`) handles it explicitly; none reads it as a product. (codex)

**9. Lowering.** The cells are one SELECT from the reader joining each path edge occurrence INNER under its own
canonical alias (a dataset reached along two named relationships keeps two aliases), grouped by the full member tuple
before any aggregate attaches; built as sqlglot AST (system P4). The reader is the first member anchor in sorted
order; the result does not depend on it. (codex, default)

**10. Linking path.** Each ordered pair of member anchors is routed by Principle 1 (sole Ossie path, else only to-one
path, else only route); each pair's two routes MUST be each other's reverse and their union MUST be one acyclic set of
relationship occurrences; otherwise the new `PopulationErrorReason.AMBIGUOUS_LINKAGE` lists every alternative and
advises spelling a member along the intended route or naming a `population`. An explicit route fixes only its own
member's path from its anchor; a revisiting route follows the existing revisit refusal. Reader-independent by
construction. (codex, default)

**11. The ambiguity error is a new reason.** `NO_VIABLE_CANDIDATE`'s advice to name a population misleads for a
re-aggregation. (default)

**12. NULLs.** A NULL join key on a path edge links nothing; a NULL member value on a linked chain is a tuple value;
such tuples dedupe to one cell; aggregates attach to the cells NULL-safely. (codex)

**13. Filters.** A model filter or RLS on any path dataset restricts the linkage (Axiom 3.3); a field-typed query
filter restricts its cells by association (Axiom 14); a measure-typed filter only masks result cells. (codex)

**14. Modes.** Unchanged: `to_many_handling` governs aggregates' attribution; a linkage itself never raises the error
mode's refusal — a metric-less population read by association already runs in error mode (probed on the demo).
(codex, default)

**15. Products.** A linkage is one relation-valued factor, crossed with the other factors only after its own cells
are formed. (codex)

**16. Spine.** A linkage is a relation, not a dataset, and has no axis: each of its cells is paired with every bucket
in range, by the spine's existing rule for a dataset with no route to an axis. Witnessing through the reader's axis was
rejected as reader-dependent. (default)

**17. Raw rows.** Never link (Axiom 12.5). (default)

**18. Ambiguity-blocked candidates.** A candidate blocked only by an ambiguous route still refuses with
`AMBIGUOUS_PATH`; linking instead would silently replace a determination the author can get by naming the route.
(default)

**19. Save pinning.** Only a single-dataset anchor is pinned; a unit, product, linkage or undefined anchor stays
unpinned and is re-inferred at every run, as the code already does for products. (default)

**20. Row-level combinations.** A linkage defines cells; a row-level combination of fields still needs one home
(Axiom 2.2), and only aggregate constituents are read over the linkage. (user)

**Codex review.** Findings 1–12, 14 and 15 folded as the decisions above and the scenarios/tests listed in
`tasks.md`. Rejected (codex): #13 — the reporting requirement is already MODIFIED by this change, and the existing
surface-parity test is extended with a linkage case rather than a separate matrix. Not added: a relationship change
between save and run (#12) — existing unpinned behaviour, out of scope; lowering-soundness and first/last/window tests
(#8, #15) — no new emission trick, same operand path.

## Risks / Trade-offs

- [Linkage cells over long fanning paths can be large] → they are exactly the distinct linked tuples the author asked
  for; the planner groups once, before any aggregate attaches.
- [Inner semantics drops member values nothing links, unlike a determining anchor's NULL-extended rows] → documented
  in the Population docs; naming a `population` keeps the old null-extended reading.
- [Route-uniqueness checks enumerate routes between every member pair] → bounded by the existing route enumeration
  caps; groups are small (a query's dimensions).
