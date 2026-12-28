## Context

See proposal.md › Why. Two mechanisms decide which cells exist: the population (Axiom 12) and the spine (Axiom 15,
`spine × P`). The inner-level fill already crosses a fill set with the other keys' tuples inside a re-aggregation
operand: `slayer/engine/compile/stages.py::_fill_cells` computes the fill set (V re-anchored at its home, `mode=error`,
`V IS NOT NULL`, only filter conjuncts readable at the home or over its to-one hops), and
`slayer/sql/generator.py::_fill_crossed` emits `SELECT DISTINCT <other cols>, <fill value> FROM (union) _tuples CROSS
JOIN _fill0 … UNION DISTINCT (union)`, so real cells survive. As a query dimension, `fill(...)` parses as an
`AggCall(agg="fill")` and is refused in `slayer/engine/binding.py::_bind_agg_call` (`misplaced_fill_error`,
`PartitionKeyError` with `RemedyKind.EVERY_VALUE`). SLayer SQL `GROUP BY k WITH FILL` fails with an untyped syntax
error: `trailing_settings()` reads `WITH` as `WITH ( settings )`.

Applicable principles: semantics Axioms 9 (no refusal of a well-typed term), 11.6 / 12.6 / 15 (edited, below),
13 (a column position takes any row-level expression), 14 (filters), Laws 3, 7–10; system §3 Principles 4 (sqlglot
AST), 8 (one Mode B reader — JSON and SQL bind to one fill key), 10 (one typing), 11 (fail at save time), 13 (one SQL
front end), 17 (errors speak the query's language). The `queries` and `lang` spec groups are cross-cutting already
(`architecture/index.yaml`); no spec-attachment change.

## Goals / Non-Goals

**Goals:**
- A filled dimension is a population factor, built once where the query's rows are built, and the same fill
  extends a transform's domain — no step after aggregation.
- One fill key for every spelling and position (inner level, query dimension, time dimension field, PER, GROUP BY).

**Non-Goals:**
- No `complete` setting and no `fill_value` setting (`coalesce(metric, X)` instead).
- No grid-size guard beyond the query's `limit`, as for the spine.
- No new typing rule for unusual key types: the existing comparability check and typed equality apply.
- Shifted frames are untouched: `time_shift` moves only a filled spine member's range, never a filled dimension.

## Decisions

Decisions log (each entry: decision; options weighed; who took it).

1. **Rows = `R ∪ F₁ × … × Fₙ × π(R)`**, not the issue's literal "fill set × P". Options: literal `F × P` (+ NULL
   cells) vs the union. The literal form drops a fact row whose value is outside `V` (breaks Law 8, home-row
   preservation) and differs from the inner level, which keeps real cells. Taken: the union. (default)
2. **`π` over no other dimensions is the unit, even when `R` is empty** (Law 10; the issue's "P contributes the unit").
   An empty fill set adds no row, so the rows are then `R`. (default; empty-fill-set clarification (codex))
3. **`fill(k)` takes any row-level expression with a home**, in every position, SLayer SQL `WITH FILL` without
   `FROM` included (Axiom 13; #580 asks for computed dimensions). Lifts the `PER (sal * 2 WITH FILL)` refusal.
   Aggregate-valued or homeless keys are refused. Alternative "field or bucket of one only" violates Axiom 13. (default)
4. **`fill(k, V)` beside a named population is allowed** (Axiom 9). (default)
5. **Raw-row mode with a filled dimension is refused** (Axiom 12.5: a fill is a product). (default)
6. **No grid-size guard** beyond `limit`, as for the spine. (default)
7. **No `fill_value` and no `complete` setting**: `coalesce` per metric, as the issue specifies. (user, confirmed after
   discussing the per-metric trade-off)
8. **JSON and SLayer SQL both**, binding to one fill key; `GROUP BY … WITH FILL` works in grouping sets and is refused
   under `ossie`. (user; details (default))
9. **`fill` as a `time_dimensions` field is accepted by parity** (Axiom 13, Axiom 9); over a spine bucket `fill` is the
   identity, as SQL `WITH FILL` without `FROM` already is. (default)
10. **Reporting mirrors the spine**: `fill(…) × … × <R's population>`; `row_sources` adds the fill sets' datasets or
    stages. (default)
11. **The same `k` filled and unfilled is a typed error.** (default)
12. **The fill set takes the inner-level filter rule, spine bounds included.** (default)
13. **Contributor PR #866**: merge its single commit `f4e052030` into this branch (after merging `origin/main`), then
    remove its implementation and rework its tests on top, so #866 shows as merged and the contributor is credited.
    Options: merge-then-rework / an authored test-only commit / a `Co-authored-by` trailer. The merge is the first
    task of the tests stage, because stage detection would otherwise read its test file as this change's tests. (user)
14. **`architecture/semantics.arc42.md` edit** (user, approved wording), applied in the tests stage once
    `tests/test_filled_dimensions.py` exists:
    - 11.6: "`- **11.6 Domain.** A transform evaluates over its operand's **domain**: its inner aggregates' cells at the operand grain (Axiom 6), `A`'s cells when it has none, never the query's rows; over the spine, the domain's non-time tuples × every in-frame bucket; with filled dimensions, the domain's fill (12.6). A cell outside the domain takes NULL (Axiom 10).`"
    - new 12.6, after 12.5's tag line: "`- **12.6 Filled.** A dimension written `fill(k, V)` (Axiom 15) is **filled**. The **fill** of a cell set `R` is `R ∪ F₁ × … × Fₙ × π(R)`: `Fᵢ` the fill sets, `π(R)` `R`'s tuples of the other dimensions, the unit when there are none. A query with filled dimensions has the fill of the rows it has with each `fill(k, V)` read as `k`.`" followed by the line "`  [enforced: test:tests/test_filled_dimensions.py]`"
    - 15: "`... or is written `fill(k, V)` (`fill(k)` ≡ `fill(k, k)`), its fill set `V`'s distinct non-NULL values over the rows the field filters keep; a coarser bucket of its column is derived from it, never crossed, and an inner level's filled cells never add a query row (12.4); a filled dimension's do (12.6). A query with a filled spine member must bound the spine from below too.`"
15. **Pinning**: a saved query pins `R`'s population (`population_inferred: true`) and keeps `fill(...)` in its
    dimensions; the reported `fill(…) × …` string is always computed, never stored. (codex)
16. **The named-population path crosses too**: named populations do not route through the inferred row supply, so
    the fill must be applied where the named population's rows are built; a scenario pins that measures never change
    the named grid. (codex)
17. **SQL grammar boundary**: malformed `WITH` / `FROM` forms get typed errors; scenarios pin each. (codex)
18. **Grouping sets**: a key fills only in the sets holding it; elsewhere it reads the grouping NULL and nothing is
    crossed; `ROLLUP`, `CUBE` with `GROUPING()`, and an empty input are pinned. (codex)
19. **Stages**: a filled stage keeps its grid for the next stage (scenario). (codex)
20. **Law 3**: a fill set reads only `V` and its filters; a transform's `π` is over its own domain, never the query's
    rows or a sibling; a scenario pins sibling independence. (codex)
21. **`to_many_handling: error`**: a fill set never comes by association; a query that runs under `error` returns
    the default's rows; one needing association is still refused. (codex, reworded)
22. **Scenario 12's `E × NULL` row** is `R`'s cell for a customer without orders; probe today's named-population
    behaviour in the tests stage before pinning values. (codex)
23. **Product anchors**: only the fill axis is crossed beside a product of unrelated groups (24-row scenario). (codex)
24. **Filter matrix**: a dataset filter on `V`'s dataset restricts the fill set; a filter on a dataset reached across a
    to-many hop does not (scenario). (codex, partly)
25. **Spine composition**: two filled dimensions with the spine (scenario). (codex) Shifted frames: rejected (codex) —
    a `time_shift` moves a filled spine member's range only, never a filled dimension.
26. **Unusual key types** (lists, casts, zone conversions): rejected (codex) — literals have no home and are already
    refused; other types fall under the existing comparability check and typed equality.
27. **Tier 1 depth**: the shared live-server suite also runs a grouping-set fill and an empty fill source; emission on
    every Tier 1 dialect as for the inner level. (codex, partly)
28. **Seed regions (Codex: scenario 7 unverifiable)**: rejected (codex) — the contributor's `transitions` seed carries
    `region`; the summary Codex saw omitted it.
29. **`WITH FILL FROM <field>` is SQL's `fill(k, V)`** (CodeRabbit: the print of `fill(k, V)` dropped the filters on
    `V`'s dataset). Options: a field spelling / a bare one-field subquery read as `fill(k, V)` / refuse printing a fill
    a filter may restrict / drop JSON's filter rule. Taken: the field spelling — the print round trip is exact, a
    subquery keeps only its own `WHERE`, and each spelling has one meaning in `PER` and `GROUP BY`. (user)

## Risks / Trade-offs

- [The named population, inferred row supply, spine and stage paths each build rows differently] → one helper
  applies the fill to whichever cell set the path produced (`R`), then the scenarios run under every population kind.
- [`π(R)` over an empty `R` with no other dimensions must still be one tuple] → the unit tuple is emitted explicitly,
  never derived from `SELECT DISTINCT` over an empty union.
- [Large grids] → none beyond `limit`; documented as the product of the fill sets.
- [The contributor's commit touches `slayer/core/query.py`, `bind_inputs.py`, `generator.py`, …] → the tests stage
  merges it and removes every hunk of its implementation in a separate commit before any of ours.
