## Context

- Ossie Layer 2: `tests/fixtures/ossie_corpus/core-spec/relational_semantics.md`, vendored at `c2980498`; upstream
  `main` (checked 2026-12-03) replaced `TO MEASURE` with `METRIC(expr) AS name` and added `compliance/query/e01…` and
  `join_without_measures.ost`. §7.6, §8 and §9 and `b01`–`b20` are unchanged.
- Umbrella DEV-2500, ruling 1: a joined relation is a concept of the IR, not a second planner; `SlayerQuery` stays the
  one IR. Owner comments on DEV-2501 (2026-12-03) add the correlated-subquery decorrelation deferred from DEV-2502 and
  Appendix A.3.
- Today: `SlayerQuery.population` is a name (`slayer/core/query.py` ~1477, ~1515); joins are declared `LEFT`/`INNER`
  edges reached by dotted paths (`JoinType`, `slayer/core/enums.py` ~369); a self-relationship cannot be traversed
  (`slayer/core/relationship_walker.py` ~489, ~649); `slayer/lang/lower.py` refuses `JoinedTable` (~135).
- Association (`AssociationProducerKernel`, `slayer/ir/planned.py` ~465; rendered at `slayer/sql/generator.py`
  ~3539-3600) already de-duplicates to entity keys then aggregates, §9's shape — but it is built from one root
  dataset and its relationship paths, and drops rows with a NULL entity-key component (~3569-3576). Keyless entity
  keys are a `ROW_NUMBER()` rendered per read of a relation (~6190-6230, ~6366-6372).
- DEV-1768 lowers a row-limited or windowed subquery to a raw-row stage and re-defines each measure over the stage's
  columns (`slayer/lang/lower.py` ~506-587), refusing a measure whose metric reads another dataset.

Principles that bind this change: system §3 4 (AST), 5 (async), 6 (Pydantic), 7 (row-level security fails closed),
8 (one reader of Mode B: `on` strings and statements parsed only by `core.syntax`), 11 (fail at save time); semantics
Axioms 4, 8, 12, 14, 16 and Principles 1 and 2.3 (an `on` is Mode B; queries carry no Mode A); `python.sql` 2 (join
emulation only in `dialects/`), 10 (one composition primitive), 11 (each relation emitted once per statement), 12
(attach is cardinality-neutral), 13 (one relation door); `python.engine` 3 (resolution once) and 5 (stages through
schemas); `python.core` 8 (input refuses unknown keys).

Spec attachment: the new capability `queries/joined-relations` sits in the cross-cutting `queries` group; the `lang`
and `queries` deltas need no `index.yaml` change.

## Goals / Non-Goals

**Goals:**
- `SlayerQuery` expresses every Layer 2 join; SLayer SQL lowers every `FROM … JOIN …` onto it.
- Every `b*` case, `e01`, `join_without_measures`, Appendix A.2–A.7 pass on SQLite and DuckDB under both
  conformances, and on every other Tier-1 database or as a listed typed refusal.
- `METRIC` is the measure-definition spelling; correlated subqueries of any correlation run.

**Non-Goals:**
- The SQL API and Flight translators (DEV-2103); the printer and round trip (DEV-2503).
- Relational completeness beyond decorrelation: grouping sets, set operators, `a09`, `a11`, `a12`, `a14` (DEV-2502).
- Joins along declared relationships keep their current semantics; a self-relationship stays untraversable.

## Structure

- **`core.query`**: `JoinedRelation` (operand `dataset` or nested `relation`, `alias`, `joins`) and `RelationJoin`
  (`type`, `on` | `using` | `natural`), Pydantic, validated at construction; `population: str | JoinedRelation | None`.
  An object with `alias`, or with `joins` entries that all carry `type`, classifies as a joined relation, before the
  legacy root-extension conversion.
- **`core.syntax`**: `NATURAL`, `USING (…)`, parenthesised joins, `METRIC(…)` select items; `TO MEASURE` still read.
- **`engine` binding**: an alias-qualified reference anchors at the joined relation, its first hop the alias
  (Principle 1); each alias is a to-one hop on its operand's identity; metrics through an alias home on the operand.
- **`ir` / planner**: a planned joined relation — the operands emitted through the one relation door, joined by the
  declared types and predicates, carrying each alias's identity columns and a non-NULL presence marker. Alias
  measures compile as producers over that relation's filtered rows: group by (grain, alias identity) on rows whose
  marker is present, pick each input once, aggregate — never by joining an operand's dataset again.
- **Stages**: a raw-row stage's `StageSchema` carries, per carried measure, its source identity columns and presence
  marker; a reading query reaches the carried metric through an inherited identity edge.
- **`lang`**: lowers the `FROM` tree onto `JoinedRelation`; subquery and CTE operands to stages; `METRIC` and
  `TO MEASURE` to the measure object; decorrelates the correlated forms DEV-2502 refuses.
- **`sql/dialects`**: join types and non-equality predicates per dialect; `FULL JOIN` emulation; ClickHouse NULL
  padding.

## Decisions

1. **DEV-2501 targets today's upstream `main`**: `METRIC()`, `NATURAL` and `USING`, `e01` and `join_without_measures`
   are in scope; `compliance/query/` and the Layer 2 spec are re-vendored here. Options: upstream `main` / the pin
   `c2980498`, a new issue for the rest. (user)
2. **A plain aggregate over a joined relation's fields is homed on the joined relation; a metric through an alias is
   homed on its operand.** The joined relation is a dataset whose rows are the join, as a raw-row stage is. (default)
3. **`TO MEASURE` is deprecated under `slayer`** (a warning naming `METRIC`, removed in 3.0) **and refused under
   `ossie-l2`.** Options: deprecated / a permanent synonym under `slayer`. Removal outright would break v2.2.0. (user)
4. **The joined relation is a structured object in `population`.** It is self-describing in the published JSON
   schema and validated per key at construction. (default)
5. **Semantics Axiom 16**, after Axiom 15: "16. **Joined relations**: a population may be a **joined relation** `J`:
   aliased datasets and stages under any SQL join and field predicate, its rows SQL's rows. `J` is a dataset (Axiom 4
   counts its rows). Each alias `a` is a to-one hop `J.a` on its operand's row identity (primary key, else a per-query
   row number), absent where `a` is null-padded; `a`'s rows are those `J` reaches, so a measure through `a`
   associates over `J`'s filtered rows (Axiom 8). [enforced: test:tests/test_dev2501_joined_relations.py]"
   (user, approved wording)
6. **Semantics Principle 1**, a sentence after "the rest is an explicit route.": "When the population is a joined
   relation (Axiom 16), a first segment naming one of its aliases takes precedence over both: the reference is
   anchored at the joined relation, and the alias is its first hop." plus the tag
   `[enforced: test:tests/test_dev2501_joined_relations.py]`. (user, approved wording)
7. **Correlated subqueries whose correlation is not an equality to an outer column are decorrelated onto a joined
   relation** — a stage of the distinct outer correlation tuples `LEFT JOIN` the inner relation on the predicate,
   grouped by the tuple, read by the outer query through outer `LEFT JOIN` stage on null-safe tuple equality — and
   DEV-2502's refusal is lifted; DEV-2502 is merged first. (user, DEV-2501 comment 2026-12-03)
8. **Row identity**: the `primary_key` tuple compared null-safely, plus a per-alias presence marker; a keyless operand
   numbered once per statement. (default)
9. **Raw-row stages carry their population's measures with row identity**, replacing DEV-1768's re-definition over
   stage columns and lifting its refusal of a row-limited subquery whose metric reads another dataset. One mechanism
   for measures through subqueries and through joins. (default; structural)
10. **An operand is a stored dataset or a sibling stage**; a SQL subquery operand reaches the IR as a stage, as
    stages are how a query names a sub-query everywhere else. (default)
11. **`FULL JOIN` emulation lives in `dialects/`** (LEFT JOIN `UNION ALL` the right side's rows no left row matches,
    by `NOT EXISTS` on the predicate); a construct impossible on a database is a typed refusal listed on the
    compliance page. (default, per the issue)
12. **The re-vendor** is the full `--vendor` when DEV-2463 has landed on `main`, else path-scoped to
    `compliance/query/` and `core-spec/relational_semantics.md`, the provenance recording the upstream commit of those
    paths. (default)
13. **A joined population is exposed on every surface that takes a query** (Python, REST, MCP), documented for
    agents with the two counting rules. (default)
14. **Appendix A.3 is in scope**: it passes with exact rows on every Tier-1 database, and its expected-failure
    declaration is removed. (user, DEV-2501 comment 2026-12-03)
15. **`USING` and `NATURAL` are equalities on same-named fields**; natively the columns stay alias-qualified; in SQL a
    key merges as SQL merges it (`COALESCE` under `FULL`). (default)
16. **The legacy root-extension conversion recognises a joined relation first** by `alias`, or by a `joins` list whose
    entries all carry `type` (empty included); a legacy extension's `joins`, the pre-2.0 spelling of `relationships`,
    holds relationships, which carry no `type`. (user)
17. **Under `slayer`, upstream's expander-limit error `SELECT emp.sum_sal FROM … LEFT JOIN …` returns the top-level
    measure reading**; under `ossie-l2` it is refused as upstream expects. Follows DEV-1768 decision 2. (default)

Codex review of the plan (2026-12-03), six findings:

18. Association keeps or drops a row by the presence marker, never by a NULL key component; tests for a composite
    key holding NULL under each outer join. (codex, finding 1)
19. A measure through an alias reads its inputs and identity from the joined relation's own rows, never by joining
    its operand's dataset again, so each operand is read and numbered once per statement; tests for a keyless operand
    under a self-join and a `FULL` join. (codex, finding 2)
20. The planned IR gains a joined-population relation; the alias-measure producer reads presence, identity and the
    filtered rows from it; tests for many-to-many, self- and outer joins. (codex, finding 3)
21. A raw-row stage's `StageSchema` carries each carried measure's identity columns and presence marker, read
    through an inherited identity edge; tests through several nested stages and joins. (codex, finding 4)
22. rejected (codex, finding 5): "a plain aggregate homed on the joined relation breaks Axiom 2.9". `sum(m.sal)` is
    homed on `J` because Principle 1 anchors it there and Axiom 2.4 homes an aggregation on its anchor, not because
    `J` is the population; Axiom 16 defines an alias's rows as Axiom 3.3 defines a filtered dataset's.
23. Decorrelation covers exactly the subquery forms DEV-2502 lowers for equality correlation, with its cardinality
    rule; the correlation tuple holds every outer reference, the select list's included; a NULL in the tuple matches
    nothing; tests for a NULL outer value, no match, `OR`, an outer expression, a select-list outer reference, and
    scalar, `EXISTS` and `IN`. (codex, finding 6, narrowed)
24. The forms DEV-2502's refusal site refuses beyond decision 23 — `NOT`, an outer reference in
    `GROUP BY`/`HAVING`/`ORDER BY`, a reference more than one level out, a row-valued `IN`/`NOT IN` outside a
    non-negated top-level conjunct — are decorrelated too, and the site is lifted whole. (user)
25. **A measure a restricted stage carries counts only the rows associated with the stage's rows** (semantics Axiom 14):
    a carried metric homed on another dataset counts only the rows the stage's rows reach, with or without dimensions; a
    home the stage reaches on none of its own paths stays unnarrowed (`queries/multi-stage`). Options: a restricted stage
    restricts reached homes / carried metrics homed on the stage's rows. (user)
26. **A `SELECT` without `FROM` is a one-row relation** (`lang/statements`), lowered to a stage of its constant items
    over the unit; `join_without_measures` reads one as a join operand and inside a scalar subquery, and no other
    change lowers it. Options: lower it here / narrow those cases. (user)

## Risks / Trade-offs

- **DEV-2502 and this change both modify `lang/statements` › A form lowered by a later change is refused by name and
  `lang/compliance-cases` › Every query case runs** → after merging DEV-2502, re-base those two MODIFIED blocks on its
  archived text (only this change's edits applied) and present the exact diff for approval.
- **DEV-2502's correlated-subquery refusal requirement is not on `main` yet** → after merging DEV-2502, the delta
  that lifts it (a MODIFIED or REMOVED of that requirement) is presented for approval; `lang/query-results` › A
  correlated subquery of any correlation is evaluated is the behaviour it must end at.
- **A CTE read twice may be evaluated twice** (Postgres and DuckDB may inline it) → identity never depends on reading
  a numbered relation twice (decision 19).
- **Database gaps**: MySQL has no `FULL JOIN`; BigQuery refuses a `FULL JOIN` without an equality; ClickHouse pads
  outer joins with default values unless `join_use_nulls` is set and limits non-equality `ON`; older SQLite lacks
  `RIGHT`/`FULL` (3.39+) → emulation and settings per dialect, probed per database before the compliance page lists
  any refusal.
- **`NOT EXISTS` emulation needs correlated subqueries**, gated on some dialects (`correlated_subqueries_gated`) →
  an anti-join through the presence marker where the dialect gates them.
- **Agents may expect "never double counts" from a plain aggregate over a join** → the help memory and
  `docs/concepts/queries.md` state the two counting rules beside a worked self-join.
- **The `TO MEASURE` deprecation** touches every test and doc using it → tests move to `METRIC` except those pinning
  the deprecation; the appendix harness's `_REGION_METRICS` moves to `METRIC` (an existing test aligned with the plan,
  approval asked in the tests stage).
