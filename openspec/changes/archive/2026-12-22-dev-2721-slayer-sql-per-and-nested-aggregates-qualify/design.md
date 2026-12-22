## Context

See proposal.md (Why). SLayer SQL is parsed by `core.syntax` (system §3.8, one Mode B reader) and converted by
`slayer.lang` to a `SlayerQuery` (system §3.13, one SQL front end); `to_slayer_sql` prints a native query back. Native
already has nested aggregation, `partition_by=`, query and measure windows, list children (Axiom 3.2), relationship
paths and joined populations (Axiom 16, operands: stored datasets and sibling stages). DEV-2722, in planning, adds the
native `partition_by=plus(…)` / `except(…)` (relative to the context grain: the nearest enclosing aggregation's grain,
skipping an ungrained `first`/`last` over an aggregate, else the query's dimensions) and `fill(k, V)` inside an inner
partition key (V's distinct non-NULL values; a spine bucket fills within the spine bounds; never adds query rows).
Probes on this branch's base (DuckDB, scott): a select-list `RANK()` over aggregates with `HAVING` ranks every group
before `HAVING` masks; under `ROLLUP` it ranks within each set; native filters reading a window already apply after it
(row-level after the other field filters, measure windows as measure filters); `to_slayer_sql` of any joined
population fails with a raw `ValidationError` (`slayer/lang/printer.py`, `_query`).

## Goals / Non-Goals

**Goals:** every form of the delta specs; no change to a Layer 2 query's meaning; every new form refused under
`ossie`; the round trip over joined populations.

**Non-Goals:** dataset table arguments (DEV-2737); `ORDER BY … WITH FILL`; `UNNEST … WITH ORDINALITY`, multi-argument
`UNNEST`, `UNNEST` of a literal (read, refused as not supported yet); comma joins; `MAX_BY` / `MIN_BY`; lateral
`RIGHT` / `FULL` joins; printing native nested aggregates as `PER` (the printer keeps native text).

## Decisions

1. **Table arguments split out** into DEV-2737, its own worktree. (user)
2. **`UNNEST` reads SQL's rows as a joined-relation operand**, not a rename onto the native list child, which would
   change standard SQL's `COUNT(*)`, repeats and empty lists. (user)
3. **A list's `UNNEST` reads Axiom 3.2's child**: NULL elements are no rows, repeats are; the brief says "as
   `tags.value` does natively". (user)
4. **No Axiom 16 edit**: a list child and a relationship's target are datasets; only the native operand form grows.
   (user)
5. **One native `unnest` join operand** (`{"unnest": "<alias>.<path>", "alias", "column"}`) for lists and
   relationship paths, joined on the path's own key condition, `on` adding a predicate; printed back as `UNNEST`.
   Spelling a relationship `UNNEST` as `JOIN <dataset> ON <key>` would print back as something else. (default)
6. **Windows over aggregates read the statement's final groups**, select list and `ORDER BY` included — the HAVING
   bug and, after Codex, the grouping-set bug, one structural cause. When an aggregated statement's rows are not one
   native query's cells (it has `HAVING`, or several grouping sets) and it holds a window over aggregates or
   `QUALIFY`, the grouped statement with its `HAVING` (the `UNION ALL` of its sets) becomes a stage, and the windows,
   `QUALIFY`, `DISTINCT`, `ORDER BY` and limits run over that stage. `HAVING`'s own conjuncts, a window among them,
   stay one filter over every group (today's meaning of `HAVING rank(…) <= n`). (user; codex for grouping sets)
7. **DEV-2572 folded in**: an aggregate over a dataset metric reads as native re-aggregation in every position; its
   harvest family leaves the printer exemptions. (user)
8. **`WITH FILL` and `PARTITION BY EXCLUDING` in scope**, lowering to DEV-2722's `fill` / `except`; `PER` lowers to
   `plus(…)`, not to keys expanded at parse time, so a nested `PER` and a `PER` in a `METRIC` adapt to their context.
   (user, via the DEV-2722 session and the issue body)
9. **Stacks on DEV-2722's branch**; DEV-2721 is blocked by DEV-2722 in Linear. (default, stack-tip precedent)
10. **Nested aggregates under `ossie`** are refused as extensions (`OssieL2RefusalError`), not as "not supported
    yet". (default)
11. **An explicit `partition_by=` inside a `PER` keeps its absolute grain.** (default)
12. **`WITH FILL` without `FROM`**: a spine bucket (`date_trunc(u, time_spine.timestamp)`) is the native spine member,
    filled within the statement's bounds on `time_spine.timestamp`; a field reference, or a time bucket of one, fills
    from that field's own values; any other key is refused. (user: the spine bucket read literally, not a dataset
    field's bucket translated onto the spine)
13. **`QUALIFY` follows SQL's clause order**; it reads names as `HAVING` does (a column before a select alias, no
    ordinals); an implicit alias or relation alias `qualify` must be quoted. (default; codex for the name rules)
14. **An element column with no column alias is named by the operand alias** (Postgres). (default)
15. **The native `unnest` operand touches every joined-population path**: `RelationJoin` validation,
    `check_joined_population` and save-time checks, path resolution and planning in `slayer/engine/joined.py`, SQL
    generation (a lateral list expansion per dialect, a relationship hop as a join on its key), storage round trip,
    and dialect capability (lists only where lists run). (codex)
16. **`PER` under grouping sets** needs no extra rule: each set lowers to its own native query, so `plus(…)` resolves
    against that set's grain. (codex)
17. **`WITH FILL FROM (<query>)`**: the subquery lowers to a stage whose one column is `V`; `fill` takes its
    distinct non-NULL values after the subquery's own `WHERE`, `ORDER BY` and limit; no rows fill nothing; a
    correlated or two-column subquery is refused. (codex)
18. **Printer**: a joined population prints as its `FROM`; a filter reading a window prints in `QUALIFY`; when a
    query holds a window over aggregates, its aggregate filters print in `QUALIFY` too, so they read back as the
    native filters they are rather than as a `HAVING` that §6 would stage. (codex; default for the second half)
19. **Nested-aggregate coverage**: `AVG(AGG(…))`, `SUM(metric)`, `METRIC(…)` over nested aggregates, aggregates over
    measures carried through CTEs, in every position. (codex)
20. **Non-goals as listed.** (default)

## Risks / Trade-offs

- [DEV-2722 changes its forms or semantics before it lands] → its session messages this one; the `PER` /
  `EXCLUDING` / `WITH FILL` lowering is one place in `slayer.lang`; tasks 1.1 and 1.2 re-check its final spelling.
- [The §6 stage changes the generated SQL of statements that run today] → only statements holding a window over
  aggregates with `HAVING` or several grouping sets restage, and their results change only to SQL's meaning, which
  is also Layer 2's (system §3.13); the round-trip harvest and the full suite catch any other restaging.
- [`QUALIFY` becomes a clause word] → an implicit alias `qualify` now needs quotes; a field named `qualify` still
  reads (spec scenario).
- [Lateral list expansion differs per database] → it reuses the list-children emission (`queries/list-children` ›
  Element access is emitted inside the parent's own rows); Tier-1 live tests per database that runs lists.

## Open Questions

None.
