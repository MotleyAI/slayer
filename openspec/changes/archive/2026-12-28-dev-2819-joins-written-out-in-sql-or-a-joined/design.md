## Context

See proposal.md › Why. The symptom is one instance of a structural cause.

- **Cause.** `_host_dataset` (`slayer/engine/joined.py`) copies every alias's fields into the joined relation `J` as
  flat columns, and `_joined_field` (`slayer/engine/binding.py`) resolves `alias.field` to that flat column with an
  empty path. The read never crosses the trusted to-one hop `J.alias`, so an aggregation over it is homed on `J`.
- **It was specified.** DEV-2501's design decision 2, a `(default)`, made it a second counting rule
  (`queries/joined-relations` › A plain aggregate over a joined relation counts its rows; Axiom 16 "`J` is a dataset
  (Axiom 4 counts its rows)"), following Ossie Layer 2 §7 ("Every operator then behaves as in standard SQL").
- **Grounding.** Axioms 2.1, 2.4 and 4 home an aggregation on its path's terminal and count each home row once;
  semantics Principle 1 already makes the alias the reference's first hop; Axiom 7 makes `m.job` attributable to `m`.
  System principle 13 keeps Ossie Layer 2's meaning for a Layer 2 statement, so SQL's `SUM` is not redefined. System
  principle 17 puts the warning's place and fix in the query's language.
- **Same cause, other symptoms** (probed on the scott self-join `emp e JOIN emp m ON e.mgr = m.empno`, DuckDB and
  SQLite, both conformances): `m.sum_sal` by `m.job` carries a false `associated` warning and is refused under
  `"error"`; a measure a subquery defines (`METRIC(SUM(sal))`), read through the join, returns 43650 where 19275 is
  right, because `slayer/lang/bind.py` substitutes its definition at the `AGG` call as the plain `SUM(m.sal)`.
- **A separate small bug** on the same path: `_Joining.staged` (`slayer/lang/lower.py`) mints a name per projected
  field but rewrites a local measure's definition without that name map (its sibling `raw_stage` passes it), so the
  measure is unreadable when the subquery also selects the field it aggregates.

## Goals / Non-Goals

**Goals:**
- One rule for reading `alias.field`, in the binder, from which homes and attributability follow by the existing axioms.
- One predicate "this join may repeat these aliases' rows", read by the warning and by the error-mode refusal.
- A naked SQL aggregate keeps SQL's value; the count-once form has an explicit spelling.

**Non-Goals:**
- A measure homed past an alias (`m.x.sum_sal` through a nested joined stage, `m.emp_to_dept.dept_count`): DEV-2834.
- `AGG(METRIC(<aggregate>))` as a spelling (decision 18).
- A format version on stored queries, or an automatic upgrade of stored query objects (decision 7).
- Warning inside a stored query-backed dataset's readers (decision 22).

## Decisions

1. **A naked `SUM` over a written join keeps SQL's meaning; it is never redefined and never refused by default.**
   Options: count once under `slayer` only / under both conformances / refuse. `lang/conformance` forbids a result that
   differs between conformances, and Ossie §7 and *Measures in SQL* §3.6 ("the traditional SQL way") define the plain
   aggregate as SQL's. (user)
2. **`AGG(<aggregate expression>)` is the count-once spelling.** Ossie §6 anticipates "an anonymous inline measure" as a
   later `AGG` argument; the paper has no inline form. Its meaning is the measure defined on the relations its operand
   reads, equal to the Ossie-valid long form with `METRIC` in a subquery on that relation. (user)
3. **The query object has one rule; a naked SQL aggregate over a join has no one-stage form** and lowers to a raw-row
   stage of the join plus an aggregate over it. (user)
4. **Accept and warn, per aggregate, with its place and its fix.** Options: warn / refuse under both / refuse under
   `slayer` only. (user)
5. **The warning follows the rows through subqueries and CTEs.** Options: follow / only where the aggregate and the join
   share a `SELECT`. (user)
6. **The rule covers every aggregate**, not only `sum`. (user)
7. **A stored query object changes its value in place**, as a bug fix with an upgrade-guide entry giving the two-stage
   form. Options: silent / a notice until 3.0. Stored queries carry no format version, so no automatic upgrade can tell
   an old `sum(m.sal)` from a new one. (user)
8. **Strict mode reuses `to_many_handling: "error"`.** Options: reuse / a new setting / none. (user)
9. **`alias.field` goes over the alias hop in every position** — aggregate source, dimension, filter, order key —
   which removes the false `associated` warning and the error-mode refusal for a metric's own alias. Options: in scope
   / its own issue. (user)
10. **Semantics Axiom 16** becomes: "16. **Joined relations**: a population may be a **joined relation** `J`: aliased
    datasets and stages under any SQL join and field predicate, its rows SQL's rows. `J` is a dataset with no fields of
    its own. Each alias `a` is a to-one hop `J.a` on its operand's row identity (primary key, else a per-query row
    number), absent where `a` is null-padded, and `a.f` is `a`'s field read over it; `a`'s rows are those `J` reaches,
    so an aggregation through `a` associates over `J`'s filtered rows (Axiom 8). An aggregation reading several aliases
    is homed on their **joint rows**, the distinct combinations of their rows `J` reaches; one reading none, on `J`'s
    rows." with its existing tag and a second `[enforced: test:<this change's joined-relations test file>]`.
    (user, approved wording)
11. **A measure homed past an alias is out of scope**: DEV-2834, filed with its own worktree. Options: in scope / its
    own issue. (user)
12. A subquery-defined measure inflated through a join is in scope: it is decision 9's cause. (default)
13. The `_Joining.staged` name map is in scope: a few lines, and the long form of decision 2 is tested against it.
    (default)
14. The warning fires only when the join may repeat the rows the aggregate reads; a warning on a provably harmless
    aggregate is noise. (default)
15. Duplicate-insensitive aggregations and `count(*)` are silent. `count(*)` reads no alias and counts the statement's
    rows in both languages. (default)
16. An aggregation reading several aliases counts their joint rows; refusing it would break a query that runs today.
    A joint row may be null-padded on some of its aliases, never on all. (default)
17. `AGG(<aggregate>)` is accepted under `slayer` only, as every extension is; under `ossie` the warning's fix names
    `METRIC` in a subquery. (default)
18. No `AGG(METRIC(<aggregate>))` spelling. It is the slot Ossie is most likely to standardise, with §8.1's literal
    reading (the join's rows); `AGG(SUM(x))` is ill-typed in Ossie and stays SLayer's to define. (user)
19. A naked aggregate over a relationship path (`SUM(stores.tax_rate) FROM orders`) is unchanged and unwarned: a path
    has no SQL meaning to preserve. (default)
20. Existing tests and scenarios pinning the joined-row figure for a query object are aligned in the tests stage, each
    named for approval there (tasks 1.1). (default)
21. **Two levels of "to-one".** The warning reads *provably to-one by declared keys* (Axiom 1), a written `ON` that
    equates every field of a declared primary or unique key of the other operand included. The lowering may skip the
    raw-row stage only over a *trusted* to-one join (Axiom 4, Law 6), where the two forms cannot differ; over a
    declared but untrusted join it keeps the stage and stays silent. (user)
22. **The printer always writes `AGG(...)`** around an aggregation over a joined population. It has no catalog, and a
    naked aggregate's meaning would depend on the catalog it is read back against. (user)
23. **Binding with no fields on `J`.** A join's `on` binds against its operands as today. The flat columns remain the
    emitted SQL of the relation and stop being fields a reference resolves to. A merged `USING` / `NATURAL` key is the
    Mode B text `merged_key` writes, an expression over the aliases it merges. Raw-row listings are unchanged.
    (codex, finding 1)
24. **`AGG` validation sites.** `AGG(<aggregate>)` is accepted only in a SLayer SQL statement under `slayer`, where the
    lowering removes the wrapper; native query text and stored metric definitions keep refusing it
    (`slayer/core/ossie_validity.py`, `tests/test_dev2243_model_scoped_metrics.py`). (codex, finding 2)
25. **Printer rule.** Over a joined population each outermost aggregation call prints inside `AGG(...)`; a window over
    it stays outside; a dotted metric reference prints as today. (codex, finding 3)
26. **Clause placement of the two-stage lowering.** The raw-row stage takes `FROM` and the row-level `WHERE`;
    the select list, `GROUP BY` and grouping sets, `HAVING`, `ORDER BY`, `DISTINCT`, `LIMIT` / `OFFSET` and `QUALIFY`
    run over it; each branch of a set operation is lowered on its own. A measure, and an `AGG(<aggregate>)`, beside a
    naked aggregate is carried through the stage and counted once. The stage is used only when the statement holds a
    naked duplicate-sensitive aggregate over a join that is not trusted to-one from the rows it reads; any other naked
    aggregate equals its count-once twin and lowers in one stage. (codex, finding 4)
27. rejected (codex, finding 5): "`collect`, `first`, `last`, `sum_distinct`, `avg_distinct` are duplicate-sensitive".
    `collect` returns the distinct sorted list (`aggregations/collect`), the `_distinct` pair aggregate distinct values,
    and `first` / `last` pick the row with the least or greatest key, a repeated copy of which carries the same value.
    `array_agg` keeps duplicates and warns. Folded: one test per function.
28. **Provenance rules.** Kept through a raw-row stage, a limit or offset, `union all`, `intersect all` (when any
    input keeps it and none holds distinct rows) and `except all` (when its first input keeps it); reset by a
    grouped stage, a distinct stage and
    `union` / `intersect` / `except` without `all`; computed when a query is planned, never stored; it stops at a
    stored query-backed dataset. (codex, finding 6; the last clause user; the `all` forms CodeRabbit)
29. The tests pinning today's figures are named in tasks 1.1. (codex, finding 7)
30. The `_Joining.staged` fix is tested with aliased and duplicate projections, `SELECT *`, and a relation with no
    measure columns. (codex, finding 8)
31. `native_names` changes no aggregate's value over a written join: a naked aggregate keeps SQL's rows and its
    warning, and `AGG(<aggregate>)` is read there; retiring the flag is DEV-2841. (user)

## Risks / Trade-offs

- [Joint rows are unprobed: `_alias_dataset` holds one alias's distinct rows, not an alias set's] → task 3.3 probes
  first; if the generalisation is not sound, STOP and ask, never narrow the scenario.
- [The two-stage lowering is probed only for `GROUP BY` beside a carried measure and `COUNT(*)`] → task 4.3 probes
  `FILTER`, `PER`, windows, grouping sets, `UNNEST`, a path beyond an alias and a correlated subquery before building
  on it; a shape that cannot be carried is brought back, not refused silently.
- [An `AGG(<aggregate>)` beside a naked aggregate is read through the raw-row stage as a three-part read
  (`s.m.<field>`), the family DEV-2834 covers for *nested joined* stages] → the one-level case works today
  (`queries/multi-stage` › A measure through a joined stage counts its rows once); if a shape here needs DEV-2834's
  fix, STOP and ask.
- [Every joined-population query's plan changes, so its golden SQL is re-blessed] → each change reviewed as equal
  rows; the printer round-trip law covers every query the tests and docs run.
- [Saved charts over a joined population change value] → the upgrade-guide entry; the old figures were inflated in
  every case where the two differ.
- [If Ossie standardises inline measures with §8.1's literal reading] → `AGG(SUM(x))` stays ill-typed in Ossie, so no
  Ossie-valid input changes meaning (decision 18).
- [DEV-2802 and DEV-2829 edit the same joined-population naming code in `slayer/engine/elaborate_env.py`] → merge
  conflicts only; whichever lands second merges `main` first.

## Migration Plan

No stored data is rewritten. `docs/upgrading/` gains an entry: a plain aggregate over a joined population counts each
row of the aliases it reads once; the joined-row figure is the two-stage form in `queries/joined-relations` › REMOVED
› Migration. Rollback is reverting the change.
