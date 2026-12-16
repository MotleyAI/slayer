## Context

- Ossie Layer 2 is `tests/fixtures/ossie_corpus/core-spec/relational_semantics.md`, pinned at apache/ossie
  `c2980498`. Its spelling (`AGG`, `TO MEASURE`) was re-checked against the pin on 2026-11-29.
- Umbrella: DEV-2500. This change is its first slice. Later slices: DEV-2400 (the Tier-1 gate), DEV-2501
  (joins), DEV-2502 (grouping sets, set operators, subqueries in expressions, aggregates over `AGG`
  results), DEV-2103 (wire protocols, discovery), DEV-2503 (statement-level extensions, the printer).
- **Prerequisites, assumed merged:** DEV-2420 (a dataset metric as filter and order key without being
  selected; case `a04` and every "measure in `HAVING` / `ORDER BY` / `WHERE`" scenario need it) and DEV-2463
  (every dataset belongs to a semantic model; the datasource model is named like its datasource; names are
  any non-empty string).
- `SlayerQuery` (`slayer/core/query.py`) is the one IR. Mode B expressions are parsed by `core.syntax`
  (pyparsing). `Conformance` and the `ossie-l3` dispatch are the pattern for the switch
  (`slayer/engine/ossie_l3.py`); the Layer 1 reader is `slayer/core/ossie_conformance.py`, filter-only today.
- Probes on `main` at `b778cbde0` (DuckDB, scott model) established which native shapes return SQL's rows;
  see "Lowering" below. No engine change is needed beyond the prerequisites.

Principles that bind this change (`architecture/system.arc42.md` §3): 1 and 2 (the new package is claimed,
its arrows declared and true), 4 (`lang` builds no SQL), 5 (async entry point with a sync twin), 6
(Pydantic models, no dataclasses), 7 (a statement runs only as a `SlayerQuery`, so policies fail closed as
before), 8 and 13 (below).

## Goals / Non-Goals

**Goals:**
- Every Layer 2 query over one relation that uses no join, grouping set, set operator, subquery inside an
  expression or aggregate over an `AGG` result returns Layer 2's result under both conformances.
- `ossie-l2` enforces C1 and C2 for those statements; `slayer` is a superset.
- The grammar is whole now, so later slices add lowering only.

**Non-Goals:**
- Joins (DEV-2501); grouping sets, set operators, scalar and correlated subqueries, aggregates over `AGG`
  results (DEV-2502). Read, then refused by name.
- The nine-database matrix, the differential check, the Layer 2 claim on the compliance page (DEV-2400).
- MCP, REST, CLI, the Postgres and Flight facades (DEV-2103).
- Trailing `WITH (…)` settings, `WITH EXTEND`, item metadata, statements with no `FROM`, the printer and
  round trip (DEV-2503).
- `AGG(m) FILTER (WHERE …)`: refused as the native language refuses it (DEV-2521).
- Exact decimal results: an aggregate over a `Decimal` field returns a float (DEV-2464). Upstream's cases
  compare by value and pass.

## Structure

- **`core.syntax`** gains the statement grammar and its tree (Pydantic nodes, beside the expression nodes),
  with one new entry point that parses a statement. Subqueries inside expressions make the two grammars
  mutually recursive, so they are one grammar in one module. Statement keywords are contextual: the
  expression entry points and their identifier rules do not change.
- **`slayer.lang`** (new node, imports only `core`):
  - a catalog model (models, relations, field and measure columns, relationships) and a resolver protocol
    the engine implements from its storage and session;
  - the binder: resolves every name to a stable symbol in its scope (CTE and subquery scopes, aliases,
    ordinals), before anything is substituted;
  - the analysis: classifies each statement as aggregated or not, types every expression as field or `T
    measure`, applies the rules of `lang/measures` and, per conformance, `lang/conformance`;
  - the lowering to `SlayerQuery | list[SlayerQuery]`;
  - the result-naming function and the column order, which the entry point applies to the response.
- **`engine`** holds `execute_slayer_sql`: parse, bind and analyse through `lang`, run the lowered query
  through `execute` under the default conformance, relabel and reorder the response's columns.
- **Layer 1 check for `ossie-l2`:** `core.ossie_conformance` gains a general expression check (the filter
  reader's node visitor applied to any expression), used on every expression of the statement.
- **Typed errors** in `core.errors`, built with the shared message formatter: a syntax error; unknown or
  ambiguous relation; unknown or ambiguous column; a measure-type error carrying the construct, the clause
  and a hint; an "accepted only under `slayer`" refusal for `ossie-l2`; an "unsupported yet" refusal naming
  the construct. Error text names no tracker issue.

## Lowering

The analysis tracks each measure as an object: its defining expression bound to the scope it was defined
in, its home relation, and the predicates and row limits of every level it has passed through. Nothing
measure-typed is stored in the IR.

| SQL | `SlayerQuery` |
| -- | -- |
| `FROM` dataset | `population` |
| Aggregated subquery or CTE | A named stage; its columns are read as `<stage>.<column>` |
| Unaggregated subquery or CTE whose select items are fields, measures and row-level scalar expressions, with no `LIMIT`/`OFFSET` | Composed into its consumer: its `WHERE` joins the consumer's with `AND`; renames and computed columns are substituted as bound expressions |
| Unaggregated subquery or CTE with `LIMIT`/`OFFSET`, or with a window function in a select item | A raw-row stage (`distinct_dimension_values: false`) projecting its fields plus every field its measures read; the consumer evaluates each measure's definition over the stage's columns |
| `AGG(m)`, ordinary aggregates, bare measures under `slayer` | `metrics` (aliased) |
| `TO MEASURE` definition | Its bound defining expression, evaluated where `AGG` consumes it |
| `WHERE`, `HAVING` | `filter`, one entry per top-level `AND` conjunct; never `date_range` |
| Grouping keys | `dimensions`; `date_trunc('<unit>', x)` a `time_dimensions` entry |
| Grouping key not selected, or a select list that is not one column per key and aggregate | A grouped stage plus a raw-row projection stage |
| No aggregation | Raw rows; `DISTINCT` gives the default deduplicated dimensions |
| `ORDER BY` | `order`, `nulls` always set (Layer 1's default when omitted) |
| `LIMIT`, `OFFSET`, `variables=` | `limit`, `offset`, `variables` |

Probe results the table rests on (scripts kept outside the repo; rows checked against plain SQL):
- composing a filtered CTE into one query, and a raw-row stage whose consumer evaluates `sum(stage.sal)`,
  both return case `a10`'s rows;
- key membership (an `INNER` relationship from the dataset to a key stage) drops rows with a NULL key column
  and is not used;
- a metric reached by its home dataset's name over a stage population ignores the stage's filter, by design
  (`queries/population`); the lowering never emits that shape;
- a grouped stage plus a raw-row projection keeps duplicate group rows; `order` accepts an unprojected
  expression; a no-dimension query with an aggregate filter returns zero or one row as `HAVING` requires.

## Tests

- The query-case runner extends the gate harness (`tests/_ossie_case_scripts.py`, `tests/_ossie_gate_suite.py`)
  with `executeExpand` cases and a `scott` fixture, on SQLite and DuckDB, as unit tests. The Tier-1 gate
  (`compatibility/ossie-compliance`) is unchanged and still excludes Layer 2.
- `tests/test_ossie_gate_case_scripts.py::test_an_unknown_connect_name_is_refused` uses `"scott"` as its
  unknown fixture name; it changes to `"nosuch"` (approved by the user), since `scott` becomes known.
- The one-reader tests (`tests/test_dev2172_one_mode_b_reader.py`, `tests/test_dev2187_one_reader_law.py`)
  are extended to statement text: nothing outside `core.syntax` tokenises it.
- Every scenario of the eight delta specs is a test; refusals are checked to read no database.

## Decisions

1. **Default conformance is a superset; `ossie-l2` is strict.** Options: one strict language (the
   2026-11-27 ruling) / superset with a switch, as Layer 3 has. Taken: the switch. Reverses the issue's J2
   and umbrella ruling 3. (user)
2. **A top-level bare measure is evaluated, grouped by the other select items.** Options: evaluate with
   implicit grouping / accept only where already aggregated / refuse. Softens J3 and umbrella ruling 4.
   (user)
3. **`WHERE` and `HAVING` both lower to `filter` under `slayer`.** Options: lower to `filter` / refuse a
   measure in `WHERE` in both conformances (recommended first, withdrawn: the native filter already types
   each predicate and refuses a mixed one). (user)
4. **This change accepts every native expression; DEV-2503 keeps statement-level syntax and the printer.**
   Options: accept all / accept only Layer 2 expressions plus the lenient readings. (user)
5. **A relation's qualifier is a semantic model's name**, planned on DEV-2463, which gives every dataset
   one. Options: document name only / document or datasource name. (user)
6. **Top-level `*` returns the fields only under `slayer`.** Options: group by every field and evaluate
   every measure / fields only / refuse. (user)
7. **Top-level `DISTINCT` and set operators evaluate measures first under `slayer`.** Set operators are
   implemented by DEV-2502. (user)
8. **Upstream's query cases are vendored and run here on SQLite and DuckDB;** DEV-2400 keeps the Tier-1
   matrix. Options: vendor here / transcribe eleven cases by hand. (user)
9. **The statement grammar lives in `core.syntax`.** Options: there / in `lang` with a plug-in slot in
   `core.syntax`. (user)
10. **One cross-cutting spec group `lang`,** touching `python.lang`, `python.core`, `python.engine`.
    Options: one group / grammar under `queries` and the rest under `lang`. (user)
11. **`ossie-l2` refuses everything Layer 2 does not define,** SLayer's extensions included. Options: that /
    only the rejections §4 and §7 require. (user)
12. **`architecture/model.c4`:** node `lang = node 'SLayer SQL' { metadata { package 'slayer.lang' } }`
    after `ontology`; arrows `lang -> core` and `engine -> lang`; no `protocols -> lang` until DEV-2103; no
    `specs` on the node. (user, approved wording)
13. **Principle 8** becomes: "**One reader of Mode B**: Mode B text, expression or SLayer SQL statement, is
    parsed only by `core.syntax`; no consumer re-tokenises it." Its two `[enforced: test:…]` tags stay.
    (user, approved wording)
14. **New principle 13:** "**One SQL front end**: SLayer SQL is a concrete syntax of `SlayerQuery`; every
    Layer 2 query in it has Ossie Layer 2's meaning, and every SQL door converts through `lang`. [target:
    DEV-2103]" (user, approved wording)
15. **DEV-2420 and DEV-2463 are treated as done;** the change is written from scratch on current `main`.
    (user)
16. **`TO MEASURE` lowers by substituting its bound defining expression,** not to an extension metric as
    the issue's section D said. (user)
17. **A row-limited subquery carrying a measure whose metric reads another dataset is refused** until
    DEV-2501. (user)
18. **`AGG(m) FILTER (WHERE …)` stays refused under both conformances;** lifting the native refusal is
    DEV-2521. Options: refuse / accept under `slayer` by lifting the native refusal here. (user)
19. **The case runner compares exact numerics by value with no tolerance;** exact decimal results stay with
    DEV-2464. Options: that / drop the `DOUBLE` cast for `Decimal` aggregates here. (user)
20. **`tests/test_ossie_gate_case_scripts.py::test_an_unknown_connect_name_is_refused`** uses `"nosuch"`
    in place of `"scott"`. (user)
21. **A row-limited subquery lowers to a raw-row stage whose measures are evaluated by definition.**
    Options: that / key membership through an `INNER` relationship (drops rows with a NULL key). (default)
22. **An unlimited unaggregated subquery is composed into its consumer** when its select items are fields,
    measures and row-level scalar expressions. (default)
23. **A repeated result name gets a numeric suffix.** Layer 2 allows repeats; SLayer rows are keyed by
    name. (default)
24. **Each door names its own conformance values:** `execute_slayer_sql` takes `slayer` and `ossie-l2`;
    `execute` is unchanged and so refuses `ossie-l2` by its existing requirement. (default)
25. **No arc42 file for `lang`:** its two rules are enforced by the model and by principle 8. (default)
26. **`GROUP BY` a measure or an `AGG` call is refused under both conformances.** (default, confirmed by
    the user with the spec)
27. **`HAVING` and `ORDER BY` accept a bare measure under `slayer`** as `AGG` of it, like any evaluating
    position. (default)

Codex review of the plan (2026-11-29), 15 findings:

28. Composition is limited to subqueries of fields, measures and row-level scalar expressions; names are
    bound before substitution; a windowed select item forces a raw-row stage. (codex, finding 3)
29. Window functions pass through as native expressions and are tested, a windowed subquery column under
    an outer filter included. (codex, finding 4)
30. The goal excludes the single-relation cases that belong to DEV-2502 (`a09`, `a11`, `a12`, `a14`).
    (codex, finding 6)
31. The Layer 1 check covers every expression of the statement, tested in each clause. (codex, finding 8)
32. `HAVING` makes a statement aggregated before lowering, with or without an aggregate in it. (codex,
    finding 9)
33. `GROUP BY` resolves a column before a select alias, `ORDER BY` an alias before a column; ordinals name
    select items; an ordinal out of range is a typed error. (codex, finding 10)
34. A statement with no `FROM` is refused by name. (codex, finding 11)
35. Statement keywords are contextual; regression tests cover keyword-named fields. (codex, finding 13)
36. An omitted NULL placement follows Layer 1: NULL is the largest value. (codex, finding 14)
37. An unaliased expression is named by its source text with whitespace collapsed. (codex, finding 15)
38. An inner `ORDER BY` with no `LIMIT`/`OFFSET` has no effect and is ignored, as in SQL. (codex, finding
    12, folded in part: nothing consumer-visible depends on it, since windows carry their own order)
39. rejected (codex, finding 1): "a raw-row stage cannot carry measures". The stage holds fields only; its
    consumer evaluates the measure's definition over them, which the probe ran with correct rows.
40. rejected (codex, finding 2): "substituting a `TO MEASURE` definition loses its rows and row identity".
    Over one relation the definition's rows are that relation's rows under the subquery's filters, which
    composition keeps; row identity matters only under joins (DEV-2501). Its valid part is decision 28.
41. Finding 5 (`AGG … FILTER`) is decision 18; finding 7 (decimals as floats) is decision 19.

## Risks / Trade-offs

- **Prerequisites not merged when implementation starts** → tasks.md opens with the merge; `a04` and the
  measure-in-filter scenarios stay red until DEV-2420 is in.
- **pyparsing with contextual keywords** is the riskiest part of the grammar (a clause keyword inside an
  expression, `FROM` inside `EXTRACT`/`SUBSTRING`, `ALL` after `GROUP BY`/`UNION`/`LIMIT`) → the keyword
  regression scenarios of `lang/statements`, and the existing expression suite, which must pass untouched.
- **Top-level reading differs from the subquery reading** of the same text under `slayer` (evaluated versus
  carried) → documented on the SLayer SQL page; `ossie-l2` refuses the top-level form.
- **A `WHERE` that filters groups** under `slayer` → documented; refused under `ossie-l2`.
- **Float results for `Decimal` aggregates** → the runner compares by value with no tolerance, so a
  non-representable sum fails loudly; exactness is DEV-2464.
- **This worktree's `.venv` lacks `pyparsing`** → run `poetry install -E all` before the first test run.
