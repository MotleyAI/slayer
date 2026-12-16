## Context

- SLayer SQL is DEV-1768 (merged as #689, `main` at `bc8837118`): the statement grammar in `slayer/core/syntax.py`
  (`parse_statement`, a recursive-descent reader whose expressions go through the expression grammar), the front end
  in `slayer/lang/` (`bind.py`, `lower.py`, `scope.py`, `names.py`, `catalog.py`), and the door
  `slayer/engine/slayer_sql.py` (`convert`, `execute_slayer_sql`, and a catalog bridge that names a dataset no
  document declares `<datasource>.<dataset>`). Its specs are `openspec/specs/lang/*`.
- `SlayerQuery` (`slayer/core/query.py`) is the one IR. Its fields: `version`, `name`, `population`,
  `population_inferred`, `extensions`, `metrics`, `dimensions`, `time_dimensions`, `main_time_dimension`, `filter`,
  `variables`, `order`, `limit`, `offset`, `whole_periods_only`, `distinct_dimension_values`, `to_many_handling`,
  `time_zone`.
- Probes on `main` (scott model, DuckDB; outcomes also on DEV-2503's plan comment) found where DEV-1768's converter
  does not keep what a statement writes, or refuses a native form:
  - every select item gets a synthetic alias (`_1`, `_2`, …), and an order entry points at it;
  - every order entry gets `nulls` set; stages are named `sql_stage_N`; a field-only CTE is composed into its reader;
  - `HAVING total > 9000` with select alias `total` → `SlayerSqlColumnError`; with alias `sal`, the filter silently
    reads the field `emp.sal`;
  - `count(emp.*)` → `SlayerSqlColumnError`; a native computed dimension `iif(sum(emp.sal, partition_by=emp.deptno) >
    9000, 'h', 'l')` in `GROUP BY` → `MeasureTypeError`;
  - a trailing `WITH (…)` → `SlayerSqlSyntaxError`.
- Native facts the design rests on: a bare name in a filter or order entry reads, while pre-2.0 spellings convert, a
  population field first, then an alias, then a population metric (`pre_qualified_reading`); `nulls` unset sorts
  NULLs last in both directions except on SQL Server; `filter` dumps as given (`str` or `list`); `date_trunc`
  dimensions move into `time_dimensions`; a literal-only query fails with `NoRowSourceError`; `variables` bind only
  strings, numbers, booleans and lists of them (`value_text`, `_literal_text`).
- Generated SQL from a dry run is the same across expression formatting, and differs with filter shape (`"a and b"`
  renders `WHERE (a AND b)`), conjunct order and aliases. Parse trees with `AND`/`OR` chains flattened, their grouping
  parentheses dropped and their operands sorted compare equal across filter shape and order.

Principles that bind this change (`architecture/system.arc42.md` §3): 1 and 2 (no new package or arrow: the printer
is in `lang`, which imports only `core`), 4 and 8 (amended, decision 8), 5 (the door stays async with its sync twin),
6 (Pydantic models), 7 (a statement still runs only as a native query), 13 (one SQL front end). The specs attach under
the cross-cutting `lang` group (`python.lang`, `python.core`, `python.engine`) and `queries`.

## Goals / Non-Goals

**Goals:**
- Every valid `SlayerQuery` or stage list prints, and converts back to a query generating the same SQL (`lang/printer`).
- The converter keeps what a statement writes, so a printed statement's meaning is exactly the query's.

**Non-Goals:**
- Literal-only queries returning a row: `SELECT 1` fails as `{"metrics": ["1"]}` does (decision 25).
- Joins, grouping sets, set operators, subqueries in expressions (DEV-2501, DEV-2502); SQL doors (DEV-2103).
- Result column names of `execute_slayer_sql` stay `lang/result-names`'s; a printed statement's response may name
  columns differently from the native response (`deptno` for `emp.deptno`).
- Byte-equal round trips (`model_dump` equality, the issue's first contract): replaced by generated-SQL equality.

## Design

**Grammar (`core.syntax`).** The statement reader gains `EXTEND` entries in the `WITH` list, item `WITH (…)`, trailing
`WITH (…)`, `NULLS DEFAULT` and value literals (`'…'`, numbers, `TRUE`/`FALSE`/`NULL`, `[…]`, `(k = v, …)`). `with`
joins the words that end an expression at depth 0. The statement tree gains the nodes these carry. One renderer in
`core.syntax` writes a statement tree as text; the printer never composes text.

**Converter (`lang`).**
- Native fallback: a name no SQL scope resolves is handed to the native reading of its position (select aliases in
  every clause, model-scoped metrics, `<dataset>.*`, datasets reached from the relation, stage columns by native
  key). An aggregate call with `partition_by=` binds as a per-row value.
- Aliases only where written: an item's native entry carries the written alias, else none; a synthetic alias only
  where two items would share a native result key. The door maps each select item to the native result key its
  entry produces, to relabel the response.
- Stages: a CTE that is aggregated, `DISTINCT`, row-limited, windowed, or holds fields only lowers to a stage named by
  the CTE, once, in `WITH` order, read or not; a CTE carrying a measure column still composes.
- `ORDER BY`: the entry's field is the item's alias, else the item's native text, else the bound expression's text;
  `nulls` only from `NULLS FIRST`/`NULLS LAST`, unset for `NULLS DEFAULT`, Layer 1's default when omitted.
- `native_names`: the query's expressions skip SQL binding and go to the native reading; its CTE columns are the
  stage's native result keys.

**Printer (`lang`).** Builds the statement tree from the query per `lang/printer`'s canonical form and hands it to the
renderer. It parses native expression text only through `core.syntax` (to find bare names, aggregates and transforms
catalog-free), copies the text verbatim into the tree, and parenthesises an expression whose text holds a bare `with`
outside parentheses. Settings print in a fixed order: `name`, `main_time_dimension`, `whole_periods_only`,
`distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`, `population_inferred`, `native_names`.
`variables` and `meta` print from their JSON dump.

**Round-trip check.** One test helper: dry-run both queries on one engine, parse both SQL texts with sqlglot in the
engine's dialect, normalise `AND`/`OR` (flatten, drop grouping parentheses, sort operands by rendered text), compare.
Used by the generative tests, the docs/golden round trip and the harvest plugin.

**Harvest.** A pytest plugin, active when an env var is set, wraps `SlayerQueryEngine.execute`; after a successful
run of a query or stage list it prints, converts against the same engine and compares with the helper, recording
failures with the test id and failing the session at the end. A run whose input the engine normalised (its response
reports a `NormalizationWarning`, such as a field listed among the metrics) is skipped: the query that ran is not its
input. A CI workflow runs the unit suite with it, path-gated to `slayer/lang/**`, `slayer/core/syntax.py`,
`slayer/core/query.py`, plus nightly on `main`.

**Generative tests.** `hypothesis` (new test dependency) builds valid queries over a fixture catalog on DuckDB carrying
relationships, a custom granularity and model-scoped metrics, covering every `SlayerQuery` field and these
boundaries: custom granularities, order keys the query does not return, joined datasets, partition-by aggregates,
transforms, inferred populations, extensions, stage lists, model-scoped metrics, aliases equal to field names.

## Decisions

1. Merge DEV-1768's branch and emit this change after its archive. Options: merge now / plan from its worktree /
   ADDED-only deltas. Superseded by 26. (user)
2. A per-SELECT `native_names` switch keeps a bare name meaning what the native query means. Options: the switch / a
   per-name `@` marker. (user)
3. Filters compare by their conjuncts regardless of shape or order; folded into 7. (user)
4. `NULLS DEFAULT` spells an unset `nulls`. Options: per-item spelling / allow unset ≡ `last` (lossy on SQL Server) /
   a per-SELECT setting. (user)
5. `date_range` always prints with its own item spelling. Options: that / print the equivalent filter. (user)
6. Values are SQL-style literals with `[…]` lists and `(k = v)` maps. Options: that / JSON inside string literals.
   (user)
7. Coverage of every query the tests run is a harvest plugin, path-gated and nightly (options: that / always on / a
   static corpus). The round trip is the same generated SQL up to `AND`/`OR` flattening and operand order (options:
   generated SQL / a hand-written normaliser / same results). It replaces the issue's `model_dump` equality. If
   reaching it proves a real struggle, stop and re-evaluate with the user. (user)
8. Principle 4: "**Database SQL is built as sqlglot AST**, never by string concatenation of fragments, save a
   dialect's EXPLAIN keywords before one rendered statement, which sqlglot cannot represent." (tags unchanged).
   Principle 8: "**One reader and writer of Mode B**: Mode B text, expression or SLayer SQL statement, is parsed only
   by `core.syntax`, which also writes every SLayer SQL statement from its tree; no consumer re-tokenises or composes
   it." (its two tags, plus `[enforced: test:tests/test_law_sql_built_as_ast.py]`). Options: scope 4 to database SQL
   and make `core.syntax` the one writer / scope 4 only and let the printer compose text. (user, approved wording)
9. Under `slayer`, a name no SQL scope resolves reads as a native query reads it. (default)
10. An aggregate with `partition_by=` is a per-row value: a grouping key and a dimension. (default)
11. Aliases only where written; synthesised only where two different items would share a native result key. Identical
    unaliased items of the final query keep their identical entries, which the native query merges into one column of
    the response, and each item reads that column. (default)
12. A CTE stage takes the CTE's name and is emitted once, in `WITH` order; a field-only CTE becomes a stage. This
    changes DEV-1768's composition default (its decision 22), because a composed CTE generates different SQL from
    the stage it came from. (default)
13. `time_zone` and `population_inferred` are trailing settings: the issue does not list them, G2 needs every field.
    (default)
14. `distinct_dimension_values` prints as `DISTINCT` or plain `SELECT` and is still accepted as a setting. (default)
15. A metric that is one dotted reference prints as `AGG(<reference>)`; filters split between `WHERE` and `HAVING` by
    syntax; a dimension-only query prints `DISTINCT`; grouping is by ordinals. (default)
16. The `EXTEND` syntax of `lang/extensions`. (default)
17. `hypothesis` is a test dependency. (default)
18. Every extension is refused under `ossie-l2`, as the issue says. (default)

Codex review of the plan (2026-12-01), 6 findings:

19. A statement with no `FROM` lowers to an omitted population with the native meaning, not a separate semantics;
    tests for inferred dimension-only, metric-only, mixed, literal-only, literal plus references. (codex, finding 1)
20. rejected (codex, finding 2): "`variables`/`meta` accept arbitrary Python values, so the literal syntax is not
    total". `core.syntax` binds only strings, numbers, booleans and lists of them, so a query whose variables hold
    anything else fails when it runs and is not valid; `meta` never reaches SQL. Folded part: `variables` and `meta`
    print from their JSON dump, a tuple as a list.
21. An extension metric's object expression holds `sql`, `dialects` or both; dialect order kept; an empty map or both
    spellings refused; five round-trip tests. (codex, finding 3)
22. `GROUP BY` lists every dimension and time-dimension item in select-list order; four grouping tests. (codex,
    finding 4)
23. A `WITH (…)` directly after the last select item with no later clause is read by its keys; the item and settings
    key sets are disjoint, pinned by a test; mixed or empty refused; an alias named `with` is double-quoted. Options:
    by keys / position only with a second `WITH` for settings. (codex, finding 5; user)
24. The generative strategy covers every `SlayerQuery` field and the listed boundaries over a purpose-built fixture
    catalog. (codex, finding 6)

After the Codex review:

25. The issue's "scalar-only SELECT" is a metrics-only root-less statement returning one row (DEV-2212); `SELECT 1`
    converts to the native literal-only query and fails with its `NoRowSourceError`. No issue covers literal-only
    native queries (searched: DEV-2011, DEV-2529, DEV-2415 cover literal dimensions and order keys). Options: that /
    that plus a new issue / lift the refusal here. (user)
26. The branch starts from `main` at `bc8837118` (DEV-1768 merged as #689) rather than from the earlier DEV-1768
    merge that carried DEV-2463. (user)
27. A CTE's columns follow its stage's native names when the CTE's own query carries `native_names`; the printer sets
    `native_names` on every query of a stage list. (default)
28. A `date_range` and its equivalent filter return the same rows or the same error across the matrix of
    `queries/date-range`: probed on SQLite and DuckDB (96 cases each), the only agreed failure being a time-spine query
    with no lower bound. (default)

After implementation began:

29. An aggregate whose argument holds an aggregate reads with its native meaning under `native_names`; the printer sets
    `native_names` on a query holding one. Under the default reading it stays refused (`lang/statements`). Options:
    under `native_names` / lift the refusal under `slayer`. (user)
30. A `{name}` inside a string literal binds as native text binds it under `native_names`; the printer sets
    `native_names` on a query whose expressions hold one, a `{{` or `}}` escape (native text reads either as one
    brace), or a `{name}` outside a string literal (native text binds it before it parses, so a placeholder `IN` list
    keeps its form). Statement strings stay verbatim otherwise. Options: under `native_names` / bind under `slayer`. (user)
31. The native engine generates different SQL for one condition `a and b` and the two conditions `a`, `b`
    (`test_dev1958_golden_sql` `frame/mixed_conjunction` pins it). The printer parenthesises a filter entry holding a
    top-level `and`, and the converter splits only the outermost `AND` chain of `WHERE` and `HAVING`, so a
    parenthesised conjunction, a wholly parenthesised clause included, is one filter entry. Options: a parenthesised
    conjunction / split native filter strings. (user)
32. A query with no dimensions, time dimensions or metrics renders `SELECT FROM` and is refused by the database, so it
    is not valid and has no spelling; the generative strategy excludes it, and the native gap is DEV-2563. (user)
33. A query with metrics, no dimensions and a metric that is not an aggregate by its syntax alone (a model-scoped metric
    by bare name, or a literal) prints `GROUP BY ()`, so its items read as metrics. (default)
34. An `ORDER BY` name that two select items computing different expressions carry as their output name (an alias, or
    the name an unaliased column reference takes) fails as ambiguous, as in SQL. Options: refuse / the written alias
    wins / the first item, as before. (user)
35. Under `native_names`, a query whose dimension is an aggregate by its syntax (a transform over a partitioned
    aggregate) prints `GROUP BY` the ordinals of its dimensions, so they read back as dimensions; `GROUP BY` there only
    classifies items. (default)
36. `main` gained DEV-2502 after this plan: its converter (set operations, subqueries, grouping sets) is the base this
    change's converter decisions are ported onto, its own stages keep their naming, and its native `SetQuery` is the one
    query the printer refuses; printing it is DEV-2570. (user)
37. The full-suite round-trip harvest found about 466 failures in nine families. Three move to their own issues: a stored
    aggregation named like a scalar function (DEV-2571), an aggregation over a dataset metric (DEV-2572) and references
    the native fallback misses (DEV-2573); with DEV-2570 they are the harvest's known gaps. The harvest workflow is
    report-only until they land; every other family is fixed here. Options: fix every family here / report-only, all
    deferred / split. (user)
38. A native query keeps an object-form `date_trunc` dimension as a dimension, apart from a time dimension of the same
    bucket. The printer writes it with the item key `dimension = TRUE`, which the converter reads as a `dimensions`
    entry. Options: an item key / a parenthesised `date_trunc` / its own issue. (user)

## Risks / Trade-offs

- [The generated-SQL contract is hard to reach for some shape] → stop and re-evaluate with the user (decision 7),
  rather than widening the comparison or skipping the shape.
- [Converter changes alter DEV-1768's lowering shapes] → rows are unchanged; DEV-1768 tests pinning `_N` aliases,
  `sql_stage_N` or a composed field-only CTE are aligned with the user's approval per file.
- [Key-directed reading of the last `WITH (…)`] → disjoint key sets pinned by a test; a new key is checked there.
- [`native_names` makes a statement read natively] → it is opt-in, refused under `ossie-l2`, and the printer sets it
  only where SQL scoping could read a name differently.
- [The harvest misses a shape no test runs] → the generative strategy covers every field and boundary; a PR outside
  the gated paths is checked nightly.
- [`with` ends an expression inside statements] → keyword regression tests; native expression reading is unchanged.
