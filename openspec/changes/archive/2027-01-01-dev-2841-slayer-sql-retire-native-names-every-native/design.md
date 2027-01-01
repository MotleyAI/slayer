## Context

Probed on `6d2f81183` (2026-12-30). Figures and repros are on DEV-2841, DEV-2945 and the closed DEV-2571, DEV-2572,
DEV-2573, DEV-2938.

- With the printer forced to write no `native_names`, 246 of about 2,300 sampled query tests stop round-tripping.
  They are five families: a select item read by name in another item; a JSON result name read by name; a CTE read as
  a dataset; a placeholder in a string; concept queries.
- The converter refuses a name the engine reads at `slayer/lang/bind.py:597` and `slayer/lang/scope.py:232`, and
  decides "aggregate or row value" from syntax (`looks_aggregate`, `_aggregating_metric` in `slayer/lang/lower.py`).
  Both are wrong for a model aggregation named like a library function, a metric that is a window over an aggregate,
  a composite's metric and a stage column.
- The engine has no single function answering "is this expression aggregate-valued here". The closest pieces are
  `bind_dataset_expression` (`slayer/engine/binding.py`), `bind_expr(..., names=QueryNames)` and
  `planned_column_types` (`slayer/engine/query_engine.py`); none covers model-scoped metrics, stages, `EXTEND` and
  sibling names together.
- Printing `AGG(<call>)` around each outermost aggregation over ONE dataset generates the original SQL in all 15
  probed shapes (plain, row count, nested, relative partition, transform, ratio with filter and order key, `FILTER`,
  window over aggregates, path aggregates, `first`, `weighted_avg`), and a one-reference metric printed bare does too.
- A read of a declared name is a shorthand: writing its expression out generated identical SQL in 8 of 9 probes; the
  ninth is an entry with a declared type, which needs the cast.

**Principles that apply.** System Principle 13 (one SQL front end; edited here), 8 (one reader and writer of Mode B:
all text is read and written through `core.syntax`), 4 (database SQL as AST), 10 (one typing: the aggregate question
is answered where the engine types a key, not by a second classifier), 16 (minted names), 17 (errors and warnings
speak the statement's language). Semantics Principle 1 (how a query reads a name), Principle 4 (Ossie superset),
Axioms 2 to 4 (home dataset, counted once) and 16 (joined relations).

**Import law.** `lang` imports `core` only; `engine` imports `lang`. The engine question goes through the catalog
protocol `lang` owns (`slayer/lang/catalog.py`), implemented in `slayer/engine/slayer_sql.py`. No model change.

**Built on** main after PRs #881 (DEV-2914), #886 (DEV-2913) and #887 (DEV-2916) merge. Behaviours of theirs this
change alters:

1. DEV-2913's own repro, `SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1`, becomes the refusal with
   the fix. Its refusal of the same form in a joined `FROM` is kept and now also covers one relation.
2. DEV-2916 refuses a select alias in a window's `PARTITION BY`, naming the expression to repeat. Here it is read.
3. DEV-2914 resolves a path headed by a reached dataset in the SQL layer, for expressions and for `UNNEST` paths.
   In a `FROM` of one relation that resolver is replaced by pass-through. In a `FROM` holding joins it stays, for
   expressions as for `UNNEST` paths: a name headed by a dataset one relation reaches is read as that relation's alias
   path, and the resolver raises its three tailored refusals (an ambiguous head, a relationship-name head, an
   unrelated head); a name whose head it does not know is passed through. Probed on `1965b46ea`: passed through as
   written, `AGG(SUM(orders.amount))` over `customers c CROSS JOIN UNNEST(c.tags) AS e` is refused by the engine where
   `c.orders.amount` runs, and a head no relation reaches binds and is refused only when planned, naming a minted
   relation.
4. DEV-2916's `<list>.value` read is kept as it landed, save inside a plain aggregate's argument, where it is a
   to-many path and refused as one (decision 26). Its scenario "In WHERE and in an aggregate" is altered for that.
5. DEV-2916's requirement "A select alias in a window partition names the expression to repeat" is removed (item 2).

All three PRs are merged and in this branch (`fb4cff6e0`, 2026-12-31), and the change validates against them. Probed on this branch after
the merge, list fixtures, the statement against the JSON query holding the same text over the same joined population:

| Head | Statement (DEV-2914's rule) | JSON query (the engine) |
|---|---|---|
| A relationship name, joined `FROM` (`buyer.name`) | refused, fix `o.buyer.name` | refused, suggesting `o.buyer.name` among others |
| A relationship name, one relation | runs, deprecation warning | runs, same warning |
| A dataset no relation reaches | refused | refused; its message names a minted relation (`__slayer_joined_0`) |
| The time spine | refused | refused, for another stated reason |
| A misspelled head | refused | refused |
| A reached head (`customers.name`) | runs | runs, same rows |
| A relationship on each side; two relations of one dataset | refused as ambiguous | refused, naming the same paths |

The engine accepts and refuses what DEV-2914's requirement states, so `lang/relations` keeps that requirement as the
statement of outcomes and wording; task 3.4 maps the engine's refusals onto it, the minted name included.

## Goals / Non-Goals

**Goals:**

- One reading of a statement. No setting changes how a name, a placeholder or an aggregate is read.
- Every valid JSON query prints to a statement that converts back to the same generated SQL, save the two tracked
  families.
- The injected semantics fit five sentences an agent can be told (proposal, What Changes).
- No valid SQL and no valid Ossie Layer 2 statement changes meaning.

**Non-Goals:**

- Printing set queries (DEV-2570), and printing a `fill` whose values are no field (DEV-2961; the refusal came with
  DEV-2883 and is recorded in `lang/printer` here).
- The six converter defects of DEV-2945: a window grouping key beside `HAVING`, `OFFSET 0`, a renamed non-plain
  alias, a scalar over a grouping expression, `WITH EXTEND` on a composite, a quoted field named `*`.
- A measure homed past an alias ignoring the join (DEV-2834); the false `associated` warning (DEV-2915).
- Running a refused statement on the MCP door (DEV-2926). The to-many plain aggregate is added there as a case.
- Making the round-trip harvest a blocking check.
- A statement meaning no JSON query holds (the private mark by which `{name}` binds as a typed literal).

## Decisions

1. **Structural fix: remove the converter's list, do not extend it.** Symptom: a flag for a second reading.
   Cause: a closed list of readable names and a syntax guess, both drifting from the engine. Options: extend the
   list by the missing shapes (DEV-2573's own wording) / remove it. Taken: remove. `(default)`
2. **A plain aggregate over a path is refused.** Options: SQL rows, warned, a to-many path refused / refuse every
   plain aggregate over a path. Taken first: SQL rows; changed on 2026-12-31 to refuse. A path is no name of SQL
   scope (Principle 13), so a plain aggregate over one is invalid SQL, and its SLayer reading is written
   `AGG(<aggregate>)`. Valid SQL keeps its SQL meaning; MCP and the wire forgive the refusal (DEV-2926). Probed on
   `33b4064af` with SQL rows: `AGG(SUM(customers.id * 1))` beside `SUM(customers.id * 1)` over
   `orders WHERE status = 'void'` returned 10 where alone it returns 2 (Law 3). `(user)`
3. **A path through a subquery is that subquery's column.** It is a column of the subquery, so the outer aggregate
   is SQL's. Today it is merged back into the native
   aggregate (`paid = 6` where the subquery's rows give 7). `(default)`
4. **No restating for a path:** a `SELECT` is restated over raw rows only for a written join, as before this
   change. `(user)`
5. **A to-many path as a grouping key or in a condition keeps its association reading**, beside a plain aggregate
   too: only an argument needs one value per row. Probed: `SELECT orders.status, COUNT(*) FROM customers GROUP BY 1`
   and its `AGG(COUNT(*))` form return the same rows. `(default)`
6. **A name `FROM` would capture: the printer takes an optional catalog and writes the name out.** Options: a
   tracked exception / an optional catalog / a new spelling for "a query-level name". Taken: the catalog. Exact, no
   syntax. The text is the same for equal input and catalog. `(user)` `(codex)`
7. **A select alias is read after `FROM`'s columns**, never before: the other order changes valid SQL. `(default)`
8. **Families joining:** DEV-2573 and the stored windowed metric; then DEV-2571, `asc`/`desc` sort keys, the `IN`
   list with placeholders, and the harness fixes. Options at each step: fewer / more / everything but set queries.
   `(user)`
9. **DEV-2938 joins**: a select alias in a window's partition is the same rule as 7. `(user)`
10. **`{name}` is a parameter and nothing else.** Options: parameters only, with folding / a template string
    `f'…{name}…'`. Taken: parameters only. No new concept; it is what `$1` does. `(user)`
11. **Folding gives exactly what a JSON query's in-string placeholder gives** for the same value, and refuses where
    it refuses. Probed: `x10`, `x10.0`; a list is refused. A boolean follows whatever the JSON query gives
    (`xTrue` when probed; DEV-2953, PR #897, changes it to `xtrue`), so no scenario here names its spelling. `(codex)`
12. **Concept queries keep the trailing setting `ontology`, on its own.** Options: the setting / the ontology as a
    qualifier in `FROM`. Taken: the setting. It is the JSON field, and works with no `FROM`. It names a catalog and
    changes no reading rule. `(user)`
13. **Principle 13 gains a sentence and a law test.** Options: add / no edit. `(user, approved wording)`:
    > 13. **One SQL front end**: SLayer SQL is a concrete syntax of `SlayerQuery`; every Layer 2 query in it has
    > Ossie Layer 2's meaning, and every SQL door converts through `lang`. `FROM` *captures* a name that begins with
    > one of its aliases or relations, or is a column of one; a captured name is read by SQL scope, and every other
    > name as a query reads it (semantics Principle 1), by the query's reader alone.
    > [enforced: test:tests/test_law_one_sql_front_end.py] [enforced: test:tests/test_law_one_name_reader.py]
14. **Built on main after #881, #886 and #887.** Options: wait / today's main. `(user)`
15. **A one-reference metric prints bare.** The printer cannot tell a metric from a field; `AGG(ref)` is refused for
    a stage column and a field. Probed: the bare form with the printer's `GROUP BY` generates the original SQL for a
    dataset metric, over a join, and for a stage column. `(default)`
16. **Each outermost aggregation call prints as `AGG(<call>)` in every query.** One rule for the lowering: "a
    metric is `AGG(…)`". Codex objected that it changes single-dataset text; it changes no meaning
    (`lang/measures`: in one relation `AGG(<expr>)` returns what `<expr>` returns), and 15 shapes were probed.
    The claim is rejected, its tests folded. `rejected (codex)`, tests `(codex)`
17. **`native_names` is inert until 3.0, with a warning naming each construct it used to change.** Options:
    honoured until 3.0 / inert. Taken: inert, the issue's "no statement's result depends on the flag". The warning
    names, per construct found: a placeholder in a string, a plain aggregate over a path, a name a column captures.
    `(default)` `(codex)`
18. **An unknown name is refused at conversion.** The aggregate question reads no database, and a name it cannot
    read is the typed column error there. The existing per-clause order stays: `ORDER BY` reads an alias before a
    column, `GROUP BY` a column before an alias. `(codex)`
19. **`<list>.value` is read**, following DEV-2916. `(default)`
20. **The to-many plain aggregate is refused on every door, MCP included.** Options: refuse everywhere / read it as
    `AGG(…)` on MCP with a warning / do DEV-2926 first. Taken: refuse everywhere, the eval re-run deciding whether
    that costs too much. `(user)` On 2026-12-31 Egor decided the MCP door forgives it; that is DEV-2926, a decided
    case there. This change still refuses on every door.
21. **SQL-flavour surface.** `help:sql_queries` states one rule for an aggregate that reads another dataset;
    `inspect` and `search` print with the catalog; the new warning and refusal are in statement terms. No wording
    tests. The surface gets shorter, so its budget is untouched. `(user)`: "take extra care in how this is exposed
    in SQL-mode MCP server".
22. **Ossie-valid statements keep their results**: under `ossie` a passed-through name is refused, so only captured
    names are read. The Ossie suites are a regression target. Codex also asked that names failing today keep
    failing; that contradicts decision 1. `(codex)`, second half `rejected (codex)`
23. **The harvest stays report-only.** Codex asked for a blocking gate; the decision in 8 stands until DEV-2570 and
    DEV-2945 land. `rejected (codex)`
24. **A stage's unaliased item prints unaliased; unaliased CTE items sharing a column name are named as the JSON
    stage names them.** Options: alias the shared ones / name them as the engine does. Taken: the engine's names. An
    alias the JSON never had changes the generated SQL (probed 2027-01-01 on `test_alias_equal_to_field_name`, a
    root-less stage), and dropping an alias equal to the derived name breaks a JSON query that writes it. Two such
    items would be ambiguous in SQL, so this reading sits in SQL's error space, as `AGG(…)` does. `(user)`

25. **A relation name its alias hides is captured and refused, as DEV-2914 decided; the printer writes the path
    out.** Options: refuse / pass it through to the engine. Taken: refuse. Passed through, the engine reads a
    relationship path where the reader sees a joined relation: `SELECT customers.name FROM orders o JOIN customers c
    ON …` would read the customer of `o`, not `c`. Probed on `364a68f8e` (DEV-2913's branch, holding DEV-2914): the
    statement is refused, the JSON query with the same text runs. The other heads DEV-2914 accepts or refuses (one
    reached only from its own side, a relationship on each side, two relations of one dataset) are read and refused
    by the engine exactly as by DEV-2914's resolver, naming the same paths. `(user)`
26. **A list's elements get no exception:** a plain aggregate over `<list>.value` is refused as over any path. Options: refuse / except lists. Taken: refuse. One rule. It alters the scenario "In WHERE and in an
    aggregate" that DEV-2916 merged on 2026-12-31. Probed on `fb4cff6e0`: `AGG(COUNT(tags.value))` returns what the
    plain form returns today. `(user)`
27. **An aggregate over per-partition values is a grouping key where `GROUP BY` names it, the engine deciding.**
    Options: accept it / a harvest exception. Taken: accept. It extends "A partition-by aggregate as a grouping key";
    otherwise the JSON dimension `last(sum(…, partition_by=…))` has no statement. `(user)`

## Risks / Trade-offs

- **The engine question does not exist yet** → task 2.1 probes it first, on model-scoped metrics, stages, `EXTEND`
  and sibling names; if it cannot be one function built on the existing binding, stop and ask.
- **A wrong "aggregate or row value" answer silently regroups a statement** (probed: a field in metric position is
  moved to dimensions with a warning) → the law test and the conformance scenarios cover every kind.
- **Existing statements change** (decision 2): `SUM(customers.x) FROM orders` and `SUM(orders.x) FROM customers` are
  refused, the fix naming `AGG(…)`; MCP and the wire forgive them (DEV-2926); `docs/upgrading` gets an entry; the
  eval re-run measures the cost to SQL-flavour agents.
- **The three base PRs may change in review** → task 0.1 re-reads them; a delta that no longer lines up needs the
  user's approval of the exact edit.
- **Folding on every dialect** (float text, booleans) → the value is folded before any SQL is generated, so the
  database sees one literal; task 4.1 probes it on SQLite, DuckDB and Postgres.
- **A stored statement carrying the flag** may no longer convert to its stored JSON → the existing "save the
  statement again" warning; a scenario pins it.
- **Harvest shard 4 crashes workers locally** (two runs, 30 and 15 worker crashes, with 6 and with 3 workers) →
  task 8.5 finds the cause before the workflow is changed.
