## Context

See proposal.md — Why. What the code does today, probed on this branch after DEV-2914, DEV-2916 and DEV-2841 merged
(`main` at `1ec8c39db`), on DuckDB with `tests/_list_fix_fixtures.py`, `orders`' relationship named `buyer`:

- `SUM(orders.amount)` from `customers`, `COUNT(tags.value)`, `MAX(customers.id)` from `orders`, `MAX(o.buyer.id)`
  beside a join → `DistinctDimensionValuesError`, fix "Write AGG(…) to aggregate the rows the path reaches, each
  once", and for a to-many path "; or add CROSS JOIN UNNEST(orders) AS e to FROM and aggregate e.amount". In `HAVING`,
  `ORDER BY`, with `FILTER`, inside a ratio and under a window over aggregates alike. Each `AGG(…)` form runs. Under
  `ossie` the statement is `OssieL2RefusalError`.
- `SELECT UNNEST(tags) …` → `MisplacedConstructError`, fix "Add CROSS JOIN UNNEST(tags) AS e to FROM and read e"; the
  alias is `e`, else `e2`, … (`element_alias`: the first no word of the statement spells). Beside a join the error
  names `UNNEST(_rows._r1)`: the call counts as an aggregate, so the query is restated over the join's raw rows before
  the call is refused. Over a path, `UNNEST(buyer.tags)` from `orders` is refused as a plain aggregate, fix
  `AGG(UNNEST(buyer.tags))`, which is itself refused. Under `ossie` the call's refusal is the same.
- `e.value` off `CROSS JOIN UNNEST(tags) AS e` → `SlayerSqlColumnError: 'e' is an UNNEST alias and has no member
  'value'`, fix "e is the list's element itself: read e."; with `AS u(tag)` the fix names `u.tag`; `e.item` and
  `tag.value` get the same refusal. Off a relationship operand, `b.value` is `no column`.
- `buyer.name` in a joined `FROM`, and `buyer.tags` in an `UNNEST` path → `SlayerSqlColumnError: 'buyer' is a
  relationship, read from its relation`, fix "Write o.buyer.name." Two relations with the relationship: one refusal,
  not marked ambiguous, fix "Write a.buyer.name or b.buyer.name."
- `MAX(buyer.id)` beside a join is refused for the head first; with the head written out, for the aggregate.
- `… AS limit` runs on every door; `tags.value` outside an aggregate runs with the native meaning.
- All four refusals are raised in `slayer/lang/` (`lower.py`, `bind.py`, `scope.py`). No refusal carries its fix as
  data: every fix is a sentence.
- A statement is read by `parse_statement` (`slayer/core/syntax.py`), lowered by `Lowering`, and run by
  `execute_slayer_sql` (`slayer/engine/slayer_sql.py`), which MCP, REST and the CLI reach through `run_statement`
  (`slayer/api/query_runner.py`), and the Postgres wire and Flight SQL call directly. Both wires type a statement with
  `describe_slayer_sql` and `describe_slayer_sql_parameters`. A save goes through `stored_queries`.
- The Postgres wire sends one warning as a NOTICE today: the deprecated `slayer.native_names`, SQLSTATE `01P01`
  (`slayer/pg_facade/connection.py`, `_run_data`). Flight SQL returns an Arrow table and has no warning channel.

What Postgres 16 and DuckDB do with the call, probed on `(1, [a, b])`, `(2, [b])`, `(3, NULL)`, `(4, [])`: in a select
list, alone or inside `upper(…)`, and in `ORDER BY`, both return one row per element and none for rows 3 and 4;
grouped by the call, Postgres returns `(a, 1)`, `(b, 2)` and DuckDB refuses it; in `WHERE` and inside an aggregate
both refuse it; two calls over two lists are zipped by both.

Principles that bind this change: `python.engine.arc42.md` §3 principle 7 (one slack pass at the pipeline entry, every
rewrite a structured warning); `system.arc42.md` §3 principles 8 (only `core.syntax` reads and writes statement text),
13 (every SQL door converts through `lang`; a name is read by the query's reader alone) and 17 (a refusal and a
warning name each field as the query wrote it); `python.core.arc42.md` §3 principles 5 and 6 (typed errors; warnings
are payloads surfaced as Python warnings and on the response). The import law is unchanged: `lang → core`,
`engine → lang`, `surfaces → engine`, `protocols → engine`. No arc42, model or `index.yaml` edit: `lang/readings` falls
under the cross-cutting `lang` group, and `facade` and `mcp` are mapped.

## Goals / Non-Goals

**Goals:**

- One source for "what the error says to write" and "what a forgiving run reads": a reading built where the refusal
  is.
- One fork between refusing and reading, shared by every refusal that carries a reading.

**Non-Goals:**

- A reserved word after `AS`: `with` stays refused, as DEV-2916 left it.
- The broader strict-`AGG` language (a bare measure, `SUM(<measure column>)`, aggregates over model-scoped metrics):
  undecided, no issue yet.
- Forgiving on REST, the CLI, the Python client or Flight SQL; any stored statement; the `ossie` conformance.
- A switch to turn the readings off.
- Readings for the native (query object) form.
- Reporting the readings made when the statement is still refused.
- Help-topic or tool-description text; any change to a fix's wording.

## Decisions

1. **Four cases convert**: a plain aggregate over a path, `UNNEST(x)` as a call, `.value` off a list `UNNEST` alias,
   the relationship-name head. A reserved word after `AS` is out: DEV-2916 made it run on every door, and `with`
   alone is not worth a parser reading. A select alias in a window partition is read on every door since DEV-2841.
   `(user)`
2. **A plain aggregate over a path is read as `AGG(<aggregate>)`**, to-one, to-many, past a join's alias and over a
   list's elements. The rule: a term is unambiguous when it is invalid SQL but valid SLayer once wrapped in `AGG`;
   valid SQL keeps its SQL meaning and is never rewritten. `(user)`
3. **`UNNEST(x)` as a call is read as its fix**: an alias in its place, and `CROSS JOIN UNNEST(x) AS <alias>` added to
   the `FROM` of its query. Weighed: `x.value`, which counts rows where the call counts elements and is refused
   row-level; dropping the case. `(user)`
4. **The call is read in every clause its fix covers**, `WHERE` and the inside of an aggregate included, where
   Postgres and DuckDB refuse it. Weighed: only where SQL gives the call a meaning. `(user)`
5. **The call is read only when every `UNNEST` call of the query has the same argument.** Postgres and DuckDB zip two
   lists; two added joins would multiply them. `(user)`
6. **MCP and the Postgres wire read; REST, the CLI and the Python client refuse.** Weighed earlier: the CLI reading
   too; an opt-in on the CLI, the client and REST. `(user)`
7. **Flight SQL refuses**: it has no channel for a warning, and principle 7 wants every rewrite reported. Weighed:
   reading with the warning in the server log only. `(user)`
8. **On the wire each reading is one NOTICE on the statement's run, SQLSTATE `01P01`**, as the `slayer.native_names`
   deprecation is sent. `(user)`
9. **A statement still refused reports the first refusal of the statement as written.** Weighed: the later refusal
   with the readings listed, which names spellings the author did not write (principle 17). `(user)`
10. **One warning kind, `read_as`, carrying `written` and `read_as` only.** Weighed: a kind per case; carrying the
    whole statement as read. `(user)`
11. **Always on.** Weighed: an off switch; a default-off ablation switch. `(user)`
12. **The `slayer` conformance only.** Weighed: both conformances. `(user)`
13. **The `UNNEST` call's refusal names its argument as written beside a join, in this change**: the reading is built
    from that argument. Weighed: reading the call only in a `FROM` of one relation. `(user)`
14. **A relationship-name refusal whose fix names more than one path carries no reading.** DEV-2914 does not mark it
    ambiguous. `(user, approved wording)`: "A refusal whose fix names more than one path SHALL carry no reading."
15. **Structural: the reading is data on the refusal, and reading is that data applied.** Symptom: four fixes an
    accommodating door could apply. Cause: every fix is a sentence, so a door that applied one would repeat each
    refusal's logic beside its prose. The fragment, the spelling that replaces it and, for a call, the `FROM` item to
    add are one value; the fix and `read_as` are written from it. Weighed: leniency coded at each refusal site.
    `(default)`
16. **Which refusals carry a reading is a closed list in `lang/readings`.** The plain-aggregate fix names a second
    rewrite for a to-many path (`CROSS JOIN UNNEST`), so "a fix with one rewrite" cannot be the test; the fix states
    the reading first. `(default)`
17. **The `UNNEST` call is refused as a call before it is read as an aggregate**, over a path too: today
    `UNNEST(buyer.tags)` gets the fix `AGG(UNNEST(buyer.tags))`. Same cause as 13. `(default)`
18. **`written` is text the author wrote; `read_as` holds the readings made inside it.** `MAX(buyer.id)` beside a join
    warns `buyer.id` → `o.buyer.id` and `MAX(buyer.id)` → `AGG(MAX(o.buyer.id))` (principle 17). `(default)`
19. **A reading that adds a `FROM` item names it in `read_as`**, after the spelling: no third field (decision 10).
    `(default)`
20. **The call's alias is the one its fix names** (`element_alias`), so the reading and the fix are one rewrite.
    `(default)`
21. **The call's argument is a list field as an `UNNEST` operand in that `FROM` reads it**, and the added operand is
    lowered as a written one: `UNNEST(buyer.tags)` over `orders` makes two readings. A relationship's rows as the
    argument carry none: the bare alias is no column there. `(default)`
22. **A call is read in the innermost query that holds it**; in a join condition it keeps its own refusal
    (`MeasureTypeError`), and a query without `FROM` has nowhere to add the item. `(codex)`
23. **Only `.value` off the alias is read.** `e.item` and `tag.value` get the same refusal and no reading: `.value` is
    the native element spelling carried over, another member is a guess at a field. `(default)`
24. **Both MCP flavours; a run, a dry run and an explain; the wire's simple and extended protocol, its `Describe`
    included; never a save.** A `Describe` that refused what `Execute` reads would break every driver that prepares.
    `(default)`
25. **One warning per distinct `(written, read_as)` pair**, and one NOTICE per warning. `(default)`
26. **New capability `lang/readings`**, under the mapped `lang` group; the call's naming is an added requirement of
    `lang/statements`, the wire's of `facade/statements`. `(default)`
27. **The "same error on every door" sentences of `lang/relations` are not edited; the exception is stated once, in
    `lang/readings`.** Weighed: amending each requirement here. `(codex)`
28. **One pass, no retry loop** (principle 7). The place that would raise builds the reading and hands it to one
    function with the error: under `forgiving` that function records the reading and returns what the caller goes on
    with; otherwise it raises the error. A query's `UNNEST` calls are found in the query as written, before its `FROM`
    is lowered and before it is restated over a join's raw rows, so the added operand is in scope when its expressions
    bind and the reading spells the argument as written. Weighed: raise, rewrite the statement, convert again until it
    runs. `(codex)`
29. **The first refusal is found by reading again strictly.** When a forgiving run that recorded a reading ends in a
    typed error of the statement — from the lowering, a guard or the engine's checks of the native query — the
    statement is converted again without `forgiving`, from the same text, values and catalog snapshot: it is the
    conversion every strict door runs, so it raises what they raise, at the first recorded reading or before it,
    reading no database. A database's own error is raised as it is. Weighed: telling the two apart by whether a
    database was read, which a guard's own query makes unsound; a separate preflight pass, a second mechanism for what
    the strict conversion already is. `(codex)`
30. **`read_as` joins the `AnySlayerWarning` union and gets its Python warning class**, so the REST response and the
    remote client read it back. `(codex)`
31. **The keyword is `forgiving: bool = False`**, on `execute_slayer_sql`, its synchronous twin, `convert`,
    `describe_slayer_sql` and `describe_slayer_sql_parameters`. `(codex)`
32. **Readings compose inside out**: the readings inside a fragment are made first and the fragment's own reading is
    written around their result; an aggregate's `written` holds its `FILTER` clause. `(codex)`
33. **Added tests**: a call in the select list and in the filter of one query; a prepared statement executed twice on
    the wire, a NOTICE each time, with its parameter described; a spy showing `forgiving` is passed by the MCP `query`
    tool and by the wire's run and describe calls and by nothing else. `(codex)`
34. **The landed sentences "a refusal SHALL be the tool error" (`mcp/query-tool`) and "a data statement returns what
    `execute_slayer_sql` returns" (`facade/statements`) are not modified.** A statement that is read is not refused,
    and the wire still returns what the entry point returns, called with `forgiving`; the added requirements say so.
    `rejected (codex)`
35. **No storage matrix over every save path.** REST, the CLI and the Python client never pass `forgiving`, so their
    saves cannot read; the two MCP saves are tested, and the spy of 33 covers the rest. `rejected (codex)`

## Risks / Trade-offs

- [A forgiving pass goes on past a reading and fails later in a way the strict pass would not reach] → decision 29:
  the strict pass decides the error, so a forgiving door never reports an error a strict door would not.
- [A refused forgiving statement is lowered twice] → only when a reading was recorded and the statement still fails;
  nothing reaches a database either time.
- [A call read in `WHERE` repeats a row once per matching element, where SQL gives the call no meaning] → decision 4:
  the reading is the fix the refusal already tells the author to write, and the warning shows the join that was added.
- [A BI tool ignores NOTICEs, so a wire statement is read with nobody told] → the reading is the one the refusal
  names, and valid SQL is never read; the statement's result is the `AGG` form's, which is what the statement returned
  before DEV-2841.
- [A reading that changes meaning silently] → each case is a fragment that is no valid SQL and has one SLayer
  reading, and every reading is a warning on the reply; the property scenario of `lang/readings` pins that the reading
  made by hand is accepted.
