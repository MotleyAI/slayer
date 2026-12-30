## Context

See proposal.md — Why. What the code does today, probed at `4fa211016` on DuckDB with `tests/_list_fix_fixtures.py`:

- `SELECT UNNEST(tags) …` → `MisplacedConstructError`, fix "Add CROSS JOIN UNNEST(tags) AS e to FROM and read e".
- `e.value` off `CROSS JOIN UNNEST(tags) AS e` → `SlayerSqlColumnError: no column 'e.value'`, no fix. With
  `AS u(tag)`, `u.tag` and `tag` run; bare `u` is no column.
- `… AS limit` (also `nulls`, `order`, `group`, `select`; on a select item, a relation, an `UNNEST` operand, inside a
  CTE) → `SlayerSqlSyntaxError: expected an alias, found 'limit'`, no fix. `AS "limit"` runs. Without `AS`, and in a
  column list (`AS u(limit)`), the error is a different one.
- `tags.value` → `'tags' is a list and has no member 'value'`; `buyer.name` in a joined `FROM` → `no column`.
- No refusal carries its fix as data: every fix is a sentence.
- A statement is read by `parse_statement` (`slayer/core/syntax.py`), lowered by `Lowering` (`slayer/lang/lower.py`,
  `bind.py`, `scope.py`), and run by `execute_slayer_sql` (`slayer/engine/slayer_sql.py`), which MCP reaches through
  `run_statement` (`slayer/api/query_runner.py`). A save goes through `stored_queries`, not through `run_statement`.

**Built on two changes not on `main` when this plan was written.** DEV-2914 (plan at `43f583f5d`) adds the refusal of
a relationship-name head with the fix `o.buyer.name`. DEV-2916 accepts `<list>.value` in a statement on every door,
makes the `UNNEST(x)` call's hint offer `x.value`, says the `UNNEST` alias is the element itself, and says a reserved
word after `AS` is reserved, showing the quoted form. This change makes those four fixes data and applies them.

Principles that bind this change: `python.engine.arc42.md` §3 principle 7 (one slack pass at the pipeline entry, every
rewrite a structured warning); `system.arc42.md` §3 principles 8 (only `core.syntax` reads and writes statement text),
13 (every SQL door converts through `lang`) and 17 (a refusal names each field as the query wrote it);
`python.core.arc42.md` §3 principles 5 and 6 (typed errors; warnings are payloads surfaced as Python warnings and on
the response). The import law is unchanged: `lang → core`, `engine → lang`, `surfaces → engine`. No arc42, model or
`index.yaml` edit: `lang/readings` falls under the cross-cutting `lang` group.

## Goals / Non-Goals

**Goals:**

- One source for "what the error says to write" and "what a forgiving run reads": a `Reading(written, read_as)` built
  where the refusal is.
- One fork between refusing and reading, shared by every refusal that carries a reading.

**Non-Goals:**

- A select alias read in a window's `PARTITION BY`: DEV-2938.
- Any door but MCP; any stored statement; the `ossie` conformance.
- A switch to turn the readings off.
- Readings for the native (query object) form.
- Reporting the readings made when the statement is still refused.
- Help-topic or tool-description text.

## Decisions

1. **Cases 1–4 convert; a select alias in a window partition is out** and is DEV-2938: `lang/relations` already says a
   select alias resolves "in any clause", so it is a question for every door. `(user)`
2. **`UNNEST(x)` as a call is read only when every `UNNEST` call of the query has the same argument.** Two lists are
   zipped by Postgres and not by `x.value, y.value`. `(user)`
3. **MCP is the only door that reads.** Weighed: the CLI reading too; an opt-in on the CLI, the client and REST.
   `(user)`
4. **A statement still refused reports the first refusal of the statement as written.** Weighed: the later refusal
   with the readings listed, which names spellings the author did not write (principle 17). `(user)`
5. **One warning kind, `read_as`, carrying `written` and `read_as` only.** Weighed: a kind per case; carrying the
   whole statement as read. `(user)`
6. **Always on.** Weighed: an off switch; a default-off ablation switch. `(user)`
7. **The `slayer` conformance only.** Weighed: both conformances. `(user)`
8. **The reading is data on the refusal, and reading is that data applied.** Weighed: leniency coded at each refusal
   site beside a prose fix. `(default)`
9. **Both MCP flavours; a run, a dry run and an explain; never a save.** `(default)`
10. **One warning per distinct `(written, read_as)` pair.** `(default)`
11. **New capability `lang/readings`**, under the mapped `lang` group. `(default)`
12. **Planned on DEV-2914 and DEV-2916**: cases 1 and 2 are implemented once both are on `main`. `(default)`
13. **The "same error on every door" sentences of `lang/relations` are not edited; the exception is stated once, in
    `lang/readings`.** DEV-2914 and DEV-2916 rewrite those requirements in full, and one of the three sentences exists
    only in DEV-2914's delta. Weighed: amending each requirement here. `(codex)`
14. **One pass, no retry loop** (principle 7). The place that would raise builds the `Reading` and hands it to one
    function with the error: under `forgiving` that function records the reading and returns `read_as` for the caller
    to go on with; otherwise it raises the error, its fix naming `read_as`. The parser does the same for a reserved
    word after `AS`. Weighed: raise, rewrite the statement, convert again until it runs. `(codex)`
15. **The first refusal is found by reading again strictly.** When a forgiving run that recorded a reading ends in a
    refusal before any database is read — in the parser, in binding positional values, in the lowering, in the guards
    or in the engine's checks of the native query — the statement is converted again without `forgiving`, which raises
    the first refusal as written, text unchanged. `(codex)`
16. **`read_as` joins the `AnySlayerWarning` union and gets its Python warning class**, so the REST response and the
    remote client read it back. `(codex)`
17. **Alias positions of case 4**: a select item's, a relation's, a subquery's and an `UNNEST` operand's alias after
    an explicit `AS`. A name in a column list and a CTE's name carry no reading. `(codex)`
18. **The entry point's keyword is `forgiving: bool = False`**, on `execute_slayer_sql` and its synchronous twin.
    `(codex)`
19. **Added tests**: the flavour × mode × format matrix on MCP; a later failure in each phase with the error text
    compared to the strict run's; cases 2 and 3 in a CTE, a subquery, a filter and repeated; the Postgres wire and
    Flight SQL refusing. `(codex)`

## Risks / Trade-offs

- [DEV-2914 or DEV-2916 lands with a different refusal or fix than this plan read] → the reading is whatever fix that
  refusal names; a scenario of this change that no longer matches is a plan edit to present, not a silent adjustment.
- [A forgiving pass goes on past a reading and fails later in a way the strict pass would not reach] → decision 15:
  the strict pass decides the error, so MCP never reports an error another door would not.
- [A refused forgiving statement is lowered twice] → only when a reading was recorded and the statement still fails;
  nothing reaches a database either time.
- [A reading that changes meaning silently] → each case is limited to a fragment with no other meaning in SLayer SQL,
  and every reading is a warning on the reply; the property scenario of `lang/readings` pins that the reading made by
  hand is accepted on every door.
