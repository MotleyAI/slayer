## Context

Probed on `1154d0c5b` (2026-12-31, SQLite, the filled-dimension fixtures):

| Query dimension | As a JSON query | Printer |
| -- | -- | -- |
| `fill(orders.customer_id, [1, 2, 3])`, `customers.id + 1`, `3`, `customers.id::int`, `lower(customers.region)` | refused at binding: `PartitionKeyError`, "… is no field; a fill set is the values of one field" (`slayer/engine/bind_inputs.py`) | refused |
| `fill(orders.customer_id, (customers.id))` | runs | prints `WITH FILL FROM (customers.id)`, read back as a fill query: no round trip |
| `fill(…, customers.id)`, `"customers"."id"`, `customers.id /* c */` | runs | prints (the comment dropped) |
| `fill(a.k, order)`, a bare clause word | valid `SlayerQuery` | prints `FROM order`, which does not parse |
| `fill(a.k, (SELECT 1))` | refused by `SlayerQuery` as unparseable | never reaches the printer |

So the engine accepts only a field as `V` (`queries/partitioned-aggregates`), and the printer's refusal covers
queries that fail anyway, plus the parenthesised field, which runs.

The rule "is `V` a field" exists three times: in the engine on bound values (the real one), in the printer on syntax
(`_fill_field`), and in the `GROUP BY` key's parser on syntax (`filled_key`). The two syntactic copies disagree with
the engine on parentheses. A `PER` key has no syntactic copy: it parses any expression after `FROM` and refuses a
non-field at binding (`slayer/lang/bind.py`, `_per_key`). `slayer/lang/lower.py` (`filled_values`) holds a second
copy of that bind check for the `GROUP BY` key.

Statement parser facts the design relies on:
- `ends_expression` / `span_end` stop an expression at a top-level clause word, `,` or `;`. The writer's
  `_expression_text` therefore parenthesises such text (a dimension `order` prints `(order)`); `_fill_text` writes
  the fill field's bare text and bypasses it.
- `FROM ((SELECT x FROM b))` parses today as a fill query.
- `fill_call_parts` cuts `V` from the comment-blanked text.
- Lowering writes the converted entry as `fill(k, <bound V's text>)`, so `(customers.id)` converts back as
  `customers.id`.

Principles that apply (`architecture/system.arc42.md` §3): 8 (Mode B is parsed and written only by `core.syntax`), 13
(SLayer SQL is a concrete syntax of `SlayerQuery`), 17 (a refusal speaks the language its query was written in),
and the import law (`lang -> core`). No arc42 or model edit; no new capability.

Built on DEV-2841 (merged before this), which retires `native_names`, gives the printer an optional catalog, and adds
to `lang/printer` the fill clause, the scenario "A fill of written values is refused" and DEV-2961 among the
round-trip harvest's excepted families. The `lang/printer` delta here is DEV-2841's text (branch commit `c81525376`)
with exactly three edits: that clause removed, that scenario's body replaced, its title kept (OpenSpec keys a
MODIFIED scenario by title), and
"DEV-2570, DEV-2945 or DEV-2961" reading "DEV-2570 or DEV-2945". DEV-2570 merges after this and removes the
set-query exception and the `mcp/flavours` fallback.

## Goals / Non-Goals

**Goals:**
- The printer writes every filled dimension and holds no opinion on `V`.
- One reading of `WITH FILL FROM` for the `GROUP BY` key and the `PER` key, and one bind-time check of the fill field.
- Every statement the printer writes for a fill parses.

**Non-Goals:**
- Fills from a list or an expression (`fill(k, [10, 20])` listing 10 and 20): the engine keeps accepting only a
  field. A stage, `WITH FILL FROM (<query>)` in SQL, already says it.
- Refusing a non-field `V` in `SlayerQuery` validation.
- The printer's set-query refusal, `mcp/flavours` › "A query the printer refuses", `printed_statement`'s fallback and
  `slayer/inspect/learnings.py`: DEV-2570's (recorded in its issue body).
- The JSON query's own error for a non-field `V`, `PER` syntax, and what any fill means.
- Docs: the documented form `WITH FILL [FROM (<query>) | FROM <field>]` is unchanged.

## Decisions

1. **A `V` that is no field: the printer writes it, the statement reader refuses it.** Weighed: (a) that;
   (b) `SlayerQuery` validation refuses it, a second syntactic copy of the engine's rule and a stored query failing
   to load instead of failing to run; (c) make list and expression fills real, a new engine feature with new
   semantics text. Taken: (a). `(user)`
2. **The issue's "Done when" is met narrowly.** `lang/printer` keeps the set-query exception and `mcp/flavours`
   keeps its fallback; DEV-2570 removes both. Weighed: land after DEV-2570 and remove them here. `(user)`
3. **Merge order: DEV-2841, then this, then DEV-2570.** The plan is written on DEV-2841's end state. `(user)`
4. **Test alignment.** `tests/test_slayer_sql_group_fill.py` `MALFORMED["from a literal"]` expects the fill-field
   error (`MeasureTypeError`) instead of the syntax error, and joins the cases asserting the message names `FILL`.
   The test DEV-2841 adds for "A fill of written values is refused" is rewritten for that scenario's new body.
   `(user)`
5. **The `GROUP BY` key reads its `FROM` as the `PER` key does, with one shared bind check.** Two rules for two keys
   has nothing for it. `(default)`
6. **`V` keeps its own parentheses when printed.** No stripping rule is needed once a `(` that opens no query is an
   expression. `(default)`
7. **The refusal keeps two wordings:** the statement's `MeasureTypeError` ("a fill field is a column the statement
   reads", fix `WITH FILL FROM (<query>)`) and the JSON query's `PartitionKeyError`, per Principle 17. `(default)`
8. **No docs change.** Only the error for a wrong `FROM` differs. `(default)`
9. **Which parenthesis opens a fill query:** the one whose first word past the opening parentheses is `SELECT` or
   `WITH`, as today, so `FROM ((SELECT …))` stays a fill query. Replaces an earlier draft ("`(` directly followed by
   a query start") that would have broken it. `(codex)`
10. **`V` is written by the writer's existing rule for expression text:** in parentheses where a top-level clause
    word or comma would end it (`FROM (order)`, `FROM ([10, 20])`). `(codex)`
11. **`V` prints as the query reads it, comments dropped.** `fill_call_parts` already blanks them; no change.
    `(codex)`
12. **A round trip of a fill is judged by generated SQL and rows, not by the converted entry's text**, which is the
    bound `V`'s (`customers.id` for `(customers.id)`). The two older cases of "A JSON fill prints as SQL" keep
    "each parsed query equals its JSON query". `(codex)`
13. **`V` is among the texts the printer analyses and rewrites**, as a dimension's is: after DEV-2841 its catalog
    rules (a bare name `FROM` would capture, a dataset an alias hides) apply to `V`. `(codex)`
14. **A `V` starting `(SELECT …` being misread as a fill query.** `rejected (codex)`: `SlayerQuery` refuses such a
    `V` as unparseable, so the printer never writes one.
15. **A bare name spelled SELECT or WITH prints double-quoted**, in every text the printer writes, as a statement
    writes any keyword name; parentheses cannot save it, since a ( before it opens a query. Found while implementing.
    `(user)`
16. **An order key the printer qualifies writes its population's name as a statement writes any name**,
    double-quoted when it needs quotes. Found while implementing. `(user)`
17. **A quoted SELECT or WITH name takes its declared spelling when the printer has a catalog**, as written
    otherwise: a statement matches a quoted name exactly, so `count(SELECT)` over a field `select` prints
    `count("select")`. Quoting the written spelling breaks the round trip for another case. `(default)`

## Risks / Trade-offs

- DEV-2841's `lang/printer` text may change before it merges → task 1.2 re-copies the two requirements from the
  merged corpus and re-applies the three edits named in Context.
- A printed statement can exist for a query that cannot run → it is refused when converted, as its JSON query is
  when bound; a SQL-flavour `inspect` of such a stored query shows a statement instead of raising.
- `GROUP BY k WITH FILL FROM 1` changes error class (syntax → `MeasureTypeError`) → still a typed error before any
  database is read; spec and test aligned.
