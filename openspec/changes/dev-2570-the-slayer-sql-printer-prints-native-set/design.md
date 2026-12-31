## Context

The printer refuses a stage list holding a `SetQuery`. The converter cannot read a set operation back as the stages
it was printed from: every operand becomes a new projection stage with minted column keys, a chain of three operands
nests pair by pair, and a CTE holding a set operation loses its name. Probed on DuckDB at `1154d0c5b`.

Principles that apply (`architecture/system.arc42.md` §3): 8 (the printer builds `SetOperation` / `SqlQuery` trees
and `render_statement` writes them; no text is composed), 13 (the statement converts through `lang` only), 16 (names
the statement declares are kept, none replaced by a minted one), 17 (refusals name the statement's own text), 6. No
arc42 or model edit: `lang -> core` is the only edge used. No capability is added.

Merge order: DEV-2841, then DEV-2961, then this change. DEV-2841 modifies the `lang/printer` requirements this change
touches, removes `native_names` from every printed query, prints `AGG(<call>)` on every outermost aggregation and a
dotted-reference metric bare. DEV-2961 removes the printer's refusal of a fill whose values are no field, its clause
and its scenario "A fill of written values is refused". The deltas here are written against today's corpus, with the
text this change must end with: no exception in the printer's requirement.

## Goals / Non-Goals

**Goals:**
- Every stage list holding set queries prints as one statement and converts back to the same stages.
- One reading of a set operation for written and printed statements.
- The printer's requirement names no refusal; the MCP fallback to JSON is gone.

**Non-Goals:**
- Printing a fill whose values are no field (DEV-2961).
- The text query stages print as (DEV-2841).
- An order entry of a set query that names no result column. The printer reads no catalog and prints it as written;
  the statement fails when run, as the JSON query does (`queries/set-operations`). It is no refusal of the printer.

## Decisions

1. **An input prints as `SELECT * FROM <stage>`, and the converter reads the whole of one CTE as its stage.**
   Weighed against a new `TABLE <stage>` form, which would leave existing statements converting as before but give
   two spellings SQL defines as equal different conversions. (user)
2. **The fill refusal is tracked in DEV-2961 and not printed here.** Weighed against printing it here, which needs a
   spelling decision unrelated to set queries. (user)
3. **This change merges after DEV-2841.** (user)
4. **The requirement "Every native query prints as one statement" is removed and added back as "A native query or
   stage list prints as one statement".** A MODIFIED requirement cannot drop the scenario "A set query is refused".
   Weighed against keeping that title over a body saying the query prints. (user)
5. **The MCP fallback to the JSON query is removed here, and this change merges after DEV-2961 too.** Weighed against
   removing it with no ordering (a fill-backed dataset would fail to inspect until DEV-2961 merged) and keeping it
   with a stated reason (code no valid query reaches). DEV-2570 is blocked by DEV-2841 and DEV-2961 in Linear. (user)
6. **"Stored queries are printed in the flavour's language" is removed and added back as "A stored query is printed
   in the flavour's language".** The only way to drop its scenario "A query the printer refuses", as in 4. (default)
7. **Inputs are CTE references, never inlined bodies.** Inlining loses the stage's name, so the generated SQL
   differs. (default)
8. **A chain of one operator with the same `ALL` converts to one set query.** The only reading under which a set
   query of three inputs round-trips. (default)
9. **A final set query's `name` prints as the trailing setting `WITH (name = …)`.** The name changes the generated
   SQL, and a CTE around the set query would be another stage list. Other settings stay refused. (default)
10. **A set query carries no `native_names`.** It reads only its inputs' columns. (default)
11. **The converter's readings apply to every statement.** A reading for printed text only would give one text two
    meanings. (default)
12. **`tests/test_set_query.py` runs under `strict_round_trip(rows=True)` in the default suite.** The harvest alone
    blocks nothing until DEV-2952. (default)
13. **The whole-CTE reading holds only for an operand that reads a declared CTE; an operand over a dataset keeps its
    own stage.** A set query's inputs are entries of its list. (codex)
14. **The operand is the CTE's stage only when its columns are exactly the CTE's returned columns, in order and under
    their names; a carried column is none of them.** (codex)
15. **Inside a correlated subquery nothing changes: every operand keeps a stage of its own and a chain converts pair
    by pair.** The lowering keys and ranks those operands. (codex)
16. **Round trips cover quoted and reserved column names and `NULLS FIRST`, `LAST` and `DEFAULT`.** (codex)
17. **An order entry holding an expression gets no conversion.** rejected (codex): `queries/set-operations` requires
    `order` to name the result's columns, so it is no valid set query before or after printing.
18. **The typing scenarios of `lang/set-operations` run again through `SELECT * FROM <cte>` operands, for each
    operator.** (codex)
19. **Date and timestamp combinations get no new test.** rejected (codex): the spec defines no such case and the
    typing code is not touched.
20. **The CTE-order golden holds a set query declared before its inputs, one of them a set query.** (codex)
21. **Scenarios name the exact converted shape: a generated stage is `sql_stage_<n>`, as the converter names any
    stage the statement does not.** (codex)
22. **The removed fallback's other readers are in scope: `backing_query` in `slayer/inspect/dataset_render.py` and
    `tests/test_stored_statement_stores.py`.** (codex)
23. **The harvest gate runs over every unit-test file in which a set query or a set operator is written, found by
    grep, not a fixed list of four.** (codex)

## Risks / Trade-offs

- A dataset saved from a statement whose set operands are `SELECT * FROM <cte>`, or a chain of three or more, gets
  the "stored statement converts to a different query" warning until saved again → accepted; the stored query runs.
- Goldens pinning the SQL emitted for such statements change (fewer stages, same rows) → re-blessed with the change.
- The deltas are written before DEV-2841 and DEV-2961 merge → tasks 1.x re-base them and the goldens.
- The harvest may show failures of another family under the set-query refusal → each is brought to the user, never
  excepted or narrowed here.
