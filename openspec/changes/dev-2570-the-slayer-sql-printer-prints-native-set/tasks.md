## 1. Order of merges

- [ ] 1.1 Before the PR is opened, `origin/main` holds DEV-2841 and DEV-2961 (both block DEV-2570 in Linear); if
      either is missing, stop and say so. Merge `origin/main`.
- [ ] 1.2 Re-base the `lang/printer` deltas on the merged text, reading the bodies (`openspec validate --strict`
      matches names only): the ADDED "A native query or stage list prints as one statement" takes DEV-2841's catalog
      sentences and its scenario "The catalog changes the text only where FROM would capture a name", and names no
      refusal; the two MODIFIED requirements take DEV-2841's text plus this change's set-query sentences and
      scenarios; "Every query the tests and the docs run" drops only DEV-2570 from the families it then names.
- [ ] 1.3 Tests citing `lang/printer › Every native query prints as one statement` or `mcp/flavours › Stored queries
      are printed in the flavour's language` (today `tests/test_stored_statements.py`,
      `tests/test_mcp_stored_query_printing.py`, and whatever DEV-2841 and DEV-2961 added) cite the new names.

## 2. Tests

- [x] 2.1 Printer goldens (`tests/test_slayer_sql_printer.py`), one per scenario added to "The printed statement has
      one canonical form" and "A set query prints". A golden pins the text after the CTE list, and each CTE's name
      and order; an input CTE's body is compared to nothing, since DEV-2841 changes how a query stage prints.
- [x] 2.2 `test_a_set_query_is_refused` becomes the golden for "A set query prints".
- [x] 2.3 Converter tests (`tests/test_slayer_sql_set_operations.py`), one per scenario of "A set operation converts
      to a set query over the stages it names", asserting the converted query list and the rows.
- [x] 2.4 Round trips (`tests/test_slayer_sql_round_trip.py`): the "Set queries" scenario with rows compared, and
      `stage_lists()` generating set queries: every operation with and without `all`, two and three inputs, a set
      query as the final entry, as a population and as another set query's input, with order, limit and offset. A
      test asserts the strategy can draw each of those.
- [x] 2.5 `tests/test_set_query.py` under an autouse `strict_round_trip(rows=True)`.
- [x] 2.6 `tests/test_mcp_stored_query_printing.py`: `test_a_set_query_dataset_falls_back_to_json` becomes
      `test_a_set_query_dataset_is_shown_as_a_statement`: one statement in markdown and in `format="json"`, no
      `stages`, and running the statement returns the dataset's rows.
      `test_a_set_query_dataset_shows_its_json_query_in_markdown` is removed with the fallback.
- [x] 2.8 `tests/test_stored_statement_stores.py`: the assertion `[printed] if printed is not None else []` becomes
      `[printed]`.
- [ ] 2.7 A test that pins the SQL emitted for a set-operation statement of the changed shapes, or the converted
      stages of one, is re-blessed; list each such file to the user before changing it.

## 3. Converter (`slayer/lang/lower.py`)

- [x] 3.1 A set operand that is the whole of one declared CTE is that CTE's stage, named by the CTE (`set_input`,
      `materialized`); a CTE the lowering would compose into its reader is staged under its name here.
- [x] 3.2 A chain of one operator with the same `ALL` gives one set query (`compound`, `set_input`).
- [x] 3.3 A CTE whose body is a set operation is a set query stage named by the CTE.
- [x] 3.4 `_structural_problem` accepts the setting `name` on a set operation that is the statement; the final set
      query takes it.
- [x] 3.5 Correlated subqueries and per-outer-row limits take none of 3.1 to 3.3.

## 4. Printer (`slayer/lang/printer.py`)

- [x] 4.1 `to_slayer_sql` prints set queries as `SetOperation` trees over `SELECT * FROM <input>`; the refusal goes.
- [x] 4.2 `_reading_order` orders a stage after its set inputs.

## 5. MCP fallback

- [x] 5.1 `printed_statement` (`slayer/engine/slayer_sql.py`) returns the statement and catches nothing;
      `query_payload` and `query_markdown` (`slayer/inspect/learnings.py`) lose their JSON branch for the `sql`
      flavour; `backing_query` (`slayer/inspect/dataset_render.py`) shows `stages` beside `sql` only for a stale
      stored statement; every other caller loses its `None` branch.
- [x] 5.2 Docs and help topics: grep `docs/` and `slayer/help/` for the fallback and for set queries not printing;
      update what is found.

## 6. Gates

- [x] 6.1 The harvest (`SLAYER_SQL_HARVEST=1`) over every unit-test file that writes a set query or a set operator
      (`grep -rlE 'SetQuery|"operation": |UNION|INTERSECT|EXCEPT' tests --include='test_*.py'`, less
      `tests/integration`; 65 files at `1154d0c5b`) reports no failure caused by a set query. Over
      `test_set_query.py`, `test_set_operation_emulation.py`, `test_slayer_sql_set_operations.py` and
      `test_slayer_sql_grouping_sets.py`, 274 of 342 tests failed on the refusal at `1154d0c5b`.
      A failure of another family is shown to the user with the issues searched; none is excepted here.
- [x] 6.2 `ruff`, `basedpyright`, `la-arch-check`, `openspec validate --strict`.
