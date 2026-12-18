## 1. Tests first (pr-tests)

- [ ] 1.1 Write failing tests for every scenario of the change's delta specs (`specs/**/spec.md`), one test per scenario, named after it; verify each fails for the missing behaviour, not a typo
- [ ] 1.2 Round-trip tests for the REST error body over every `SlayerSqlError` subclass and the issue's named classes (`results/errors`); verify they fail before the encoder/decoder exist
- [ ] 1.3 Typed parameter decoder tests: each type, zoned `timestamptz`, zoned `time` refused, exact decimal, null/bool, malformed typed values (design 27); verify they fail
- [ ] 1.4 Row-cap edge tests on the conversion: set operation, CTE / subquery limits, `OFFSET` alone, `FETCH`, `LIMIT $1`, multi-stage, `DESCRIBE`, explain, dry run (design 28, 29); verify they fail
- [ ] 1.5 MCP edge tests: `query=null`, `sql=""`, both, neither, `data_source` on a native query, form-specific errors kept (design 24, 33); verify they fail
- [ ] 1.6 List the existing tests that use `ossie-l3` / `ossie-l2` and would break on the deprecation warning; ask the user to approve their mechanical rename to `ossie`, then apply it; verify they pass unchanged otherwise

## 2. Engine and core

- [ ] 2.1 One `Conformance` enum `{slayer, ossie}` replacing `Conformance` and `SqlConformance`, with per-entry-point parsing of the deprecated spellings (design 21); verify the conformance scenarios of `queries/ossie-l3-binding` and `lang/entry-point` pass
- [ ] 2.2 `execute_slayer_sql(..., row_cap=None)` judging the outermost limit on the conversion, pushing `row_cap + 1` down, cutting rows-only results, adding the truncation warning (design 18, 28, 29); verify the `lang/entry-point` row-cap scenarios pass
- [ ] 2.3 The typed parameter form's one reader and one writer in core (design 27); verify the `lang/surfaces` parameter scenarios pass at the codec level
- [ ] 2.4 The REST error body's one encoder and one decoder in `slayer.core.errors` (design 26); verify the round-trip tests pass

## 3. Surfaces

- [ ] 3.1 MCP `query`: `sql`, `parameters`, `data_source`, exactly-one, `ignored_argument` warnings, `slayer|ossie` with deprecated spellings, the statement row cap, usage reporting via `observe` (design 13, 14, 24, 30, 34); verify `mcp/query-tool` and `mcp/response-row-cap` scenarios pass
- [ ] 3.2 MCP help topic `memory:help.sql` and the one-sentence tool-description pointer, within budget; verify the tool-surface budget tests and the help-topic scenario pass
- [ ] 3.3 REST `POST /sql` with its closed body and URL conformance; the typed error body on `/sql` and `/query` in the dispatch order of design 25; `?conformance=ossie` on `/query`; verify `lang/surfaces` and `results/errors` REST scenarios pass
- [ ] 3.4 CLI `slayer query --sql TEXT|@file|-`, `--parameters`, `--data-source`, strict refusals, `--conformance slayer|ossie` with deprecated spellings (design 15, 31, 32); verify the `cli/commands` scenarios pass
- [ ] 3.5 `SlayerClient.execute_slayer_sql` / `_sync`, local and remote; typed parameter writing; typed error raising for `query` too; `conformance="ossie"` on `query` / `sql` / `explain`; verify the client scenarios pass in both modes
- [ ] 3.6 Postgres-wire and Flight `slayer.conformance`: `ossie`, deprecated `ossie-l2` (NOTICE / server log), `SHOW` canonical; verify the `facade/conformance` scenarios pass

## 4. Docs and matrix

- [ ] 4.1 `docs/interfaces/slayer-sql.md`: drop "MCP, REST and the CLI do not take SLayer SQL yet", list the surfaces; verify by reading the page
- [ ] 4.2 `docs/reference/mcp.md`, `rest-api.md`, `cli.md`, `python-client.md`: the SQL doors, parameters' typed form, typed REST errors; verify `tests/test_doc_examples.py` passes
- [ ] 4.3 Respell every `ossie-l3` / `ossie-l2` in `docs/` to `ossie`, noting the deprecated spellings once per page; verify `grep -rn "ossie-l[23]" docs/` lists only those notes
- [ ] 4.4 `examples/comparisons/matrix.yaml` Q19 SLayer caveat → "Queries are schema-validated JSON or SLayer SQL."; regenerate `matrix.json` with `export_matrix.py`; verify the JSON diff is that cell only

## 5. Gates and archive

- [ ] 5.1 Run the local test scope, `ruff check slayer/ tests/`, `basedpyright` (no new errors) and `la-arch-check`; verify each is green
- [ ] 5.2 At archive, reword the Purpose of `openspec/specs/lang/conformance/spec.md` and `openspec/specs/queries/ossie-l3-binding/spec.md` to `ossie` (a delta cannot carry a Purpose); verify `openspec validate --all --strict` passes
