## 1. Base

- [x] 1.1 Merge `origin/main` and check that DEV-2914, DEV-2916 and DEV-2841 are on it
- [x] 1.2 Re-read the refusals this change builds on as they landed and compare each with the scenarios of
      `lang/readings`; verified by a probe on the list fixtures (design.md, Context)

## 2. Tests (failing first)

- [x] 2.1 `lang/readings`: one test per scenario on `tests/_list_fix_fixtures.py` (DuckDB), built as
      `list_engine(datasets=named_edge_datasets("buyer"), statements=())`; verified by the tests failing for the
      missing behaviour only
- [x] 2.2 The property test: for each of the four refusals, the statement with the reading made by hand no longer
      raises it; verified failing because no refusal carries a reading yet
- [x] 2.3 First-refusal tests: a later failure in positional binding, in the lowering, in a nested query and in the
      engine's checks, each comparing the error text with the strict run's, the database sealed
- [x] 2.4 `lang/entry-point`: `forgiving` off by default on `execute_slayer_sql` and its synchronous twin
- [x] 2.5 `mcp/query-tool`: the flavour × mode × format matrix; warning order beside the truncation warning; `ossie`;
      a memory save and a dataset save refused in each flavour, nothing stored; a spy on `execute_slayer_sql`,
      `describe_slayer_sql` and `describe_slayer_sql_parameters` shows `forgiving` passed by the MCP `query` tool and
      the Postgres wire only
- [x] 2.6 The strict doors refuse with the fix: REST, the CLI, the Python client local and remote, Flight SQL (its
      run and its schema)
- [x] 2.7 `read_as` round-trips through the warning union (REST response read back by the remote client) and is
      emitted as a Python warning
- [x] 2.8 `lang/statements`: the `UNNEST` call's refusal beside a join and over a path names its argument as written;
      verified failing on `UNNEST(_rows._r1)` and on `DistinctDimensionValuesError`
- [x] 2.9 `facade/statements`: the Postgres wire, simple and extended protocol: rows, one NOTICE `01P01` per reading,
      none on `Describe`, a prepared statement executed twice, a still-refused statement's SQLSTATE, `ossie`

## 3. Core

- [x] 3.1 The reading and the `read_as` warning payload in `slayer/core/warnings.py`, in `AnySlayerWarning`, with its
      Python warning class; 2.7 passes
- [x] 3.2 A statement refusal carries an optional reading (`slayer/core/errors.py`), its fix stating the rewrite

## 4. Lowering

- [x] 4.1 One function forks between refusing and reading: given an error and its reading, it records the reading and
      returns what the caller goes on with under `forgiving`, else raises; no refusal site tests `forgiving` itself
- [x] 4.2 The `UNNEST` call is refused as a call, its argument as written, before the query is restated over a join's
      raw rows and before the plain-aggregate refusal; 2.8 passes
- [x] 4.3 `.value` off a list `UNNEST` operand's alias builds its reading (`<alias>` or `<alias>.<column>`)
- [x] 4.4 A query's `UNNEST` calls over one list argument build their reading, the alias in place of each call and one
      `CROSS JOIN UNNEST(<x>) AS <alias>` added to its `FROM` before the `FROM` is lowered; the alias is the fix's
- [x] 4.5 The relationship-name head's refusal builds its reading from its fix; one whose fix names more than one path
      builds none
- [x] 4.6 The plain aggregate over a path builds its reading `AGG(<aggregate>)`, `written` as the author wrote it
- [x] 4.7 `Conversion` carries the readings made, one per distinct pair; the `lang/readings` scenarios pass

## 5. Entry point and doors

- [x] 5.1 `forgiving` on `execute_slayer_sql`, its synchronous twin, `convert`, `describe_slayer_sql` and
      `describe_slayer_sql_parameters`; ignored under `ossie`; a forgiving run that recorded a reading and ends in a
      typed error of the statement converts again strictly and raises that refusal; 2.3 and 2.4 pass
- [x] 5.2 `run_statement` passes `forgiving=True` for the MCP `query` tool only; `stored_queries` never does; 2.5 and
      2.6 pass
- [x] 5.3 The Postgres wire runs and describes with `forgiving=True` and writes one NOTICE per `read_as` warning on
      the run; Flight SQL is unchanged; 2.9 passes

## 6. Docs and gates

- [x] 6.1 `docs/concepts/queries.md`: `read_as` where the warning kinds are listed, in one sentence;
      `docs/interfaces/slayer-sql.md` and `docs/interfaces/pg-facade.md`: which doors read a refused statement, in one
      sentence each
- [x] 6.2 Local test scope (`la-affected-tests --base main`), `poetry run ruff check slayer/ tests/`,
      `poetry run basedpyright` (no new errors), `poetry run la-arch-check`, `openspec validate
      dev-2926-mcp-a-refused-slayer-sql-statement-with-one --strict`: all green
