## 1. Base

- [ ] 1.1 Merge `origin/main` and check that DEV-2914 and DEV-2916 are on it (`git log origin/main --oneline` names
      both); if either is missing, stop and ask before writing or implementing anything for cases 1 and 2
- [ ] 1.2 Re-read the refusals this change builds on as they landed (the relationship-name head's fix, the `UNNEST(x)`
      call's hint, the `UNNEST` alias hint, the reserved-word message) and compare each with the scenarios of
      `lang/readings`; a scenario that no longer matches is presented as a plan edit, verified by a probe on the
      list fixtures

## 2. Tests (failing first)

- [ ] 2.1 `lang/readings`: one test per scenario on `tests/_list_fix_fixtures.py` (DuckDB), `orders`' relationship
      named `buyer`; verified by the tests failing for the missing behaviour only
- [ ] 2.2 The property test: for each of the four refusals, the statement with `written` replaced by `read_as` no
      longer raises it; verified failing because no refusal carries a reading yet
- [ ] 2.3 First-refusal tests: a later failure in the parser, in positional binding, in the lowering, in a nested
      query and in the engine's checks, each comparing the error text with the strict run's
- [ ] 2.4 `lang/entry-point`: `forgiving` off by default on `execute_slayer_sql` and its synchronous twin
- [ ] 2.5 `mcp/query-tool`: the flavour × mode × format matrix; warning order beside the truncation warning; `ossie`;
      a memory save and a dataset save refused in each flavour, nothing stored
- [ ] 2.6 Every other door refuses with the fix: REST, the CLI, the Python client local and remote, the Postgres wire,
      Flight SQL
- [ ] 2.7 `read_as` round-trips through the warning union (REST response read back by the remote client) and is
      emitted as a Python warning

## 3. Core

- [ ] 3.1 `Reading(written, read_as)` and the `read_as` warning payload in `slayer/core/warnings.py`, in
      `AnySlayerWarning`, with its Python warning class; 2.7 passes
- [ ] 3.2 A statement refusal carries an optional reading (`slayer/core/errors.py`), its fix naming `read_as`
- [ ] 3.3 The parser reads a reserved word after an explicit `AS` as that name quoted when asked, recording the
      reading, and otherwise refuses carrying it (`slayer/core/syntax.py`); the case-4 scenarios pass

## 4. Lowering

- [ ] 4.1 One function forks between refusing and reading: given an error and its reading, it records the reading and
      returns `read_as` under `forgiving`, else raises; no refusal site tests `forgiving` itself
- [ ] 4.2 Case 3: `.value` off a list `UNNEST` operand's alias builds its reading (`<alias>` or `<alias>.<column>`)
- [ ] 4.3 Case 2: `UNNEST(x)` as a call builds its reading when every call of the query has the same list argument
- [ ] 4.4 Case 1: the relationship-name head's refusal builds its reading from its fix; the ambiguous one builds none
- [ ] 4.5 `Conversion` carries the readings made, one per distinct pair; the `lang/readings` scenarios pass

## 5. Entry point and MCP

- [ ] 5.1 `forgiving` on `execute_slayer_sql`, its synchronous twin and `convert`; ignored under `ossie`; a forgiving
      run that recorded a reading and is refused before a database is read converts again strictly and raises that
      refusal; 2.3 and 2.4 pass
- [ ] 5.2 `run_statement` passes `forgiving=True` for the MCP `query` tool only; `stored_queries` never does; 2.5 and
      2.6 pass

## 6. Docs and gates

- [ ] 6.1 `docs/concepts/queries.md`: `read_as` where the warning kinds are listed, in one sentence
- [ ] 6.2 Local test scope (`la-affected-tests --base main`), `poetry run ruff check slayer/ tests/`,
      `poetry run basedpyright` (no new errors), `poetry run la-arch-check`, `openspec validate
      dev-2926-mcp-a-refused-slayer-sql-statement-with-one --strict`: all green
