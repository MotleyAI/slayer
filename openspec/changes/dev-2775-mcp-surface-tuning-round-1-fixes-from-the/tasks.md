Never commit the uncommitted `2.7.0.dev0` version bump (`pyproject.toml`, `examples/comparisons/README.md`,
`matrix.json`, `matrix.yaml`): it belongs to the DEV-2769 session. Stage only this change's files.

## 1. Tests (pr-tests)

- [x] 1.1 Failing tests for `lang/entry-point` › A statement's list refusal or warning reads the elements with UNNEST:
  every scenario, on DuckDB (native lists) via a fixture with numeric and text list fields; assert error type, place,
  `CROSS JOIN UNNEST(` present, `.value` absent, no minted name; verify they fail on HEAD
- [x] 1.2 Strengthen `tests/test_law_errors_speak_query_language.py`: a `QueryTypeError` construction site whose free-text
  advice spells a list element `.value` fails the law; verify it fails on HEAD naming the list refusals
- [x] 1.3 Failing tests for `lang/relations` › A dotted name headed by a field names the field's fix and › A list field
  read as a relation names the UNNEST form: every scenario, plus a member name that is also a column; verify they fail
  on HEAD (or pass where they pin unchanged resolution)
- [x] 1.4 Failing tests for `lang/statements` › An unknown function is refused at its call, the two UNNEST scenarios, and
  a regression that `XYZZY(...)` still lists the known functions; verify they fail on HEAD
- [x] 1.5 Failing tests for `mcp/response-row-cap`: the ceiling scenarios in markdown, csv and json, both caps, fixed
  content over the ceiling, explain, dry run, notice last and single, `total_rows` round-trip; verify they fail on HEAD
- [x] 1.6 Failing tests for `mcp/flavours` › The SQL flavour takes two ablation switches (CLI `mcp` and `serve`, both
  factories, the JSON refusal before the store opens, the surface-size report) and the modified function-names rule
- [x] 1.7 Failing tests for `mcp/tool-surface` › Search hits leave out their empty fields (both flavours, compact and
  full, memory hit with a query, `false` / `0`, empty reply) and the instructions limit with the capability line
- [x] 1.8 Codex review of the tests against this change; resolve findings with the user

## 2. List remedies (engine + lang)

- [x] 2.1 Add one `RemedyKind` per list-refusal wording in `slayer/core/errors.py` with native renderings equal to
  today's text; raise the list refusals in `slayer/engine/elaborate_env.py` and `slayer/engine/binding.py` with typed
  remedies; existing native list tests stay green
- [x] 2.2 SQL renderings in `slayer/lang/remedies.py` (`CROSS JOIN UNNEST(<field as written>) AS e`, neutral wording for a
  non-field operand); order-key summary names the list field; verify 1.1 and 1.2 pass
- [x] 2.3 Restate the two list warnings in a statement through `warning_in_sql`; verify the warning scenario of 1.1

## 3. Statement scope errors (lang)

- [x] 3.1 Dotted name headed by a field in `slayer/lang/scope.py` / `lower.py`, only where an unknown-column error is
  raised today; type-specific fixes with date vs timestamp units; verify 1.3 passes
- [x] 3.2 `FROM <relation>.<list field>` relation error with the UNNEST fix; verify its 1.3 scenario
- [x] 3.3 `UNNEST` called in an expression refused with the typed construct error before the unknown-function error;
  verify 1.4 passes

## 4. MCP surface

- [x] 4.1 `search` per-hit filter on both serialization paths in `slayer/mcp/server.py`; verify 1.7 search scenarios
- [x] 4.2 20,000-character ceiling beside `_MCP_ROW_CAP` with whole-row cuts per format; `ResponseTruncationWarning`
  gains `total_rows` and the cut reason; paging hint per query language; verify 1.5 passes
- [x] 4.3 Ablation switches: flags on `slayer mcp` and `slayer serve` (`slayer/cli.py`), arguments of
  `create_mcp_server` and the REST app factory (`slayer/api/server.py`), JSON-flavour refusal before the store opens,
  the `sql` argument's function-name description and the capability line in `slayer/mcp/texts.py`, the surface-size
  report's options; verify 1.6 and the instruction scenarios of 1.7 pass

## 5. Docs and gates

- [x] 5.1 Docs: the two `slayer mcp` / `slayer serve` flags in the CLI/configuration reference, the 20,000-character
  ceiling where the row cap is documented, `help:sql_queries` still accurate; nav in `zensical.toml` unchanged unless a
  page is added
- [x] 5.2 Tick DEV-2775's "findings and the trace each comes from" in the issue body with the traces of design.md
  decision 1
- [x] 5.3 Local test scope (`la-affected-tests`), `poetry run ruff check slayer/ tests/`, `la-typecheck` against the
  baseline, `la-arch-check`, `openspec validate dev-2775-mcp-surface-tuning-round-1-fixes-from-the --strict`
- [ ] 5.4 Tell the DEV-2065 session (`egor-dev-2065-slayer-evals-tune-slayer-m-ee`) the build is ready, naming the commit
  and the new flags
