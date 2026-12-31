No exact-wording tests (DEV-2916 rule): assert error type, place, the names and spellings a scenario lists, and the
absence of the terms it bans. The probed behaviour behind `lang/relations` › A list field's value member reads its
elements is in design.md (Decisions, first paragraph); extend `tests/_list_fix_fixtures.py` with a repeated element, an
empty list and a NULL list rather than building a second fixture.

Existing tests this change contradicts, to align with the plan:
`tests/test_slayer_sql_dotted_field_names.py::test_a_list_fields_element_spelling` (`tags.value` now runs; the refusal
scenario moves to another member), and any test asserting `stages[` in a statement's warning. Tests that pin native
wording (`tests/test_grammar_reading_cost.py`, `tests/test_dev1836_warning_collector.py`,
`tests/test_broadcast_deprecated_mode.py`) must stay green unchanged.

## 1. Tests (pr-tests)

- [x] 1.1 Failing tests for `lang/relations` › A list field's value member reads its elements (every scenario, DuckDB),
  and the modified › A dotted name headed by a field names the field's fix; verify they fail on HEAD
- [x] 1.2 Failing tests for `lang/relations` › A member read off an UNNEST alias names the alias and › Arguments after a
  relation name the variables setting, parser-level tests first for the latter
- [x] 1.3 Failing tests for `lang/statements` › A keyword after AS is an alias (every statement keyword but `with`,
  select and relation aliases, both conformances) and › A keyword-named alias refused bare names its quoted form
- [x] 1.4 Failing tests for `lang/statements` › An undefined variable names the variables setting (a statement's
  placeholder, a query-backed dataset's required variable, dry run and explain, native text unchanged)
- [x] 1.5 Failing tests for `lang/statements` › A select alias in a window partition names the expression to repeat;
  align `tests/test_slayer_sql_per.py` where it pins the old refusal's content
- [x] 1.6 Failing tests for `lang/entry-point` › A statement's errors and warnings use no internal term, with a
  datasource defining a custom granularity
- [x] 1.7 Failing tests for `lang/entry-point` › A statement's warnings name a statement part, one case per located kind
- [x] 1.8 Extend `tests/test_law_errors_speak_query_language.py`: every warning kind carrying a place renders as a
  statement part; no statement error or warning contains "Mode A" / "Mode B"; verify it fails on HEAD
- [x] 1.9 Failing tests for `mcp/query-tool` › A JSON reply's warnings carry their sentence and no empty field (both
  flavours, explain, dry run, every kind, REST unchanged)
- [x] 1.10 Failing tests for `mcp/flavours` › The SQL flavour shows how a statement passes a variable and reads a list
- [x] 1.11 Codex review of the tests against this change; resolve findings with the user
- [x] 1.12 Failing tests for `mcp/response-row-cap` › An explain plan and a dry run are never cut, and the modified
  scenarios; align `tests/test_mcp_row_cap.py::TestExplainDryRun::test_large_explain_plan_capped`,
  `tests/test_mcp_response_size_cap.py::test_fixed_content_over_the_ceiling` (its `explain` case),
  `::test_a_size_cut_with_explain_states_the_total` and
  `tests/test_slayer_sql_row_cap.py::test_an_explain_plan_is_cut_like_rows`

## 2. Parser (`slayer/core/syntax.py`)

- [x] 2.1 A keyword other than `with` as the alias after an explicit `AS`; the quoted-form message where a
  keyword-named alias is refused bare; verify 1.3
- [x] 2.2 Arguments after a relation name in `FROM` refused with the variables fix; verify 1.2
- [x] 2.3 One wording boundary for the expression reader's messages by the language being read; verify 1.6 and that the
  native-wording tests are unchanged

## 3. Statement scope (`slayer/lang`)

- [x] 3.1 Unqualified `<list>.value` read as the qualified path, where the list-member refusal is raised today, under
  `slayer`; the row-repeating refusal's fix names the `UNNEST` form; verify 1.1
- [x] 3.2 A member read off an `UNNEST` alias; verify 1.2
- [x] 3.3 A select alias in a window partition; verify 1.5
- [x] 3.4 The undefined-variable refusal in a statement's terms; verify 1.4
- [x] 3.5 The datasource's granularities in the `date_trunc` unit refusal; verify 1.6
- [x] 3.6 One placement rule for every located warning kind, replacing the per-kind restating; verify 1.7 and 1.8, and
  fix every other violator the extended law tests name

## 4. MCP surface

- [x] 4.1 JSON reply warnings with `message` and no empty field in `slayer/mcp/server.py`; verify 1.9
- [x] 4.2 `inspect` of a query-backed dataset shows the variables statement in the SQL flavour
  (`slayer/inspect/dataset_render.py`); the two sentences in `slayer/help/content/sql/00_sql_queries.md`; verify 1.10
- [x] 4.3 An explain reply skips the row cap and the size cap in `slayer/mcp/server.py` and in the engine's `row_cap`;
  verify 1.12

## 5. Architecture, docs and gates

- [x] 5.1 Apply design.md decision 6 to `architecture/system.arc42.md` §3.17, verbatim; `la-arch-check`
- [x] 5.2 Docs: `docs/interfaces/slayer-sql.md` — `<list>.value` against `UNNEST`, a keyword after `AS`, the variables
  setting for a saved query; `docs/reference/mcp.md` where it describes the caps under `explain`; grep `docs/` for the
  old behaviours; nav in `zensical.toml` unchanged unless a page is added
- [x] 5.3 Local test scope (`la-affected-tests`), `poetry run ruff check slayer/ tests/`, `la-typecheck` against the
  baseline, `la-arch-check`, `openspec validate dev-2916-mcp-surface-tuning-round-2-fixes-from-the --strict`
- [x] 5.4 Comment on DEV-2926: after this change `AS limit` / `AS nulls` are accepted on every door, so that candidate
  is closed; the other three stay candidates
- [x] 5.5 After the push, send the branch and commit to the DEV-2065 slayer-evals session (found with `ListAgents`) for
  the Opus 5.5 run on `slayer-sql`, the two ablation arms and the hold-out split; note that `c-first-order-cohorts`'
  prompt changed since the round-1 runs (DEV-2916's comment)

## 6. The capability list on by default

- [x] 6.1 Tests in `tests/test_mcp_ablation_switches.py`: an unset switch serves the capability line and equals
  `--no-function-names --capability-list`; `--no-capability-list` drops the line; the instructions stay under 1000
  characters for every combination
- [x] 6.2 Default on in the MCP server factory and the REST app factory; the `--capability-list` help text; the row in
  `docs/reference/mcp.md`; regenerate `docs/reference/cli.md`
- [x] 6.3 Tell the DEV-2065 slayer-evals session the default changed, so its capability-list arm needs no wrapper

## 7. Compact inspect lists a query-backed dataset's variables

- [x] 7.1 Tests in `tests/test_mcp_sql_variables_shown.py`: compact inspect of a query-backed dataset lists its
  required variable in both flavours and both formats, and a defaulted one as optional; the SQL flavour shows the
  statement, the JSON flavour none; a datasource's listing shows the variables and no statement
- [x] 7.2 The skeleton reads the backing query's variables (`slayer/inspect/dataset_render.py`); the SQL flavour's
  dataset skeleton carries the statement (`slayer/inspect/service.py`)
- [x] 7.3 Reply on CodeRabbit's compact-inspect thread with the commit
