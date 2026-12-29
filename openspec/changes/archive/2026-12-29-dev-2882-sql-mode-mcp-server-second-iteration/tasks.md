## 1. Tests first

- [x] 1.1 Pin the JSON flavour before any change: a golden of its listed surface (instructions, descriptions, schemas) and of its nine topic bodies in order, taken from the current code; verify the test passes on the unchanged tree
- [x] 1.2 SQL `query` signature: listed schema is `sql`, `data_source`, `format` with `sql` required; `query`, `refine`, `result_binding` refused as undeclared; no `sql` / `sql=null` fails naming `sql` alone; each unlisted argument answers as on the JSON flavour; verify the tests fail for the missing behaviour only
- [x] 1.3 Listed arguments of the six companion tools per the `mcp/flavours` table, and every unlisted argument still accepted with the JSON flavour's result; verify as 1.2
- [x] 1.4 Leakage: no listed term in the SQL instructions, seven descriptions, their schema descriptions or `help:sql_queries`; none in the replies to the six refused statements; `recommend_population` markdown names `FROM`, JSON keys unchanged; verify as 1.2
- [x] 1.5 Help sets: the `sql` catalog is `sql_queries`, `datasets`; composition overriding `time` on it is refused; every SQL-set example runs; the reference holds each required construct and none of the dropped headings; SQL-set links name only its two topics; verify as 1.2
- [x] 1.6 JSON-only ids on a SQL catalog: inspect, search entities, a stored memory's links and linked entities, a save through a SQL surface (stored as `help:sql_queries`, non-deprecation warning), an unknown id, retired ids; verify as 1.2
- [x] 1.7 Functions: every engine function is in the standard set or named in the reference, never both; the reference names none the engine lacks; every example call in the function section runs; the SQL surface lists no function names; the JSON `metrics` list is unchanged; verify as 1.2
- [x] 1.8 Seeded help rows: `help.time` and `help.joins` stay hidden and unwritable on a server of each flavour; verify as 1.2
- [x] 1.9 Other surfaces: REST, CLI and Python client `inspect` of a help topic and of a stored query return what they return today; the SQL `query` records the same usage operation, dry-run mark, warnings and error classes as the JSON one for the same statement; verify the tests pass now and still pass at the end
- [x] 1.10 Align the existing flavour tests with the delta specs (`tests/_mcp_flavours.py`, `test_mcp_flavour_schemas.py`, `test_mcp_flavour_texts.py`, `test_mcp_flavour_examples.py`, `test_help_flavours.py`, `test_help_catalog.py`, `test_mcp_undeclared_arguments.py`, `test_mcp_slayer_sql.py`, `test_mcp_surface_report.py`): each change is the one its MODIFIED or REMOVED requirement states; verify by listing each file and changed scenario in the commit message

## 2. The SQL `query` function and listed arguments

- [x] 2.1 Register a separate `query` function for the `sql` flavour taking `sql` (required) and the wrapper arguments, running through the same statement runner; verify 1.2 passes and 1.9's usage test passes
- [x] 2.2 Add a per-flavour listed-argument set for each of the six companion tools and pass it at registration, recording the full accepted set before narrowing; verify 1.3 passes
- [x] 2.3 Write the SQL flavour's instructions and `query` description as design.md decision 10 gives them, and one or two sentences for each companion tool, describing a listed argument only where its name and type do not say it; drop the `sql` argument's description and the stale "AGG takes a saved metric only"; verify 1.4's surface part passes and `poetry run python scripts/mcp_surface_report.py --flavor sql --toolset query` prints the new sizes
- [x] 2.4 Make `recommend_population`'s description and markdown result speak of `FROM` on a SQL server; verify 1.4's recommendation scenario passes

## 3. Help sets

- [x] 3.1 Move the nine topic files to `slayer/help/content/json/` with their paired examples resolved to the JSON block, and remove the pairing mechanism; verify 1.1's topic golden still passes
- [x] 3.2 Write `slayer/help/content/sql/sql_queries.md` to the section list of `help/topics` "The SQL set's statement reference", using design.md decision 7's wording for joins and `AGG`; verify 1.5 passes
- [x] 3.3 Write `slayer/help/content/sql/datasets.md` from the JSON set's, with statement examples and links only to the SQL set; verify 1.5 passes
- [x] 3.4 Add the standard-SQL function-name set beside the engine's function sets and write the reference's function section; verify 1.7 passes
- [x] 3.5 Read a JSON-only topic id as `sql_queries` on a `sql` catalog in the catalog's lookup, the memory link canonicaliser and linked-entity resolution, with the non-deprecation warning on save; verify 1.6 passes
- [x] 3.6 Hide and refuse the seeded help rows of both built-in sets whatever the catalog; verify 1.8 passes

## 4. Docs, budgets and gates

- [x] 4.1 Add to `docs/reference/mcp.md` a section for the SQL flavour's seven tools (the arguments each lists; the help set `sql_queries`, `datasets`) and update the flag table's "Both are accepted"; verify `poetry run pytest tests/test_docs_guards.py`
- [x] 4.1a Delete `scripts/gen_mcp_reference.py`, moving `TOOL_GROUPS` into `scripts/mcp_surface_report.py`; verify `tests/test_mcp_surface_report.py` (which imports it from there) passes
- [x] 4.2 Update `docs/upgrading/help-and-search.md` (a SQL catalog has `sql_queries` and `datasets`; overriding another topic is refused) and any doc naming the shared topics per flavour; verify `poetry run pytest tests/test_docs_guards.py`
- [x] 4.3 Re-pin the SQL total-surface budget to the measured size plus about 1%, leaving the JSON budget as it is; verify `tests/test_mcp_flavour_budget.py` passes
- [x] 4.4 Run the local test scope (`la-affected-tests --base main` plus the MCP and help suites), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check` and `openspec validate dev-2882-sql-mode-mcp-server-second-iteration --strict`; verify all pass
