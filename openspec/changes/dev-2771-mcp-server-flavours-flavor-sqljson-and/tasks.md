## 1. Tests (pr-tests)

- [x] 1.1 Remove every test that asserts surface wording by equality, starts-with, ends-with, or the presence or
  absence of a prose phrase; a mixed test keeps its structural half. The user approved this list with the spec:
  the wording tests of `tests/test_mcp_surface_budget.py` (17, plus the keyword half of
  `test_instructions_within_budget…`), `test_dev2243_mcp_surface.py` (3), `test_dev2474_mcp.py` (1),
  `test_dev2475_tool_surface.py` (1, keep the budget and the `concept:<Concept>` token), `test_time_points_mcp_docs.py`
  (1), `test_mcp_documented_idioms.py` (1, the ordering test), `test_functional_emission.py` (the `sum_sq(field)`
  half), `test_mcp_slayer_sql.py` (1), `test_read_only_storage_mcp.py` (the exact `inspect` spelling half),
  `test_dev1858_mcp_query_tidy.py` (the `"refine" in description` half), `test_help_links.py` (2, the fixed
  headings), `test_time_dimension_string_surfaces.py` (1), `test_mcp_server_runtime.py` (the description equality),
  `test_memories_inspect.py:277`, `test_inspect_surfaces.py:317/335`, `test_extended_metadata_surfaces.py:306`,
  `test_dev1922_source_model_union.py:91/98`, `test_dev2102_extensions_ir.py:122/126`,
  `test_read_only_storage_cli.py:144`. Delete the verbatim strings and `EXAMPLE_OWNERS` of
  `tests/_mcp_idiom_fixtures.py`; the 40 behaviour tests of `test_mcp_documented_idioms.py` keep their inputs as
  plain test data. A wording test found outside this list needs the user's approval, naming the file and the
  change. Verify: `grep` finds no test comparing a description, the instructions or a help body with a prose
  literal, and the tool-title test still pins the table.
- [x] 1.2 Switch tests: flavour and toolset by flag, by environment variable and by factory argument; the flag
  wins; an unknown value is refused before the store is opened; `pg-serve` and `flight-serve` refuse the flags;
  `--help` lists the values and variables. Verify: they fail before implementation.
- [x] 1.3 Toolset tests: the seven tools, the five under read-only storage, an unlisted tool fails as unknown,
  titles and hints equal the annotation table's rows. Verify: they fail before implementation.
- [x] 1.4 Schema tests per flavour: the exact advertised argument set; the SQL flavour lists none of the query
  object's definitions; every argument of the full set is accepted in both flavours with equal results; a
  per-field argument is refused in both. Verify: they fail before implementation.
- [x] 1.5 Text structure tests, parametrised over flavour × toolset × read-only: instructions shorter than 1,000
  characters with a resolving help call and `search`, `inspect`, `query` in order; descriptions at most 2,048;
  every top-level parameter described; no text names an unserved tool; every `help:` pointer resolves and the
  shape-topic pointer is the flavour's own; the advanced shapes' descriptions are one line with a resolving
  pointer; the token-owner table per flavour (tokens are language tokens, never prose); the listed function names
  equal the engine's sets and none is unknown; no example groups by an `_id` column. Verify: they fail before
  implementation.
- [x] 1.6 Example tests: a collector extracts every example call from the instructions, descriptions, input schemas
  and help bodies of each flavour and runs it on a seeded engine (sqlite and duckdb, unit tests); each uses the
  flavour's language and emits no `deprecated_input` warning; both versions of every shared-topic pair return equal
  rows. Verify: they fail before implementation.
- [x] 1.7 Budget test: one total per flavour with `--toolset all`, each at most 62,000 for now, computed with the
  report's own function; the report prints its configuration and follows `--flavor` and `--toolset`. Verify: the
  flavour and report tests fail before implementation.
- [x] 1.8 Help tests: nine topics in order in both flavours with the two shape topics identical across flavours;
  a catalog's flavour, kept by `compose`; the two factories refuse a catalog of another flavour; a server without
  a catalog serves its flavour's; `help:queries` and `help:sql` in `inspect`, in search `entities`, in a saved
  memory's link and as an override key, each with its deprecation warning; a retired anchor resolves; every entry
  of both rename tables has a live destination; shared topics hold one language per catalog and equal text outside
  the examples. Verify: they fail before implementation.
- [x] 1.9 Statement-input tests, on MCP (both flavours), REST, the CLI and the Python client (local and remote):
  a memory saved with a statement, a search by a statement, a dataset created and edited with a statement; a
  statement that does not parse; the three refusals with nothing stored. Verify: they fail before implementation.
- [x] 1.10 Printing tests: a memory's example query and a query-backed dataset on a SQL-flavour server, in markdown
  and in `format="json"`, each printed statement returning the stored query's rows; a two-stage query as one
  statement; a native set query falling back to JSON; the JSON flavour and REST unchanged. Verify: they fail before
  implementation.
- [x] 1.11 Caveat tests: for each caveat the rewrite removes that guards against a mistake, a test that the mistake
  is answered by an error or warning naming the fix, in a query object and in a statement. Start with the window
  duration in words and the rank without a direction; add one per caveat as task 4.1 lists them. Verify: each new
  test fails where today's message does not name the fix.

## 2. Switches and registration

- [x] 2.1 Add the flavour and toolset enumerations to `slayer/core/enums.py` and the strict parser, the two flags
  and the two variables to the shared flag registration in `slayer/cli.py`; extend `ToolConfig`. Verify: task 1.2's
  tests pass.
- [x] 2.2 Add `flavor` and `toolset` to `create_mcp_server` and `create_app`; filter tools by toolset in the
  registrar. Verify: task 1.3's tests pass.
- [x] 2.3 Remove the unadvertised arguments from the listed `query` schema per flavour while the handler keeps
  accepting them. Verify: task 1.4's tests pass.
- [x] 2.4 Build the server instructions and the server description from the served tool set, with the
  1,000-character check at build. Verify: the instruction tests of task 1.5 pass for every combination.

## 3. Help

- [x] 3.1 Give `HelpCatalog` a flavour, `builtin_catalog` a `flavor` argument, and the loader the flavour-tagged
  example blocks. Verify: the catalog tests of task 1.8 pass.
- [x] 3.2 Rename the two shape topics; add the retired-topic and retired-anchor tables, resolved in the catalog's
  lookup and in `compose`'s override keys, with the deprecation warning on every reader. Verify: the rename tests
  of task 1.8 pass.
- [x] 3.3 Refuse a catalog of another flavour in the two factories; `slayer serve` serves its flavour's catalog on
  REST too. Verify: the factory tests of task 1.8 pass.

## 4. The rewrite

- [x] 4.1 Inventory every caveat in the current instructions, descriptions and field texts. For each, record here
  whether an error or warning already names the fix, whether its message is fixed in this change, or whether it
  moves to help. Verify: the list is recorded under this task and task 1.11 has one test per fixed message.
  Inventory:
  - `window=` "never '3 months'": `WindowDurationError` named only `'1y2m3w5d6h7min8s'`; its suggestion now names
    `'90d'` and `'3m'` (fixed here; tested in `tests/test_removed_caveat_errors.py`).
  - `rank` / `dense_rank` "direction required": the error already names `direction='asc'` and `direction='desc'`
    (tested there).
  - Transforms "need a time dimension": `TimeAxisError` already names the fix (add a time dimension or set
    `main_time_dimension`).
  - "An aggregate inside a computed dimension needs partition_by=": `ComputedDimensionError` already names it.
  - `distinct_dimension_values: false` "needs empty metrics": `DistinctDimensionValuesError` already names it.
  - "A placeholder in a name position is an error": the variables error already names the quoted fix.
  - No failure behind them, moved to help (decision 13): when a stage is needed (`help:json_queries#stages`); always
    alias a conditional aggregate (`#names`); group by readable labels and return only the columns asked for
    (`help:intro`); a limit never cuts a list asked for in full (`help:intro`, `help:workflow`); `month(x)` is a
    number (`help:time`); never widen `date_range` for look-backs (`help:time`); inspect a field before filtering
    on it (`help:workflow`); dataset authoring rules of `create_dataset` / `edit_dataset` (`help:datasets`).
- [x] 4.2 Write the server instructions and the `query` description and fields for the JSON flavour, with the
  function names on `metrics` and the advanced shapes at one line each. Verify: tasks 1.5 and 1.6 pass for the JSON
  flavour.
- [x] 4.3 Write the `query` description and fields for the SQL flavour, starting from the drafted cheat sheet in
  the issue comment, with the function names on `sql`. Verify: tasks 1.5 and 1.6 pass for the SQL flavour.
- [x] 4.4 Rewrite the other 27 tool descriptions and their parameter texts, flavouring `recommend_population`,
  `save_memory`, `search`, `create_dataset` and `edit_dataset`. Verify: tasks 1.5 and 1.6 pass for every
  combination.
- [x] 4.5 Rewrite the seven shared help topics with paired examples, `json_queries`, and `sql_queries` as a full
  shape reference (it takes `METRIC(...)` in CTEs, `EXTEND`, `UNNEST`, item-level `WITH (date_range=…)`, typed
  parameters, conformance, `native_names` / `ontology`, NULL ordering, BI spellings); fill the retired-anchor table
  as sections move. Verify: tasks 1.6 and 1.8 pass, and the help-search ranking tests still pass.
- [x] 4.6 Fix the error and warning messages task 4.1 lists. Verify: task 1.11's tests pass.
- [x] 4.7 Set each flavour's budget in the budget test to its measured size plus about 1%. Verify: the surface
  report's totals are within 1% below the two constants.

## 5. Statements in and SQL out

- [x] 5.1 Give the engine one convert entry and one print entry for other packages; pass the converter to
  `MemoryService` and `SearchService` from MCP, REST, the CLI and the local Python client. Verify:
  `poetry run la-arch-check` passes with no new arrow.
- [x] 5.2 Accept a statement on the three arguments and their REST schemas, CLI options and client signatures, with
  the refusals decided on the converted result. Verify: task 1.9's tests pass.
- [x] 5.3 Print stored queries through one renderer for `inspect` and `search` on a SQL-flavour MCP server, with
  the JSON fallback. Verify: task 1.10's tests pass.

## 6. Docs, architecture and gates

- [x] 6.1 Update `docs/reference/mcp.md` (flags, both flavours' `query` tool, the toolset, the nine topics),
  `docs/upgrading/help-and-search.md` (the host recipe with `flavor`, the renamed ids), `docs/concepts/search.md`
  (the quoted help descriptions), `docs/interfaces/slayer-sql.md` (statements where queries are saved), and
  regenerate the CLI, MCP and Python references. Verify: the docs tests pass and `grep` finds no `help:queries` or
  `help:sql` outside the upgrade notes.
- [x] 6.2 Add `python.memories` and `python.search` to the `touches` of `lang` in `architecture/index.yaml`.
  Verify: `poetry run la-arch-check` passes.
- [x] 6.3 Run the local test scope, `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`,
  `poetry run la-arch-check` and `npx -y likec4@1.47.0 validate architecture`. Verify: all pass, with no new
  type-check error against the baseline.
