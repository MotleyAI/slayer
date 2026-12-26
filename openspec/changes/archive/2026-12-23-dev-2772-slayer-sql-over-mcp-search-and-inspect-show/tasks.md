## 1. Tests (written first; they fail until sections 2–5 are done)

- [x] 1.1 Align `tests/_slayer_sql_surfaces.py` (approved): `TEXT_VARIABLE` becomes
  `SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND job <> {j}` and the `text variable` param's strict xfail
  goes. The users of `VARIABLE_FORMS` (`tests/test_mcp_slayer_sql.py`, `tests/test_rest_slayer_sql.py`,
  `tests/test_cli_slayer_sql.py`) are otherwise unchanged. Verify: the case fails today with the "put the placeholder
  inside quotes" refusal.
- [x] 1.2 `lang/relations` scenarios: a datasource-qualified name, a column and `DESCRIBE` on every door (MCP, REST,
  CLI, Python client, Postgres wire, Flight SQL); `query.time_spine`; the model named like another datasource, with
  and without `data_source`; datasource names not listed on either wire. Verify: each fails today with
  `no relation 'query.emp'` (the clash and listing cases as stated).
- [x] 1.3 `facade/statements` scenarios: `public` still resolves; `query.emp` on both wires through the snapshot.
  Verify: the snapshot case fails once the facade alias is removed without design decision 1's snapshot half (write
  it against the end state).
- [x] 1.4 `models/semantic-model-documents` scenario: `inspect` of `query.emp` names `scott_model` in markdown and JSON,
  compact and not, on MCP, REST, the CLI and the client; a standalone dataset names none. Verify: fails today (scott's
  document has no instructions).
- [x] 1.5 `lang/entry-point` scenarios: the three statements, the CTE case, every door and the run, dry-run, explain
  and describe paths; a native query's refusal text unchanged. Assert the class name, the native summary line, the
  place, the SQL fix, and that the text names no key from the spec's list. Verify: each statement case fails today.
- [x] 1.6 Byte identity and pickling: for every concrete `QueryTypeError` family, an instance with a typed remedy and
  location renders today's `str()`, and survives a pickle round trip with its typed fields. The existing
  native-wording tests and the raise ledger (`tests/_dev1871_raise_ledger.py`) must keep passing unchanged. Verify:
  fails on import until 2.1.
- [x] 1.7 The law `tests/test_law_errors_speak_query_language.py` (design decision 6). Three checks: an AST scan of
  every `QueryTypeError` raise site in `slayer/` for a free-text suggestion or location naming a key from the
  `lang/entry-point` list; every remedy and location kind has a SQL rendering; a SQL rendering of each kind, over
  sample references, names no such key. Verify: fails today, listing the survey's sites (appendix).
- [x] 1.8 `lang/statements` scenarios: text, numeric string vs number, number, `IN` list, hostile value, `WITH
  (variables = …)` with and without a tool override, the quoted look-alike warning (present with variables, absent
  without; surfaced as a Python warning and on the response), an undefined variable before any database read, a saved
  query-backed dataset's own placeholder, a name-position refusal saying to write it unquoted, `native_names = TRUE`
  unchanged, `ossie` still refusing `{name}`. Verify: the text, numeric-string, hostile and warning cases fail today.
- [x] 1.9 Printer round trip (`lang/printer`): a native query holding `{name}` outside a string, a `{name}` inside one,
  a regex brace `'\d{3}'` and an `IN ({names})` list, printed and read back, answers as the native query does. Verify:
  passes today and keeps passing (a guard).
- [x] 1.10 Ossie refusals stay: under `conformance="ossie"`, a refused statement still raises `OssieL2RefusalError`
  unchanged, and a native `OssieQueryError` keeps its text. Verify: passes today and keeps passing (a guard).
- [x] 1.11 The statement-value marker is not query input: a JSON query object carrying it is refused with the typed
  unknown-key error (core §3.8). Verify: fails on import until 4.1.

## 2. Typed errors (core, engine)

- [x] 2.1 `slayer/core/errors.py`: typed remedy and location models (pydantic) on `QueryTypeError`, added alongside the
  existing fields. The JSON renderer reproduces `_format_error_message` text exactly; `__reduce__` and
  `_rebuild_query_type_error` carry the new state. Verify: 1.6 passes.
- [x] 2.2 Convert each raise site in the appendix to typed remedies and locations. Keep a site's free text where it
  names no listed key. Verify: 1.6, the raise ledger and every native-wording test pass unchanged; 1.7's raise-site
  scan passes.

## 3. SLayer SQL rendering (lang, engine)

- [x] 3.1 `slayer/lang/`: `Conversion` carries per-native-query provenance from each written entry to its statement
  part as written, through CTEs, subqueries, set-operation inputs, `WHERE`/`HAVING` conjuncts, order entries and
  hidden filter-only values (design decision 4). Verify: a unit test over the CTE and set-operation statements maps
  every entry.
- [x] 3.2 `slayer/lang/`: the SQL renderer for every remedy and location kind (spec wording, `lang/entry-point`); a
  location with no single part is left out. Verify: 1.7's renderer checks pass.
- [x] 3.3 `slayer/engine/slayer_sql.py`: `execute_slayer_sql`, `describe_slayer_sql` and `_typed` catch
  `QueryTypeError` and re-raise it rendered for the statement; `_parameter_types` keeps its silent fallback. Verify:
  1.5 passes on every door and path.

## 4. Variables (lang, engine, core)

- [x] 4.1 `slayer/lang/`: drop the string-literal brace doubling only where design decision 7 needs it (strings stay
  verbatim); mark each native query lowered without `native_names` as reading statement values. The marker travels
  with the converted queries and is not query input. Verify: 1.11 passes.
- [x] 4.2 The engine's variable binding (`slayer/ir/variables.py` → `slayer/core/syntax.py` bind path): for a marked
  query, a string binds as a string literal, a number or boolean as itself, a list only in list slots; the refusal
  says to write it unquoted. Precedence unchanged. Verify: 1.1 and 1.8's binding cases pass; `queries/variables`
  tests pass unchanged.
- [x] 4.3 The `variable_in_string` warning (design decision 10) in `slayer/core/warnings.py`, raised from `lang` and
  carried on the response. Verify: 1.8's warning case passes on MCP, REST, the CLI and the client.

## 5. Names (engine, facade, inspect)

- [x] 5.1 `slayer/engine/slayer_sql.py` `StorageCatalog.models()`: one alias model per datasource (design decision 1).
  `slayer/lang/lower.py` `Lowering.dataset`: same-named model first per dataset, else the alias (decision 2); the
  spine through `<datasource>.time_spine` (decision 12). Verify: 1.2's MCP/REST/CLI/client cases pass.
- [x] 5.2 `slayer/facade/`: `schema_aliases` keeps `public` / `postgres_schema`; `RelationSnapshot.models()` adds the
  base catalog's datasource aliases; `render_catalog` unchanged. Verify: 1.2's wire cases and 1.3 pass.
- [x] 5.3 `slayer/inspect/service.py`: a dataset's semantic-model name in markdown and JSON, independent of
  `_model_context` (decision 13). Verify: 1.4 passes.

## 6. Help, descriptions, docs, arc42

- [x] 6.1 `slayer/help/content/08_sql.md`: `FROM` takes `<datasource>.<dataset>` (the id `search` and `inspect` show) or
  `<model>.<dataset>`; a text variable is `{j}` unquoted, `'{j}'` is text, a JSON string is always text; the look-back
  line. `slayer/help/content/07_queries.md`: the quoted rule is the query object's, statements write it unquoted.
  Verify: `tests/test_mcp_slayer_sql.py::test_the_topic_covers_statements` and the help-topic tests pass.
- [x] 6.2 `slayer/mcp/server.py`: the `inspect` `reference` description says canonical ids also work in SLayer SQL
  `FROM`, within the description budget. Verify: the tool-surface budget tests pass.
- [x] 6.3 `docs/interfaces/slayer-sql.md`: "The parts" names tables `<semantic model>.<dataset>` or
  `<datasource>.<dataset>`; a Names row for `<datasource>.<dataset>`; the `{name}` clause row says a text variable is
  unquoted; Worth knowing gets the look-back line. Check `docs/reference/mcp.md` and update it if it describes these.
  Verify: `tests/test_docs_guards.py` and `tests/test_doc_examples.py` pass; every changed example runs on the demo.
- [x] 6.4 `architecture/system.arc42.md` §3: add principle 17 verbatim from design decision 6. Verify: `la-arch-check`
  passes.

## 7. Gates

- [x] 7.1 The local test scope (`la-affected-tests --base main` plus the goldens and wording tests above), `poetry run
  ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `la-arch-check` and
  `npx -y likec4@1.47.0 validate architecture`. Verify: all green.

## Appendix: the survey's raise sites (calibration for 2.2 and 1.7)

From the planning survey, at commit `fdb5a940e`. Line numbers drift; re-find them by text. The lines are in
`slayer/engine/elaborate_env.py` unless a file is named.

- **TimeAxisError:** `_AXIS_REMEDY` `:1077` (raised `:1093`, `:2504`); `:2781`; `slayer/engine/relative_grains.py:199`.
- **TimeSpineError:**
  - `_SPINE_REMEDY` `:1097` (raised `:1175`, `:1195`)
  - `_SPINE_AXIS_REMEDY` `:1199` (raised `:1212`)
  - `:1173`, `:1219`, `:1230`
  - `slayer/engine/extensions.py:771`
- **PartitionKeyError:** `:2594`, `:2601`, `:2609`, `:3097`, `slayer/engine/relative_grains.py:69`.
- **PositionTypingError:** `:317`, `:387`, `:399`, `:445`, `:453`, `:3027`.
- **DistinctDimensionValuesError:**
  - `slayer/core/query.py:2184`, `:2192`
  - `:991`, `:1329`
  - `_RAW_ROW_FIX_HINT` `:2968` (raised `:2978`, `:2992`, `:2999`, `:3007`, `:3017`)
- **ComputedDimensionError:** `:979`, `:1001`, `:3124`.
- **TransformInputError:** `:2561`.
- **WindowFunctionError:** `:2658`, `:420`.
- **GranularityCallError:** `slayer/engine/bind_inputs.py:527`, `slayer/core/query.py:2144`, `:2171`.
- **UnknownGranularityError:** `:1250`.
- **NameCollisionError:** `:777`, `slayer/engine/binding.py:1756`, `slayer/engine/legacy_references.py:255`.
- **UnrelatedDatasetError:** `:1113`, `:1126`, `:1153`.
- **UnresolvableOrderFieldError:** `slayer/core/errors.py:1838`.
- **UnknownReferenceError:** `slayer/engine/binding.py:282`, `slayer/engine/bind_inputs.py:2627`.
- **`ValueError`:** `slayer/engine/ranked_planner.py:89`. It is not a `QueryTypeError`; convert it to one or leave it,
  as the law's scope decides.
- **Conditional sites:**
  - No-`FROM` statements: `slayer/core/errors.py:1086`, `:1099`, `:1897`–`1915`;
    `slayer/engine/population/anchors.py:231`.
  - `ScalarArgumentError`: `slayer/engine/binding.py:3276`.
  - `AggregationFilterError`: `:2922`.
- **Location-only sites (native terms):**
  - `TimeDimensionFieldError`: `:1270`, `:1278`, `:1290`, `slayer/core/time_zones.py:62`.
  - `NormalizationWarning`: `slayer/engine/normalization.py:117`. A warning, so it is in scope only if a statement
    reaches it.
- **Location forms:**
  - `metric {alias!r}` (16 sites), `time dimension {name!r}` (7), `transform {op!r}` (6), `dimension {name!r}` (4),
    `filter {text!r}` (3), `order item {x!r}` (3).
  - Stage labels: `slayer/engine/plan.py:564-566`.
- **Out of scope:** `OssieQueryError` at `slayer/engine/ossie_l3.py:133`, `:390`, `:394`, `:732`. These are native-only
  and not `QueryTypeError`s (design decision 16).

## Review round 1

- [x] Relations requirement: a same-named model's metrics apply to the datasource model's datasets (spec text only)
- [x] Statement placeholder in a relative-form key (`partition_by=plus({x})`) refused like `partition_by={x}`
- [x] Entry binding located by its native index: time-dimension, dimension and metric refusals placed in SQL
- [x] Inferred stage's row plan inside its stage's refusal context: a FROM-less CTE's refusal is placed in the CTE
- [x] `_map_bound_keys` locates each root: time-axis and partition-key refusals placed in SQL
- [x] Datasource alias for every registered datasource: `<ds>.time_spine` with no datasets resolves
- [x] `<ds>.time_spine` claims its datasource
- [x] Wire alias deduplicated against the base catalog's datasource alias (`public`)
- [x] Join `on` binds variables, native and statement; reported demand includes it
- [x] Typed remedy references: a joined statement's fix names `c.job` / `d.dname`, JSON text byte-identical
