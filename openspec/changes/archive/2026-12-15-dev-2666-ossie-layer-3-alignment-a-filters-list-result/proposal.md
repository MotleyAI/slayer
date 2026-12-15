## Why

Just before the 0.3.0 freeze, Ossie Layer 3 changed its query shape (`filters` is a list with at most one entry), its result naming (a SQL result binding whose names may repeat, and a JSON result binding named by whole references) and its error table (`E_DEFERRED_MULTIPLE_FILTERS`, `E_UNSUPPORTED_QUERY`, and `E_NAME_COLLISION` moved into the JSON binding). SLayer's strict binding follows the older text, and the re-vendored corpus declares every new wide-table case a gap naming this change.

## What Changes

- **BREAKING (strict binding):** under `conformance="ossie-l3"` the query's parts are `dimensions`, `metrics` and `filters`, a list of expression strings; `filter` is malformed. An empty list is no filter; two or more raise `E_DEFERRED_MULTIPLE_FILTERS` (§8 row 2).
- **BREAKING (strict binding):** two result bindings, chosen by a new run argument `result_binding` beside `conformance` on every strict surface:
  - `json` (the default): columns named by alias, else the whole reference in the model's spelling, each with its `expression` and `sql_name`, the rows keyed by name; repeated names raise `E_NAME_COLLISION`, only for a query that raises no §8 error;
  - `sql`: columns named by alias, else the reference's final identifier; names may repeat, and the rows are positional.
- The strict result carries its columns' names, expressions, SQL names, labels and formats in order (`result_columns`); the SQL binding's positional `rows` travel through the engine, both clients, REST, MCP and the CLI.
- An admitted query whose native evaluation raises a query type error is declined with `E_UNSUPPORTED_QUERY`, naming the native error.
- Every admitted query, a saved query run by name included, runs natively under internal positional names and is relabelled by position.
- **BREAKING (deprecation):** native SLayer's query and refinement part is `filters`; `filter` is a deprecated alias (converted, with a deprecation warning, removed in 3.0). Stored queries are written with `filters`, and a stored `filter` upgrades silently.
- The SQL doors' refusal of `ossie-l3` says Layer 3 has no SQL query representation.
- The gate runs each wide-table case through the binding its script reads; every Layer 3 gap is removed, `a09_aliases` on SQL Server is re-attributed to DEV-2677, and the default-conformance cells of the two duplicate-alias cases are declared refused.
- Docs: the Layer 3 page shows `filters`, both result bindings and the 18 §8 rows; the native docs, examples and agent-facing descriptions spell `filters`.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/ossie-l3-binding`: the `filters` list, the §8 table of 18 rows, both result bindings and `result_binding`, declines, positional native evaluation.
- `compatibility/ossie-compliance`: each wide-table case runs through its script's binding; the duplicate-alias default cells are refused.
- `models/semantic-model-documents`: the wide-table oracle compares a JSON case's columns and a SQL case's header and positional rows.
- `compatibility/ossie-vocabulary`: a query's and a refinement's row filters are `filters`; `filter` is the deprecated spelling.
- `models/stored-upgrade`: a stored query's `filter` upgrades to `filters`.
- `queries/saved-query-refinement`, `ontologies/concept-queries`, `queries/measure-naming`, `lang/printer`, `lang/conformance`, `graphql/requests`: their queries and refinements spell `filters`.
- `mcp/query-tool`, `mcp/tool-surface`: the `filters` argument, and the `result_binding` wrapper argument.
- `cli/commands`: `slayer query --result-binding`.
- `facade/conformance`: the refusal of `ossie-l3` names the missing SQL query representation.

## Impact

- Code: `slayer/engine/ossie_l3.py`, `slayer/core/errors.py`, `slayer/core/query.py`, `slayer/core/vocabulary.py`, `slayer/engine/query_engine.py` (`SlayerResponse`), `slayer/storage/migrations.py` and a new `SlayerQuery` migration, `slayer/api/server.py`, `slayer/client/slayer_client.py`, `slayer/mcp/server.py`, `slayer/cli.py`, every reader of `SlayerQuery.filter`.
- Tests: the gate (`tests/_ossie_gate_suite.py`, `tests/test_ossie_gate.py`, `tests/test_ossie_gate_compile.py`, the server gate modules), the strict-binding suites, the vocabulary and stored-upgrade suites.
- Docs: `docs/interfaces/ossie-layer-3.md`, `docs/interfaces/ossie-compliance.md`, `docs/interfaces/pg-facade.md`, the concept docs, examples and notebooks spelling the query part.
- API: strict results change shape and keys; native `filter` input warns.
