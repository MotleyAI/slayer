## Why

SLayer SQL runs from the Python engine, the Postgres-wire SQL API and Flight SQL, but not from MCP, REST, the CLI or
the HTTP Python client: an agent on MCP, or a script against REST, can only send native JSON queries. Each surface
should take a statement wherever it takes a native query, through the one engine entry point.

## What Changes

- MCP `query` takes a statement as `sql` (exactly one of `query` and `sql`), with `parameters` and `data_source`
  (`data_source` for both forms); it is forgiving: an argument that does not apply is ignored with an
  `ignored_argument` warning, including the `refine` and `result_binding` mismatches it refuses today. Statements are
  capped at 20 rows unless they set their own limit. A new help topic `memory:help.sql`.
- REST gets a strict `POST /sql`; `POST /query` stays native-only.
- `slayer query --sql TEXT|@file|-` with `--parameters` and `--data-source`, strict.
- `SlayerClient.execute_slayer_sql` and `execute_slayer_sql_sync`, local and remote alike.
- Positional values cross JSON as scalars or typed values `{"type", "value"}` (date, time, timestamp, timestamptz,
  decimal).
- REST answers every SLayer error with its class and attributes, on `/query` too; the remote client raises it again as
  that class.
- The engine's `execute_slayer_sql` takes `row_cap`.
- The conformance values become `slayer` and `ossie` on every surface, the engine and the SQL wire; `ossie-l3`
  (native) and `ossie-l2` (statement) stay accepted as deprecated spellings. Every spec requirement spelling the old
  values is respelled.
- Docs: the SLayer SQL interface page and the MCP, REST, CLI and Python-client references; every docs mention of the
  old values; the comparison matrix's Q19 row.

## Capabilities

### New Capabilities
- `lang/surfaces`: REST `POST /sql`, the Python client's statement methods, and the JSON form of positional values.
- `results/errors`: a SLayer error keeps its type on REST, the remote client, MCP and the CLI.

### Modified Capabilities
- `lang/entry-point`: the conformance values, `row_cap`, and every surface running statements through it.
- `queries/ossie-l3-binding`: the conformance values and deprecated spelling; MCP's result-binding mismatch is a
  warning; other requirements respelled.
- `facade/conformance`: the session setting's values and the deprecated `ossie-l2`.
- `cli/commands`: `slayer query --sql`; the conformance values.
- `mcp/query-tool`: `sql`, `parameters`, `data_source`, forgiving arguments, the help topic.
- `mcp/response-row-cap`: statements are capped unless they set their own limit.
- `lang/conformance`: `ossie-l2 accepts Layer 2 queries only` renamed `ossie accepts Layer 2 queries only`; respelled.
- Respelled only (`ossie-l3` / `ossie-l2` → `ossie`): `aggregations/array-agg`, `compatibility/ossie-compliance`,
  `database/execution`, `facade/discovery`, `facade/statements`, `lang/compliance-cases`, `lang/discovery`,
  `lang/measures`, `lang/relations`, `lang/set-operations`, `lang/statements`, `models/semantic-model-documents`,
  `models/stored-upgrade`, `ontologies/concept-queries`, `queries/expression-grammar`, `queries/identifier-case`,
  `queries/population`, `queries/references`, `queries/result-order`, `queries/scalar-functions`,
  `queries/time-zones`.

## Impact

- Code: `slayer/mcp/server.py`, `slayer/api/server.py` (+ `query_runner.py`), `slayer/cli.py`,
  `slayer/client/slayer_client.py`, `slayer/engine/slayer_sql.py`, `slayer/engine/query_engine.py`,
  `slayer/core/enums.py`, `slayer/core/errors.py`, `slayer/core/ossie_conformance.py`, the facade's conformance
  setting, `slayer/memories/help_content/`.
- API: new `POST /sql`; an additive `error` / `attributes` in REST's SLayer-error bodies; new client methods; the
  `ossie` value everywhere, old values deprecated.
- `architecture/index.yaml`: `lang` touches `python.surfaces`.
- Docs under `docs/`, `examples/comparisons/matrix.yaml` and `matrix.json`.
