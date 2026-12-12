## Why

A review of the GraphQL API (PR #748, archived as `2026-12-11-graphql`) found bugs and scaling problems that its tests do not catch: translator aliases that collide with model field names, result values in the server log, CPU-bound work on the event loop, an introspection cache that can hold about 1 GB, and a whole-storage name computation on every dataset save on every surface. The naming algorithm also sits in `slayer/core`, which holds domain models only. This change fixes them before the API is released.

## What Changes

- The translator orders by each member's qualified text, never by a column alias, so no model field named like an alias (`_d1`) can take its place in an `orderBy` or a tie-breaker.
- A value a field's type cannot represent no longer reaches the server log, for any scalar.
- In a GraphQL request the event loop only awaits: decoding, parsing, validation, translation, result shaping, execution and encoding run in a worker thread, and the schema build runs in a worker thread over a snapshot of the loaded models.
- A `where` is bounded: new settings `SLAYER_GRAPHQL_MAX_LIST_VALUES` (1,000) and `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS` (100).
- The introspection answer cache is bounded in bytes: new setting `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES` (64 MiB).
- A rebuild repeats only what changed: returned types are kept per dataset, a write that changes no model starts no build, and a metric that needs a time dimension no longer makes its dataset plan field by field.
- A schema that fails GraphQL's own validation loses only the datasets at fault.
- The naming algorithm moves from `slayer/core` to `slayer/graphql`. **BREAKING** (unreleased behaviour): the save warning for names GraphQL cannot expose is returned only by a save in a process that serves GraphQL (`slayer serve`, over REST and its mounted MCP), not by standalone `slayer mcp` or a bare engine. A save computes it for the saved dataset and its neighbours, not for the whole storage.
- A relationship whose token is a dataset name GraphQL adjusted takes the dataset's GraphQL name as its field name.
- A dataset stored with a query variable that starts with `__slayer_` is left out of the schema.
- A `BAD_QUERY` for a plain `ValueError` carries the text `POST /query` gives.
- REST: a database failure keeps the usage token `db_error`; a statement timeout reports `kind: timeout`; `/query` lists 502 in its OpenAPI responses.
- Tests: the 10,431-line demo schema snapshot is replaced by a snapshot of the small shop fixture; a slow test is shrunk; three tests that pass with the feature broken are made to fail; overlapping test modules are merged.

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `graphql/requests`: order keys written as member text, off-loop request work, `where` caps, plain `ValueError` text, the `timeout` kind, values kept out of the log for every scalar.
- `graphql/schema`: the save warning and its scope (moved here from `models/save-validation`), relationship fields named by an adjusted dataset name, the reserved-variable skip, the off-loop build, incremental rebuilds, the byte-bounded answer cache, per-dataset isolation of a validation failure.
- `models/save-validation`: the GraphQL name warning leaves this capability; a save returns the warnings of the providers registered on its engine.
- `database/execution`: the `timeout` failure kind; the 502 body under strict conformance.
- `usage-reporting/collection`: a REST database failure is counted by its class.

## Impact

- Code: `slayer/graphql/*` (new `names.py`), `slayer/core/graphql_names.py` (deleted), `slayer/core/enums.py`, `slayer/core/models.py`, `slayer/core/query.py`, `slayer/core/aggregation_eligibility.py`, `slayer/engine/query_engine.py`, `slayer/engine/binding.py`, `slayer/api/server.py`, `slayer/api/query_runner.py`, `slayer/mcp/server.py`, `slayer/database/errors.py`.
- Settings: three new `SLAYER_GRAPHQL_*` variables.
- Architecture: no new arrow and no arc42 edit; the `graphql` spec group stays owned by `surfaces`.
- Docs: `docs/reference/graphql.md`, `docs/reference/rest-api.md`, `docs/reference/mcp.md`.
- Dependencies: none; `graphql-core` stays `>=3.2.6,<4`.
