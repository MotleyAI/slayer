# Design

## Context

See proposal.md for the motivation and DEV-2629 for the review findings, their measurements and the probe scripts. The GraphQL API's own design is the archived change `openspec/changes/archive/2026-12-11-graphql/design.md`; its decisions are cited below as "graphql decision N".

Architecture principles that apply (`architecture/system.arc42.md` §3, `architecture/python.core.arc42.md` §3):

- System 5 (async-first): the request path and the schema build keep their async entry points; CPU-bound steps leave the event loop.
- System 8 (one reader and writer of Mode B): the translator still builds filters as `core.syntax` nodes; the `where` caps count the GraphQL input, they do not read filter text.
- System 9 (one writer of result values): no scalar is replaced or added; the log fix is at the log site.
- System 11 (fail at save time): the save warning stays, in the processes that serve GraphQL.
- System 14 (carriers hold): the translated query of a root field is built once, in the worker thread, and run as built.
- Core 5 (typed errors): the reserved-variable refusal and `QueryInputError` become `SlayerError` subclasses.
- Core 6 (structured warnings): `GraphqlNameWarning` stays in `core/warnings.py`.
- Core 7 (`core` imports no other node) and core §1 (core holds domain models, keys, typed errors and warnings): the naming algorithm leaves `core`.

No arc42 file and no arrow changes. `slayer.graphql` stays in the `surfaces` bucket, which owns the `graphql` spec group. The engine imports nothing from a surface: surfaces hand it providers.

Structural causes, each fixed once:

1. CPU work on the event loop (findings 6, 9, 13). Rule: in a GraphQL request the loop only awaits.
2. Translator names the engine reads as member names (finding 1). Rule: the translator refers to a member only by its qualified text, order keys and tie-breakers included; an alias is only a result key; every variable starts with `__slayer_`.
3. Surface logic in core, run on every save (D1, finding 8). Rule: the naming algorithm lives in `slayer/graphql` and reaches the engine as a registered provider.
4. Whole-storage recomputation on any write (findings 3, 7, 8). Rule: per-dataset results are kept by the dataset's content.

## Goals / Non-Goals

**Goals:**

- Fix every must-fix and should-fix finding of DEV-2629 with a test that fails without the fix.
- Keep both graphql-core release lines (3.2 and 3.3) working, tested as today by `graphql-core.yml`.

**Non-Goals:**

- The cost of parsing a large filter in `POST /query` itself. GraphQL's caps bound what GraphQL sends; REST's parse cost is a separate matter.
- A server-wide limit on concurrent GraphQL queries. The limit stays per request; the connection pool bounds the server.
- A different type-name separator. It stays `_`; coinciding type names stay skipped and announced.
- `provably_to_one` trusting a declared `many_to_one` whose target key is not unique: engine behaviour, noted in DEV-2629 only.
- Making every engine refusal a typed `SlayerError` (core 5 targets DEV-1969). Only the two refusals this change touches become typed.
- A models-only storage fingerprint. The no-rebuild rule compares the loaded content inside `slayer/graphql`.

## Decisions

Each decision ends with who took it: `(user)`, `(default)` for an obvious default, `(codex)` for a Codex finding folded in.

### Where the naming rule lives

1. Save warnings move to `slayer/graphql` behind providers the engine holds. Options: (a) leave the algorithm in core, which keeps surface logic in core and its cost on every save; (b) compute it in the REST and MCP save handlers, which loses the Python API and makes two call sites agree by hand; (c) the engine takes registered providers. (c) keeps one call site, with the before and after sets the engine already loads, and adds no arrow. `slayer/core/graphql_names.py` and `GRAPHQL_RESERVED_MEMBER_NAMES` move to `slayer/graphql/names.py`; `GraphqlNameWarning` stays in `core/warnings.py`. `(user)`
2. Only `slayer serve` registers the provider: `create_app` on its own engine, and on the engine of the MCP server it mounts (`create_mcp_server` builds its own engine, so the provider is passed to it). Standalone `slayer mcp`, the CLI and a bare engine register nothing. Alternative: standalone MCP too, rejected because a process can only say truthfully whether it serves GraphQL itself. The registration function is public in `slayer.graphql`. `(user)`
3. A provider that raises does not fail the save: the dataset is already stored when providers run, so a raise would answer an error for a save that happened. The error is logged and the other warnings are returned. `(default)`
4. The requirement "Names the GraphQL API cannot expose warn at save time" moves from `models/save-validation` to `graphql/schema`; `models/save-validation` gains the provider mechanism. `architecture/index.yaml` is unchanged. `(default)`
5. Save cost. The per-dataset results (unexposed members, offered functions) are kept by dataset content; a save decides them for the saved dataset and its relationship neighbours. The cross-dataset part (name claims, coinciding type names) is recomputed from the kept results. `(default)`

### The request path

6. Every `order` key, a client's `orderBy` entry and a tie-breaker alike, is the member's qualified text (`orders.status`, `date_trunc('month', orders.ordered_at)`, `orders.revenue`), the text an unselected member's key already has; aliases stay `_d0`, `_t0`, `_m0`, result keys only. `POST /query` binds the text to the selected column and renders the SQL it renders for the alias. Rejected: aliases under `__slayer_`, because a query alias with that prefix is refused on every surface, the captured body must replay on `POST /query`, the grammar refuses the prefix in a filter, and untrusted-hop projections mint `__slayer_d{i}` into the same SELECT scope; a GraphQL-only sub-prefix, for the same reasons; an alias-first reading of a bare order name, which changes `queries/references`' pre-2.0 reading for every client. `(user)`
7. Three-phase execution. Phase 1, one worker-thread call: JSON decoding, document parsing, the usage classification, the field count, graphql-core validation, variable coercion, the limit rules, and for each dataset root field its coerced arguments, selection and translated query. One `Fragments` and one work budget are passed through all of it, so merged root fields are charged once. Phase 2, the event loop: the translated queries run through `run_query` under the per-request semaphore, each inside its `graphql.root_field` probe; rows, errors and warnings are kept by response path. Phase 3, one worker-thread call: rows are shaped, graphql-core `execute` runs with synchronous resolvers that return the kept rows or raise the kept error, and the answer is encoded. Introspection and `_meta` go through the same phase 3. The fixed order of the checks (method, media type, body size, body shape, schema, document) is kept: the body is decoded before the schema is awaited, and the document is parsed after. Alternative: offload only introspection, rejected because row completion and translation would stay on the loop. `(default)`; decoding and parsing in the thread, and the shared walker state `(codex)`
8. No coercion on the event loop. graphql-core's `execute` coerces variables and arguments itself, so phase 1 and phase 3 each coerce, both in a worker thread; "one coercion" is not achievable without replacing graphql-core's executor. `(codex)`
9. `where` caps: `SLAYER_GRAPHQL_MAX_LIST_VALUES` (1,000) and `SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS` (100), per dataset root field, on coerced variables, refused at validation with `INVALID_QUERY`. An element of an `in` or `notIn` list on a time field or a granularity counts as a condition, because the translator writes each as a text slot of its own (graphql decision 15), which is where the measured parse cost is (about 0.34 ms per slot against 0.05 ms per element of a list slot). Alternative: no special case, rejected because a time list at the 1,000 cap would stall the loop about 340 ms. `(user)`
10. The concurrency limit stays per request. Alternatives: one semaphore for the app, or both; rejected because a shared limit makes one slow client block every other, and the pool already bounds the server for every surface. `(user)`
11. Plain `ValueError` text reaches the client, rewritten through the alias and operand maps like a typed error's text. The exception order is unchanged: `SchemaDriftError`, then database failures, then the four server-configuration errors as `INTERNAL`, then every other `ValueError` as `BAD_QUERY` with its text, then everything else as `INTERNAL` with the text in the log only. Alternative: the fixed message, rejected because `POST /query` returns the same text to the same caller. `(user)`; the precedence spelled out `(codex)`
12. The log leak is fixed at the log site: for a value that could not be written, `errors.py` logs the field path and the type name, never graphql-core's message. Wrapping `String` and `Boolean` in scalars of the same names is impossible: graphql-core's introspection types and the `@skip` / `@include` directives hold its own `GraphQLString` and `GraphQLBoolean`, and a schema refuses two types of one name. The log-site fix covers every scalar. `(codex)`
13. Usage classification (introspection or not) reads the coerced variables, so an `@skip` / `@include` that depends on a variable's default is classified as it runs. A document refused before coercion counts as before, under `rest:/graphql` with `invalid_query`. `(default)`
14. graphql-core stays `>=3.2.6,<4`. Alternative: `>=3.3`, rejected because a core dependency must not narrow what SLayer installs beside. `(user)`

### The schema build

15. The build runs in one worker thread over a snapshot. The serving loop reads the datasources, datasets, model-scoped metrics, the datasource priority, the ontology names and mappings, and the ontology use of each datasource with a concept query (I/O only). Names, returned-type planning, type building and `validate_schema` then run in one worker thread on its own event loop, with an engine over an in-memory `StorageBackend` holding what was read; a read it does not hold raises instead of answering empty. The engine's planning is one coroutine that mixes storage reads and CPU, so its CPU part cannot be moved alone, and the real storage must not be awaited from a second loop (`AccessFilteredStorage` holds an `asyncio.Lock`). Probed on the shop fixture: the schema built this way prints identically. `(codex)`
16. Returned types are kept per dataset, keyed by the content of the dataset, of the datasets connected to it by relationships in either direction, and the datasource's database type. `(default)`
17. No rebuild when the build's inputs are unchanged: datasets, datasource database types, custom granularities, the datasource priority and the load failures. The names, `_meta` and returned types are functions of these inputs, so comparing them adds nothing. The comparison is made inside `slayer/graphql` after loading; a models-only storage fingerprint would be a new storage API for one caller. `(default)`; the datasource type in the comparison `(codex)`; comparing outputs too rejected `(codex)`
18. Metrics that need a time dimension are planned in their own call, with the dataset's default time dimension at a granularity; the others stay in one batch. With no default time dimension the metric is `Value`, logged once per dataset content. `(default)`
19. The answer cache is capped by bytes, `SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES` (64 MiB), and stores each answer as its encoded bytes, which a hit sends as they are; the 32-entry limit stays. Alternatives: one entry per schema, rejected because clients with different introspection documents evict each other; no cache, rejected because every connect then costs the full introspection. `(user)`; immutable encoded bytes `(codex)`
20. A `validate_schema` failure is isolated per dataset: each error is attributed to the dataset whose type it names, those datasets are dropped and listed `failed to build`, and the schema is built once more; an error that names no dataset's type fails the build as before. Alternative: leave it, rejected because one dataset could then take GraphQL down on a restart. `(user)`
21. A dataset with a query variable starting with `__slayer_`, declared or referenced, defaulted or not, is skipped with `reserved name`, checked before the required-variable check. A query-time refusal on every surface was rejected: such a stored dataset works on `POST /query` today. `(default)`; every variable, before the required-variable check `(codex)`

### Names

22. A hop whose token is the far dataset's name takes that dataset's GraphQL name as its field name. The catalog gains a map from a hop's GraphQL field name to its canonical token, used by selection, `where`, `orderBy`, the revisit check and translation, so the query body carries the token. A relationship with an explicit invalid name stays skipped (graphql decision 19). Alternative: keep skipping, rejected because a reverse hop cannot be named by anyone. `(user)`; the name map `(codex)`
23. The separator stays `_`. Alternatives: `__`, which meets dbt's `stg_shop__orders` names; an injective escape, which changes every type name with an underscore. `(user)`
24. `needs a variable` stays a dataset-level skip; its `detail` names every saved metric that needs one, in model order, or says the dataset's own query needs it. `(codex)`

### REST and shared code

25. The 502 branch of `/query` calls `mark_failed` with the database failure, so usage keeps the token `db_error`. `(default)`
26. `StatementTimedOut` gets the kind `timeout`, added to the shared `DatabaseFailureKind` type and classifier, so REST's `kind` and GraphQL's `extensions.kind` get it from one place. `(default)`; one place `(codex)`
27. `conformance=ossie-l3` keeps the 502 body. Ossie Layer 3's error codes (`wide_table_semantics.md` §8) cover refused queries only. `(default)`
28. Aggregation eligibility: the per-dataset lookup is built once per bind; `custom` has one definition, the built-in comparison without case, used by `AggregationEligibility` and `custom_aggregations()`. `(default)`
29. `reserved_query_variable` moves to `slayer/core/query.py`, which already imports `core.models`; the in-function import in `core/models.py` goes. The reserved-variable refusal raises a `SlayerError` subclass, and `QueryInputError` becomes one. Statuses are unchanged. `(default)`

### Process

30. The PR's change `graphql` was archived first (`2026-12-11-graphql`), after ticking its task 6.5 and rewording 6.7 to the merge only, so this change's deltas are written against the corpus. Alternative: both changes open until review ends. `(user)`
31. Delivery is a new PR from this branch into `main`, holding PR #748's commit, and superseding it. `(default)`
32. The `architecture/model.c4` edit of PR #748 is approved as it stands. `(user, approved wording)`:
    ```
    packages ['slayer.api', 'slayer.graphql', 'slayer.mcp', 'slayer.cli', 'slayer.client', 'slayer.inspect', 'slayer.demo', 'slayer.__main__']
    specs ['mcp', 'demo', 'graphql']
    ```
33. Test changes approved: the demo golden snapshot replaced by a shop-fixture snapshot; the slow aggregation test shrunk; three tests made able to fail; `tests/gql/test_schema.py`, `test_schema_shape.py` and `test_remaining.py` merged by topic with no assertion weakened; tests that pin behaviour this change alters aligned with it, the `ValueError("SELECT secret")` case inverted. `(user)`
34. Decimal operands on Postgres: probed on a throwaway Postgres, a `Decimal` bound as a string compares correctly with a `NUMERIC` column in `=`, `>`, `in` and `not in`. No change. `(default)`

## Risks / Trade-offs

- [A build in a second event loop meets loop-bound state in the engine] → the thread's engine is built there, over the snapshot storage, and shares no client or lock with the serving engine; planning reads no database.
- [The snapshot storage lacks something planning reads] → a read the snapshot does not hold raises, so the build fails instead of typing members wrongly; a fitness test fails when a `StorageBackend` read with an empty default is left un-overridden, and the shop snapshot and demo tests compare the built schema with today's.
- [Kept per-dataset results go stale] → every key is the content of what the result was computed from; a result is never kept by name alone.
- [A wrong attribution drops a healthy dataset after a validation failure] → attribution is by exact type-name stem; anything else fails the build as before.
- [Plain `ValueError` text reads oddly to a GraphQL client] → the alias and operand rewrite applies; typed errors are the cure, tracked by DEV-1969.
- [A member named like an alias (`_d1`) that a refusal's text names bare is rewritten as the alias's GraphQL path] → message text only, never a value or an order; typed errors are the cure, tracked by DEV-1969.
- [A model owner on standalone MCP no longer sees the name warning] → `_meta` and the log of the server that serves GraphQL list every skip; the docs say where the warning appears.

## Migration Plan

The GraphQL API is unreleased, so nothing stored or deployed depends on the alias names, the warning's scope or the type of a refusal. REST: a database failure's usage token returns to `db_error`, and a statement timeout's `kind` changes from `query_failed` to `timeout`, both since PR #748 only. Rollback is reverting the PR.
