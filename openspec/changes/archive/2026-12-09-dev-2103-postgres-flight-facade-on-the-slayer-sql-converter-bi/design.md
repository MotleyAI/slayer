## Context

See proposal.md for motivation. State of `main` this design starts from (2026-12-08, after DEV-1768, DEV-2400,
DEV-2501, DEV-2502 and DEV-2503):

- `slayer/engine/slayer_sql.py` holds the entry point: `convert()` (text → `Conversion`: native query stages, output
  columns with name / position / measure flag, guards) and `execute_slayer_sql()`. `StorageCatalog` implements
  `lang`'s `CatalogResolver` over the engine's storage.
- `slayer/facade/translator.py` (3,000 lines) parses with sqlglot and builds a `SlayerQuery` by pattern matching. The
  Postgres connection and the Flight handlers consume its `QueryResult` (`query`, `field_name_mapping`,
  `projection_types`, `facade_table`, `data_source`).
- `slayer/facade/catalog.py` builds a catalog of datasets × generated metrics per datasource; `catalog_sql.py` serves
  `pg_catalog` / `information_schema` from it through an in-memory DuckDB.
- Parameters: `slayer/pg_facade/connection.py` substitutes `$N` into the statement text; Flight has no binding.
- Probes on the scott model (DuckDB): the front end already reads Metabase's three-part quoted columns, its nested
  `"source"` form, its `LEFT JOIN (SELECT …)` form, its Sunday-week bucket, Superset's `virtual_table` wrapper, top-N
  `IN (SELECT …)`, `::` casts, `CASE`, `EXTRACT`, `MONTH()`, and `LIMIT 0` / `WHERE 1=0`. It refuses `$1`, `?`,
  `timestamp with time zone '…'`, `FETCH FIRST`, `OFFSET` before `LIMIT`, `TIMESTAMP_TRUNC(x, MONTH)`,
  `"public"."emp"`, `SUM(<measure>)` and `DESCRIBE`. The native query `sum(emp.sum_sal)` by `emp.deptno` returns the
  metric's value per group.

Principles that bind this change: `system.arc42.md` §3 items 4 (SQL as AST), 8 (one reader of Mode B), 9 (one writer
of result values), 10 (one typing), 13 (one SQL front end, enforced by this change), and
`python.protocols.arc42.md` item 1 (honest wire catalogs).

## Goals / Non-Goals

**Goals:**
- The wire packages hold no converter and no statement reader: routing, wire encoding and catalog rendering only.
- One relation catalog snapshot feeds statement resolution and every discovery answer of a connection.
- A statement's columns and parameters are typed with no database call.

**Non-Goals:**
- BI corpora (Superset, Tableau), session settings other than `slayer.conformance`, stored relationships as foreign
  keys, `ossie-l3` on a connection: DEV-2504.
- A separate metadata relation for measures (`information_schema.semantic_columns`).
- A measure marker in the Postgres row description.
- The Layer 2 claim itself: it waits for exact numerics (DEV-2464).
- SLayer SQL through MCP, REST or the CLI.

## Decisions

1. **One parser; sqlglot only routes.** `(default)` The wire hands a data statement's text to `core.syntax`.
   Alternative: sqlglot parses and an adapter builds the statement tree (the issue's original wording). Rejected: a
   second reader that must agree with the first by hand, and an exception to principle 8.
   Routing: sqlglot classifies; a statement it cannot parse, or that is none of the routed kinds, is a data statement.
   A catalog query is one whose every relation is in `pg_catalog` / `information_schema`.
2. **Statement splitting keeps source spans.** `(codex)` Today a multi-statement string is re-rendered by sqlglot per
   statement. Split lexically (the lexer-aware walker `connection.py` already uses for placeholders: strings, quoted
   identifiers, dollar quotes, comments) and pass each span unchanged.
3. **The grammar gains the BI spellings** listed in `lang/statements`. `(default)` They are standard or Postgres SQL a
   tool sends unprompted; DEV-2504 adds what its corpora find. `TIMESTAMP_TRUNC` is included because
   `facade/projection` already promises it.
4. **Positional placeholders are tree nodes; binding is a tree pass.** `(default)`, matrix `(codex)`. `core.syntax`
   reads `$N` / `?` into a placeholder node carrying its number. Binding replaces each node with the literal node its
   typed value has (date, time, timestamp, zoned timestamp, boolean, integer, decimal, float, text, NULL), before
   lowering. `LIMIT` / `OFFSET` / `FETCH` counts take a placeholder. The wire decodes a value by its wire type with the
   existing decoders in `pg_facade/types.py` and hands Python values over; nothing renders a value to SQL text.
   Value types accepted must be at least those `literal_for_substitution` accepts today.
5. **Parameter types.** `(default)` Declared type wins. An undeclared parameter takes the type of the operand it is
   compared or combined with, from the typed output machinery of decision 7 applied to that operand; otherwise text.
   This replaces `_resolve_param_oids`' regex count and the `CAST(NULL AS …)` regex of Describe.
6. **Flight binding is stateless.** `(user: Flight binds too)`, shape `(codex)`. `DoPut(CommandPreparedStatementQuery)`
   returns `DoPutPreparedStatementResult` with a new handle encoding the statement text and the bound row. No
   server-side prepared-statement table, so no lifecycle, no close, no cross-client interference. One row per bind.
7. **Typed output columns come from the engine's stage typing.** `(default)`, pure-describe rule `(codex)`.
   `describe_slayer_sql` = `convert()` + the engine's stage-schema builder over the final native query (the one that
   types a query used as a stage: `StageSchema` / `StageField`, `slayer/core/scope.py`), re-keyed to the SQL result
   names. It never runs guards, `dry_run`, `explain` or a type probe. A set operation's column takes the common type
   the set-operation check already computes. `OutputColumn` gains the datatype. This is the one typing of principle 10:
   no wire-side type table beyond datatype → OID / Arrow type.
8. **`QueryResult` is replaced piece by piece.** `(codex)` Public names: `lang/result-names` (the response is already
   re-keyed). Types: decision 7. Datasource: `Conversion.data_source`. Star: `lang`'s rule (fields only at top level
   under `slayer`). Cast targets: typed as the cast's type by decision 7. Value coercion: `core.format` as today.
   Duplicate result names: `lang`'s `_n` suffixing.
9. **One catalog snapshot per connection refresh.** `(codex)` The wire builds one snapshot through `lang`'s
   `CatalogResolver` over the principal's storage view, and uses it both as the resolver handed to conversion and as
   the source of `pg_catalog` / `information_schema` / Flight metadata. A wire-side resolver wraps it to add the
   compatibility schema names (`public`, `postgres_schema`, Flight's datasource name). Listing rules (hidden datasets,
   unsupported field types, query-backed datasets) are in `facade/discovery`. A query-backed dataset's columns and
   types come from its final stage's schema; `StorageCatalog` today takes types from `dataset.fields`, which is fixed
   here.
10. **Schemas are models.** `(default)`, DEV-2500 ruling 6. Old schema names resolve, unadvertised, so stored BI
    queries keep running; a BI tool re-syncs to see the new schemas.
11. **Measure marker.** `(default)` In `DESCRIBE`, `information_schema.columns.data_type` and Flight field metadata.
    `column_kind` (`FIELD` / `MEASURE`) is the channel that survives a driver rewriting type names, so no new relation.
    `udt_name`, `pg_catalog` and the row description keep the base type: the protocol carries a type number only, and
    an unknown number makes clients read values as text. This settles the open question on DEV-2500.
12. **Honest catalogs under two conformances.** `(codex)` A column advertised as a measure is selectable as a measure
    is: `AGG(m)` under both conformances, bare under `slayer`. The catalog does not vary with the conformance.
    `tests/test_dev2172_honest_catalogs.py` checks exactly that. This reads principle 1 of `python.protocols.arc42.md`
    ("selectable as advertised") with the measure type as part of what is advertised; no arc42 edit.
13. **`DESCRIBE` is a SLayer SQL statement.** `(default)` One name-resolution rule and every door gets it. Row shape
    follows upstream's illustration (`column_name`, `data_type`) plus `comment`; relationships follow as rows spelled
    like upstream's constraint DDL.
14. **`SUM(<measure>)`** under `slayer` means the native `sum(<dataset>.<metric>)`. `(default)`, from the DEV-2420
    comment on DEV-2103. `bind.py` today refuses it under both conformances ("an aggregate cannot read a measure").
15. **SQLSTATE by error class.** `(default)`, coverage `(codex)`. A class-based table over `slayer/core/errors.py`
    replaces the message-based mapping in `connection.py`; codes are in `facade/statements`.
16. **`slayer.conformance` on a connection.** `(user)` Pulled forward from DEV-2504; that issue keeps every other
    setting. Flight is stateless, so it is a per-call header.
17. **dbt Semantic Layer remnants removed**, generated metric names included. `(user)` List in tasks §8.
18. **`column_kind` values become `FIELD` / `MEASURE`.** `(user)` Approved with the spec.
19. **Harness edits.** `(user, approved wording)`
    - `architecture/system.arc42.md` §3 item 13, tag only: `[target: DEV-2103]` becomes
      `[enforced: test:tests/test_law_one_sql_front_end.py]`.
    - `architecture/model.c4`: add `protocols -> lang` after `protocols -> storage`; regenerate the landscape diagram
      with `la-arch-diagrams`.
    - `architecture/python.protocols.arc42.md` §1: "…serves SLayer models to BI tools over Arrow Flight SQL and the
      Postgres wire protocol; each data statement it receives is a SLayer SQL statement."
20. **Existing tests are aligned with this plan.** `(user)` The files and what changes in each are in tasks §9.
21. **Spec attachment.** `(default)` The new `facade/*` groups fall under the `protocols` bucket's `facade` mapping.
    `lang/discovery` falls under the cross-cutting `lang` group, whose `touches` gains `python.protocols`
    (`architecture/index.yaml`).
22. **Simple usage docs for both interfaces.** `(user)` Each interface page opens with a how-to a new reader can
    follow, and one getting-started page covers both doors (tasks 11.1, 11.6); it replaces the deleted dbt-connector
    page.
23. **rejected (codex):** a "removal tripwire" test scanning docs and examples for the removed names. The docs are
    updated in this change and a text scan is a wording test.

## Risks / Trade-offs

- [The stage-schema builder may not type some output (a scalar subquery, a grouping-sets `CAST(NULL AS t)` column, a
  window)] → `lang/discovery` › "Types hold when run" runs every upstream case; a gap found there is fixed in the one
  typing, not papered over on the wire.
- [The stage-schema builder may reach a database for unknown-typed fields (`slayer/engine/unknown_types.py`)] →
  `describe_slayer_sql` must not; the "no database is read" scenarios seal the client. If a stored field has no known
  type, its column is typed from the stored datatype (`Opaque` → text on the wire).
- [BI tools see their tables under a new schema after upgrade] → old names keep resolving; upgrade note in the docs.
- [A driver may drop or rewrite `data_type` text] → `udt_name` and `column_kind` are unaffected.
- [Metabase's live sync reads `pg_catalog` shapes this change touches] → the Metabase e2e and the captured-sync golden
  (`tests/facade/test_catalog_sql_metabase_golden.py`) stay in the local test scope of the implementation stage.
- [`sqlglot` may mis-classify a SLayer SQL statement as a catalog query or a write] → classification is by statement
  kind and relation schema only; anything unparseable is data. Scenario "A SLayer SQL extension reaches the converter".

## Migration Plan

No stored data changes. Rollback is reverting the change. User-visible: the BREAKING items of the proposal, listed in
the upgrade note.
