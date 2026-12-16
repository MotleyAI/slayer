## Why

After DEV-2103 every statement a BI tool sends over the SQL API is SLayer SQL, but Superset and Tableau still fail on
it: captured against the jaffle demo, Superset cannot connect or create a dataset, and almost every Superset and
Tableau chart is refused. BI tools also see no foreign keys, so they offer no implicit joins, and a connection cannot
set query defaults.

## What Changes

- **SQLAlchemy and pgjdbc connect and reflect.** `pg_catalog.version()` and `pg_backend_pid()` are answered as probes,
  `server_version_num` is reported, and the `pg_catalog` emulation serves Postgres 14's columns, real arrays,
  `format_type` names and the catalog functions drivers call.
- **BI spellings** in SLayer SQL, for every door: any quoted alias text; `TO_DATE` / `TO_TIMESTAMP` of a literal with
  an ISO format; the date parts `dow` (Postgres numbering) and `epoch`; `<n> * INTERVAL '…'` added to a temporal value.
- **Statement handling:** an empty statement gets `EmptyQueryResponse` in the extended protocol; temp-table statements
  are refused as read-only.
- **BREAKING** A top-level `SELECT *` under `slayer` returns the relation's measure columns after its fields, read as
  the explicit list; over a relation with measures it is grouped.
- **Keys:** primary keys, and stored relationships that reference a declared primary key, are listed as `PRIMARY KEY`
  and `FOREIGN KEY` constraints in `pg_catalog`, `information_schema` and Flight SQL's key commands, beside the
  `RELATIONSHIP` constraints.
- **Session defaults** on the Postgres wire: `slayer.<setting>` for every top-level query setting but `name`, by `SET`
  and startup options; a statement's own `WITH (…)` wins.
- `ossie-l3` stays refused on a connection, with a message naming the doors that take it.
- Captured Superset 6.1.0 and Tableau 2023.1.20 corpora as unit goldens; a live Superset e2e; a Metabase FK case.

## Capabilities

### New Capabilities
- `facade/session-settings`: query-setting defaults on a Postgres-wire connection.
- `facade/bi-corpora`: what a BI tool's captured statements return over the wire.

### Modified Capabilities
- `facade/discovery`: primary and foreign keys beside relationships; Flight key commands; a faithful `pg_catalog`.
- `facade/statements`: qualified probes, `pg_backend_pid`, `server_version_num`, empty statements, temp-table
  writes, the zero-row star.
- `facade/conformance`: the `ossie-l3` refusal message.
- `lang/statements`: the BI spellings.
- `lang/conformance`: a top-level star returns measure columns under `slayer`.
- `lang/result-names`: a quoted alias of any text.
- `queries/scalar-functions`: literal ISO `TO_DATE` / `TO_TIMESTAMP`.
- `queries/date-functions`: the `dow` and `epoch` parts.

## Impact

- Code: `slayer/facade/` (`catalog.py`, `catalog_sql.py`, `statements.py`, `translator.py`), `slayer/pg_facade/`
  (`connection.py`, `probes.py`, `identity.py`), `slayer/flight/handlers.py`, `slayer/lang/` (`catalog.py`,
  `lower.py`, `options.py`), `slayer/core/syntax.py`, `slayer/core/enums.py`, `slayer/engine/slayer_sql.py`.
- Tests: corpus fixtures and goldens, capture tooling under `tests/corpora/`, `tests/integration/test_superset_e2e.py`,
  a Metabase e2e case, seven aligned tests.
- CI: `.github/workflows/superset-e2e.yml` (path-gated).
- Docs: `docs/interfaces/pg-facade.md`, `flight-sql.md`, `slayer-sql.md`, the date and scalar function pages, an
  upgrade note.
