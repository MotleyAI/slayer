## Why

On DuckDB, MotherDuck and Postgres a JSON-typed result cell is whatever the driver parsed it into: an object or array
becomes a dict or list, a JSON string loses its quotes, and JSON `null` becomes `None`, which reads as SQL NULL. The
cell then contradicts its declared type (`STRING`; Postgres `json` is `OPAQUE`) and a JSON `null` is lost. No one rule
says what a JSON cell is; each driver decides.

## What Changes

- Every non-NULL cell of a JSON-typed result column, on every dialect, is the database's JSON text verbatim, held in a
  `str` subclass that marks it as JSON; elements of a list of JSON are such texts too. SQL NULL stays `None`; JSON
  `null` is the text `null`.
- A driver's own JSON decoding (duckdb-engine, psycopg, psycopg2, pg8000, asyncpg, and any other a probe shows) is
  switched off on every engine SLayer builds, sync and async, so no parsed value is ever re-serialised.
- The one result-value codec writes a JSON text as the JSON value it holds in every JSON form (MCP `json`, REST, CLI
  json) and as its text in every text form (csv, markdown, CLI table, Postgres wire, Arrow Flight); text that is not
  strictly valid JSON is written as a JSON string.
- **BREAKING** (Python callers of `SlayerSQLClient` / the Python client): a JSON column's cells are `str` (JSON text),
  no longer `dict` / `list` / unquoted scalars / `None` for JSON `null`.
- The MotherDuck timeout test's dispatch wait gets a deadline and surfaces a finished task's error.

## Capabilities

### New Capabilities

(none)

### Modified Capabilities

- `results/value-encoding`: the encoding table gains a JSON-text row, the "driver has already decoded" rule is replaced
  by a read rule for JSON-typed cells, and JSON `null` is kept distinct from SQL NULL.

## Impact

- `slayer/core/format.py` (the carrier and its JSON / text forms), `slayer/database/client.py` (one metadata-driven
  read of result cells), `slayer/sql/dialects/*` (JSON-type classification, switching off driver JSON decoding),
  `slayer/database/engine_factory.py` / `slayer/sql/connection_policy.py` (applying that on every engine path).
- Output paths are unchanged in shape for JSON objects (still objects in JSON forms); csv / markdown / Postgres wire /
  Arrow Flight now carry the server's JSON text and `null` for JSON `null`.
- Docs: `docs/reference/python-client.md`, `docs/interfaces/pg-facade.md`.
