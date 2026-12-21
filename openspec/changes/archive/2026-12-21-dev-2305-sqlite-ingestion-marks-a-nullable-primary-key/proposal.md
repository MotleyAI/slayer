## Why

On an ordinary rowid table SQLite lets a `PRIMARY KEY` column hold NULLs (unless it is the rowid alias or declared `NOT NULL`), yet SQLite ingestion declares it the dataset's `primary_key`. Association takes the primary key as row identity and, as Ossie's reference evaluation does, discards rows whose key is NULL — so an associated `sum` or `count` over such a table silently loses real rows.

## What Changes

- SQLite ingestion declares a table's primary key as the dataset's `primary_key` only when SQLite keeps every member non-NULL: each member is `NOT NULL` (as every primary-key column of a `WITHOUT ROWID` or `STRICT` table is), or the key is the table's rowid alias.
- A primary key SQLite does not keep non-NULL is declared as a unique key instead, recorded as enforced, so relationships onto it stay proven to-one and trusted; the dataset is keyless, and association tells its rows apart by the per-query row number.
- A foreign key naming no parent columns still refers to the parent's declared primary key.
- A dataset stored with such a primary key keeps it on re-ingestion (re-ingestion never removes a key); the docs say how to remove it.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/dataset-keys`: "Ingestion declares every reflected key" gains the SQLite rule for when a reflected primary key is declared `primary_key` and when it becomes a unique key.

## Impact

- `slayer/sql/dialects/sqlite.py` — key reflection (`_primary_key`, `reflect_table_keys`; the FK fallback keeps the declared key).
- `docs/concepts/ingestion.md` — the primary-key and re-ingestion paragraphs.
- Tests: new `tests/test_sqlite_nullable_primary_key.py`; `tests/_sqlite_catalog_corpus.py` gains the nullable primary-key shapes; `tests/test_sqlite_catalog_reads.py` parity expectations align (with approval).
- Behaviour: SQLite tables whose primary key admits NULLs ingest without a `primary_key`; their SQL for associated aggregates changes (row-number identity), their results change only where the key held NULLs.
