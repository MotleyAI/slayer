## Context

SQLite's key reflection (`slayer/sql/dialects/sqlite.py`) reads the primary key from `pragma_table_xinfo` (`pk > 0`) and unique sets from `pragma_index_list` origins `u`/`c`; the primary key's own autoindex (origin `pk`) is not a unique set. `_foreign_keys` falls back to the parent's primary key for an FK naming no parent columns. Ingestion turns `TableKeys` into `primary_key`, `unique_keys` and (SQLite enforces keys) `enforced_keys`; association identity (`_identity_keys` in `slayer/engine/compile/stages.py`) is the primary key, else the per-query row number.

Structural assessment: the engine follows Ossie — a primary key is row identity and a row whose key is NULL has none (Ossie compliance `query/README.md`: the reference evaluation discards rows whose `primary_key` is NULL). The defect is ingestion claiming a key the database does not keep non-NULL. Every other Tier-1 database that reflects primary keys forces them NOT NULL (Postgres, MySQL/MariaDB, SQL Server, DuckDB, Snowflake), so this is a SQLite quirk and a local fix in the SQLite dialect.

Probe (SQLite 3.45.1, in-process): NULL is accepted by `TEXT PRIMARY KEY`, `INT PRIMARY KEY`, `INTEGER PRIMARY KEY DESC` and a composite key with a nullable member; rejected by `NOT NULL`, `WITHOUT ROWID` and `STRICT` (all three report `notnull = 1` in `pragma_table_xinfo`). `INTEGER PRIMARY KEY` / `PRIMARY KEY (a)` on an `INTEGER` column is the rowid alias: `notnull = 0`, NULL becomes a rowid, and it is the only primary key with no index of origin `pk`.

Applicable principles: python.sql P2 (dialect quirks only in `dialects/`), P9 (fail closed — claim no guarantee the database does not give); system P4 (pragma reads built as sqlglot AST through `_pragma`); live_schema P1 (additive re-ingest); semantics Axiom 4 (a hop is trusted when its target key is enforced by the database — the demoted key still is) and Axiom 8 (a keyless home's rows are told apart by a per-query row number). No arc42, `.c4` or `index.yaml` change; the delta is to the existing cross-cutting `models` spec group.

## Goals / Non-Goals

**Goals:**
- SQLite reflection claims a primary key only when SQLite keeps it non-NULL; otherwise reports it as a unique key set (see `specs/models/dataset-keys`).

**Non-Goals:**
- Backporting to 1.x (user ruling: backports are never planned).
- Re-keying datasets stored with a nullable SQLite primary key (decision 2).
- Determination through nullable unique keys — DEV-2701.
- Any dialect other than SQLite.

## Decisions

1. **A primary key SQLite does not keep non-NULL is demoted to an enforced unique key set, not dropped.** Options: demote (keeps to-one proofs and trusted joins onto it — correct, since a join never matches NULL — and leaves drift's enforced key sets unchanged) vs drop (the issue's literal wording; loses correct to-one proofs and makes drift clear stored enforced keys). Taken: demote. (user)
2. **Datasets stored with such a primary key keep it on re-ingestion; the docs name the remedy.** Options: leave stored datasets (keeps live_schema P1 — ingestion cannot tell an ingested key from one an author declared deliberately) vs re-ingestion demotes the key (fixes existing datasets, but needs a P1 exception and can remove a deliberate declaration). Taken: leave. (user)
3. **The 1.x backport acceptance item is out of scope.** (user: "Never bother about backporting")
4. **Non-NULL detection: every member `notnull = 1` in `pragma_table_xinfo`, or no `pk`-origin index in `pragma_index_list` (the rowid alias).** `notnull` already covers `NOT NULL`, `WITHOUT ROWID` and `STRICT` (probed), so no separate `WITHOUT ROWID` read; the alias test is exact (`INTEGER PRIMARY KEY DESC` gets an autoindex and admits NULL). The index-list read runs inside the existing best-effort "primary key" read. (default)
5. **The FK fallback keeps the declared primary key.** (default)
6. **The fix is local to the SQLite dialect, no engine change**: the engine follows Ossie's row-identity semantics. (default)
7. **Two readers, declared vs claimed**: the declared primary key (all `pk > 0` columns, `pk` order) feeds the FK fallback and the demotion; only the claimed one becomes `TableKeys.primary_key` — otherwise an FK naming no parent columns onto a nullable-key parent would read `[]` and be dropped. (codex)
8. **The demoted set is built explicitly** from the declared primary key, because `_unique_sets` reads only origins `u`/`c` and the primary key's autoindex has origin `pk`; it joins the unique sets passed to `keys_of_reads`, which deduplicates it against an equal `UNIQUE` constraint. (codex)
9. **A demoted composite keeps declared column order** (`without_primary_key` deduplicates by `frozenset`, so the emitted set's order is asserted). (codex)
10. **The docs name the stored-dataset remedy concretely**: remove the key with `edit_dataset`, or `delete_dataset` and ingest again. (codex)
11. **`tests/test_sqlite_catalog_reads.py` › `TestParityWithInspector.test_keys` pins the old behaviour** for corpus table `comp_pk (a INTEGER, b TEXT, PRIMARY KEY (a, b))` (SQLAlchemy's `get_pk_constraint` still reports it); aligning it needs the user's approval in the tests stage. (codex)
12. **The catalog corpus (`tests/_sqlite_catalog_corpus.py`) gains the nullable shapes** — a nullable single-column primary key, `INTEGER PRIMARY KEY DESC`, a partly-nullable composite — so the no-failing-statement and client re-reflection paths run them; scenario tests live in `tests/test_sqlite_nullable_primary_key.py`. (codex)

## Risks / Trade-offs

- [SQLite tables declared `id TEXT PRIMARY KEY` without `NOT NULL` are common; they now ingest keyless] → intended: their association SQL uses the row number; results change only where the key held NULLs; relationships onto them stay trusted through the unique key.
- [Stored datasets keep the wrong key] → documented remedy (decision 2, 10).
- [The demoted key inherits the open nullable-unique determination gap] → tracked by DEV-2701; the same gap applies to it today as a primary key.
