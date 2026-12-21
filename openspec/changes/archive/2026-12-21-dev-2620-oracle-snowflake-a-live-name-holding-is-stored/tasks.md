## 1. Tests (pr-tests)

- [x] 1.1 Unit: SQLAlchemy's `normalize_name` contract the reader relies on (design Decision 8) — Oracle and Snowflake `ORDERS$HIST` → `orders$hist`, Oracle `_X` → `_X`, Snowflake `_X` → `_x`, Oracle `A#B` → `A#B`; passes today (pins the external fact)
- [x] 1.2 Unit: `denoted_live_name`, `render_table_name` and `schema_spelling` on Oracle and Snowflake for `orders$hist`, `quoted_name('orders$hist')`, `_X`, `A#B`, and on Postgres for `orders$hist` (stays `"orders$hist"`); fail before the fix
- [x] 1.3 Unit: round-trip invariant for every dialect — each typed spelling (`spelled_live_name` via `read_schema_location`) and each stored `sql_table` part (`sql_table_parts`, `read_sql_table`) reads back by `denoted_live` as SLayer's identifier-rule reading; a quoted part stays a `quoted_name`
- [x] 1.4 Unit: Snowflake catalog-qualified spellings `DB$1."app$data"` and `DB$1.APP$DATA.ORDERS$HIST` through `read_schema_location`, `persisted_schema_location`, `SchemaRef.qualify` and the emitted SQL
- [x] 1.5 Unit: emitted `ALTER SESSION SET CURRENT_SCHEMA` (Oracle) and `USE SCHEMA` (Snowflake) for a persisted `schema_name` `app$data` read `APP$DATA` (unquoted `app$data`)
- [x] 1.6 Unit: importer column typing and star expansion with a reflected `$` column (`a$b`) on Oracle and Snowflake match the parsed SQL identifier and its inferred type, through `PhysicalIndex` and the importer's table columns
- [x] 1.7 Integration, Oracle (testcontainers, `tests/integration/test_integration_oracle.py`): scenarios "A table name holding a dollar sign", "A quoted lower-case name holding a dollar sign stays exact", "A schema name holding a dollar sign", "A name Oracle reads only quoted", "A persisted default schema holding a dollar sign"
- [x] 1.8 Integration, Snowflake (live, `tests/integration/test_integration_snowflake.py`): the same scenarios bar the Oracle-only one, a schema in place of the Oracle user

## 2. Implementation (pr-implement)

- [x] 2.1 `SqlDialect.unquoted_name` (DEV-2654's; `None` = generic `[^\W\d]\w*`) in `slayer/sql/dialects/base.py`; Oracle and Snowflake set it to their module constants; `_PLAIN_PART_RE` deleted — 1.2 passes for the writer
- [x] 2.2 `denoted_live` and `needs_quotes` read `dialect.plain_identifier`; Oracle `apply_session_overrides` and Snowflake `_use_identifier` build their identifier through the shared writer (Snowflake's `_plain_schema`, `_validate_unquoted_identifier`, `_snowflake_path` untouched) — 1.2, 1.4, 1.5 pass
- [x] 2.3 `spelled_live_name` and `table_live_parts` / `sql_table_parts` return the text only when `denoted_live` reads it back as SLayer's reading, else `quoted_name(reading, True)`; `table_live_parts` takes `dialect` — 1.3 passes
- [x] 2.4 Remove `importers/physical.live_exact_name`; `physical.py` and `column_types.py` use `denoted_live_name` — 1.6 passes
- [x] 2.5 `docs/database-support.md` Snowflake *Identifier casing*: one sentence — a name holding `$` is stored unquoted in lower case, as Oracle and Snowflake fold it
- [x] 2.6 Local test scope, ruff, basedpyright and the enforcement bundle (`la-arch-check`, likec4 validate) green; Oracle and Snowflake integration scenarios pass live
