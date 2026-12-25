## 1. Tests

- [x] 1.1 `tests/_cast_fixtures.py`: the bare cases yield `12.5`, `12.4`, `-12.5`, `2.55` and `0.125` on every
  dialect the author-cast matrix runs on.
- [x] 1.2 `tests/test_cast_postgres.py::test_bare_numeric_keeps_the_fraction`: metric, `::numeric`, filter and SLayer
  SQL on Postgres. Verify: fails before section 2 (the SQL casts to `DECIMAL(38, 0)`).
- [x] 1.3 `tests/test_dev2446_author_casts.py`: Postgres emits the unconstrained type; BigQuery, MySQL, Snowflake,
  SQL Server and DuckDB emit scale 9.

## 2. Implementation

- [x] 2.1 `build_author_cast`: a bare decimal renders as-is where `unconstrained_decimal`, else `DECIMAL(38, 9)`.
- [x] 2.2 Docs.
