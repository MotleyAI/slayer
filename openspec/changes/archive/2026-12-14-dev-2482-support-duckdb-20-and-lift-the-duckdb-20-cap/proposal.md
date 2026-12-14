## Why

SLayer caps `duckdb` below 2.0, but DuckDB 2.0 is the new LTS line (supported to at least October 2027) and the 1.5
line SLayer locks to loses support on 1 March 2027 (DEV-2482). Investigating the 2.0 failures also showed that SLayer's
exact `percentile` and `median` over a DECIMAL column on DuckDB are wrong today on both lines: DuckDB interpolates a
DECIMAL operand in floating point and truncates the result to the operand's scale (`median` of 1.0 and 2.1 gives 1.5).

## What Changes

- `duckdb` admits `>=1.1,<3.0` in every dependency table that declares it; `duckdb-engine` stays `>=0.13`; the lock
  stays on DuckDB 1.5.x, so the locked CI tiers test 1.5 and `latest-deps` tests 2.x.
- On DuckDB, the operand of every exact continuous percentile SLayer emits (`percentile`, `median`, their Mode B and
  SLayer SQL spellings, aggregated, windowed and re-aggregated) is read as DOUBLE before DuckDB interpolates, so the
  value is the exact interpolated one. The result type is unchanged (already DOUBLE).
- Tests stop using DuckDB relation fetch methods that 2.0 removed, and the descending-percentile split test compares
  against exact values instead of DuckDB's native, truncating `PERCENTILE_CONT`.
- The DuckDB example notebook and the jaffle ingest script work on DuckDB 2.x.

## Capabilities

### New Capabilities

_None._

### Modified Capabilities

- `aggregations/distinct-and-percentiles`: "Percentiles are exact on every Tier-1 database" gains a scenario pinning
  exact values over a DECIMAL column on DuckDB.

## Impact

- `pyproject.toml`, `poetry.lock` (content hash only), `tests/test_duckdb_dependency_pin.py`.
- `slayer/sql/dialects/duckdb.py` (percentile builder and window call).
- DuckDB SQL goldens: `tests/dialects/test_byte_equivalence.py`, `tests/golden/dev1841_sql_baseline.json`,
  `tests/golden/dev1915_sql_baseline.json`, `tests/golden/dev1934_dialect_hooks.json` (operand cast only).
- `tests/dialects/test_exponent_decimal_text.py`, `tests/dialects/test_ordered_set_split.py`.
- `docs/examples/15_duckdb/duckdb_python_nb.ipynb`, `docs/examples/jaffle_data/ingest_jaffle_shop.py`.
