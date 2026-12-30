## Why

Agents on Postgres datasets got silent wrong answers. A bare `CAST(x AS NUMERIC)` / `x::numeric` / `TRY_CAST(x AS DECIMAL)` reads as `DECIMAL(38, 0)` and drops the fraction: `sum(CAST(price AS NUMERIC))` over 1.25 and 2.5 is `4`, and `round(avg(price)::numeric, 2)` is `2.00`. A Postgres `money` column comes back as locale text (`'$1,234.25'`), and `avg`, a comparison with a number, or a filter on it fails in the database. `GREATEST` / `LEAST` are NULL when any argument is NULL (Ossie's meaning), which agents used to Postgres and DuckDB do not expect, and the SQL help does not say so.

## What Changes

- **BREAKING** A bare `DECIMAL` / `NUMERIC` cast (MySQL: also `DECIMAL UNSIGNED`) keeps the fraction, with one meaning on every Tier-1 dialect: a value typed `Decimal` is returned unchanged, and any other value is cast as to `DECIMAL(38, 9)`, rounding half away from zero. `CAST(12.5 AS DECIMAL)` is `12.5`, no longer `13`. `DECIMAL(p)` still means `DECIMAL(p, 0)`. `TRY_CAST` follows the same rule.
- BigQuery's bare `BIGNUMERIC` keeps BigQuery's own conversion instead of rounding to an integer.
- On Postgres, a column whose database type is `money` is read as `numeric` wherever SLayer reads it, whatever its field's declared datatype: values are exact decimals, and every aggregation, comparison, filter, group, order and join over it executes. A cast an author writes to `money` keeps the database's own conversion.
- Reflection, ingestion and the column-type probe type Postgres `money` and SQL Server `MONEY` / `SMALLMONEY` as `Decimal` (the probe and SQLAlchemy-type reading typed them `Float`).
- Docs: the references page and the SQL help state the bare-decimal rule, that `GREATEST` / `LEAST` are NULL when any argument is NULL (unlike Postgres and DuckDB), and the `coalesce` workaround; the 2.0 upgrade notes give the new value of `CAST(12.5 AS DECIMAL)`.

## Capabilities

### New Capabilities

### Modified Capabilities
- `queries/casts`: a bare `DECIMAL` / `NUMERIC` cast keeps the fraction (`Decimal` operand unchanged, otherwise `DECIMAL(38, 9)`), for `CAST` and `TRY_CAST`, on every Tier-1 dialect.
- `aggregations/native-type-preservation`: money columns are typed `Decimal` everywhere, and a Postgres `money` column is read as a decimal.

## Impact

- `slayer/sql/dialects/base.py` (`build_author_cast`), `slayer/sql/dialects/bigquery.py`, `slayer/sql/dialects/mysql.py` (bare unsigned decimal), `slayer/engine/binding.py` and `slayer/core/keys.py` (a `Decimal` operand recorded on the cast key), `slayer/sql/render/row_expr.py`.
- `slayer/sql/dialects/postgres.py` and the field read sites (`slayer/sql/zoned_reads.py`, `slayer/sql/scope.py`, `slayer/sql/generator.py`): a read hook that sees the field's database type.
- `slayer/sql/dialects/reflection.py`: `MONEY` / `SMALLMONEY` typed `Decimal`; stored probed columns over money retype once from `Float` to `Decimal`.
- Docs: `docs/concepts/references.md`, `docs/upgrading/2.0.md`, `slayer/help/content/sql/00_sql_queries.md`.
- Behaviour change for stored queries and metrics that use a bare decimal cast: their values gain the fraction.
