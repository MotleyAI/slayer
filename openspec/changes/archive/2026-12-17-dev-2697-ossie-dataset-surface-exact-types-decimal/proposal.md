## Why

Ossie's `Decimal` is an "exact base-10 number; precision and scale are unspecified" (core-spec/spec.md, data types), but SLayer evaluates it as a double: every aggregate and arithmetic over a `Decimal` field is cast to DOUBLE (REAL on SQLite) unless the field carries an exact-numeric `db_type`, which a plain Ossie document never has. The sum of `12345678901234567.0000000001`, `0.1000000002` and `0.2000000003` returns `1.2345678901234568e+16`. A valid Ossie document therefore does not mean on SLayer what it means elsewhere (DEV-2697, part of target 2 on DEV-2451).

## What Changes

- `Decimal` becomes its own engine kind. A value typed `Decimal` is never cast to a floating-point type, with or without a `db_type`.
- `sum`, `min`, `max`, `first`, `last`, `percentile_disc`, `cumsum`, `change`, `+ - * %` and the rounding functions over `Decimal` are `Decimal`. A quotient, `avg`, `median`, an interpolating percentile and the statistical aggregates stay `Float`.
- **BREAKING** A numeric literal whose value is not a whole number is `Decimal`, not `Float`: `Integer × 1.5` is now `Decimal`, and returns a decimal where it returned a float.
- `round(a / b, n)` and `trunc(a / b, n)` over exact operands, with a literal `n` no greater than 9, are computed in decimal arithmetic.
- A declared `datatype: Decimal` over a non-decimal value casts to a decimal of precision 38 and scale 9, where it was a no-op cast to a double.
- A cast to `DECIMAL(p, s)` / `NUMERIC(p, s)` types as `Decimal`.
- SQLite computes `Decimal` values exactly, through functions SLayer registers on the connection, and returns them as decimals.
- ClickHouse decimal products and `%` no longer return silently wrong numbers.
- **BREAKING** The Postgres wire describes a `Decimal` column as `numeric` (was `float8`), and Arrow Flight SQL as `decimal128(38, 9)` (was `float64`).
- The compliance row `format-decimal-exact` closes.

## Capabilities

### New Capabilities
- `queries/exact-decimals`: how a `Decimal` value is typed, computed and returned on every Tier-1 dialect and wire surface.

### Modified Capabilities
- `compatibility/ossie-vocabulary`: `Decimal` no longer behaves as the double type.
- `aggregations/native-type-preservation`: on SQLite a `Decimal` value is exact; only other types keep the inferred float cast.
- `queries/casts`: a cast to a decimal type is typed `Decimal`.
- `queries/mixed-type-coercion`: a conditional over `Integer` and `Decimal` branches is `Decimal`.
- `graphql/schema`: `sum` and `max` of a `Decimal` field, and a metric declared `Decimal`, are typed `Decimal`.

## Impact

- Code: `slayer/core/enums.py` and `slayer/core/keys.py` (kind and typing), `slayer/ir/planned.py`, `slayer/engine/bind_inputs.py`, `slayer/engine/key_metadata.py`, `slayer/sql/render/` (cast sites, arithmetic, literals), `slayer/sql/dialects/` (SQLite functions and collation; ClickHouse, BigQuery, DuckDB and the other Tier-1 renderings), `slayer/pg_facade/types.py`, `slayer/flight/`, `slayer/facade/`.
- Results: columns that were floats come back as decimals (see **BREAKING** above); JSON outputs already write a decimal's exact digits.
- No stored-format change and no migration.
- Docs: `docs/concepts/datasets.md`, `docs/interfaces/ossie-compliance.md`, `docs/osi/osi_export.md`, `docs/database-support.md`, `docs/interfaces/pg-facade.md`, `docs/interfaces/flight-sql.md`, `docs/reference/graphql.md`.
- `DateTimeTz`, the other half of the original issue, is DEV-2700.
