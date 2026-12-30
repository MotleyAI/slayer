## 1. Tests (pr-tests stage; each must fail before the implementation)

- [x] 1.1 Bare-decimal cast cases in the shared author-cast fixtures (`tests/_cast_fixtures.py`, run by every Tier-1 executing suite): every `queries/casts` scenario "A bare decimal keeps the fraction", "A bare decimal in a chain", "An omitted scale is zero" (now `DECIMAL(5)` / `NUMERIC(5)` only) and "A bare decimal target keeps the fraction" (TRY_CAST); verify they run on SQLite, DuckDB and Postgres locally
- [x] 1.2 Align existing pins of the old `(38, 0)` rule per D1 (approved plan): `tests/_cast_fixtures.py` (`CAST(12.5 AS DECIMAL)` → 13, `CAST(12.4 AS NUMERIC)` → 12, `CAST(-12.5 AS DECIMAL)` → -13), `tests/_dev2446_required_manifest.py:360`, `tests/test_dev2446_author_casts.py::test_bigquery_bare_decimal_has_scale_zero` (becomes the D5 BIGNUMERIC / bare-NUMERIC emission); grep `tests/` for any other bare `AS DECIMAL)` / `AS NUMERIC)` / `::numeric` pin
- [x] 1.3 "A bare decimal in an aggregate" executed on Postgres (`tests/test_bare_decimal_cast.py`) and on SQLite / DuckDB, query and SLayer SQL forms
- [x] 1.4 "A bare decimal over an exact decimal keeps every digit" over the exact-decimals `big` table (`tests/test_exact_decimals.py` fixtures), asserting values and that the SQL casts none of the three to a decimal type
- [x] 1.5 Emission tests per Tier-1 dialect: a bare `NUMERIC` over a DOUBLE renders that dialect's `DECIMAL(38, 9)` (BigQuery `NUMERIC`); MySQL bare `DECIMAL UNSIGNED` → `DECIMAL(38, 9) UNSIGNED`; BigQuery bare `BIGNUMERIC` has no `ROUND(…, 0)`
- [x] 1.6 `aggregations/native-type-preservation` "Money columns are typed Decimal": align `tests/test_money_exact_numeric.py` per D7 (approved plan) — `TestInformationSchemaStrings`, `TestSqlAlchemyTypes`, `TestCursorDescriptions` and `TestExecutedPostgres::test_probed_money_keeps_its_raw_type` move from `Float` to `Decimal`
- [x] 1.7 "A Postgres money column is read as a decimal": a new Postgres test file over the `pay` / `tiers` scenario data covering every scenario of that requirement (values, aggregates, filters and groups, SLayer SQL, Float-declared field, join on a money key, RLS predicate, Mode-A field over money, two stages with one `numeric` cast in the SQL, query-backed dataset, profile samples and profiling SQL, author's `CAST(… AS MONEY)`)
- [x] 1.8 Align `tests/test_money_exact_numeric.py` `TestEmission` (Postgres cases) and `test_sum_and_derived_column_are_exact` per D3 (approved plan): no float cast and exactly one `numeric` read cast on Postgres (SQL Server cases keep "no `CAST(`"); values asserted as `Decimal` directly, dropping the `_money` text parser
- [x] 1.9 Codex review of the tests against this change; fold findings

## 2. Bare decimal cast (queries/casts)

- [x] 2.1 Record a `Decimal` operand on the author cast's key in binding (D9), from the operand's derived type; verify 1.4's passthrough tests reach the renderer with that state
- [x] 2.2 In the base author-cast builder: a bare `DECIMAL` / `NUMERIC` (and MySQL unsigned) over a `Decimal` operand renders the operand unchanged; any other operand builds the dialect's `DECIMAL(38, 9)` and rounds as a `DECIMAL(38, 9)` cast does; `DECIMAL(p)` stays `(p, 0)`; `TRY_CAST` likewise; verify 1.1–1.5 pass
- [x] 2.3 BigQuery: a bare `BIGNUMERIC` keeps BigQuery's own conversion (no rounding to 0); verify 1.5
- [x] 2.4 Check every dialect override of the decimal cast (SQLite, ClickHouse, MySQL, Redshift, Oracle, BigQuery, Spark) takes the bare rule from the base builder, not a local `(38, 0)` default; verify by the per-dialect emission tests

## 3. Money (aggregations/native-type-preservation)

- [x] 3.1 Reflection type-name table: `MONEY` / `SMALLMONEY` → `Decimal` (D7); verify 1.6
- [x] 3.2 A dialect read hook that receives the field's database type; the Postgres dialect reads `money` as `numeric` (D3, D10); every field read site passes the field — the zoned read path, the planned-dimension read in the generator, the two reads in the scope — so no site reads `money` raw; verify 1.7 and 1.8
- [x] 3.3 Stage boundary (D11): a stage column already `numeric` is not converted again, or at most once per read; verify 1.7's two-stage scenario asserts one cast

## 4. Docs

- [x] 4.1 `docs/concepts/references.md`: cast table rows (bare `DECIMAL` / `NUMERIC` / `x::numeric` keep the fraction: an exact decimal unchanged, otherwise 9 fractional digits; `DECIMAL(p)` has scale 0); "Worth knowing": `greatest` / `least` are NULL when any argument is NULL, unlike Postgres and DuckDB, with the workaround `least(coalesce(a, b, c), coalesce(b, c, a), coalesce(c, a, b))`; a line that a Postgres `money` column reads as a decimal
- [x] 4.2 `docs/upgrading/2.0.md`: the `CAST(12.5 AS DECIMAL)` row gives `12.5` (2.0 to 2.7.0 gave `13`), `DECIMAL(p)` is `DECIMAL(p, 0)`
- [x] 4.3 `slayer/help/content/sql/00_sql_queries.md`: in the function list, `greatest` / `least` are NULL when any argument is NULL, and the coalesce workaround; keep within the help budget tests
- [x] 4.4 Grep `docs/` and `slayer/help/` for any other statement of the `(38, 0)` rule or of money as text, and update it

## 5. Gates

- [x] 5.1 Local test scope per `/la:pr` (`la-affected-tests --base main` plus the cast fixtures' Tier-1 suites runnable locally: SQLite, DuckDB, Postgres); ruff, basedpyright (no new errors), `la-arch-check`
