## Context

See proposal.md for the motivation. Today `DataType.DECIMAL` has the engine kind DOUBLE (`slayer/core/enums.py`, the one wire → kind table), so the typing derivation says "double" and exactness is restored by a side channel: the field's `db_type` is pattern-matched at five cast sites that must agree by hand (`ValueSlot.cast_type`, `_bound_metric`, `SlotTyping.preserves_native_type`, `keeps_native_type`, `slot_cast_type`). A plain Ossie document has no `db_type`, so nothing is preserved.

Principles that bind this change:

- system 10 (one typing): the type is derived from the key in one place; every cast, check and metadata lift reads it.
- system 4 (SQL is built as sqlglot AST) and `python.sql` 1, 2 and 5: decimal renderings are AST, live in `dialects/`, and go through the one ValueKey renderer.
- `python.sql` 14 (emitted types are logical types): a value has the same type on every dialect.
- `python.sql` 9 (fail closed): no rendering that returns a wrong number silently.
- system 9 (one writer of result values): the SQLite decimal cell and the Flight cell are fitted by the existing codec and fitting functions, not by new encoders.
- system 11 (fail at save time): the typing rules run where types are already checked at save.
- `python.database` 2 (rendered SQL executes verbatim): SQLite's decimal handling is in the rendered SQL and the registered functions, not in a rewrite at execution.

No arc42 file and no model element changes: no new package, no new import edge between nodes. The new spec `queries/exact-decimals` belongs to the cross-cutting group `queries`, already mapped in `architecture/index.yaml`.

## Goals / Non-Goals

**Goals:**

- One derivation decides exactness: a new engine kind for `Decimal`, read by every cast site.
- The same type for an expression on every Tier-1 dialect.
- Exact `Decimal` arithmetic on SQLite, which has no decimal type.

**Non-Goals:**

- `DateTimeTz` as an instant: DEV-2700.
- A decimal quotient with a general scale rule. A quotient and an average are `Float`.
- Changing the stored format, ingestion typing or drift typing.
- Making SQLite timestamps typed values; they stay text.
- Correcting the scale cuts Trino and SQL Server apply past 38 digits of precision. They are documented.

## Approach

**The kind.** `TypeKind` gains a decimal kind; `Decimal` maps to it and is its own canonical type. `is_numeric` and `NUMERIC_DATATYPES` include it. Every site that branches on the double kind is listed in tasks.md with its intended behaviour.

**Typing.** `value_type` in `slayer/core/keys.py` already separates `Decimal` in arithmetic and in the integer-or-decimal scalar functions. It changes for: literals (a non-whole value is `Decimal`; the key holds a Python `Decimal`, so spelling is not available and the rule is by value); aggregations (the classes that return DOUBLE today split, so `sum` over `Decimal` is `Decimal` and `avg` stays `Float`); conditional joins (`Integer` with `Decimal` is `Decimal`); `cumsum` / `change`; and the rounded quotient, which is typed on the shape `round|trunc(ArithmeticKey('/'), literal n ≤ 9)` with exact operands.

**Casts.** The cast decision reads the slot's type: a `Decimal` slot has no float cast. The `db_type` mechanism stays for what it still serves: a value over a field whose declared type is not `Decimal` but whose column is exact numeric, an `Integer` field over a wide exact column, and opaque values. The cast target for a declared `Decimal` over a non-decimal value is a dialect hook returning the decimal of precision 38 and scale 9.

**The rounded quotient.** One dialect hook renders `round|trunc(a / b, n)` in decimal. DuckDB divides scaled 128-bit integers (`HUGEINT //` and the remainder, so the quotient is rounded once). SQLite calls a registered function. The other dialects cast the dividend to a decimal carrying `n + 10` fractional digits, divide natively, round, and cast to scale `n`.

**SQLite.** A `Decimal` value is decimal text. The ValueKey renderer already knows each operand's type, so it routes a `Decimal` operation to the dialect, and SQLite renders the registered function: `slayer_dec_add`, `_sub`, `_mul`, `_mod`, `_neg`, `_cmp`, the rounding functions, `slayer_dec_sum` / `_min` / `_max` (aggregate and window, with an inverse step for frames), and the collation `SLAYER_DECIMAL` on `ORDER BY`, `GROUP BY`, `DISTINCT` and join equality. A `Decimal` field's read wraps the column in a function that returns canonical decimal text, or NULL for text that is not a number. A `Decimal` entering a `Float` operation is cast to REAL at that operand. A `Decimal` that a custom aggregation's expression reads as `{value}` is read as a floating-point number, since the expression is the author's SQL; a custom aggregation typed `Decimal` returns its value as a decimal. A result cell of a `Decimal` column is turned into a Python `Decimal` where the engine builds the response rows, through one dialect hook keyed on the planned column type; other dialects return the driver's value.

**Wire.** The Postgres-wire and Flight type tables gain an entry for the new kind. The Flight cell fitter quantises a decimal to nine fractional digits, half away from zero, and raises the typed error when the value does not fit.

## Decisions

1. **`Decimal` gets its own engine kind**, replacing the `db_type` side channel for decimals. Alternatives: patch the five cast sites to also look at the declared type. Taken: one kind, by system principle 10; the patch leaves five sites that must agree by hand. (default)
2. **SQLite is exact through SLayer's registered functions over decimal text.** Alternative: compute as REAL and document the limit. Taken so that an Ossie document means the same on SQLite as on DuckDB; the per-row Python cost falls only on `Decimal` values. (user)
3. **A quotient and `avg` over `Decimal` are `Float` on every dialect.** Alternative: `Decimal` with a scale SLayer emulates on DuckDB and SQLite. Taken because a quotient may have no finite expansion, so no engine is exact, only differently rounded; a fixed scale is worse than a double for small values; and Ossie's numeric semantics allow `CAST(x AS DOUBLE) / y`. The Tier-1 probe confirms the engines disagree (ClickHouse truncates `1.195` to `1.19`; Trino's `AVG(decimal(7,2))` has scale 2). (user)
4. **`round(a / b, n)` and `trunc(a / b, n)` over exact operands, literal `n ≤ 9`, are computed in decimal.** Approved as an extension, so an author has an exact rounded ratio. (user)
5. **The cap of 9 on `n`, `trunc` included, and no error beyond the cap.** Approved wording: "`round(a / b, n)` and `trunc(a / b, n)`, where `a` and `b` are each `Decimal` or `Integer` with at least one `Decimal`, and `n` is an integer literal no greater than 9, are `Decimal`: the quotient is computed in decimal arithmetic and rounded once, half away from zero for `round` and toward zero for `trunc`, to `n` fractional digits (a negative `n` rounds left of the decimal point). With `n` greater than 9, or not a literal, the quotient is `Float` and the function behaves as it does today." The cap leaves 19 integer digits on every engine with 10 guard digits; `trunc` follows `queries/scalar-functions` ("`trunc(x, d)` SHALL have the result type `round(x, d)` has"). (user, approved wording) (codex)
6. **A declared `Decimal` over a non-decimal value casts to `DECIMAL(38, 9)`.** Alternative: label only, no cast. Taken so the reported type is true. Nine is the largest scale every Tier-1 engine accepts at precision 38 (BigQuery `NUMERIC`). (user)
7. **A field declared `Decimal` is never cast to a float**, because a plain Ossie document carries no column type. On SQLite its read is converted to decimal text; a stage or query-backed dataset column typed `Decimal` is carried as it is. (default) (codex)
8. **A numeric literal whose value is not a whole number is `Decimal`; a whole-number literal is `Integer`, however spelled.** Approved wording: "A numeric literal whose value is not a whole number is `Decimal`. A whole-number literal is `Integer`, however it is spelled." Alternative: exact only beside a `Decimal` operand. The first wording offered ("a literal in exponent form stays `Float`") was wrong about today's behaviour and not implementable: a literal is typed by value and its spelling is not kept. Approved as an extension that changes `Integer × 1.5` from `Float`. (user, approved wording) (codex)
9. **The `DateTimeTz` half of the original issue moved to DEV-2700**, with its rulings in that issue's body; DEV-2697 was retitled and narrowed. (user)
10. **Arrow Flight SQL carries `Decimal` as `decimal128(38, 9)`.** Alternatives: `decimal256(76, 38)` (no rounding, but narrower client support, unverified); stay `float64` with its own issue. (user)
11. **The Postgres wire carries `Decimal` as `numeric`.** (default)
12. **The other aggregates and functions follow decisions 3 and 8**: `sum`, `min`, `max`, `first`, `last`, `percentile_disc`, `cumsum`, `change` and the rounding functions are `Decimal`; `weighted_avg`, `median`, the interpolating percentile, `change_pct` and the statistical aggregates are `Float`; a cast to a decimal type is `Decimal`; text meeting a `Decimal` keeps the existing mixed-type rule and is `Float`. (default)
13. **All nine Tier-1 dialects get the rules.** Executed locally on SQLite, DuckDB and Postgres; the other engines in their integration files. (default)
14. **ClickHouse widens `*` operands to the widest decimal and gives `%` a same-scale divisor.** The probe showed both native forms silently wrong; `python.sql` principle 9. (default)
15. **Trino's and SQL Server's scale cuts past 38 digits are documented, not corrected.** Neither has a wider type, and SLayer cannot detect the case when it writes the SQL, because a plain Ossie `Decimal` declares no precision. (default)
16. **No stored-format change.** (default)
17. **The new spec is `queries/exact-decimals`**, under the existing cross-cutting group `queries`; `architecture/index.yaml` needs no edit. (default)
18. **The column-type probe contract is unchanged.** `database/client-contract` keeps reporting a positive-scale exact numeric as DOUBLE with its database type name; ingestion narrows it to `Decimal` from that name, as today. (codex)
19. **Every site branching on the double kind is named in tasks.md.** (codex)
20. **R7's SQLite positions and the test list are spelled out**, including the conversion to REAL at a `Float` operation and the existing text-against-number rule. (codex)
21. **Literal typing is tested on the paths it reaches**: lists, percentile `p`, filters against `Float` and `Integer` columns. (codex)
22. **Wire tests cover the Postgres numeric text path, Flight `decimal128`, catalog metadata, NULLs and lists.** `facade/discovery` and `facade/projection` state no float mapping and are not modified. (codex)
23. **rejected (codex): "exact or refused" requires refusing Trino's and SQL Server's scale cuts.** `python.ontology` principle 6 is about ontology rules, not arithmetic. `python.sql` principle 9 is not broken either: the SQL is right and the database applies its own documented result-type rule. Decision 15 stands.

## Probed facts

DuckDB 1.5.2, SQLite 3.45.1, Postgres 16.16, MySQL 8.4.13, ClickHouse 26.9.2.8, Trino 483, SQL Server 2022, Snowflake and BigQuery, all run live on 2026-12-16.

- **Native exact operations.** `SUM`, `MIN`, `MAX`, `+`, `-`, `*` over decimals stay decimal on all nine. DuckDB's `AVG` and `/` are DOUBLE whatever the operands are cast to; ClickHouse's `AVG` is Float64.
- **SQLite.** A `DECIMAL(38,10)` column has numeric affinity: `'12345678901234567.0000000001'` is stored as the integer `12345678901234568`. A `TEXT` column keeps the digits; `SUM` over it is a float. Python's build has no `decimal_sum`.
- **Bare `1.5`.** Floating point on ClickHouse and BigQuery (exact spellings: `toDecimal64('1.5', 1)` or `CAST('1.5' AS Decimal(2,1))`; `NUMERIC '1.5'`). Exact decimal on the other seven. ClickHouse's `CAST(0.29 AS Decimal(3,2))` from a float literal is `0.28`: the literal must come from text.
- **`DECIMAL(38, 9)`.** Accepted on eight engines. BigQuery rejects every parameterised cast ("Parameterized types are not allowed in CAST expressions"); plain `NUMERIC` is (38, 9). `DECIMAL(38,0)` and `(38,12)` are also rejected there; `BIGNUMERIC` is (76, 38).
- **Double to decimal.** Exact binary ties round half away from zero on every engine but ClickHouse, which truncates (`0.5 → 0`, `0.125 → 0.12`). ClickHouse form that rounds: `ROUND(CAST(toString(x) AS Decimal(38,17)), 9)`.
- **Decimal division scale.** Postgres about 16 significant digits; MySQL dividend scale + 4; ClickHouse the dividend's scale, truncated; Trino and SQL Server scale 6 for a `DECIMAL(38, x)` dividend (SQL Server truncates, Trino rounds); Snowflake 6, 8 or 12 by dividend scale; BigQuery `NUMERIC` 9, `BIGNUMERIC` 38. With the dividend first cast to `DECIMAL(38, 12)`, `ROUND(… / 8, 2)` of `±1` is `±0.13` and the near-tie `124999999 / 1000000000` is `0.12` on all seven; without it Trino and Snowflake return `0.13` for the near-tie. BigQuery `NUMERIC` rounds a 13-digit near-tie wrongly; `BIGNUMERIC` is right.
- **`ROUND` result scale.** Trino, SQL Server and ClickHouse keep the input scale; a final cast to scale `n` is needed there.
- **DuckDB exact quotient.** `CAST(a * 10^k AS HUGEINT) * 10^m // CAST(b * 10^k AS HUGEINT)` returned the exact digits of `sum(amount) / 3`; it raises past 38 digits. `DECIMAL // n` is DOUBLE, so the operands must be HUGEINT.
- **ClickHouse hazards.** `14.34 % 3` returns `0` and `10.00 % 3` returns `0.01` unless the divisor is a decimal of the dividend's scale. `amount * amount` at `Decimal(38,10)` returns a wrong number with no error; with one operand cast to `Decimal(76,10)` it is right.
- **Precision past 38.** Trino and SQL Server cut scale silently (`amount * small` lost its last digit); DuckDB, Snowflake, Trino and SQL Server raise on `amount * amount`; MySQL (65 digits), Postgres and BigQuery `BIGNUMERIC` return it.
- **Drivers.** psycopg 3 and psycopg2 return `decimal.Decimal` for numeric. The Snowflake connector returns `int` for a scale-0 NUMBER. google-cloud-bigquery returns `Decimal` with trailing zeros stripped. Not checked: the MySQL, ClickHouse, Trino and SQL Server Python drivers.

## Risks / Trade-offs

- [Result types change for existing queries: `Integer × 1.5`, and every aggregate over a field ingested as `Decimal` without a preserved native type] → stated as **BREAKING** in the proposal and in the release notes; JSON outputs already write decimals as numbers with their digits.
- [SQLite `Decimal` operations run a Python callback per row] → confined to values typed `Decimal`; SQLite is not the engine for large data.
- [Decimal text reaching a SQLite position that expects a number] → the renderer routes by operand type, and the spec's SQLite scenarios name each position; text that is not a number reads as NULL.
- [A new kind silently skipping a branch written for the double kind] → every such site is a named task, and the type checker flags non-exhaustive kind tables.
- [Flight rounds past nine fractional digits] → documented; every other output is exact.
- [Per-dialect renderings for four engines that do not run locally] → rendering tests on each, executed scenarios in the path-gated integration files, and the probed facts above.
- [The quotient's near-tie guard is 10 digits, not proof of exactness, on engines that divide natively] → exact on SQLite and DuckDB; elsewhere a quotient within 10⁻⁽ⁿ⁺¹⁰⁾ of a tie can round either way.
