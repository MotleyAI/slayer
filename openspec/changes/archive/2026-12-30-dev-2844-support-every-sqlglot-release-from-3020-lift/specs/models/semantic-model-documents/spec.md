## REMOVED Requirements

### Requirement: The native validity check agrees with upstream's validator
**Reason**: Every sqlglot release SLayer supports parses `AGG` as its dedicated node, so the scenario checking a second parse shape describes nothing that can happen; the requirement returns, without it, as "SLayer's validity check agrees with upstream's validator".
**Migration**: None: the check behaves the same on every supported release.

## ADDED Requirements

### Requirement: SLayer's validity check agrees with upstream's validator
SLayer's validity check SHALL report a document invalid exactly when the vendored upstream `validation/validate.py` reports an error for it, on every sqlglot version SLayer supports, at load and at save alike, including:
- In a dataset-scoped `OSSIE_SQL_2026` metric, `AGG` SHALL be valid only as `AGG(source.measure)`: a single column argument qualified by `source` in any case, with no further qualifier, no `*`, a non-empty name and no `FILTER` clause, in a dataset that declares no field named `source`. Any other `AGG` call there SHALL be an error stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference; a `FILTER` clause and a field named `source` SHALL each be an error stating that cause.
- `AGG` in a field expression SHALL be an error stating that `AGG` is allowed only in metrics, as `AGG(dataset.metric)` in a model-scoped metric and `AGG(source.measure)` in a dataset-scoped metric.
- An alias at the root of an expression (`a AS b`, `a b`) SHALL be an error in every dialect the check parses.
- Only the top-level `sql` is `OSSIE_SQL_2026`. A `nonportable_dialects` entry is opaque whatever its dialect, `OSSIE_SQL_2026` included: no rule for `OSSIE_SQL_2026` below SHALL check it, and an entry of a dialect the check does not parse SHALL be reported as a warning that its expressions went unchecked, never as an error.
- In a dataset-scoped metric, a qualifier other than `source` in the top-level `sql` SHALL be an error naming the metric and the qualifier; in a non-portable entry, a qualifier that is a declared field of the dataset, or a path starting with `source`, SHALL be accepted, and any other qualifier (one naming a dataset the document declares, or a name it does not declare) SHALL be a warning naming the metric and the qualifier, never an error.
- In `OSSIE_SQL_2026` (the top-level `sql`), each of these SHALL be an error naming the construct: `INTERVAL`, an `IN` list with no value, an alias nested in the expression, `DISTINCT` without an argument, a `::` cast, a `[...]` array or subscript, a `{...}` literal, a `?`, `:name` or `@name` parameter, `LIKE ... ESCAPE`, and a `*` or `t.*` outside a function call. Other dialects SHALL be unaffected by these.
- An `OSSIE_SQL_2026` field or metric expression that is a query SHALL be an error with upstream's message stating what made it one: a `SELECT` the text writes, a set operation, a `VALUES` list, a projection list, a clause (`FROM`, `WHERE`, `GROUP BY`, …), or a subquery anywhere in the expression (`EXISTS (SELECT …)` and `x IN (SELECT …)` included). An aggregate's `FILTER (WHERE …)` and a window's `PARTITION BY`, `ORDER BY` and frame SHALL NOT count as clauses. Other dialects SHALL be unaffected.
- In an `OSSIE_SQL_2026` field expression, an aggregate call without an `OVER` clause SHALL be an error naming each such function once, in order, and stating that a field expression is scalar. An aggregate in a window's `PARTITION BY` or `ORDER BY`, or in the windowed call's argument, counts as having no `OVER` clause. `AGG` stays with the `AGG` rule, and a call inside a subquery is not checked. Other dialects SHALL be unaffected.
- In `OSSIE_SQL_2026`, comparisons SHALL NOT chain: a comparison (`=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`), an `IS` test, an `IN` test, a `BETWEEN` test or a `LIKE` / `ILIKE` test whose operand is itself one of these, unparenthesised, SHALL be an error with upstream's message stating that comparisons do not chain and to parenthesize each comparison. Comparisons that are separate arguments, list elements or partition keys (`COALESCE(x > 0, y > 0)`, `PARTITION BY a > 0, b > 0`), or that are joined by `AND` / `OR`, SHALL NOT count as chained. Other dialects SHALL be unaffected.
- Every line of the vendored `compliance/expressions/valid.txt` SHALL pass the syntax check of an `OSSIE_SQL_2026` expression, and every line of `invalid.txt` SHALL fail it.

A stored document that a tightened rule makes invalid SHALL be unloadable with that error, per `models/document-isolation`; SLayer SHALL NOT rewrite the expression.

#### Scenario: A source-measure call is accepted
- **WHEN** a dataset-scoped metric's `sql` is `COALESCE(AGG(source.revenue), 0) - AGG(source.refunds)`
- **THEN** the document is valid

#### Scenario: AGG of a field in a dataset metric is refused
- **WHEN** a dataset-scoped metric `orders.revenue_total` has `sql: AGG(total_usd)` where `total_usd` is a field
- **THEN** the document is invalid with an error naming `orders.revenue_total` and stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference

#### Scenario: A field named source blocks source measures
- **WHEN** dataset `orders` declares a field named `source` and a metric with `sql: AGG(source.revenue)`
- **THEN** the document is invalid with an error stating that the dataset declares a field named `source`

#### Scenario: Vendor dialects are unaffected
- **WHEN** a dataset-scoped metric has only the entry `{dialect: SNOWFLAKE, expression: "AGG(total_usd)"}` and a field has only `{dialect: POSTGRES, expression: "order_date + INTERVAL '7 days'"}`
- **THEN** the document is valid

#### Scenario: Portable INTERVAL is refused
- **WHEN** a field has `sql: order_date + INTERVAL '7 days'`
- **THEN** the document is invalid with an error stating that `INTERVAL` is not part of `OSSIE_SQL_2026`

#### Scenario: An aggregate in a field is refused
- **WHEN** a field `revenue` has `sql: SUM(amount)`, and separately `sql: amount / SUM(amount) OVER ()`
- **THEN** the first document is invalid with an error stating that `revenue` calls SUM without an OVER clause in a field expression, and the second is valid

#### Scenario: An alias root is refused in a vendor dialect
- **WHEN** a field has only the entry `{dialect: SNOWFLAKE, expression: "amount AS total"}`, and another only `{dialect: POSTGRES, expression: "price quantity"}`
- **THEN** each document is invalid with an error stating that an expression was expected and an alias found, while `{dialect: SNOWFLAKE, expression: "CAST(amount AS NUMBER)"}` is valid

#### Scenario: Vendor syntax in portable sql is refused
- **WHEN** a field has `sql` `amount::int`, `tags[1]`, `ARRAY[1, 2]`, `{'a': 1}`, `:start_date`, `@start_date`, `?`, `name LIKE 'a!%' ESCAPE '!'`, `*` or `orders.*`
- **THEN** each document is invalid with an error naming the construct, the `::` one saying to write `CAST(x AS type)`, while `COUNT(*)`, `CAST(amount AS INT)` and `ARRAY(1, 2)` are valid

#### Scenario: The same vendor syntax in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: POSTGRES, expression: "amount::int"}`
- **THEN** the document is valid

#### Scenario: A query in portable sql is refused
- **WHEN** a metric's `sql` is `SELECT a FROM t`, `SELECT SUM(amount)`, `SUM(amount) FROM orders`, `SUM(amount), SUM(qty)`, `SUM(amount) UNION SELECT 1`, `amount > (SELECT AVG(amount) FROM orders)`, `EXISTS (SELECT 1 FROM orders)` or `status IN (SELECT status FROM orders)`
- **THEN** each document is invalid with the error upstream's validator reports for it, and SLayer's verdict on each agrees with upstream's

#### Scenario: Expression modifiers are not clauses
- **WHEN** a metric's `sql` is `SUM(amount) FILTER (WHERE status = 'paid')`, and a field's `sql` is `SUM(amount) OVER (PARTITION BY status ORDER BY order_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)`
- **THEN** both documents are valid

#### Scenario: A released document with a tightened construct is unloadable
- **WHEN** a document stored by 2.1 holds a field with `sql: amount::int`
- **THEN** the document is unloadable with the `::` error naming the field, its text is unchanged, and the datasource's other documents and datasets load

#### Scenario: An OSSIE_SQL_2026 entry is opaque to the portable rules
- **WHEN** a field has only the entry `{dialect: OSSIE_SQL_2026, expression: "a::int"}`, and a dataset-scoped metric has only the entry `{dialect: OSSIE_SQL_2026, expression: "AGG(total_usd)"}`
- **THEN** each document is valid, with a warning that the `OSSIE_SQL_2026` entries went unchecked

#### Scenario: A vendor metric qualifier is a warning
- **WHEN** dataset `orders` declares a metric `total` with only the entry `{dialect: DATABRICKS, expression: "SUM(custmers.id)"}`, and separately one with only `{dialect: DATABRICKS, expression: "SUM(customers.id)"}` where `customers` is a declared dataset
- **THEN** both documents are valid, each with a warning naming `orders.total` and the qualifier, and the same expressions as the top-level `sql` are errors

#### Scenario: Chained comparisons in portable sql are refused
- **WHEN** a field has `sql` `a = b = c`, `FALSE = NULL IS NULL`, `x NOT IN (1, 2) = TRUE`, `x NOT BETWEEN 1 AND 2 = TRUE`, `x IS NOT NULL = TRUE` or `x = y NOT IN (1, 2)`
- **THEN** each document is invalid with an error stating that comparisons do not chain, and SLayer's verdict on each agrees with upstream's

#### Scenario: Parenthesised and separate comparisons are accepted
- **WHEN** a field has `sql` `(a = b) = c`, `FALSE = (NULL IS NULL)`, `(x IS NOT NULL) = TRUE`, `COALESCE(x > 0, y > 0)` or `IF(x IS NULL, y IS NULL, FALSE)`, and a metric's `sql` is `SUM(x) OVER (PARTITION BY a > 0, b > 0)`
- **THEN** each document is valid

#### Scenario: A chained comparison in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: DUCKDB, expression: "a = b = c"}`
- **THEN** the document is valid

