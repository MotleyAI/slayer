# queries/variables Specification

## Purpose
Governs `{var}` placeholder substitution across query and model surfaces: which surfaces substitute, under which escaping regime, how result names stay independent of variable values, and the errors raised when substitution cannot apply.

## Requirements

### Requirement: Every Mode-B formula surface substitutes variables

`{var}` placeholders in a query's filters, measure formulas, computed-dimension expressions (string and object form), order expressions and the `on` conditions of its joined population SHALL be bound from the query's effective variables as literal values, never as text spliced into the expression. A placeholder inside a string literal, wholly or partly (`'{status}'`, `'%{q}%'`), SHALL contribute its value's text to that literal, a boolean's text being `true` or `false`; a placeholder in a bare literal position SHALL take a number or boolean value, a numeric string reading as its number; a placeholder forming the whole parenthesised list of `IN` SHALL take a list value. `{{` and `}}` inside a string literal SHALL render literal braces, and a brace pair inside a string literal whose contents are only digits, commas and spaces (`'[0-9]{3}'`, `'{1, 2, 3}'`, `'{}'`) SHALL be literal text, not a placeholder. A query carrying placeholders on these surfaces SHALL construct successfully and SHALL execute with the bound values.

#### Scenario: Measure formula

- **WHEN** a query on `orders` has measure `sum(amount) * {k} / 100` and `variables={"k": 10}`
- **THEN** it executes and returns the total amount multiplied by 10 and divided by 100, by executed values on SQLite and DuckDB

#### Scenario: Computed dimension in string and object form

- **WHEN** a query has dimension `"amount * {k}"`, or dimension `{"field": "amount * {k}"}`, with `variables={"k": 10}`
- **THEN** both construct and group by `amount * 10`

#### Scenario: Order expression in colon and call form

- **WHEN** a query orders by `sum(amount) * {k}` descending, with `variables={"k": -1}`
- **THEN** both construct and the rows come back in ascending total-amount order

#### Scenario: Placeholder in operand positions

- **WHEN** a placeholder appears as an aggregation argument (`sum({k})`), a transform argument, a scalar-function argument, a CASE branch, or the whole right-hand side of `in` (`region in ({regions})` with a list value)
- **THEN** the query constructs and executes with the substituted value

#### Scenario: Quoted string value is escaped

- **WHEN** a measure contains `'{name}'` inside a quoted literal and `variables={"name": "O'Brien"}`
- **THEN** the literal's value is `O'Brien` and the query executes without a parse error

#### Scenario: Digit-and-comma braces in a string literal

- **WHEN** a filter is `regexp_like(code, '^[a-z]{1,2}[0-9]{2,}$')`, `status = '{1, 2, 3}'` or `status = '{}'`, with or without variables
- **THEN** the braces stay in the literal and no variable is looked up

#### Scenario: Join condition

- **WHEN** a query's population joins `emp` as `e` to `emp` as `m` with `on` `e.mgr = m.empno and m.sal > {s}`, with `variables={"s": 2000}`
- **THEN** it executes as with the literal `2000` in the condition

#### Scenario: A boolean inside a string literal

- **WHEN** a query on `orders` has dimension `'x{n}'` with `variables={"n": true}`, and then with `variables={"n": false}`
- **THEN** the value is `xtrue`, and then `xfalse`, by executed values on SQLite and DuckDB; and a filter `status = '{n}'` with `n = true` keeps exactly the rows whose status is the text `true`

### Requirement: Each saved metric binds on its own wherever its dataset is read

A saved `DatasetMetric.expression` SHALL bind `{var}` placeholders as literal values, by the same rules as query formula surfaces, on every dataset a statement reads: its population, a dataset reached through a relationship (forward or reverse), each stage's source dataset, a spliced stage's source, and a query-backed dataset. It SHALL bind under that dataset's own defaults overridden by the query's variable layers. Another dataset's defaults SHALL NOT reach it. A query extension's metric SHALL bind under the query's variable layers, as the query's own formula surfaces do.

Each metric SHALL bind on its own. A metric whose placeholders all have values SHALL bind whatever the dataset's other metrics, fields, SQL or filters need. A metric with a placeholder that has no value SHALL fail with the undefined-variable error naming the variable when, and only when, the statement reads that metric: in any position, or through another metric that reads it. A metric the statement does not read SHALL NOT refuse the query, on its population or on any other dataset. The variables a query-backed dataset's splice is compared on SHALL include a saved metric's variables only when the splice reads that metric. Model variable inspection SHALL report a metric's placeholders as required unless the dataset defaults them.

Scenario data: `orders` has the saved metrics `big_orders = count(*) FILTER (WHERE amount >= {floor})` and `tagged = count(*) FILTER (WHERE status = '{st}')`, and the default `floor: 25` and none for `st`; `orders` has a relationship to `customers`.

#### Scenario: Saved measure on the source model

- **WHEN** model `orders` has saved measure `amt_scaled` with formula `sum(amount) * {k}` and a query requests `amt_scaled` with `variables={"k": 10}`
- **THEN** it returns ten times the total amount

#### Scenario: Saved measure through a join

- **WHEN** model `customers`, joined from `orders`, has saved measure `spend_scaled` with formula `sum(spend) * {k}` and a query on `orders` requests `customers.spend_scaled` with `variables={"k": 10}`
- **THEN** it returns ten times the total spend, by executed values on SQLite and DuckDB

#### Scenario: A metric read through a relationship takes the query's value and its dataset's default

- **WHEN** a query on `customers` requests `customers.orders.big_orders` with `variables={"floor": 100}`, and then with no `variables`
- **THEN** the first counts the orders with an amount of at least 100 and the second those of at least 25, as a query on `orders` requesting `orders.big_orders` returns them, on SQLite and DuckDB, though `tagged` has no value for `st`

#### Scenario: A metric reached forward through a relationship

- **WHEN** `customers` has the saved metrics `rich = count(*) FILTER (WHERE spend >= {s})` with the default `s: 1000` and `by_tier = count(*) FILTER (WHERE tier = '{t}')` with no default for `t`, and a query on `orders` requests `orders.customers.rich`
- **THEN** it returns the count of customers with a spend of at least 1000

#### Scenario: The metric in a filter and in an order

- **WHEN** a query on `customers` groups by `customers.id`, filters on `customers.orders.big_orders > 0` and orders by `customers.orders.big_orders` descending, with no `variables`
- **THEN** it keeps the customers with an order of at least 25, ordered by that count, with no unresolved-placeholder error

#### Scenario: An unread metric never refuses the query

- **WHEN** a query on `orders` requests `count(orders.*)`, and a query on `customers` requests `count(customers.orders.*)`, with no value for `st`
- **THEN** both execute and return their counts

#### Scenario: A read metric with a missing value is refused

- **WHEN** a query on `orders` requests `orders.tagged`, and a query on `customers` requests `customers.orders.tagged`, with no value for `st`
- **THEN** each fails with the undefined-variable error naming `st`, and neither compares the placeholder as text

#### Scenario: A metric read through another metric

- **WHEN** `orders` also has the saved metric `tagged_share = tagged / count(*)`, and a query on `customers` requests `customers.orders.tagged_share` with no value for `st`, and then with `variables={"st": "ok"}`
- **THEN** the first fails with the undefined-variable error naming `st`, and the second returns the share of `ok` orders

#### Scenario: A field's missing variable never blocks a metric

- **WHEN** `orders` also has the field `scaled` with `sql` `amount * {k}` and no default for `k`, and a query on `customers` requests `customers.orders.big_orders` with `variables={"floor": 100}`
- **THEN** it returns the count of orders with an amount of at least 100

#### Scenario: A query-backed dataset's own metric

- **WHEN** the query-backed dataset `qb` reads `orders` by region with the output `amt = sum(orders.amount)`, has the saved metric `scaled = sum(amt) * {k}` and the default `k: 2`, and a query on `qb` requests `qb.scaled` with no `variables`, and then with `variables={"k": 3}`
- **THEN** they return twice and three times the total amount

#### Scenario: A metric a splice does not read never makes it conflict

- **WHEN** one statement reads a query-backed dataset whose stage reads `orders` but not `tagged`, from two contexts that give `st` different values
- **THEN** it executes, with no conflicting-values error

#### Scenario: Inspection lists saved-measure variables

- **WHEN** model `orders` has saved measure formula `sum(amount) * {k}` and no default for `k`
- **THEN** model variable inspection reports `k` as required

### Requirement: Time-dimension date ranges substitute variables; granularities and columns do not

A time dimension's `date_range` bounds SHALL substitute `{var}` and SHALL then be validated as time points exactly like literal bounds. A placeholder inside a time dimension's expression SHALL substitute a literal exactly as in a computed dimension's expression, and an unnamed such time dimension SHALL take its name from the pre-substitution template. A placeholder in a time dimension's granularity, or one standing for its whole dimension, SHALL be rejected with an error stating that variables supply literal values and cannot name a granularity or a column.

#### Scenario: Variable date range

- **WHEN** a time dimension has `date_range: ["{start}", "{end}"]` with `variables={"start": "2024-01-01", "end": "2024-02-28"}`
- **THEN** rows are restricted to that range, by executed values on SQLite and DuckDB

#### Scenario: Substituted bound is malformed

- **WHEN** a time dimension has `date_range: ["{start}", null]` with `variables={"start": "2025/01/01"}`
- **THEN** execution fails with the typed date-range error listing the accepted time-point forms

#### Scenario: Granularity or column placeholder

- **WHEN** a time dimension has granularity `{g}`, or is written `"{g}(ordered_at)"`, or names column `{col}`
- **THEN** the query is rejected with the error stating variables cannot name a granularity or a column

#### Scenario: Literal placeholder in a time-dimension expression

- **WHEN** a time dimension is `date_trunc('month', coalesce(shipped_at, created_at + INTERVAL '{days}' DAY))` with `variables={"days": 30}`
- **THEN** rows with a NULL `shipped_at` are bucketed by `created_at` 30 days later, by executed values on SQLite and DuckDB, and its result key is derived from the template, not the value

### Requirement: Result names come from the template

An unnamed measure or computed dimension whose text contains placeholders SHALL take its result name from the pre-substitution template under the one naming rule (`queries/measure-naming` › One namer derives every name, at every depth), each placeholder named by its variable, so its result key never depends on variable values. Such an entry SHALL keep every other unnamed-entry behaviour: equal unnamed entries merge into one column, and a derived-key collision between different values fails loudly. Filters and order items SHALL resolve the entry by its template-derived name and by its substituted formula text.

#### Scenario: Template-derived measure key

- **WHEN** an unnamed measure `sum(amount) * {k} / 100` is queried on `orders` with `variables={"k": 10}`
- **THEN** its result key is `orders.amount_sum_k_100`

#### Scenario: Spelling-insensitive template key

- **WHEN** the unnamed measure is written `sum(amount)*{k}/100`
- **THEN** its result key is the same `orders.amount_sum_k_100`

#### Scenario: Equal unnamed template measures merge

- **WHEN** a query lists the unnamed measure `sum(amount) * {k}` twice
- **THEN** the result has one column for it

#### Scenario: References by template name

- **WHEN** a query has unnamed measure `sum(amount) * {k}`, filter `amount_sum_k > 100`, and order by `amount_sum_k`
- **THEN** both resolve to that measure

#### Scenario: Stable columns of a saved query-backed model

- **WHEN** a query-backed model is saved from a query whose unnamed measure is `sum(amount) * {k}` and it is queried with `k=10` and with `k=20`
- **THEN** both runs return the same column names

### Requirement: Substitution errors on formula surfaces match filters

On every formula surface, an undefined variable SHALL raise the same error as in filters; an invalid variable name SHALL raise the same error as in filters; and an optional block `{? ... ?}` SHALL be rejected with an error stating optional blocks are supported only on raw-SQL model surfaces.

#### Scenario: Undefined variable

- **WHEN** a measure contains `{k}` and no layer supplies `k`
- **THEN** execution fails with the undefined-variable error naming `k`

#### Scenario: Optional block on a formula surface

- **WHEN** a measure, computed dimension, or order expression contains `{? ... ?}`
- **THEN** it is rejected with the optional-block error

### Requirement: Saving a query-backed model requires every variable

Saving a query-backed model SHALL render it exactly as execution with no runtime variables would. A placeholder that the rendered stages read, on any substituted surface, with no value from the model's variables, a stage's variables or a source model's defaults, SHALL refuse the save with the undefined-variable error naming the variable. A saved metric of a source model that the stages do not read SHALL NOT refuse the save. A model that is not query-backed SHALL save regardless of undefaulted placeholders.

#### Scenario: Undefaulted variable refuses the save

- **WHEN** a query-backed model is saved from a query with measure `sum(amount) * {k}`, or with `date_range: ["{start}", null]`, and no default for that variable
- **THEN** the save fails with the undefined-variable error naming it

#### Scenario: Defaulted variable saves the exact SQL

- **WHEN** the same model is saved with `variables={"k": 10}`
- **THEN** the save succeeds and its backing SQL equals the SQL execution renders with `k=10`

#### Scenario: An unread source metric does not block the save

- **WHEN** a query-backed model is saved from a query on `orders` that requests `sum(orders.amount)` by region, and `orders` has the saved metric `tagged` reading `{st}` with no default
- **THEN** the save succeeds, and the column types of the saved model are inspected without an error

#### Scenario: Plain model with a saved-measure placeholder

- **WHEN** a model that is not query-backed has saved measure formula `sum(amount) * {k}` and no default for `k`
- **THEN** the save succeeds

### Requirement: Unsubstituted placeholders fail with a typed error

A `{name}` placeholder that reaches query binding unsubstituted SHALL raise a typed error stating that it looks like a variable placeholder, naming the expression, and pointing at `variables` and at `{{` / `}}` for literal braces. It SHALL NOT surface as an unsupported-syntax error. A set literal with more than one element SHALL remain unsupported syntax.

#### Scenario: Escaped braces reaching binding

- **WHEN** a filter is `amount > {{k}}`
- **THEN** execution fails with the typed placeholder error naming `{k}`

#### Scenario: Multi-element set

- **WHEN** a measure is `sum(amount) * {a, b}`
- **THEN** parsing it fails as unsupported syntax, and executing it fails with the invalid-variable-name error, as in filters

### Requirement: Variables supply literal values only

A placeholder in any other position — an identifier or path segment (`{col}:sum`, `t.{c}`), a function name (`{f}(x)`), a keyword argument's name, or a value that must be a reference (`partition_by={x}`) — SHALL be rejected with an error stating that variables supply literal values. A string value bound into a bare literal position SHALL be rejected with the same error plus a hint to put the placeholder inside quotes. No variable value SHALL ever change the structure of the expression it is bound into.

#### Scenario: Identifier injection rejected

- **WHEN** a query on `orders` has measure `sum({col})` with `variables={"col": "amount"}`
- **THEN** it fails with the literal-values error and the hint to quote the placeholder

#### Scenario: Function and path positions rejected

- **WHEN** a measure is `{f}(amount)`, or a dimension is `customers.{c}`, or a measure is `sum(amount, partition_by={x})`
- **THEN** each fails with the literal-values error

#### Scenario: Numeric string in a bare position

- **WHEN** a filter is `amount > {min}` with `variables={"min": "10"}`
- **THEN** it keeps the rows with amount above 10

#### Scenario: Hostile string stays a literal

- **WHEN** a filter is `status = '{s}'` with `variables={"s": "x' OR '1' = '1"}`
- **THEN** it keeps only the rows whose status equals that whole string — none, on data without it

### Requirement: Reported variable demand equals binding's lookups
The variables a Mode-B surface (filters, measure formulas, computed-dimension and time-dimension
expressions, order expressions, a joined population's `on` conditions, saved measure formulas) is reported to need — by model and saved-query
inspection, and by the variable footprint of a spliced query-backed model — SHALL be exactly the
variables binding that
surface looks up: a placeholder in a bare literal position or inside a string literal is one; a doubled
brace, a string-literal brace pair holding only digits, commas and spaces, and anything inside a
double-quoted identifier are not.

#### Scenario: Placeholders binding looks up are reported
- **WHEN** a query-backed model's stored query filters on `status = '{s}' AND amount > {min}`
- **THEN** inspection reports `s` and `min` as its required variables

#### Scenario: Text binding does not look up is not reported
- **WHEN** a stored query's filter is `code = '{{s}}' OR regexp_like(code, '[0-9]{3}')`
- **THEN** inspection reports no required variable, and the query runs without variables

#### Scenario: The compact view reports them
- **WHEN** a query-backed dataset whose stored query filters on `tier = '{tier}'` is inspected in the compact view, in
  either flavour
- **THEN** the reply lists `tier` as a required variable

### Requirement: Mode-A surfaces bind variables as literals

A `{var}` placeholder in a model's Mode-A text — `DatasetField.sql`, `DatasetField.filter`, model `sql` and model `filters` — SHALL be bound as a literal node of the parsed SQL, never spliced as text, by the rules Mode-B surfaces follow:
- inside a string literal, wholly or partly, it contributes its value's text to that literal, a boolean's text being `true` or `false`;
- in a bare literal position it takes a number or a boolean, a numeric string reading as its number;
- forming the whole parenthesised list of `IN` it takes a list value.

A placeholder in any other position — an identifier, a quoted identifier, a function or type name, a comment, part of an `IN` list — and a string value bound into a bare literal position SHALL be rejected with the error stating that variables supply literal values. No variable value, whether supplied by a query, a stage or a model default, SHALL change the structure of the Mode-A text it is bound into. A `{? … ?}` optional block SHALL keep its template meaning: it is kept or dropped as a whole by the presence of its variables, and the placeholders it keeps then bind as literals. In Mode-A text, a placeholder SHALL be a brace pair holding exactly a variable name (letters, digits and underscores, not starting with a digit); `{{` and `}}` SHALL be literal braces; any other brace text — such as `'{"a": 1}'`, `'{a,b}'`, `'{1,2,3}'`, `'{}'`, a DuckDB struct `{'a': 1}` or `'{bad-name}'` — SHALL be literal SQL, passed to the database verbatim, with or without variables in play. Model inspection, the save-time position check and binding SHALL classify brace text by this one rule. The position check needs the datasource's dialect: it SHALL run when a model is saved, so a model whose Mode-A text holds a placeholder in a non-literal position is refused at save, and again when a query binds the model.

#### Scenario: A hostile value is refused
- **WHEN** a stored model has the column `scaled` with `sql` `amount * {k}` and the filter `amount >= {floor}`, and a query passes `k = "(SELECT count(*) FROM users)"`, or `floor = "0 AND EXISTS (SELECT 1 FROM users WHERE id = 1)"`
- **THEN** each query fails with the literal-values error and no SQL reading `users` executes

#### Scenario: Literal values bind
- **WHEN** the same model is queried with `k = 2` and `floor = "10"`, and a model filter `status IN ({statuses})` with `statuses = ["ok", "new"]`, and a column `sql` `name || '{suffix}'` with `suffix = "O'Brien"`
- **THEN** each executes with the hand-computed values, the string literal's value being exactly `O'Brien`

#### Scenario: A boolean inside a Mode-A string literal
- **WHEN** a column `sql` is `name || '{flag}'`, a column `filter` and a model filter are `status = '{flag}'`, and a model's `sql` is `SELECT id, 'x{flag}' AS t FROM orders`, each queried with `flag = true`
- **THEN** the column's values end in `true`, each filter keeps exactly the rows whose status is the text `true`, and `t` is `xtrue`

#### Scenario: A placeholder in a non-literal position is refused at save
- **WHEN** a model is saved whose `sql` is `SELECT * FROM {table}`, or whose column `sql` is `{f}(amount)`, `"{c}"` or `amount /* {c} */`
- **THEN** the save fails with the literal-values error naming the field

#### Scenario: Optional blocks keep their meaning
- **WHEN** a model filter is `{? created_at >= '{from}' ?}`, and one query supplies `from` and another does not
- **THEN** the first filters on the literal date and the second drops the block

#### Scenario: Cube imports still execute
- **WHEN** the committed Cube import fixtures with `FILTER_PARAMS` pushdown blocks are imported and queried with and without their variables
- **THEN** they return the values they returned before

#### Scenario: Brace text that is no placeholder is literal SQL
- **WHEN** a model's `sql`, a model filter and a column `sql` hold `'{"a": 1}'`, `'{a,b}'`, `'{1,2,3}'` and `'{}'` (and, on DuckDB, `{'a': 1}`), and the model is queried with no variables and again with an unrelated variable
- **THEN** each query executes with that text passed to the database verbatim, and inspection reports no variable for it

#### Scenario: A malformed name is literal SQL
- **WHEN** a model filter is `code = '{bad-name}'`, and a query passes `variables={"bad-name": "x"}`
- **THEN** the query keeps only the rows whose code is the text `{bad-name}`

#### Scenario: Doubled braces are literal braces
- **WHEN** a model's `sql` is `SELECT id, '{{tag}}' AS t FROM orders`, queried with no variables
- **THEN** `t` is the text `{tag}`

### Requirement: A Mode-A placeholder with no value is refused when read

A placeholder in a model's Mode-A text that gets no value from the query's variables, a stage's variables or the model's own defaults SHALL be refused with the undefined-variable error, naming the variable and the model's text and pointing at `{{` / `}}` for literal braces, and no SQL SHALL run. This SHALL hold on every execution, with or without other variables in play. It SHALL be refused exactly when the query reads that text: a model's `sql` and `filters` whenever the query reads the model's rows — as its population, through a relationship, a semi-join, a list parent or a stage's source; a column's `sql` or `filter` whenever the query reads that column, directly or through the definition of a column that reads it. A model or a column the query does not read SHALL NOT refuse it. Every surface that runs queries SHALL give this refusal; `POST /query` SHALL answer it with HTTP 400. Saving a model that is not query-backed SHALL still succeed regardless of undefaulted placeholders.

Scenario data: `customers(customer_id, region)` with the filter `region = '{region}'` and no default for `region`, and `orders` with a relationship to `customers`.

#### Scenario: The population's filter has no value
- **WHEN** a query on `customers` measures `count(customers.*)` with no variables, and again with `variables={"other": 1}`
- **THEN** each fails with the undefined-variable error naming `region`, and no SQL runs

#### Scenario: A bare placeholder and model SQL have no value
- **WHEN** `customers` has the filter `region = {region}` instead, or the `sql` `SELECT * FROM customers WHERE region = '{region}'`, and a query on it gives no `region`
- **THEN** it fails with the undefined-variable error naming `region`, not a database error

#### Scenario: A related model that is read has no value
- **WHEN** a query on `orders` has the dimension `orders.customers.region`, or filters on `orders.customers.region`, with no `region`; or a query on `customers` measures `returns.total_returns` where `returns` has the filter `amount > {m}` and no default for `m`
- **THEN** each fails with the undefined-variable error naming the variable, and no SQL runs

#### Scenario: A related model that is not read
- **WHEN** a query on `orders` measures `sum(orders.amount)` with no `region`
- **THEN** it executes, as if `customers` had no placeholder

#### Scenario: A column that is not read
- **WHEN** `orders` has the column `scaled` with `sql` `amount * {k}`, the column `scaled_plus` with `sql` `scaled + 1`, and no default for `k`, and a query on `orders`, and another on `customers` through the relationship, reads neither column with no `k`
- **THEN** each executes

#### Scenario: A column that is read
- **WHEN** the same queries read `scaled`, or read only `scaled_plus`, with no `k`
- **THEN** each fails with the undefined-variable error naming `k`, and no SQL runs

#### Scenario: A stage supplies the value
- **WHEN** a named stage on `orders` reads `orders.customers.region` with `variables={"region": "EU"}`, and a second named stage reads it with no `region`
- **THEN** a query reading only the first stage executes with `region = 'EU'`, and one reading the second fails with the undefined-variable error naming `region`

#### Scenario: Every surface refuses
- **WHEN** `POST /query` is sent `{"population": "customers", "metrics": ["count(customers.*)"]}` and `{"population": "orders", "dimensions": ["orders.customers.region"], "metrics": ["count(orders.*)"]}`
- **THEN** each answers HTTP 400 with the undefined-variable error naming `region`, and MCP's query tool returns the same error

#### Scenario: A model with an undefaulted placeholder still saves
- **WHEN** `customers` is saved with the filter `region = '{region}'` and no default, and a model is saved with the `sql` `SELECT * FROM customers WHERE region = '{region}'` and no default
- **THEN** each save succeeds

### Requirement: A field's portable expression binds variables

A `{var}` placeholder in a field's portable `expression` or `filter` SHALL be bound as a literal value, by the
rules of › Mode-A surfaces bind variables as literals, on every dataset: table-backed, query-backed and composite.
Its value SHALL come from the query's variable layers, a stage's variables included, then from the declaring
dataset's own defaults; another dataset's defaults SHALL NOT reach it. Each reading context SHALL bind the field
under its own layers, so two stages of one statement MAY read it with different values. A placeholder with no value
SHALL fail with the undefined-variable error naming the variable when, and only when, the query reads that field,
directly or through a definition that reads it. A save SHALL accept such a field with or without a default: ›
Saving a query-backed model requires every variable covers the placeholders a model's stages read, and a declared
field is read only by a query. Model variable inspection SHALL report a field's placeholders as required unless the
dataset defaults them.

Scenarios use the composite shop, where `sum(orders.amount)` is 225.

#### Scenario: A default and an override
- **WHEN** `orders` declares `scaled` = `amount * {k}` with `query_variables: {k: 2}`, and `sum(orders.scaled)` is
  queried with no variables, and with `variables: {k: 3}`
- **THEN** they return 450 and 675

#### Scenario: No value
- **WHEN** `orders` declares `scaled` with no default and is saved, then queried with no `k` for `sum(orders.scaled)`,
  and for `sum(orders.amount)`
- **THEN** the save succeeds, the first query fails with the undefined-variable error naming `k`, and the second
  returns 225

#### Scenario: A stage supplies the value
- **WHEN** `orders` defaults `k` to 2, a named stage reads `sum(orders.scaled)` with `variables: {k: 3}` and a sibling
  stage reads it with none
- **THEN** the stages hold 675 and 450

#### Scenario: Through a relationship and a second definition
- **WHEN** `orders` declares `scaled_plus` = `orders.scaled + 1`, and a query with population `returns` reads a field
  of `customers` defined as `id * {m}` with `customers` defaulting `m` to 10
- **THEN** `sum(orders.scaled_plus)` returns 454, and the `customers` field returns 10 and 30 for the two returns

#### Scenario: A query-backed dataset's declared field
- **WHEN** `qb` (`models/field-expressions`) declares `scaled` = `amount_sum * {k}` with `query_variables: {k: 2}`
  and `sum(qb.scaled)` is queried with no variables, and with `variables: {k: 3}`
- **THEN** they return 450 and 675

#### Scenario: Another dataset's default
- **WHEN** `orders` and `returns` each declare `scaled` = `amount * {k}`, defaulting `k` to 2 and to 10, and one query
  selects `sum(orders.scaled)` and `sum(returns.scaled)`
- **THEN** it returns 450 and 400

#### Scenario: Inspection lists a field's variables
- **WHEN** `orders` declares `scaled` with no default
- **THEN** model variable inspection reports `k` as required
