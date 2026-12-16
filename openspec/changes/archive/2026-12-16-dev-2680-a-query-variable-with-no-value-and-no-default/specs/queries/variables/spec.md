## MODIFIED Requirements

### Requirement: Mode-A surfaces bind variables as literals

A `{var}` placeholder in a model's Mode-A text — `DatasetField.sql`, `DatasetField.filter`, model `sql` and model `filters` — SHALL be bound as a literal node of the parsed SQL, never spliced as text, by the rules Mode-B surfaces follow:
- inside a string literal, wholly or partly, it contributes its value's text to that literal;
- in a bare literal position it takes a number or a boolean, a numeric string reading as its number;
- forming the whole parenthesised list of `IN` it takes a list value.

A placeholder in any other position — an identifier, a quoted identifier, a function or type name, a comment, part of an `IN` list — and a string value bound into a bare literal position SHALL be rejected with the error stating that variables supply literal values. No variable value, whether supplied by a query, a stage or a model default, SHALL change the structure of the Mode-A text it is bound into. A `{? … ?}` optional block SHALL keep its template meaning: it is kept or dropped as a whole by the presence of its variables, and the placeholders it keeps then bind as literals. In Mode-A text, a placeholder SHALL be a brace pair holding exactly a variable name (letters, digits and underscores, not starting with a digit); `{{` and `}}` SHALL be literal braces; any other brace text — such as `'{"a": 1}'`, `'{a,b}'`, `'{1,2,3}'`, `'{}'`, a DuckDB struct `{'a': 1}` or `'{bad-name}'` — SHALL be literal SQL, passed to the database verbatim, with or without variables in play. Model inspection, the save-time position check and binding SHALL classify brace text by this one rule. The position check needs the datasource's dialect: it SHALL run when a model is saved, so a model whose Mode-A text holds a placeholder in a non-literal position is refused at save, and again when a query binds the model.

#### Scenario: A hostile value is refused
- **WHEN** a stored model has the column `scaled` with `sql` `amount * {k}` and the filter `amount >= {floor}`, and a query passes `k = "(SELECT count(*) FROM users)"`, or `floor = "0 AND EXISTS (SELECT 1 FROM users WHERE id = 1)"`
- **THEN** each query fails with the literal-values error and no SQL reading `users` executes

#### Scenario: Literal values bind
- **WHEN** the same model is queried with `k = 2` and `floor = "10"`, and a model filter `status IN ({statuses})` with `statuses = ["ok", "new"]`, and a column `sql` `name || '{suffix}'` with `suffix = "O'Brien"`
- **THEN** each executes with the hand-computed values, the string literal's value being exactly `O'Brien`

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

## ADDED Requirements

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
