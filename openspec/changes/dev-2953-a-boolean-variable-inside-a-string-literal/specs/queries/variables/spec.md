## MODIFIED Requirements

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

- **WHEN** a query on `orders` has dimension `'x{n}'` with `variables={"n": true}`, and then with `variables={"n": false}`, and a SLayer SQL statement selects `'x{n}'` with the same values
- **THEN** the value is `xtrue`, and then `xfalse`, by executed values on SQLite and DuckDB; and a filter `status = '{n}'` with `n = true` keeps exactly the rows whose status is the text `true`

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

