## MODIFIED Requirements

### Requirement: Every Mode-B formula surface substitutes variables

`{var}` placeholders in a query's filters, measure formulas, computed-dimension expressions (string and object form), order expressions and the `on` conditions of its joined population SHALL be bound from the query's effective variables as literal values, never as text spliced into the expression. A placeholder inside a string literal, wholly or partly (`'{status}'`, `'%{q}%'`), SHALL contribute its value's text to that literal; a placeholder in a bare literal position SHALL take a number or boolean value, a numeric string reading as its number; a placeholder forming the whole parenthesised list of `IN` SHALL take a list value. `{{` and `}}` inside a string literal SHALL render literal braces, and a brace pair inside a string literal whose contents are only digits, commas and spaces (`'[0-9]{3}'`, `'{1, 2, 3}'`, `'{}'`) SHALL be literal text, not a placeholder. A query carrying placeholders on these surfaces SHALL construct successfully and SHALL execute with the bound values.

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
