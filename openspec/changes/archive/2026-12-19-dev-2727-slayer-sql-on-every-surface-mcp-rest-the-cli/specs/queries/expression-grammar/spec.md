## MODIFIED Requirements

### Requirement: An unparenthesised IN right-hand side tests list membership

When the right-hand side of `IN` / `NOT IN` is not a parenthesised list, a bracketed list, a `{variable}` placeholder or a single string literal, it SHALL be read as one expression at comparison-operand precedence, and `x IN y` SHALL mean `contains(y, x)` and `x NOT IN y` SHALL mean `NOT contains(y, x)`, list-only per `queries/list-functions` › List-membership spellings take only lists. Every parenthesised, bracketed, placeholder and single-string right-hand side SHALL keep its meaning. `x IN (y)` with a parenthesised item that is not a literal, an array literal or a placeholder SHALL fail at parse time; when the parentheses hold exactly one item, the error SHALL name `x IN y` as the spelling of list membership. The spelling SHALL be SLayer syntax, not Ossie: under `ossie` and in a strict Ossie check it SHALL be refused as `x = ANY(y)` is. Canonical expression text and SLayer SQL text SHALL write a list membership written `x IN y`, `x NOT IN y` or `x = ANY(y)` as `x in y` (negated `not x in y`), or as `x = ANY(y)` when `y`'s text opens with a parenthesis, a bracket, a placeholder or a string, which `in` would read as a value list; either SHALL read back with the same meaning; its result key SHALL be the one `contains(y, x)` gets.

#### Scenario: A list column on the right

- **WHEN** a query on `contractors` filters `'go' IN skills`, and another filters `'go' NOT IN skills`
- **THEN** they keep the rows `contains(skills, 'go')` and `NOT contains(skills, 'go')` keep

#### Scenario: Precedence

- **WHEN** a filter is `'go' IN skills AND team = 'A'`
- **THEN** it means `contains(skills, 'go') AND team = 'A'`

#### Scenario: Parenthesised forms keep their meaning

- **WHEN** filters are `team IN ('A', 'B')`, `skills IN (['go'], ['sql', 'go'])` and `team IN ({teams})`
- **THEN** each keeps its value-list meaning, unchanged

#### Scenario: One parenthesised expression is refused with a hint

- **WHEN** a filter is `'go' IN (skills)`
- **THEN** it fails at parse time naming `'go' IN skills` for list membership

#### Scenario: Parenthesised non-literals stay refused

- **WHEN** a filter is `'go' IN (team || name)` or `'go' IN (team, name)`
- **THEN** it fails at parse time

#### Scenario: Not an Ossie spelling

- **WHEN** a query under `conformance: "ossie"` filters `'go' IN skills`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: Written back as in

- **WHEN** a derived field defined as `'go' IN skills` or as `'go' = ANY(skills)` is canonicalised, and a SLayer SQL statement with `WHERE 'go' IN contractors.skills` is printed
- **THEN** each is written with `in`, reads back with the same meaning, and the statement returns the rows it returned before printing

### Requirement: Ossie's grammar refusals hold under the strict conformances
Under `conformance="ossie"`, a filter using a construct the vendored `compliance/expressions/invalid.txt` lists — a `::` cast, a `?`, `:name` or `@name` parameter, a `[...]` array or subscript, a `{...}` literal, `LIKE ... ESCAPE`, a `*` or `t.*` outside a function call, or a query — SHALL fail with `E_INVALID_QUERY` before any database is read. Under `conformance="ossie"`, a `::` cast in a statement SHALL fail with the typed error naming `::` and its clause. Under the default conformance, `x::type` SHALL stay SLayer's spelling of `CAST(x AS type)`, and SLayer SHALL write it as `CAST(x AS type)` wherever it writes Ossie portable SQL.

#### Scenario: Each refusal holds in an ossie-l3 filter
- **WHEN** a query under `ossie` has a filter using each construct of `invalid.txt`'s "Constructs the grammar has no token or rule for" section, and separately a filter that is `SELECT a FROM t`
- **THEN** each fails with `E_INVALID_QUERY` and no SQL is executed

#### Scenario: A cast written with :: under ossie-l2
- **WHEN** `SELECT ename FROM scott_model.emp WHERE sal::int > 2000` runs under `ossie`
- **THEN** it fails with the typed error naming `::` and `WHERE`, while under `slayer` it returns the same rows as `CAST(sal AS INT) > 2000`

#### Scenario: A :: cast SLayer stores is written as CAST
- **WHEN** a dataset tool saves a field with expression `amount::int`
- **THEN** the stored portable expression is `CAST(amount AS int)` and the document passes the native validity check
