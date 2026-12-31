## ADDED Requirements

### Requirement: A keyword after AS is an alias
After an explicit `AS`, in the select list and in `FROM`, any statement keyword other than `with` SHALL be read bare as
the alias, under every conformance. Without `AS`, a keyword SHALL be read as before. The alias SHALL name its column or
relation as any other alias does, and a later read of it SHALL be written in double quotes wherever a clause can begin
with that keyword.

#### Scenario: A keyword-named select alias
- **WHEN** `SELECT name AS limit FROM customers` and `SELECT name AS nulls FROM customers` run
- **THEN** each returns the column named `limit` and `nulls`, as `AS "limit"` and `AS "nulls"` do

#### Scenario: A keyword-named relation alias
- **WHEN** `SELECT "order".id FROM orders AS order` runs
- **THEN** it returns the ids of `orders`

#### Scenario: Read back in quotes
- **WHEN** `SELECT name AS limit FROM customers ORDER BY "limit"` runs
- **THEN** it returns rows ordered by that column

#### Scenario: with stays quoted
- **WHEN** `SELECT name AS with FROM customers` runs
- **THEN** it fails with the typed syntax error naming `with`, as before this change

#### Scenario: Without AS
- **WHEN** `SELECT name limit 5 FROM customers` is read
- **THEN** it fails with the typed syntax error, as before this change

### Requirement: A keyword-named alias refused bare names its quoted form
Where a bare statement keyword is refused in a place that takes a name — an ordering key, a grouping key, or an alias
written without `AS` — and the statement defines an alias of that name, the typed syntax error SHALL say the word is a
keyword there and name the alias in double quotes.

#### Scenario: An ordering key
- **WHEN** `SELECT name AS limit FROM customers ORDER BY limit` runs
- **THEN** it fails with the typed syntax error at the key, saying `limit` is a keyword and naming `"limit"`

#### Scenario: A keyword that names no alias
- **WHEN** `SELECT name FROM customers ORDER BY limit` runs
- **THEN** it fails with the typed syntax error, as before this change

### Requirement: An undefined variable names the variables setting
A statement whose `{name}` placeholder has no value SHALL fail with the typed variable error naming the variable, the
part of the statement that reads it as written, and the fix: the trailing setting `WITH (variables = (<name> = …))`.
It SHALL name no query object's key and no field by a spelling the statement did not write. This SHALL hold for a
placeholder of the statement and for a required variable of a query-backed dataset it reads. A native query's error
SHALL be unchanged.

#### Scenario: A placeholder with no value
- **WHEN** `SELECT name FROM customers WHERE tier = {t}` runs with no variables
- **THEN** it fails naming `t` and `tier = {t}`, its fix naming `WITH (variables = (t = `, and names neither `filter` nor `customers.tier`

#### Scenario: A saved query's required variable
- **WHEN** a query-backed dataset `tier_revenue` requires `tier` and `SELECT * FROM tier_revenue` runs with no variables
- **THEN** it fails naming `tier`, its fix naming `WITH (variables = (tier = `

#### Scenario: The value given
- **WHEN** the same statements end `WITH (variables = (t = 'gold'))` and `WITH (variables = (tier = 'gold'))`
- **THEN** each returns rows, as before this change

#### Scenario: A native query
- **WHEN** a native query filters by `{t}` with no variables
- **THEN** its error is exactly today's

### Requirement: A select alias in a window partition names the expression to repeat
A bare name in a window's `PARTITION BY` or `PARTITION BY EXCLUDING` that names no column and names a select alias of
the same select list, defined before or after the window, SHALL fail with the typed column error saying a select alias
is not read there, its fix naming the aliased expression as written to write in its place. A name that is a column
SHALL be read as the column, and a name that is neither SHALL fail as before.

#### Scenario: An excluded key
- **WHEN** `SELECT tier AS size, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING size) AS t FROM customers GROUP BY 1` runs
- **THEN** it fails with the typed column error naming `size`, saying it is a select alias, its fix naming `tier`

#### Scenario: A plain partition key
- **WHEN** `SELECT tier AS size, SUM(COUNT(*)) OVER (PARTITION BY size) AS t FROM customers GROUP BY 1` runs
- **THEN** it fails the same way, its fix naming `tier`

#### Scenario: An alias defined after the window
- **WHEN** `SELECT SUM(COUNT(*)) OVER (PARTITION BY size) AS t, tier AS size FROM customers GROUP BY 2` runs
- **THEN** it fails the same way, its fix naming `tier`

#### Scenario: A quoted alias
- **WHEN** the partition key is `"Size"` and the select list holds `tier AS "Size"`
- **THEN** it fails the same way, its fix naming `tier`

#### Scenario: The expression repeated
- **WHEN** `SELECT tier AS size, SUM(COUNT(*)) OVER (PARTITION BY EXCLUDING tier) AS t FROM customers GROUP BY 1` runs
- **THEN** it returns rows, as before this change

#### Scenario: A name that is no alias
- **WHEN** the partition key is `sizee`, which names no column and no alias
- **THEN** it fails with the typed column error, as before this change
