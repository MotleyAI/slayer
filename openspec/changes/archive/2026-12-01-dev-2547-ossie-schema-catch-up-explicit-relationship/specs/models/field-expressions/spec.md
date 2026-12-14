## ADDED Requirements

### Requirement: dialects is a deprecated spelling of nonportable_dialects
An expression given with the key `dialects` SHALL be read as the same expression with `nonportable_dialects`, wherever a dataset, a field, a metric or a semantic-model document is given as fresh input, with exactly one `FutureWarning` and one `deprecated_input` warning per input document naming `dialects`, `nonportable_dialects` and SLayer 3.0. An expression carrying both keys SHALL be refused with a typed error naming both. Every expression SLayer stores, returns or exports SHALL spell the key `nonportable_dialects`. Stored input upgrades per `models/stored-upgrade` › Stored dialects keys are renamed, and `slayer import-osi` per `importers/osi-import` › The earlier dialects key keeps importing. The root-level `dialects` declaration of an earlier document shape is a different key and SHALL be unaffected.

#### Scenario: A fresh dataset with the old key
- **WHEN** a dataset is saved with the field `ratio` given as `{dialects: [{dialect: DUCKDB, expression: "amount / qty"}]}`
- **THEN** one `FutureWarning` is emitted naming `dialects` and `nonportable_dialects`, the stored field is `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount / qty"}]}`, and it returns the values the old spelling returned

#### Scenario: A fresh document with the old key
- **WHEN** a semantic-model document whose metric expression is `{dialects: [{dialect: ANSI_SQL, expression: "SUM(orders.amount)"}]}` is created through SLayer
- **THEN** the stored document spells that key `nonportable_dialects`, the response carries one `deprecated_input` warning, and the metric evaluates

#### Scenario: Both keys are refused
- **WHEN** a field's expression carries both `dialects` and `nonportable_dialects`
- **THEN** the save fails with a typed error naming both keys

## MODIFIED Requirements

### Requirement: A field is defined by one expression

A field SHALL be defined by one key, `expression`: an object with a portable `sql` string, a `nonportable_dialects` list of `{dialect, expression}` entries, or both, and no other key. A plain string SHALL be accepted as shorthand for `{sql: <string>}`. A dataset SHALL be stored and returned with each `expression` exactly as written, shorthand or object, with every entry kept. A field with no `expression` SHALL read the source column of its own name.

#### Scenario: Shorthand and object are stored as written
- **WHEN** dataset `orders` declares field `double` with `expression: "amount * 2"` and field `triple` with `expression: {sql: "amount * 3", nonportable_dialects: [{dialect: SNOWFLAKE, expression: "amount * 3"}]}`, and is saved and loaded
- **THEN** `double`'s expression is the string `amount * 2`, `triple`'s is the same object with its `SNOWFLAKE` entry, and querying them returns 20, 40, 10 and 30, 60, 15

#### Scenario: A field without an expression
- **WHEN** dataset `orders` declares field `amount` with no `expression`
- **THEN** querying `amount` returns 10, 20 and 5

#### Scenario: An object with neither form is refused
- **WHEN** a field is declared with `expression: {}`
- **THEN** it is refused with a typed error naming the field

### Requirement: Inside a row definition a bare name is a source column and a path is a field

In a field's `expression`, a field's `filter` and a dataset's `filters`, a bare name, and `source.<name>`, SHALL read the column of that name of the dataset's own source, never a field. A dotted path from the declaring dataset SHALL read a field: `<dataset>.<field>` reads the dataset's own field (the dataset's name never drops out), and `<hop>.<field>` reads a field across a relationship, each hop spelled by its relationship's name, else its target dataset's name. When the dataset declares a field named `source`, the `source.` qualifier SHALL name that field. Inside a dialect entry, a dotted name SHALL resolve in this order: an alias of the text's own subquery or CTE, the declaring dataset's name, a hop; a dotted name matching none of these SHALL be left verbatim. A field whose definition reads its own source column of the same name SHALL be accepted; a definition that reads its own field by path SHALL be refused as a cycle.

#### Scenario: A self-named field reads its source column
- **WHEN** field `status` is `expression: "UPPER(status)"`
- **THEN** the dataset saves, and grouping by `status` returns `PAID` twice and `OPEN` once

#### Scenario: A source column whose name another field has taken
- **WHEN** field `status` is `expression: state` and field `status_upper` is `expression: "UPPER(status)"`
- **THEN** grouping by `status` returns `open`, `paid` and `x`, and `status_upper` returns `PAID`, `PAID` and `OPEN`

#### Scenario: A valid Ossie dataset keeps Ossie's meaning
- **WHEN** a dataset's source has columns `o_totalprice` (100, 200) and `amount` (1, 2), and it declares fields `amount: {sql: o_totalprice}` and `total: {sql: "amount * 2"}`
- **THEN** `amount` returns 100 and 200, and `total` returns 2 and 4

#### Scenario: A path reads the field
- **WHEN** field `status` is `expression: state` and field `shout` is `expression: "orders.status || '!'"`
- **THEN** `shout` returns `open!`, `paid!` and `x!`

#### Scenario: The source qualifier
- **WHEN** field `status` is `expression: state` and field `raw` is `expression: source.status`
- **THEN** `raw` returns `paid`, `paid` and `open`

#### Scenario: A field across a relationship
- **WHEN** `orders` relates many-to-one to `customers` through relationship `customers`, and field `cust_name` is `expression: customers.name`
- **THEN** `cust_name` returns each order's customer name

#### Scenario: A field named source takes the qualifier
- **WHEN** dataset `orders` declares a field `source`, and field `raw` is `expression: source.status`
- **THEN** the save is refused with a typed error naming `source`

#### Scenario: A field reading itself by path is a cycle
- **WHEN** field `status` is `expression: "orders.status || ''"`
- **THEN** the save is refused with the circular-definition error naming `status`

#### Scenario: A subquery in a dialect entry is left as written
- **WHEN** field `amount` is `expression: "amount * 2"` and field `min_amount` is `{nonportable_dialects: [{dialect: DUCKDB, expression: "(SELECT MIN(o.amount) FROM orders o)"}]}`
- **THEN** on DuckDB `min_amount` returns 5 on every row

#### Scenario: An unknown qualifier is left verbatim
- **WHEN** a DuckDB dialect entry reads `main.orders.amount` inside a scalar subquery over `main.orders`
- **THEN** the qualified name reaches the database as written

#### Scenario: A filter reads source columns
- **WHEN** field `status` is `expression: state` and field `paid_amount` is `expression: amount` with `filter: "status = 'paid'"`
- **THEN** `paid_amount` returns 10, 20 and NULL

### Requirement: Paths in definitions keep their arity rules

A dotted path in a field's `expression` or `filter`, a dataset's `filters` or a metric's `expression` SHALL be judged by `models/column-definitions` exactly as a reference in a derived definition is: fanning hops, revisits and ambiguous hops are refused at save, unproven hops warn. A bare name SHALL never be such a reference. Save-time and query-time analysis SHALL read the same dependencies from both forms of a definition, portable and dialect entry, filters included.

#### Scenario: A fanning path is refused
- **WHEN** `customers` relates one-to-many to `orders` and a field of `customers` is `expression: orders.amount`
- **THEN** the save is refused with the fanning-hop error naming the field, the reference and the hop

#### Scenario: A cycle through both forms
- **WHEN** field `a` is `expression: "orders.b + 1"` and field `b` is `{nonportable_dialects: [{dialect: DUCKDB, expression: "orders.a * 2"}]}`
- **THEN** saving the dataset on DuckDB is refused with the circular-definition error, and a stored copy of it is refused at query time with the same error

### Requirement: A field's sql converts to its expression

A field given with `sql` SHALL be converted to its `expression`, with exactly one `FutureWarning` and one `deprecated_input` warning per input document naming `sql`, `expression` and SLayer 3.0. A bare or double-quoted identifier SHALL become the shorthand string of that identifier, unless today it reads a sibling field, in which case it SHALL become the shorthand string of that field's path from the dataset (`<dataset>.<field>`). Any other text SHALL become the one `nonportable_dialects` entry for the dataset's datasource's own dialect, verbatim except that each bare name that today reads a sibling field is written as that field's path from the dataset; dotted names SHALL stay as written. Values SHALL be unchanged. A field given both `sql` and `expression` SHALL be refused with a typed error naming both.

#### Scenario: A bare column
- **WHEN** a field is submitted as `{name: total, sql: amount}`
- **THEN** it is stored as `expression: amount` and the save reports one `deprecated_input` warning naming `sql`

#### Scenario: A bare alias of a sibling field
- **WHEN** dataset `orders` is submitted with fields `doubled` (`sql: "amount * 2"`) and `alias` (`sql: doubled`)
- **THEN** `alias` is stored as `expression: orders.doubled` and returns 20, 40 and 10

#### Scenario: A sibling reference is qualified
- **WHEN** dataset `orders` on a DuckDB datasource is submitted with fields `doubled` (`sql: "amount * 2"`) and `ratio` (`sql: "doubled / 4"`)
- **THEN** `ratio` is stored as `{nonportable_dialects: [{dialect: DUCKDB, expression: "orders.doubled / 4"}]}` and returns the values the `sql` spelling returned

#### Scenario: Both keys are refused
- **WHEN** a field carries `sql: amount` and `expression: amount`
- **THEN** it is refused with a typed error naming `sql` and `expression`

### Requirement: A field's sql waits for its dialect

When a field's `sql` needs a dialect entry and the datasource's dialect is not known (a field constructed in Python, or a stored dataset whose store holds no datasource config), the field SHALL keep `sql` as written, SHALL be returned with `sql`, and SHALL be converted wherever the dialect becomes known: at a save, at a query and at a load whose store holds the datasource. A save with no dialect known SHALL store it as written. The deprecation warning SHALL be emitted where the `sql` is supplied.

#### Scenario: Constructed in Python
- **WHEN** a field is constructed in Python with `sql="amount * 2"` and its dataset is saved through the engine on a DuckDB datasource
- **THEN** one `FutureWarning` is emitted at construction, the stored field is `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}`, and querying it returns 20, 40 and 10

#### Scenario: Saved where no dialect is known
- **WHEN** the same dataset is saved to a store that holds no datasource config
- **THEN** the stored field keeps `sql: "amount * 2"`, and a later query on a DuckDB datasource returns 20, 40 and 10
