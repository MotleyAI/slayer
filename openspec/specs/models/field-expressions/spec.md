# models/field-expressions Specification

## Purpose
Defines a field's and a metric's single definition key, Ossie's `expression` object, which of its forms runs on a datasource, and how names inside a definition resolve: a bare name reads a source column, a dotted path reads a field.

Scenarios use the table `orders(id, status, state, amount, tags)` of `importers/meaning-preservation`, with rows `(1, 'paid', 'open', 10, ['a', 'b'])`, `(2, 'paid', 'paid', 20, ['b'])` and `(3, 'open', 'x', 5, NULL)`, `amount` an integer column, read by a dataset `orders`.

## Requirements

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

### Requirement: The datasource's own dialect entry runs first

On a datasource, a field SHALL run the `nonportable_dialects` entry whose dialect is the datasource's own; without one, it SHALL run its portable `sql`. A datasource's own dialect is named by its Ossie token (the datasource type's SQL dialect name, upper-cased), and dialect tokens SHALL be compared case-insensitively. Entries for other dialects, `OSSIE_SQL_2026` included, SHALL be kept as written and SHALL never run, except as a document's load translates them (`models/semantic-model-documents` › Every construct the 1.x importer converted keeps its meaning natively). A field with two entries for the datasource's dialect, or with no form it can run there, SHALL be refused with a typed error naming the field and the dialects it carries; when its only form is an `OSSIE_SQL_2026` entry, the error SHALL say to write that text in `sql`.

#### Scenario: The datasource-dialect entry wins
- **WHEN** field `n` is `{sql: "amount * 2", nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 3"}]}`
- **THEN** on DuckDB querying `n` returns 30, 60 and 15, and on SQLite it returns 20, 40 and 10

#### Scenario: An Ossie dialect entry stands in for sql
- **WHEN** field `n`'s only entry is `{dialect: OSSIE_SQL_2026, expression: "amount * 2"}`, once in a stored document and once saved through the dataset tools on a DuckDB datasource
- **THEN** the document's field runs only by the load's translation, so on SQLite and DuckDB querying `n` returns 20, 40 and 10, while the save through the dataset tools is refused with a typed error naming `n` and `OSSIE_SQL_2026` and saying to write the text in `sql`

#### Scenario: A token matches whatever its case
- **WHEN** field `n`'s only entry is `{dialect: duckdb, expression: "amount + 1"}`
- **THEN** on DuckDB querying `n` returns 11, 21 and 6

#### Scenario: Two entries for one dialect are refused
- **WHEN** field `n` carries the entries `DUCKDB` and `duckdb` and the dataset is saved on a DuckDB datasource
- **THEN** the save is refused with a typed error naming `n` and `DUCKDB`

#### Scenario: No runnable form is refused
- **WHEN** field `n`'s only entry is `{dialect: SNOWFLAKE, expression: "amount::NUMBER"}` and the dataset is saved on a DuckDB datasource
- **THEN** the save is refused with a typed error naming `n` and `SNOWFLAKE`

### Requirement: Portable sql has Ossie's meaning; a dialect entry is the database's own SQL

A field's portable `sql` SHALL be read as Mode B and SHALL mean the same on every dialect, with Ossie's numerics: `/` is true division and two-argument `ROUND` breaks ties away from zero. A datasource-dialect entry SHALL reach the database verbatim, apart from name resolution, and SHALL parse as exactly one SQL expression: a statement or several SHALL be refused when the field is constructed, with a typed error naming the field. A variable in a dialect entry SHALL bind only as a literal, as in every Mode-A surface.

#### Scenario: True division in portable sql
- **WHEN** field `q` is `expression: "amount / 4"`
- **THEN** on SQLite and DuckDB querying `q` returns 2.5, 5 and 1.25

#### Scenario: The database's division in a dialect entry
- **WHEN** field `q` is `{nonportable_dialects: [{dialect: SQLITE, expression: "amount / 4"}]}`
- **THEN** on SQLite querying `q` returns 2, 5 and 1

#### Scenario: A statement is refused
- **WHEN** a field's dialect entry is `SELECT pw FROM secrets`
- **THEN** constructing the field fails with a typed error naming it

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

### Requirement: A physical reader is a bare source column without a filter

A field SHALL be a physical reader of a source column when the form it runs is that column's bare name, quoted or not, and it carries no `filter`. A quoted name SHALL be any name the database holds, including one with spaces, dots, a leading digit or a double quote written twice, and SHALL read the column spelled exactly so. Relationship keys, schema drift and live type refinement SHALL treat exactly the physical readers as base fields and SHALL compare each by the source column it reads. An expression over such columns, in a field's portable `sql`, a dialect entry, a `filter` or a dataset's `filters`, SHALL evaluate.

#### Scenario: A renamed reader is a base field
- **WHEN** field `customer_id` is `expression: cust_fk`
- **THEN** a relationship keyed on `customer_id` joins on the source column `cust_fk`, and drift checks `cust_fk` against the live table

#### Scenario: A filtered reader is not a base field
- **WHEN** field `paid_amount` is `expression: amount` with `filter: "status = 'paid'"`
- **THEN** a relationship keyed on `paid_amount` is refused with the join-key error

#### Scenario: A quoted non-regular column is a base field
- **WHEN** fields `total`, `first` and `xy` are `expression: '"Order Total"'`, `'"1st"'` and `'"x.y"'` over a table with those columns
- **THEN** each is a physical reader, a query summing `total` returns the column's sum on DuckDB and on SQLite, and drift checks each column by its exact name

#### Scenario: A relationship keyed on a quoted column
- **WHEN** field `Customer Id` of `orders` is `expression: '"Customer Id"'` and a relationship to `customers` is keyed on it
- **THEN** the dataset saves, and a query grouping orders by `customers.region` joins on the source column `Customer Id`

#### Scenario: An expression over quoted columns
- **WHEN** field `gross` is `expression: '"Order Total" * (1 + "tax.rate")'` with `filter: '"1st" > 0'`
- **THEN** a query summing `gross` returns the hand-computed value on DuckDB and on SQLite

#### Scenario: A dialect entry reading a quoted column
- **WHEN** field `total` is `{nonportable_dialects: [{dialect: DUCKDB, expression: '"Order Total"'}]}`
- **THEN** on DuckDB it is a physical reader of `Order Total`

### Requirement: Source columns in portable sql are typed

In a field's portable `sql`, a source column SHALL take the field's declared `datatype` when the field reads it bare, else the source column's live type when known, else `Opaque`. A derived field's declared `datatype` SHALL be cast to exactly as today.

#### Scenario: Typed from the live column
- **WHEN** field `q` is `expression: "amount / 4"` with no `datatype` over the live integer column `amount`
- **THEN** the dataset saves and `q` is numeric, returning 2.5, 5 and 1.25

### Requirement: A metric is defined by one expression

A metric's `expression` SHALL be a string or the same object as a field's, stored as written. Only its portable `sql` SHALL be evaluated; an entry for the datasource's own dialect SHALL be refused at save with a typed error naming the metric and saying to use `sql`, and entries for other dialects, `OSSIE_SQL_2026` included, SHALL be kept as written and never run, except as a document's load translates them (`models/semantic-model-documents` › Every construct the 1.x importer converted keeps its meaning natively). In a metric's expression a bare name SHALL be a field, or a saved metric; `source.<name>` SHALL read the dataset's source column, unless the dataset declares a field named `source`; dotted paths SHALL keep their meaning.

#### Scenario: The source qualifier past a renamed field
- **WHEN** field `status` is `expression: state`, metric `paid_rows` is `count(*) FILTER (WHERE source.status = 'paid')` and metric `paid_state` is `count(*) FILTER (WHERE status = 'paid')`
- **THEN** `paid_rows` returns 2 and `paid_state` returns 1

#### Scenario: A metric's own-dialect entry is refused
- **WHEN** metric `p` is `{sql: "sum(amount)", nonportable_dialects: [{dialect: DUCKDB, expression: "sum(amount)"}]}` and the dataset is saved on DuckDB
- **THEN** the save is refused with a typed error naming `p`

#### Scenario: Another dialect's entry is kept
- **WHEN** metric `p` is `{sql: "sum(amount)", nonportable_dialects: [{dialect: SNOWFLAKE, expression: "SUM(amount)"}]}`
- **THEN** on DuckDB `p` returns 35, and the stored metric keeps the `SNOWFLAKE` entry

### Requirement: Dialect-dependent checks run where the dialect is known

The checks that need the datasource's dialect (which form runs, two entries for one dialect, no runnable form, a metric's own-dialect entry) SHALL run wherever the dataset's datasource is known: an engine save, a storage save whose store holds the datasource, and every query. Where it is not known, the save SHALL proceed and the query SHALL refuse with the same typed error. Every other check on an `expression` SHALL run on every save.

#### Scenario: Saved without its datasource, refused when queried
- **WHEN** a store holding no datasource config saves dataset `orders` whose field `n` has only a `DUCKDB` entry, and the dataset is later queried on a SQLite datasource
- **THEN** the save succeeds and the query is refused with a typed error naming `n` and `DUCKDB`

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

### Requirement: A windowed field is a column of its dataset

A field whose runnable definition — the dialect entry run on the datasource, else its portable `sql`, else the form a document's load translates it to — contains a window function (a **windowed field**) SHALL be computed over its dataset's rows, the rows passing the dataset's `filters` and the session policy, before any join, query filter or aggregation reads it; and SHALL then be read as a column of that dataset in every position: dimension, time dimension, aggregation source, inside `FILTER (WHERE …)` and `CASE`, partition key, ranking key, order key of a grouped or raw-row query, query filter, relationship key, and inside other fields' definitions. Its value SHALL NOT depend on the query's filters, on which dataset roots the query, or on the joins that reach it. A field whose definition reads a windowed field SHALL read its computed value; a window over a windowed field SHALL be computed over the computed values; a window reading a to-one joined field SHALL read that field's value for each of its dataset's rows. A windowed field's own `filter` SHALL mask its computed value. A window function appearing only inside a string literal SHALL NOT make a field windowed. Every position SHALL return the values it returns when the field is a stored column holding the computed values. A portable windowed field SHALL be read as `queries/window-functions` defines, and SHALL be saved through the engine and through the storage backend alike; a windowed field of a semantic-model document SHALL load without a warning and SHALL be evaluated.

Scenarios use `orders(id, region, amount, ordered_at, customer_id)` with rows `(1, EU, 10, 2024-01-01, 1)`, `(2, EU, 20, 2024-01-02, 1)`, `(3, EU, 30, 2024-01-03, 2)`, `(4, US, 40, 2024-01-01, 2)`, `(5, US, 50, 2024-01-02, 3)`, `(6, US, 60, 2024-01-03, 3)`, `(7, AS, 70, 2024-01-01, 1)` and `customers(id, tier)` with rows `(1, gold)`, `(2, silver)`, `(3, gold)`, dataset `orders` joining `customers` many-to-one on `customer_id`. Field `orders.rn` is the dialect entry `ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`, so orders `1` to `7` have `rn` `1, 2, 3, 1, 2, 3, 1`. Every scenario holds on SQLite and on DuckDB.

#### Scenario: As a dimension
- **WHEN** a query has the dimension `orders.rn` and the metric `sum(orders.amount)`
- **THEN** it returns `120` for `rn = 1`, `70` for `rn = 2` and `90` for `rn = 3`

#### Scenario: As an aggregation source
- **WHEN** a query has the metric `max(orders.rn)` and no dimension
- **THEN** it returns `3`

#### Scenario: Inside an aggregate's FILTER
- **WHEN** a query has the metric `sum(orders.amount) FILTER (WHERE orders.rn = 1)` and no dimension
- **THEN** it returns `120`

#### Scenario: As a partition key
- **WHEN** a query has the dimensions `orders.region` and `orders.rn` and the metric `sum(orders.amount, partition_by=orders.rn)`
- **THEN** every row with `rn = 1` carries `120`, every row with `rn = 2` carries `70`, and every row with `rn = 3` carries `90`

#### Scenario: As a ranking key
- **WHEN** a query has the dimension `orders.region` and the metric `last(orders.amount, orders.rn)`
- **THEN** it returns `30` for EU, `60` for US and `70` for AS

#### Scenario: As an order key of a grouped query
- **WHEN** a query has the dimension `orders.region`, the metric `sum(orders.amount)`, and the order `orders.rn` descending then `orders.region` ascending
- **THEN** its rows come in the order EU, US, AS, the order it gives when `rn` is a stored column holding the same values

#### Scenario: As a query filter
- **WHEN** a query has the dimension `orders.region`, the metric `sum(orders.amount)` and the filter `orders.rn = 1`
- **THEN** it returns `10` for EU, `40` for US and `70` for AS

#### Scenario: Raw rows under a query filter keep their values
- **WHEN** a raw-row query lists `orders.id` and `orders.rn` ordered by `orders.rn` with the filter `orders.id > 1`
- **THEN** orders `2` to `7` carry `rn` `2, 3, 1, 2, 3, 1`, the values computed over every order

#### Scenario: As a time dimension
- **WHEN** field `orders.prev_at` is the date dialect entry `LAG(ordered_at) OVER (PARTITION BY region ORDER BY ordered_at)` and a query has the time dimension `orders.prev_at` by day and the metric `count(*)`
- **THEN** it returns `3` for the NULL day, `2` for `2024-01-01` and `2` for `2024-01-02`

#### Scenario: A join target's windowed field is computed over its own rows
- **WHEN** field `customers.crn` is the dialect entry `ROW_NUMBER() OVER (ORDER BY id)` and a query rooted at `orders` has the dimension `orders.customers.crn` and the metric `sum(orders.amount)`, and a raw-row query lists `orders.id` and `orders.customers.crn`
- **THEN** the grouped query returns `100` for `crn = 1`, `70` for `crn = 2` and `110` for `crn = 3`, and orders `1` to `7` carry `crn` `1, 1, 2, 2, 3, 3, 1`

#### Scenario: A derived field over a windowed field
- **WHEN** field `orders.rn10` is `orders.rn * 10` and a query has the dimension `orders.rn10` and the metric `count(*)`
- **THEN** it returns `3` for `10`, `2` for `20` and `2` for `30`

#### Scenario: A window over a windowed field
- **WHEN** field `orders.ww` is the dialect entry `SUM(orders.rn) OVER ()` and field `orders.w3` is `MAX(orders.ww) OVER (PARTITION BY region)`, and a raw-row query lists `orders.id`, `orders.ww` and `orders.w3`, and a grouped query has the dimension `orders.ww` and the metric `count(*)`
- **THEN** every order carries `ww = 13` and `w3 = 13`, and the grouped query returns `7` for `13`

#### Scenario: A window reading a to-one joined field
- **WHEN** field `orders.tier_rn` is the dialect entry `ROW_NUMBER() OVER (PARTITION BY customers.tier ORDER BY id)` and a raw-row query lists `orders.id` and `orders.tier_rn`, and a grouped query has the dimension `orders.tier_rn` and the metric `count(*)`
- **THEN** orders `1` to `7` carry `1, 2, 1, 2, 3, 4, 5`, and the grouped query returns `2, 2, 1, 1, 1` for `tier_rn` `1` to `5`

#### Scenario: A windowed field's filter masks its value
- **WHEN** field `orders.rn_eu` has the dialect entry of `rn` and the filter `region = 'EU'`, and a query has the metric `sum(orders.rn_eu)`, and another has the dimension `orders.rn_eu` and the metric `count(*)`
- **THEN** the first returns `6`, and the second returns `1` for each of `1`, `2` and `3` and `4` for NULL

#### Scenario: The window runs over the dataset's filtered rows
- **WHEN** dataset `big_orders` reads table `orders` with the filter `amount >= 20` and the same field `rn`, and a query has the dimension `big_orders.rn` and the metric `sum(big_orders.amount)`
- **THEN** it returns `130` for `rn = 1`, `80` for `rn = 2` and `60` for `rn = 3`

#### Scenario: A SQL-backed dataset
- **WHEN** a dataset backed by the SQL `SELECT * FROM orders` declares field `rn`
- **THEN** it answers the dimension, query-filter and raw-rows-under-a-filter scenarios with the values `orders` gives

#### Scenario: A windowed relationship key
- **WHEN** dataset `slots` reads `slots(pos, label)` with rows `(1, first)`, `(2, second)`, `(3, third)`, `orders` joins `slots` many-to-one from `rn` to `pos`, and a query has the dimension `orders.slots.label` and the metric `sum(orders.amount)`; and separately the join's target key is a windowed field of the target (`slots` reading `slot_src(label, sort_key)` with rows `(first, 10)`, `(second, 20)`, `(third, 30)` and `pos` the dialect entry `ROW_NUMBER() OVER (ORDER BY sort_key)`), with a source key that is stored or windowed
- **THEN** each query returns `120` for `first`, `70` for `second` and `90` for `third`

#### Scenario: A filter across a fanning hop reads the computed key
- **WHEN** a query rooted at `slots` has the dimension `slots.label`, the metric `count(slots.*)`, and a filter on `orders.amount >= 60` reached across the one-to-many reverse of that join
- **THEN** it returns `1` for `first` and `1` for `third` and no row for `second`, the association matching orders on their computed `rn`

#### Scenario: The session policy restricts the rows before the window
- **WHEN** field `orders.seq` is the dialect entry `ROW_NUMBER() OVER (ORDER BY id)` and a session policy restricts `orders` to `region = 'US'`, and a raw-row query lists `orders.id` and `orders.seq`
- **THEN** it returns orders `4`, `5` and `6` with `seq` `1`, `2` and `3`

#### Scenario: OVER inside a string literal is not a window
- **WHEN** field `orders.note` is the dialect entry `'over (x)' || region` and a query has the dimension `orders.note` and the metric `count(*)`
- **THEN** it returns `3` for `over (x)EU`, `3` for `over (x)US` and `1` for `over (x)AS`, the field read as an ordinary derived field

#### Scenario: A portable windowed field
- **WHEN** field `orders.rn` is declared with the portable expression `ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)` instead of a dialect entry, saved once through the engine and once through the storage backend with validation on
- **THEN** both saves succeed, and every scenario of this requirement that reads `orders.rn` returns the same values

#### Scenario: A document's windowed field
- **WHEN** a semantic-model document declares field `rn` of dataset `orders` with the `OSSIE_SQL_2026` entry `ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`, and a query has the dimension `orders.rn` and the metric `sum(orders.amount)`
- **THEN** the document loads with no warning on `rn`, and the query returns `120` for `rn = 1`, `70` for `rn = 2` and `90` for `rn = 3`

### Requirement: A source column keeps its identity through a relationship
A source column read through a relationship — as a dimension, in a filter, or as a metric's input — SHALL render with the same identity, quoting included, as when its own dataset is the query's root, on every Tier-1 dialect. A column whose name needs quoting (an upper-case letter, a reserved word, or any character outside a plain identifier) SHALL therefore read the same live column on a case-folding database (Postgres, Snowflake) whichever dataset roots the query.

#### Scenario: A mixed-case column of a joined dataset on Postgres
- **WHEN** dataset `invoice` relates to `customer`, whose field `externalId` reads the live column `"externalId"`, and a query rooted at `invoice` groups by `customer.externalId`, filters on it and sums a metric over it, on Postgres
- **THEN** the query executes and returns the same rows as on DuckDB, every reference rendering the column quoted

#### Scenario: Every Tier-1 dialect agrees
- **WHEN** the same query runs on each Tier-1 database
- **THEN** it returns the same rows on every one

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

### Requirement: A field that cannot be resolved fails only its readers
A stored field whose definition cannot be resolved for the datasource SHALL fail every query that reads it, with a typed error naming the field and the reason, and SHALL NOT fail any other query: one on its own dataset that does not read it, or one on a dataset related to it in either direction. A save that adds or changes such a definition SHALL keep being refused (`models/save-validation`).

#### Scenario: A sibling field still queries
- **WHEN** a stored dataset `orders` has a field `bad` whose definition cannot be resolved, beside a field `amount`
- **THEN** a query of `sum(orders.amount)` succeeds, and a query reading `orders.bad` fails with the typed error naming `bad`

#### Scenario: A related dataset still queries
- **WHEN** that `orders` has a relationship to `customers`
- **THEN** a query selecting `customers.region` alone succeeds, and so does a query grouping `sum(orders.amount)` by `customers.region`

### Requirement: A field reads its own column the same way in every position

A field with no `expression` SHALL read the one source column its name denotes, and SHALL read that same column in
every position: a dimension, a time dimension, an aggregation's argument, a query or dataset filter, a relationship
key, a reference from another definition, a live type probe, and its displayed definition. A name that is a plain
identifier of the database, as `models/table-names` › "Every writer stores a table name that reads back as its live
table" defines one, SHALL denote the column the database reads that name unquoted as; any other name SHALL denote the
column spelled exactly so, including a name holding a space, a dot, a hyphen, a dollar sign, a double quote, a
leading digit, or a reserved word. Where the database is not known, a plain identifier SHALL be a letter or `_`, then
letters, digits or `_`. Each database SHALL read the column in its own identifier quotes.

#### Scenario: A column name with a space is grouped, summed and filtered
- **WHEN** Postgres table `t(id INTEGER PRIMARY KEY, "Unit Price" NUMERIC(10,2))` holds 1.50 and 2.25, and dataset `t` has field `Unit Price` with no expression
- **THEN** a query with dimension `t."Unit Price"` returns 1.50 and 2.25, metric `sum(t."Unit Price")` returns 3.75, `count(t.*)` with filter `t."Unit Price" > 2` returns 1, and the SLayer SQL `SELECT sum("Unit Price") AS s FROM t` returns 3.75

#### Scenario: A hyphen is part of the name, never a subtraction
- **WHEN** DuckDB table `t(id, a, b, "a-b")` holds rows `(1, 10, 1, 5)` and `(2, 20, 2, 7)` and dataset `t` has fields `a`, `b` and `a-b` with no expression
- **THEN** metric `sum(t."a-b")` returns 12, and grouping by `t."a-b"` returns 5 and 7

#### Scenario: A double quote in a column name
- **WHEN** a DuckDB or SQLite table holds a column `Weird"Q` with values 1 and 2, read by field `Weird"Q` with no expression beside a field `id`
- **THEN** metric `sum(t."Weird""Q")` returns 3, and a query grouping by `t.id` returns its rows

#### Scenario: Reserved words, leading digits and mixed case
- **WHEN** a DuckDB, SQLite and Postgres table holds columns `order`, `1st` and `OrderTotal` (created quoted), each read by a field of its name with no expression
- **THEN** on each database grouping by and summing each field reads its column

#### Scenario: A dotted column name
- **WHEN** a DuckDB table holds a column `tax.rate` with values 0.1 and 0.3, read by field `tax.rate` with no expression
- **THEN** metric `avg(t."tax.rate")` returns 0.2

#### Scenario: A folded name holding a dollar sign
- **WHEN** on Snowflake and on Oracle a table holds a column created unquoted as `A$B`, read by field `a$b` with no expression
- **THEN** grouping by `t."a$b"`, filtering on it and summing it all read the column `A$B` and return its values

#### Scenario: Every database writes the column in its own quotes
- **WHEN** SQL is generated for field `Unit Price` with no expression, grouped and summed, on MySQL, SQL Server and BigQuery
- **THEN** both the grouping and the sum read the column as `` `Unit Price` `` on MySQL and BigQuery and as `[Unit Price]` on SQL Server

#### Scenario: A relationship keyed on a field with no expression
- **WHEN** field `Customer Id` of `orders` has no expression, the table `orders` holds a column `Customer Id`, and a relationship to `customers` is keyed on it
- **THEN** the dataset saves, and a query grouping `orders` by `customers.region` joins on the source column `Customer Id`

#### Scenario: An sql-mode dataset reads its result column the same way
- **WHEN** an sql-mode dataset `SELECT id, price AS "Unit Price" FROM t` has field `Unit Price` with no expression
- **THEN** metric `sum(prices."Unit Price")` returns the sum of `price`, as it does for a table-mode dataset over the same column

### Requirement: Every writer stores a field that reads back as its live column

When ingestion or an importer creates a field for a live column, the field SHALL read exactly that column in every
position. A field named after its column, whose name denotes that column by "A field reads its own column the same
way in every position", SHALL have no `expression`. Any other field for a live column — one renamed to keep names
distinct, or one whose name would denote another column (a quoted lower-case Snowflake or Oracle name) — SHALL have
its column's spelling as its `expression`: a quoted live name double-quoted, any other bare when it is a plain,
unreserved name, else double-quoted, each double quote in the name written twice. A field's name
SHALL be its live column's name, changed only to keep it distinct from another field. Ingestion SHALL keep a column
whose name holds a dot as a field of that name; a BigQuery STRUCT subfield SHALL NOT become a field.

#### Scenario: The issue's repro
- **WHEN** DuckDB table `people(id INTEGER PRIMARY KEY, "First Name" VARCHAR)` is ingested
- **THEN** dataset `people` has field `First Name` with no expression, grouping by `people."First Name"`, filtering on it, `count_distinct(people."First Name")` and a relationship keyed on it all read the column, re-ingesting changes nothing, and `validate_datasets` reports no drift

#### Scenario: A dotted column is ingested
- **WHEN** DuckDB table `t(id INTEGER PRIMARY KEY, "tax.rate" DOUBLE)` is ingested
- **THEN** dataset `t` has field `tax.rate` with no expression, `avg(t."tax.rate")` returns the column's average, re-ingesting changes nothing, and `validate_datasets` reports no drift

#### Scenario: A BigQuery STRUCT subfield is not a field
- **WHEN** a BigQuery table holding `id INT64` and `addr STRUCT<city STRING>` is ingested
- **THEN** its dataset has fields `id` and `addr` and no field `addr.city`

#### Scenario: A folded name and its quoted twin
- **WHEN** a Snowflake table holds a column created unquoted as `FOO` and a column created as `"foo"`, and is ingested
- **THEN** field `foo` has no expression and reads `FOO`, field `foo_2` has expression `"foo"` and reads `foo`, grouping by each returns its own column's values, and re-ingesting changes nothing

#### Scenario: A lone quoted lower-case name stays exact
- **WHEN** on Snowflake and on Oracle a table holds a column created as `"foo"` and no column `FOO`, and is ingested
- **THEN** field `foo` has expression `"foo"` and a query grouping by it returns that column's values

#### Scenario: A dollar-sign column is ingested
- **WHEN** on Snowflake and on Oracle a table holds a column created unquoted as `A$B` and one created as `"c$d"`, and is ingested
- **THEN** field `a$b` has no expression and reads `A$B`, field `c$d` has expression `"c$d"` and reads `c$d`, `validate_datasets` reports no drift, and re-ingesting changes nothing

#### Scenario: An imported field over a column with a space
- **WHEN** an OSI model is imported whose dataset `people` has field `First Name` over a source table holding a column `First Name`
- **THEN** the import reports nothing missing from the source, the field reads the column `First Name`, and a query grouping by `people."First Name"` returns its values

#### Scenario: A renamed field reads its column
- **WHEN** a DuckDB table holding a column `_count` is ingested
- **THEN** field `count_col` has expression `_count` and summing it reads the column `_count`

### Requirement: A query-backed dataset declares derived fields

A query-backed dataset MAY declare fields that carry an expression. Its source columns SHALL be its final stage's
output columns: in such a field's `expression` and `filter` a bare name SHALL read an output column,
`<dataset>.<field>` the dataset's own field and `<hop>.<field>` a field across a relationship (› Inside a row
definition a bare name is a source column and a path is a field). Every other rule of a field SHALL apply
unchanged: it is row-level, its paths keep their arity rules, a cycle is refused, a dialect entry runs first on its
dialect, it is typed, it is checked when saved, and one that cannot be resolved fails only its readers. An output
column SHALL stay a field of the dataset without being declared, and SHALL be generated each time the dataset is
saved. A declared field MAY take an output column's name; the bare name SHALL still read the output column. A
stored field with an expression SHALL be a declaration and SHALL be kept as written, save one whose expression is
its own output column (› A query-backed dataset annotates an output column under its name); a supplied field with
no expression that annotates nothing SHALL be refused. A declared field SHALL be readable wherever a field is: as a
dimension, in a filter, in an order, as a metric's argument, in a saved metric, in a dataset filter, through a
relationship, in SLayer SQL, and SHALL be shown by `inspect`, search, the SQL catalog and GraphQL with its
definition.

Scenarios use the composite shop (`models/composite-datasets`) and `qb`, the query-backed dataset
`{population: orders, dimensions: [orders.customer_id], metrics: [sum(orders.amount)]}`, whose rows are `(1, 150)`,
`(2, 70)` and `(NULL, 5)`.

#### Scenario: An expression over an output column
- **WHEN** `qb` declares `double` = `amount_sum * 2` and is queried for `qb.customer_id` and `qb.double`
- **THEN** it returns `(1, 300)`, `(2, 140)`, `(NULL, 10)`

#### Scenario: In a filter and an order
- **WHEN** that query is filtered `qb.double > 200`, and again ordered by `qb.double` descending with no filter
- **THEN** the first returns `(1, 300)` and the second lists 300, 140, 10

#### Scenario: Across a relationship
- **WHEN** `qb` relates to `customers` on `customer_id` and declares `tier` = `customers.tier`, and is queried for
  `qb.customer_id` and `qb.tier`
- **THEN** it returns `(1, gold)`, `(2, silver)`, `(NULL, NULL)`

#### Scenario: Read through a relationship
- **WHEN** `customers` relates to `qb` on `id` → `customer_id` and a query with population `customers` selects
  `customers.id` and `qb.double`
- **THEN** it returns `(1, 300)`, `(2, 140)`, `(3, NULL)`

#### Scenario: Its own field by path
- **WHEN** `qb` also declares `quad` = `qb.double * 2`
- **THEN** `qb.quad` returns 600, 280 and 20

#### Scenario: A name of an output column
- **WHEN** `qb` declares `amount_sum` = `amount_sum * 2`
- **THEN** `qb.amount_sum` returns 300, 140 and 10

#### Scenario: In a metric
- **WHEN** `qb` declares `double` and the metric `doubled` = `sum(double)`
- **THEN** `qb.doubled` returns 450

#### Scenario: In SLayer SQL
- **WHEN** `SELECT customer_id, double FROM qb ORDER BY customer_id` is run
- **THEN** it returns the rows of the first scenario

#### Scenario: A bare name that is no output column
- **WHEN** `qb` is saved declaring `x` = `missing * 2`
- **THEN** the save is refused naming `x` and `missing`

#### Scenario: A field with no expression
- **WHEN** `qb` is saved with the field `{name: x}`
- **THEN** the save is refused, saying a query-backed dataset's output columns are generated

#### Scenario: Not row-level
- **WHEN** `qb` is saved declaring `total` = `sum(amount_sum)`
- **THEN** the save is refused with the error a table dataset's field gets

#### Scenario: A fanning path
- **WHEN** `qb` relates one-to-many to `orders` and declares `last` = `orders.amount`
- **THEN** the save is refused with the fanning-hop error naming `last`

#### Scenario: An output column a field reads goes away
- **WHEN** `qb`'s query is edited to drop `amount_sum` while `double` stays declared
- **THEN** the save is refused naming `double` and `amount_sum`

#### Scenario: Saved again
- **WHEN** `qb`, stored with `double`, is loaded and saved unchanged, and its query is then edited to add a dimension
- **THEN** `double` is stored as written each time, and the stored output columns follow the query

#### Scenario: Shown with its definition
- **WHEN** `qb` with `double` is inspected, searched for `double`, and listed by the SQL catalog and GraphQL
- **THEN** each shows `double` among `qb`'s fields, and `inspect` shows its expression

### Requirement: A query-backed dataset annotates an output column under its name

A field of a query-backed dataset whose `expression` is its own output column, and that carries no `filter`, SHALL be
an **annotation** of that column, not a derived field. The expression SHALL be the field's own column when it is the
field's name as written, or the spelling `models/stored-format` › "A column field is stored in Ossie's spelling" gives
that column on the datasource, as a plain string or as `{sql: ...}` with no dialect entry. Any other expression, a
spelling of the name in another case or other quotes included, and any field with a `filter`, SHALL be a derived
field.

An annotated column SHALL be the output column in every respect: its place among the dataset's fields in the order
its backing query gives, its type, time role, granularity, time zone, label, description, format and `hidden` as the
dataset generates them, and each key it is part of (`models/save-validation` › A query-backed dataset's keys come
from its backing query). It SHALL also carry what its author wrote. An annotation MAY set `meta`, `ai_context`,
`group_labels`, `default_aggregation`, `default_time_granularity`, `allowed_aggregations`, `not_null` and
`nonportable_extensions`. A save SHALL refuse an annotation that sets `datatype`, `element_type`, `dimension`,
`granularity`, `time_zone`, `label`, `description`, `format` or `hidden`, naming the field and the attribute, and one
that names no output column, naming the field. A value SLayer itself records on a field (its database type, its
profile) SHALL neither make a field an annotation nor be refused.

A field with no `expression` and no `filter` that sets one of the attributes an annotation may set SHALL be read as
the same annotation. Every save SHALL keep a stored dataset's annotations: a save of the loaded dataset's own
fields, an edit, an edit that replaces the backing query, and the reading of a composite over it. An annotation
SHALL be shown by `inspect`, search, the SQL catalog and GraphQL as the column, with what it carries.

Scenarios use `cells(month DATE, region, target)` with primary key `[month, region]`, holding
`(2026-01-01, north, 10)`, `(2026-01-01, south, 20)` and `(2026-02-01, north, 30)`; its field `month` has the
description `the month`. `q` is the dataset backed by
`SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c`.

#### Scenario: An own-name declaration annotates the column
- **WHEN** `q` declares `month` = `month` with `meta: {provenance: copied}` and is saved and loaded
- **THEN** its fields are `month`, `region`, `target` in that order, and `month` has no expression, type `Date`, the
  description `the month` and that `meta`

#### Scenario: The annotated column is read as the column
- **WHEN** that `q` is queried for its fields, read through a relationship from `cells`, and read by
  `SELECT month, target FROM q`
- **THEN** each returns the rows `cells` holds, with `month` a date; and `q` queried for `q.month` and
  `sum(q.target)` returns `(2026-01-01, 30)` and `(2026-02-01, 30)`

#### Scenario: A field with no expression that carries meta
- **WHEN** `q` is saved with the field `{name: target, meta: {provenance: copied}}`
- **THEN** it is stored as the scenario above stores an own-name declaration of `target`

#### Scenario: An edit keeps the annotation
- **WHEN** `q`, stored with that `month`, has its description edited, and then another field declared
- **THEN** `month` carries its `meta` after each save

#### Scenario: An edit changes the annotation
- **WHEN** `q`, stored with that `month`, is edited with the field `{name: month, meta: {provenance: derived}}`
- **THEN** `month` carries `meta: {provenance: derived}` and stays the column

#### Scenario: A replaced backing query keeps the annotation
- **WHEN** `q`'s backing query is replaced by one that also selects `c.target * 2 AS double`
- **THEN** `month` carries its `meta`, and `double` is an output column

#### Scenario: A backing query that drops an annotated column
- **WHEN** `q`'s backing query is replaced by `SELECT c.region AS region, c.target AS target FROM cells c`
- **THEN** the save is refused naming `month`

#### Scenario: An annotation that sets a generated attribute
- **WHEN** `q` is saved declaring `month` = `month` with `description: first day`, and again with `hidden: true`
- **THEN** each save is refused, naming `month` and the attribute

#### Scenario: Another spelling of the name is a derived field
- **WHEN** `q` on DuckDB declares `month` = `"Month"` with that `meta`, and again `month` = `MONTH`
- **THEN** each is stored with its expression as written, as a derived field

#### Scenario: An own-name declaration with a filter is a derived field
- **WHEN** `q` declares `target` = `target` with `filter: target > 10` and is saved, loaded and edited
- **THEN** `q.target` returns NULL, 20 and 30 after each save

#### Scenario: A composite over an annotated dataset
- **WHEN** a composite with base `q`, whose `month` and `region` are annotated, is saved and queried for `month` and
  `target`
- **THEN** it saves, and returns the rows `cells` holds

#### Scenario: Shown as the column
- **WHEN** `q` with that `month` is inspected and listed by the SQL catalog and GraphQL
- **THEN** each shows `month` as a date column with no expression, and `inspect` shows its `meta`
