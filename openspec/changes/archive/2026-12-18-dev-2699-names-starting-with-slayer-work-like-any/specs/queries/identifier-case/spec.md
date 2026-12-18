## MODIFIED Requirements

### Requirement: Any non-empty string is a name
A dataset, a field, a dataset metric, a model-scoped metric, a relationship, a query alias and a stage name SHALL each be any non-empty string, including one holding spaces, dots, colons, double quotes, non-ASCII letters, a keyword or a leading digit, and including one starting with `__slayer_`. Such a name SHALL load with no warning, SHALL be accepted on every authoring surface, and SHALL be referenced in every reference position (a query's dimensions, metrics, filters, order and `partition_by`, a relationship path, a metric expression, a SLayer SQL statement) as a double-quoted identifier, a double quote inside it written twice. A dot outside quotes SHALL always separate two segments, and a dot inside quotes never. Custom aggregation, granularity, variable and datasource names SHALL keep their own rules. The GraphQL API SHALL keep leaving out a name that is not a GraphQL name, with its skip reason.

#### Scenario: Every name class queries in every position
- **WHEN** dataset `My Orders` declares the fields `Order Total`, `1st`, `x.y`, `a:b`, `select`, `Größe` and `say "hi"`, a metric `Total Revenue`, and a relationship `order customer` to `customers` with the field `Full Name`, and a query selects the dimension `"My Orders"."order customer"."Full Name"`, measures `sum("My Orders"."Order Total")` and `"My Orders"."Total Revenue"`, filters `"My Orders"."x.y" > 0 AND "My Orders"."say ""hi""" IS NOT NULL` and orders by `"My Orders"."1st"`
- **THEN** it returns the hand-computed rows on DuckDB and on SQLite

#### Scenario: A dotted name and a path stay apart
- **WHEN** dataset `orders` declares a field `amount.usd` and a relationship `amount` to a dataset with a field `usd`
- **THEN** `orders."amount.usd"` reads the field and `orders.amount.usd` reads the related dataset's field

#### Scenario: A non-regular metric name is authored and read
- **WHEN** a dataset tool adds the dataset metric `Total Revenue` and a model-scoped metric `Rev / Customer` is saved
- **THEN** both saves succeed, and a query measuring `orders."Total Revenue"` and `"Rev / Customer"` returns their values

#### Scenario: A stage is named like the dataset it overrides
- **WHEN** a query list names its first stage `My Orders` and a later stage reads `"My Orders".total`
- **THEN** the reference reads the stage, not the dataset `My Orders`

#### Scenario: A keyword name is read unquoted where the grammar allows it
- **WHEN** dataset `orders` declares a field `from`
- **THEN** `orders.from` and `orders."from"` both read it

#### Scenario: Every name kind may start with the internal prefix
- **WHEN** dataset `__slayer_orders` declares the field `__slayer_amount`, the metric `__slayer_total` (`sum(__slayer_amount)`) and the relationship `__slayer_customer` to `__slayer_customers` with the field `__slayer_name`, and a query named `__slayer_q` selects the dimension `__slayer_orders.__slayer_customer.__slayer_name`, measures `sum(__slayer_orders.__slayer_amount)` under the alias `__slayer_sum` and `__slayer_orders.__slayer_total`, and filters `"__slayer_orders"."__slayer_amount" > 0`
- **THEN** the model loads with no warning and the query returns, on DuckDB and on SQLite, the rows the same model and query return with the prefix removed from every name, under the result keys the names as written give

#### Scenario: Every authoring surface accepts the internal prefix
- **WHEN** a dataset, a field, a metric and a relationship whose names start with `__slayer_` are created through a storage save, the dataset edit tools, the REST API, a SLayer SQL statement, ingestion of a table and of a column with such names, and a Cube import of a cube with such a name
- **THEN** each is created with its name as written and with no warning about the name

## ADDED Requirements

### Requirement: A name SLayer generates never meets a declared name
A name SLayer generates for its own use (a hidden field, a hop of a path that no relationship declares, the identity of a stage or of a list's element rows, a column or table alias in emitted SQL, a stand-in inside expression or SQL text, a query variable it binds) SHALL be distinct from every declared name it shares a namespace with, whatever that name is, and SLayer SHALL never read a declared name as one of its own by the name's spelling. A model that declares a name spelled exactly as a name SLayer would otherwise generate SHALL therefore load with no warning, and every query on it SHALL return the rows it returns when that declared name is spelled otherwise, with the declared name reading its own value. A model that declares no such name SHALL get the same emitted SQL, result keys and messages as before.

#### Scenario: A field named like the row identity
- **WHEN** a dataset with no primary key declares the field `__slayer_row_id` reading a column of that name, and a query associates an aggregate to its rows, which needs each row's identity, and selects `__slayer_row_id` as a dimension
- **THEN** the query returns, on DuckDB and on SQLite, the rows the same query returns with the field and column named `row_ref`

#### Scenario: Relationships named like generated hops
- **WHEN** `orders` declares the relationships `__slayer_anchor__customers`, `__slayer_spine__` and `__slayer_product__regions`, each to a dataset of its own, and three queries each read a field through one of them beside, in turn, an aggregation whose frame dataset is `customers`, a time-spine gap fill, and a field of the unrelated dataset `regions`
- **THEN** each query reads the declared relationship's dataset through the declared name, and returns the rows it returns with the relationship named `r`

#### Scenario: Fields named like generated fields
- **WHEN** a dataset declares the fields `__slayer_w_running`, `__slayer_position`, `__slayer_source_amount` and `__slayer_column_0`, beside a windowed field `running`, a list field read by element position, a metric reading `source.amount` and a field whose portable expression reads a source column
- **THEN** every query over the windowed field, the list positions, the metric and the portable field returns the rows it returns without the four declared fields, and each declared field selected as a dimension returns its own column's values

#### Scenario: Datasets named like generated identities
- **WHEN** the model holds datasets named `__slayer_stage_s` and as the element rows of `orders.tags` are identified today, and a query list has a stage `s` and reads the elements of `orders.tags`
- **THEN** the stage reference reads the stage, the list read returns the elements, and a reference to either declared dataset by its name reads that dataset

#### Scenario: A declared name equal to each generated name of a query
- **WHEN** for each query of a corpus that makes SLayer generate at least one name of every kind this requirement lists, the names it generated are collected, and the query is run again on the model with a field, a dataset or a relationship declared under each collected name
- **THEN** each query returns the rows of its first run, on DuckDB and on SQLite

#### Scenario: A model without such names is unchanged
- **WHEN** the golden SQL baselines are regenerated
- **THEN** no baseline changes

#### Scenario: Placeholders compare without case
- **WHEN** a dataset's SQL holds `{x}` beside the literal text `__SLAYER_V0_X`, and a query binds `x`
- **THEN** the placeholder SLayer substitutes for `{x}` differs from that text in every case, and the query returns the rows the bound value gives
