# queries/identifier-case Specification

## Purpose
How Mode-B names match their declarations: unquoted identifiers and function names are case-insensitive, quoted identifiers match exactly, and names that differ only in case are kept apart at save, query and ingestion time.

## Requirements

### Requirement: Unquoted names fold, quoted names match exactly
An unquoted identifier SHALL match a declared name case-insensitively (Unicode case folding).

A double-quoted identifier SHALL match the declared name spelled exactly as written. When no declared name is spelled exactly so, it SHALL match the declared name whose Ossie normalized form equals the quoted text. The normalized form of a declared name is:
- the name upper-cased, when it can be written unquoted as the second part of a reference (as `order_id`, `été` and `from` can); a keyword that cannot open a reference unquoted (such as `alter`) is upper-cased too;
- the name as written, otherwise.

When several declared names have that normalized form and none is spelled exactly, the reference SHALL fail with the typed ambiguity error naming every candidate.

Scope:
- These rules SHALL hold in every namespace: model names in a datasource, stage names in a query list (where a stage overrides a model whose name it matches), a model's columns and saved measures (one namespace), join names, model aggregations, and a query's result names (measure and dimension names).
- They SHALL hold for native models and Ossie documents alike, and under strict (`ossie-l3`) binding.
- Quoting SHALL apply per path segment: in `"Orders".amount` the first segment is quoted and the second unquoted.
- Function names (scalar functions, aggregations, transforms, date-part aliases and `date_trunc` units) SHALL match case-insensitively.
- Mode-A SQL, physical source-column reads (`source."x"` and a row definition's bare source column) and `{variable}` names SHALL be unaffected.
- Stored expression text SHALL keep the author's quoting.

#### Scenario: Any case reaches a column
- **WHEN** a query rooted at `orders` has dimension `ORDERS.Status` and measure `SUM(Amount)`, and the model declares `status` and `amount`
- **THEN** it groups by `status` and sums `amount`

#### Scenario: Quoted names are exact
- **WHEN** model `orders` declares the column `amount` and a measure is `sum("Amount")`
- **THEN** the query fails with the unresolved-reference error, and `sum("amount")` binds

#### Scenario: Quoting per segment
- **WHEN** a query rooted at `orders` joined to `customers` (declaring `region`) has dimensions `"customers".REGION` and `CUSTOMERS."region"`
- **THEN** both resolve to `customers.region`, while `"Customers".region` fails as an unresolved reference

#### Scenario: Join, model and stage names fold
- **WHEN** a query list has a stage `Monthly` and its main query is rooted at `monthly`, and another query rooted at `orders` reads `CUSTOMERS.region` through the join named `customers`
- **THEN** the first reads the stage and the second walks the join

#### Scenario: Transform names fold
- **WHEN** a measure is `RANK(SUM(amount), direction = 'desc')` and another `CumSum(sum(amount))` in a monthly query
- **THEN** they equal `rank(sum(amount), direction = 'desc')` and `cumsum(sum(amount))`

#### Scenario: A quoted name in Ossie's normalized form matches
- **WHEN** model `orders` declares the column `amount`, and a query rooted at `orders` has dimension `"ORDERS"."STATUS"` and measure `sum("AMOUNT")`
- **THEN** it groups by `orders.status` and sums `amount`, with result keys `orders.status` and `orders.amount_sum`, exactly as `sum(amount)` grouped by `orders.status` does

#### Scenario: The exact spelling beats the normalized form
- **WHEN** a stored model declares the columns `AMOUNT` and `amount`, and the measures are `sum("AMOUNT")` and `sum("amount")`
- **THEN** each sums its exactly spelled column

#### Scenario: Two names with one normalized form are ambiguous
- **WHEN** a stored model declares the columns `Revenue` and `revenue`, and a measure is `sum("REVENUE")`
- **THEN** the query fails with the ambiguity error naming `Revenue` and `revenue`

#### Scenario: A name that must be quoted has no other form
- **WHEN** model `orders` declares the column `order total`, and the measures are `sum("order total")` and `sum("ORDER TOTAL")`
- **THEN** the first sums `order total` and the second fails with the unresolved-reference error

#### Scenario: Normalized forms follow Ossie's validator
- **WHEN** the declared names `order_id`, `été`, `from`, `alter`, `order total`, `a.b` and `say "hi"` are normalized
- **THEN** each normalized form equals the one upstream `validation/validate.py` computes for that declared name

#### Scenario: Strict binding uses the same rule
- **WHEN** a query bound with `conformance="ossie-l3"` has dimension `"CUSTOMERS".region` over a document dataset `customers`, and another has dimension `"Customers".region`
- **THEN** the first resolves to `customers.region`, and the second fails with `E_NAME_NOT_FOUND`

#### Scenario: A source column keeps the database's quoting
- **WHEN** a document field's expression reads the source column `"ID"` and the source table's column is `id`
- **THEN** the field reads whatever the database itself resolves `"ID"` to, with no rewriting by SLayer

#### Scenario: A quoted reference round-trips with its quotes
- **WHEN** a document whose dataset metric is `SUM("AMOUNT")` is imported, loaded, saved unchanged and exported, on the YAML and the SQLite store, and a native dataset metric `sum("AMOUNT")` is saved and read back
- **THEN** the document's text is unchanged byte for byte, the native metric's stored text still reads `sum("AMOUNT")`, and both return the sum of `amount`

### Requirement: The exact spelling wins, otherwise one match or a typed ambiguity
An unquoted name SHALL resolve to the declared name spelled exactly as written when one exists; otherwise to the unique declared name it matches case-insensitively. When several declared names match case-insensitively and none exactly, the reference SHALL fail with a typed ambiguity error naming every candidate and the remedy of quoting the intended name. The same rule SHALL apply to function names, which cannot be quoted.

#### Scenario: Exact spelling in a colliding model
- **WHEN** a stored model declares the columns `Revenue` and `revenue` and measures are `sum(Revenue)` and `sum(revenue)`
- **THEN** each sums its exactly-spelled column

#### Scenario: Ambiguous spelling
- **WHEN** the same model is queried with `sum(REVENUE)`
- **THEN** the query fails with the ambiguity error naming `Revenue` and `revenue` and suggesting `"Revenue"` or `"revenue"`

### Requirement: Declared spellings are canonical
Result keys, join aliases and result names SHALL carry the declared spelling of every name, whatever case the reference used, so spellings that differ only in case share one value and one key.

#### Scenario: Case-variant references share one key
- **WHEN** a query rooted at `orders` has measures `sum(AMOUNT)` and `sum(amount)`
- **THEN** they are one measure with key `orders.amount_sum`

#### Scenario: Dimension key uses the declared spelling
- **WHEN** a query rooted at `orders` has dimension `CUSTOMERS.REGION`
- **THEN** its result key is `customers.region`

#### Scenario: Saved metric key uses the declared spelling
- **WHEN** `orders` saves the metric `revenue` and a query on `orders` measures `orders.REVENUE` and `orders.revenue`
- **THEN** they are one measure with key `orders.revenue`, and a stage measuring `orders.REVENUE` names its column `revenue`

### Requirement: Saves never introduce a case collision
A save of a model, datasource or saved query SHALL be refused with a typed error naming both names when it introduces two names in one namespace (model names in a datasource, a model's columns and saved measures, its join names, its model aggregations, the stage names of a query list, a query's result names) that are equal case-insensitively and are not both present in the persisted document of the same identity. A new document has no persisted collisions. A collision present in the persisted document SHALL keep loading and saving; it SHALL produce a structured warning naming both names on load, on save, and on every query response that reads the model.

#### Scenario: A new collision is refused
- **WHEN** a model declaring the column `revenue` is saved with an added saved measure `Revenue`
- **THEN** the save fails with the typed error naming `revenue` and `Revenue`

#### Scenario: A grandfathered collision keeps working
- **WHEN** a stored model already declares the columns `Revenue` and `revenue` and is saved unchanged, and again with an edited description
- **THEN** both saves succeed with the collision warning, and a query reading the model returns it among its warnings

#### Scenario: Removing and reintroducing a collision
- **WHEN** a grandfathered model is saved without `revenue`, and later saved with `revenue` added back
- **THEN** the first save succeeds and the second is refused as a new collision

#### Scenario: Model names in a datasource
- **WHEN** a datasource holds a model `orders` and a model `Orders` is created
- **THEN** the save fails with the typed error naming both models

### Requirement: A query's result names never collide by case
A query (or each query of a query list) whose result names, after resolution, include two that are equal case-insensitively but differ in spelling SHALL fail before SQL is generated, on every dialect, with a typed error naming both. Saved queries that already hold such names SHALL keep running.

#### Scenario: Two measures named by case
- **WHEN** a query has the measures `{"metric": "sum(amount)", "alias": "Total"}` and `{"metric": "count(*)", "alias": "total"}`
- **THEN** it fails with the typed error naming `Total` and `total`, on every dialect

### Requirement: Ingestion keeps case-only-distinct columns apart
When a table being ingested has physical columns whose names are equal case-insensitively, the first in physical column order SHALL keep its spelling as the logical name, and each later one SHALL get the smallest `<name>_<n>` (n ≥ 2) not equal case-insensitively to any persisted, incoming or already generated name, with `sql` naming the physical column, and a structured warning naming the physical column and the logical name. Re-ingesting the same table SHALL produce the same names.

#### Scenario: Two case variants
- **WHEN** a Postgres table with columns `"Foo"` and `foo` (in that order) is ingested
- **THEN** the model has columns `Foo` and `foo_2` (`sql` reading the physical `foo`), with a warning, and each returns its own physical column's values

#### Scenario: Suffix already taken
- **WHEN** a table with columns `Foo`, `foo` and `foo_2` is ingested, and then ingested again
- **THEN** the model has columns `Foo`, `foo_3` (reading `foo`) and `foo_2`, the same both times

### Requirement: A stored join target names its model's exact spelling
A stored join's `to` SHALL reach only the model of its datasource spelled exactly as written; it SHALL never carry a spelling that reaches a model only case-insensitively. Saving a model SHALL be refused with a typed error naming the model, the join, the written target and the declared spelling when a join target names no model of the datasource exactly but equals exactly one case-insensitively; when it equals several case-insensitively and none exactly, the save SHALL fail with the typed ambiguity error naming every candidate, also when the target is unchanged from the stored document. Saving a model SHALL be refused with a typed error naming the peer model, its join and the spelling to change when the model's name differs only in case from a join target of another model of its datasource; the remedy is to respell that join first. A target naming no model in any case SHALL still be accepted. Through a non-bypass access-filtered store, both checks SHALL read the caller's visible models, a rejection that only hidden models cause SHALL surface as the hidden-content conflict error naming no hidden model, and the case-only target error SHALL take precedence over the unknown-join-target error. On load, a stored model below schema version 25 SHALL have each join target that names no model exactly but equals exactly one stored model of its datasource case-insensitively (Unicode case folding) rewritten to that model's name before its join keys are repaired, and SHALL be persisted at the current version only by a save or `slayer storage upgrade`; an ambiguous or unmatched target SHALL be left unchanged. A query whose join walk follows a stored target that equals several models case-insensitively and none exactly SHALL fail with the typed ambiguity error naming every candidate.

#### Scenario: A case-only target is refused naming the declared spelling
- **WHEN** a datasource stores a model `Customers` and a model `orders` is saved with a join whose `to` is `customers`
- **THEN** the save fails with the typed error naming `orders`, the join, `customers` and `Customers`, and nothing is stored

#### Scenario: The target saved second is refused
- **WHEN** a model `orders` with a join to `customers` is stored while no model of that name exists, and a model `Customers` is then saved
- **THEN** the second save fails with the typed error naming `orders`, its join and the spelling `customers`, and saving `orders` with its join respelled to `Customers` first lets `Customers` save

#### Scenario: An ambiguous target is refused
- **WHEN** a datasource already stores both `Customers` and `CUSTOMERS` and a model `orders` is saved with a join to `customers`, including when its stored document already holds that join
- **THEN** the save fails with the ambiguity error naming `Customers` and `CUSTOMERS`

#### Scenario: A Unicode case fold is a case-only target
- **WHEN** a datasource stores a model `straße` and a model `orders` is saved with a join to `STRASSE`
- **THEN** the save fails with the typed error naming `STRASSE` and `straße`

#### Scenario: A dangling target is accepted
- **WHEN** a model `orders` is saved with a join to `suppliers` and no model of the datasource equals `suppliers` in any case
- **THEN** the save succeeds and the join is stored unchanged

#### Scenario: A stored case-only target is repaired on load
- **WHEN** a store written before schema version 25 holds `orders` joined to `customers` and a model `Customers`, and a query rooted at `orders` groups by `customers.name` and counts rows
- **THEN** `orders` loads with the join target `Customers`, the stored document is unchanged, the query returns one row per customer name, and a second load repairs it the same way

#### Scenario: Repair precedes join-key repair
- **WHEN** a store written before schema version 25 holds `orders` joined to `customers` through a physical key spelling that only the target's columns declare, and a model `Customers`
- **THEN** `orders` loads with the target `Customers`, its join keys rewritten to the target's column names and declared as on any legacy model, and a query through the join returns the joined rows on both the YAML and the SQLite store

#### Scenario: An ambiguous stored target fails closed at query time
- **WHEN** a store written before schema version 25 holds `orders` joined to `customers` and both `Customers` and `CUSTOMERS`, and a query rooted at `orders` reads `customers.name`
- **THEN** `orders` loads with the target unchanged and the query fails with the ambiguity error naming `Customers` and `CUSTOMERS`

#### Scenario: A hidden peer's case-only target is not revealed
- **WHEN** through an access-filtered store that hides `orders` (which joins `customers`), a caller saves a model `Customers`
- **THEN** the save fails with the hidden-content conflict error, which does not name `orders`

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

### Requirement: Metric dependencies match names as references do
Every analysis of which metric a metric expression reads (cycle detection, dependency chains, the checks made when a metric is saved, renamed or deleted) SHALL match each name as a query reference matches it: an unquoted name regardless of case, a quoted name exactly and then by normalized form. Two spellings that reach one metric SHALL be one dependency.

#### Scenario: One metric in two cases is no cycle
- **WHEN** a query measures `{"metric": "sum(orders.amount)", "alias": "rev"}`, `{"metric": "rev * 2", "alias": "a"}` and `{"metric": "REV * 3", "alias": "b"}`
- **THEN** it succeeds, and `a` and `b` are two and three times `rev` in every row

#### Scenario: A quoted exact name is its own metric
- **WHEN** a dataset declares the metrics `Rev` (`SUM(amount)`) and `Twice` (`"Rev" * 2`)
- **THEN** it saves, and `Twice` is twice `Rev`

#### Scenario: A real cycle is still refused
- **WHEN** a dataset declares the metrics `a` (`B + 1`) and `b` (`A + 1`)
- **THEN** the save is refused with the cycle error naming both

### Requirement: Entity references spell names as query references do
An entity reference on inspect, search and memories SHALL be its datasource's name as written followed by each further name (dataset, then field, metric or relationship) spelled as a reference segment: bare when it is a regular identifier, else double-quoted. Every such reference SLayer prints SHALL be accepted back unchanged by every surface that reads one. The reference of an entity whose names are all regular identifiers SHALL be byte-identical to its reference before this change. A reference stored before this change with a non-regular name joined unquoted SHALL keep resolving to its entity, and a stored memory holding one SHALL be read with it rewritten to the current spelling.

#### Scenario: A printed reference reads back
- **WHEN** search returns the field `Order Total` of dataset `My Orders` in datasource `shop`
- **THEN** its reference is `shop."My Orders"."Order Total"`, and `inspect` of that reference shows the field

#### Scenario: A dotted name is one segment
- **WHEN** `inspect` is given `shop.orders."amount.usd"`
- **THEN** it shows the field `amount.usd` of `orders`

#### Scenario: Regular references are unchanged
- **WHEN** a memory is saved on a query reading `orders.amount` in datasource `shop-1`
- **THEN** its entity reference is `shop-1.orders.amount`

#### Scenario: A memory stored with an unquoted non-regular name still resolves
- **WHEN** a memory stored before this change links the entity `shop.My Orders.Order Total`
- **THEN** it loads linked to the field `Order Total` of `My Orders`, and is found by a search for that field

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
