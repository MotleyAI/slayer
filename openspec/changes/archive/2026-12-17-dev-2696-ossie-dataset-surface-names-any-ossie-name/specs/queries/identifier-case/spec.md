## ADDED Requirements

### Requirement: Any non-empty string is a name
A dataset, a field, a dataset metric, a model-scoped metric, a relationship, a query alias and a stage name SHALL each be any non-empty string, including one holding spaces, dots, colons, double quotes, non-ASCII letters, a keyword or a leading digit. Such a name SHALL load with no warning, SHALL be accepted on every authoring surface, and SHALL be referenced in every reference position (a query's dimensions, metrics, filters, order and `partition_by`, a relationship path, a metric expression, a SLayer SQL statement) as a double-quoted identifier, a double quote inside it written twice. A dot outside quotes SHALL always separate two segments, and a dot inside quotes never. The one exception is a name starting with `__slayer_` (`models/stored-format` › Names are stored as written). Custom aggregation, granularity, variable and datasource names SHALL keep their own rules. The GraphQL API SHALL keep leaving out a name that is not a GraphQL name, with its skip reason.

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
