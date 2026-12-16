## RENAMED Requirements

- FROM: `### Requirement: Saved measure formulas substitute on the models whose SQL surfaces substitute`
- TO: `### Requirement: Each saved metric binds on its own wherever its dataset is read`

## MODIFIED Requirements

### Requirement: Each saved metric binds on its own wherever its dataset is read

A saved `DatasetMetric.expression` SHALL bind `{var}` placeholders as literal values, by the same rules as query formula surfaces, on every dataset a statement reads: its population, a dataset reached through a relationship (forward or reverse), each stage's source dataset, a spliced stage's source, and a query-backed dataset. It SHALL bind under that dataset's own defaults overridden by the query's variable layers. Another dataset's defaults SHALL NOT reach it. A query extension's metric SHALL bind under the query's variable layers, as the query's own formula surfaces do.

Each metric SHALL bind on its own. A metric whose placeholders all have values SHALL bind whatever the dataset's other metrics, fields, SQL or filters need. A metric with a placeholder that has no value SHALL fail with the undefined-variable error naming the variable when, and only when, the statement reads that metric: in any position, or through another metric that reads it. A metric the statement does not read SHALL NOT refuse the query, on its population or on any other dataset. The variables a query-backed dataset's splice is compared on SHALL include a saved metric's variables only when the splice reads that metric. Model variable inspection SHALL report a metric's placeholders as required unless the dataset defaults them.

Scenario data: `orders` has the saved metrics `big_orders = count(*) FILTER (WHERE amount >= {floor})` and `tagged = count(*) FILTER (WHERE status = '{st}')`, and the default `floor: 25` and none for `st`; `orders` has a relationship to `customers`.

#### Scenario: Saved measure on the source model

- **WHEN** model `orders` has saved measure `amt_scaled` with formula `sum(amount) * {k}` and a query requests `amt_scaled` with `variables={"k": 10}`
- **THEN** it returns ten times the total amount

#### Scenario: Saved measure through a join

- **WHEN** model `customers`, joined from `orders`, has saved measure `spend_scaled` with formula `sum(spend) * {k}` and a query on `orders` requests `customers.spend_scaled` with `variables={"k": 10}`
- **THEN** it returns ten times the total spend, by executed values on SQLite and DuckDB

#### Scenario: A metric read through a relationship takes the query's value and its dataset's default

- **WHEN** a query on `customers` requests `customers.orders.big_orders` with `variables={"floor": 100}`, and then with no `variables`
- **THEN** the first counts the orders with an amount of at least 100 and the second those of at least 25, as a query on `orders` requesting `orders.big_orders` returns them, on SQLite and DuckDB, though `tagged` has no value for `st`

#### Scenario: A metric reached forward through a relationship

- **WHEN** `customers` has the saved metrics `rich = count(*) FILTER (WHERE spend >= {s})` with the default `s: 1000` and `by_tier = count(*) FILTER (WHERE tier = '{t}')` with no default for `t`, and a query on `orders` requests `orders.customers.rich`
- **THEN** it returns the count of customers with a spend of at least 1000

#### Scenario: The metric in a filter and in an order

- **WHEN** a query on `customers` groups by `customers.id`, filters on `customers.orders.big_orders > 0` and orders by `customers.orders.big_orders` descending, with no `variables`
- **THEN** it keeps the customers with an order of at least 25, ordered by that count, with no unresolved-placeholder error

#### Scenario: An unread metric never refuses the query

- **WHEN** a query on `orders` requests `count(orders.*)`, and a query on `customers` requests `count(customers.orders.*)`, with no value for `st`
- **THEN** both execute and return their counts

#### Scenario: A read metric with a missing value is refused

- **WHEN** a query on `orders` requests `orders.tagged`, and a query on `customers` requests `customers.orders.tagged`, with no value for `st`
- **THEN** each fails with the undefined-variable error naming `st`, and neither compares the placeholder as text

#### Scenario: A metric read through another metric

- **WHEN** `orders` also has the saved metric `tagged_share = tagged / count(*)`, and a query on `customers` requests `customers.orders.tagged_share` with no value for `st`, and then with `variables={"st": "ok"}`
- **THEN** the first fails with the undefined-variable error naming `st`, and the second returns the share of `ok` orders

#### Scenario: A field's missing variable never blocks a metric

- **WHEN** `orders` also has the field `scaled` with `sql` `amount * {k}` and no default for `k`, and a query on `customers` requests `customers.orders.big_orders` with `variables={"floor": 100}`
- **THEN** it returns the count of orders with an amount of at least 100

#### Scenario: A query-backed dataset's own metric

- **WHEN** the query-backed dataset `qb` reads `orders` by region with the output `amt = sum(orders.amount)`, has the saved metric `scaled = sum(amt) * {k}` and the default `k: 2`, and a query on `qb` requests `qb.scaled` with no `variables`, and then with `variables={"k": 3}`
- **THEN** they return twice and three times the total amount

#### Scenario: A metric a splice does not read never makes it conflict

- **WHEN** one statement reads a query-backed dataset whose stage reads `orders` but not `tagged`, from two contexts that give `st` different values
- **THEN** it executes, with no conflicting-values error

#### Scenario: Inspection lists saved-measure variables

- **WHEN** model `orders` has saved measure formula `sum(amount) * {k}` and no default for `k`
- **THEN** model variable inspection reports `k` as required

### Requirement: Saving a query-backed model requires every variable

Saving a query-backed model SHALL render it exactly as execution with no runtime variables would. A placeholder that the rendered stages read, on any substituted surface, with no value from the model's variables, a stage's variables or a source model's defaults, SHALL refuse the save with the undefined-variable error naming the variable. A saved metric of a source model that the stages do not read SHALL NOT refuse the save. A model that is not query-backed SHALL save regardless of undefaulted placeholders.

#### Scenario: Undefaulted variable refuses the save

- **WHEN** a query-backed model is saved from a query with measure `sum(amount) * {k}`, or with `date_range: ["{start}", null]`, and no default for that variable
- **THEN** the save fails with the undefined-variable error naming it

#### Scenario: Defaulted variable saves the exact SQL

- **WHEN** the same model is saved with `variables={"k": 10}`
- **THEN** the save succeeds and its backing SQL equals the SQL execution renders with `k=10`

#### Scenario: An unread source metric does not block the save

- **WHEN** a query-backed model is saved from a query on `orders` that requests `sum(orders.amount)` by region, and `orders` has the saved metric `tagged` reading `{st}` with no default
- **THEN** the save succeeds, and the column types of the saved model are inspected without an error

#### Scenario: Plain model with a saved-measure placeholder

- **WHEN** a model that is not query-backed has saved measure formula `sum(amount) * {k}` and no default for `k`
- **THEN** the save succeeds
