## ADDED Requirements

### Requirement: A MariaDB server returns what a MySQL server returns

On a `mariadb` datasource every query SHALL return the rows the same query returns on a MySQL 8.0 server holding the
same data, by logical type, or SHALL fail at plan time where MySQL does, naming MariaDB; SQL that MariaDB rejects or
evaluates differently SHALL never be emitted. This SHALL hold on MariaDB 10.6 and later. SLayer SHALL read a MariaDB
server's version only to decide set operations: `INTERSECT` and `EXCEPT`, `ALL` included, SHALL run natively from
10.5 and SHALL be computed by SLayer's emulation on an older server or one whose version cannot be read.

Scenarios use `orders(id, region, amount DECIMAL(10, 2), customer_id, status)` with rows `(1, EU, 10, 2, ok)`,
`(2, EU, 20, 3, bad)`, `(3, EU, 30, 3, bad)`, `(4, US, NULL, 3, bad)`, and `customers(id, tier)` with rows
`(1, gold)`, `(2, silver)`, `(3, silver)`, `orders` joining `customers` many-to-one on `customer_id`.

#### Scenario: An offset function with a default
- **WHEN** a raw-row query on MariaDB lists `orders.id`, `LAG(orders.amount, 1, 0) OVER (ORDER BY orders.id)` and
  `LEAD(orders.amount, 2, -1) OVER (ORDER BY orders.id)`
- **THEN** orders `1` to `4` carry `0, 10, 20, 30` and `30, NULL, -1, -1`

#### Scenario: An aggregate ordered with its NULL placement
- **WHEN** a query on MariaDB groups by `orders.region` with the metric `sum(orders.amount)` ordered descending, and
  NULL placed last
- **THEN** it returns `EU, 60` then `US, NULL`

#### Scenario: Exact variance over an exact numeric
- **WHEN** a query on MariaDB has the metrics `stddev_pop(orders.amount)` and `var_pop(orders.amount)`, and a raw-row
  query lists `VAR_POP(orders.amount) OVER (PARTITION BY orders.region)`
- **THEN** they are `8.16496580927726` and `66.66666666666667` within 1e-12, on the EU rows of the window too, never
  values rounded to six decimal places

#### Scenario: A spine of more than a thousand buckets
- **WHEN** a spine query on MariaDB at day granularity spans 1,500 days
- **THEN** it returns 1,500 rows

#### Scenario: A filter that holds on a null-extended related row
- **WHEN** a query on MariaDB rooted at `customers` filters on `tier = 'gold' or orders.status = 'ok'` and counts
  customers
- **THEN** it returns 2: the gold customer with no orders and the silver customer with an `ok` order

#### Scenario: Set operations by server version
- **WHEN** an `INTERSECT ALL` statement is planned for MariaDB servers reporting 10.4, 10.5 and an unreadable version
- **THEN** the 10.5 server gets the native operator and the others SLayer's emulation, all returning the same rows
