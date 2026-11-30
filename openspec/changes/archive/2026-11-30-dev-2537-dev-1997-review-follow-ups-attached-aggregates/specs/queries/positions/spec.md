## MODIFIED Requirements

### Requirement: A filter over attached constituents equals the computed-dimension route
A filter conjunct typed as a field over attached constituents SHALL return exactly the rows and values of the same query that instead declares the computed dimension `CASE WHEN <conjunct> THEN 1 ELSE 0 END` — each aggregate in the conjunct that declares no grain written with the query's dimensions as its `partition_by=` — and filters on it equal to 1, for every measure in the query, without projecting anything extra. A NULL predicate value SHALL drop the row. A conjunct whose row-level operands cross a non-determining path SHALL restrict by association, each restricted row counted once, whatever its constituents' grain members read: fields of the restricted dataset, fields of a dataset it joins, list elements, or other attached values.

#### Scenario: The issue's filter
- **WHEN** a query over orders `(region, city, amount)` = `(North, A, 10)`, `(North, A, 20)`, `(North, B, 40)`, `(North, NULL, 30)`, `(South, C, 25)`, `(South, C, 25)`, `(NULL, D, 60)`, grouped by `[region]`, filters on `amount > avg(amount, partition_by=region)` and selects `count(*)`, `sum(amount)` and `sum(amount, partition_by=[])`
- **THEN** the only row is North with 2, 70 and 70, equal to the computed-dimension route, on every supported dialect

#### Scenario: A finer-grained aggregate alone
- **WHEN** the same query filters on `sum(amount, partition_by=city) > 35` and selects `sum(amount)`
- **THEN** the rows are North 40, South 50 and NULL 60

#### Scenario: A cross-dataset row operand and a grained transform
- **WHEN** a query filters on a row-level field reached over a to-one join compared with an attached aggregate, or on a row-level field compared with a transform over a partitioned aggregate
- **THEN** each executes and equals its computed-dimension route for every measure, host, grand-total, cross-dataset and windowed alike

#### Scenario: Mixed boolean predicates
- **WHEN** a filter conjunct is an `OR` or a `NOT` mixing an attached aggregate with a row-level field that is not a query dimension, including a nullable field
- **THEN** it executes as a field over attached constituents, rows whose predicate is FALSE or NULL are dropped, and the result equals the computed-dimension route

#### Scenario: A row operand across a fanning hop restricts by association
- **WHEN** a query on `customers` filters on an order's amount compared with an attached aggregate of orders
- **THEN** each customer with an order satisfying the predicate is kept once, and no measure is multiplied

#### Scenario: An ungrained aggregate is grounded at the query's dimensions
- **WHEN** the issue's query, grouped by `[region]`, filters on `amount > avg(amount)`
- **THEN** it returns the rows and values of the route through the computed dimension `CASE WHEN amount > avg(amount, partition_by=region) THEN 1 ELSE 0 END` — North with 2 and 70 — while the computed dimension `CASE WHEN amount > avg(amount) THEN 1 ELSE 0 END` stays refused for declaring no grain

#### Scenario: A home reached only through the restriction
- **WHEN** customers `(id, region)` = `(C1, EAST)`, `(C2, EAST)`, `(C3, WEST)`, `(C4, NORTH)` have orders `(id, customer, amount, status)` = `(O1, C1, 100, completed)`, `(O2, C1, 200, open)`, `(O3, C2, 50, completed)`, `(O4, C3, 300, open)` and returns `(customer, amount)` = `(C1, 25)`, `(C4, 10)`, and a query with no population grouped by `[customers.region]` selects only the sum of returns and filters on `orders.amount > avg(orders.amount, partition_by=customers.region)`, or on the same comparison partitioned by `lower(customers.region)`
- **THEN** the only row is EAST with 25, on every supported dialect

#### Scenario: A grain key that reads another attached value
- **WHEN** the same data is queried with no population, grouped by `[customers.region]`, filtered on `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=customers.region) > 300 THEN 1 ELSE 0 END)`, selecting the sum of orders, the sum of returns, or both
- **THEN** the only row is EAST, with 200 for orders and 25 for returns, and a re-aggregation selected beside the filter reads the same kept rows

#### Scenario: A constituent keyed across the restricting hop multiplies nothing
- **WHEN** a query on `customers` over the same data, grouped by `[customers.region]`, selects `count(customers.*)` and filters on `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END)`
- **THEN** the rows are EAST 1 and WEST 1, equal to the filter `orders.order_id IN ('O1', 'O4')`, and the same holds when that grain key is itself read by one more attached aggregate's grain key

#### Scenario: A constituent keyed by a list element
- **WHEN** contractors `(name, team, rate, skills)` = `(Ann, A, 10, [go, sql, go])`, `(Bob, A, 20, [sql, NULL])`, `(Cid, B, 30, [])`, `(Dee, B, 40, NULL)`, `(Eve, B, 50, [go])` are grouped by `[team]`, counted, and filtered on `count(contractors.skills.*, partition_by=contractors.skills.value) > 2`, on the same count partitioned by `upper(contractors.skills.value)`, or on `contractors.rate > avg(contractors.rate, partition_by=contractors.skills.value)`
- **THEN** the first two keep Ann and Eve and the third keeps Bob and Eve, one row per team with count 1 each time; and assignments joined to those contractors, filtered on the first predicate, keep exactly the assignments of Ann and Eve
