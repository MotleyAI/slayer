## MODIFIED Requirements

### Requirement: Derived names spell every key from the expression

Every name SLayer derives for an unnamed measure — its result key and every SQL alias emitted for it —
SHALL spell each `partition_by=` key, each parameter and each transform input from the expression, and
SHALL NOT carry an internal key spelling (a key class or field name such as `ColumnKey`, `FieldKey`,
`path`, `leaf`, `anchor` or `frozenset`). Each such key SHALL be named by the one naming rule (› One namer derives
every name, at every depth): a field key by its path and leaf, an aggregate — a partition key or a parameter value —
by the name it derives as a measure of its own, a time bucket by its source and granularity, and any other key by
its operands' names. A partition key written as a query alias SHALL be spelled by the expression the alias names.

#### Scenario: Aggregate partition key

- **WHEN** an unaliased metric `sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))` is queried beside the dimension `sum(orders.amount, partition_by=orders.status)`
- **THEN** its result key is `orders.` followed by the fold of `amount_sum_partition_by_amount_sum_partition_by_status`, and the dimension's stays `orders.amount_sum_partition_by_status`

#### Scenario: Computed scalar partition key

- **WHEN** an unaliased metric `sum(orders.amount, partition_by=orders.status || orders.city)` is queried
- **THEN** its result key is `orders.amount_sum_partition_by_concat_status_city`

#### Scenario: Partition key written as a query alias

- **WHEN** a query declares the dimension `{"field": "orders.status || orders.city", "alias": "k"}` and the unaliased metric `sum(orders.amount, partition_by=k)`
- **THEN** the metric's result key is `orders.amount_sum_partition_by_concat_status_city`

#### Scenario: Aggregate-valued parameter with a computed partition key

- **WHEN** an unaliased metric `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=orders.status || orders.city))` is queried
- **THEN** its result key is `orders.` followed by the fold of `amount_weighted_avg_weight_amount_sum_partition_by_concat_status_city`

#### Scenario: Emitted SQL aliases

- **WHEN** SQL is generated for any of the queries above, or for a metric partitioned by `iif(sum(orders.amount, partition_by=orders.city) >= 35, 1, 0)`
- **THEN** no identifier in the SQL carries an internal key spelling

#### Scenario: Field partition keys keep their names

- **WHEN** unaliased metrics `sum(orders.amount, partition_by=orders.status)` and `sum(orders.amount, partition_by=[orders.region, orders.city])` are queried
- **THEN** their result keys stay `orders.amount_sum_partition_by_status` and `orders.amount_sum_partition_by_city_region`

#### Scenario: Partition keys spelled alike collide loudly

- **WHEN** unaliased metrics `sum(orders.amount, partition_by=iif(orders.amount > 20, 1, 0))` and `sum(orders.amount, partition_by=iif(orders.amount < 20, 1, 0))` are queried together
- **THEN** the query fails with an error naming both formulas and suggesting an alias, and with aliases the two return their own values

#### Scenario: Aggregate partition key inside an aggregate-valued parameter

- **WHEN** an unaliased metric `weighted_avg(orders.amount, weight=sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status)))` is queried over `[orders.region]`
- **THEN** its result key is `orders.` followed by the fold of `amount_weighted_avg_weight_amount_sum_partition_by_amount_sum_partition_by_status`
