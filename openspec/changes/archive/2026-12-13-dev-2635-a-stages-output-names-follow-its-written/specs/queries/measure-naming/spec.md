## MODIFIED Requirements

### Requirement: One namer derives every name, at every depth

Every name SLayer derives — the result key of an unnamed measure, computed dimension or time dimension, a stage's
output field name, and every SQL alias it emits — SHALL be composed by one rule, in which a part of a value is named
exactly as that part is named as a column of its own, at every depth. Composition SHALL be:

- a field: its route and leaf, joined by `_`; a saved metric written in the formula: its route and its own name,
  never its formula;
- an aggregation: `<source>_<aggregation>`, then each positional parameter's name, each named parameter as
  `<parameter>_<value>`, then `_filter_<condition>` for a FILTER clause, then `_partition_by_` and the sorted names
  of its partition keys; a `*` source contributes nothing (`_count`); a parameter value, a condition and a partition
  key are each named by this rule; only the parameters the formula writes enter the name, never a definition
  default;
- a transform: `<transform>_<input>`, then its positional arguments, its named parameters sorted by name,
  `_partition_by_` and the sorted names of its partition keys, and a rank-family direction last as its bare value;
  never its time axis;
- a time bucket inside a name: its source's name followed by `_<granularity>`;
- any other expression: its formula text with each operand replaced by that operand's name, non-identifier runs
  collapsed to `_`, leading/trailing `_` stripped, a leading digit guarded with `e_`, and no `__`.

Names SHALL carry the declared spelling of every name (`queries/identifier-case`). A stage's output field names, as
SLayer reads them without compiling the stage — listing a query-backed dataset's or a SQL subquery's columns,
qualifying a later stage's references, converting legacy references, inferring a population — SHALL equal the names
its compiled schema gives, routes included, whatever case the stage's references are written in, also for a stage
over another stage of its query list (read as that stage's compiled schema defines it), wherever the stage's datasets
are known.

#### Scenario: One name whichever shape reaches it

- **WHEN** a query on `orders` grouped by `orders.region` has the unnamed measures `sum(orders.amount - 1)`,
  `sum(orders.amount - 1) * 2`, `sum(orders.amount - 1) FILTER (WHERE orders.status = 'ok')`,
  `count(iif(orders.amount > 30, 1, 0))` and `sum(orders.amount - sum(orders.amount, partition_by=orders.region))`
- **THEN** their result keys are `orders.amount_1_sum`, `orders.amount_1_sum_2`,
  `orders.amount_1_sum_filter_status_ok`, `orders.iif_amount_30_1_0_count` and
  `orders.amount_amount_sum_partition_by_region_sum`

#### Scenario: Aggregate-valued parameter named as its own column

- **WHEN** an unnamed measure `weighted_avg(orders.amount, weight=sum(orders.amount * orders.id))` is queried beside
  `weighted_avg(orders.amount, weight=sum(orders.amount * 2))`
- **THEN** their result keys are `orders.amount_weighted_avg_weight_amount_id_sum` and
  `orders.amount_weighted_avg_weight_amount_2_sum`, and the query succeeds

#### Scenario: Time buckets inside a name keep their granularity

- **WHEN** a query on `orders` buckets `orders.created_at` at `month` and at `year` and has the unnamed measures
  `sum(orders.amount, partition_by=date_trunc('month', orders.created_at))` and
  `sum(orders.amount, partition_by=date_trunc('year', orders.created_at))`
- **THEN** their result keys are `orders.amount_sum_partition_by_created_at_month` and
  `orders.amount_sum_partition_by_created_at_year`, and the time dimensions keep `orders.created_at.month` and
  `orders.created_at.year`

#### Scenario: A saved metric inside a formula is named by its name

- **WHEN** a dataset `orders` saves `rev` = `sum(amount)` and `grp` = `status`, and a query has the unnamed measures
  `orders.rev * 2` and `sum(orders.amount, partition_by=orders.grp)` grouped by `orders.grp`
- **THEN** their result keys are `orders.rev_2` and `orders.amount_sum_partition_by_grp`

#### Scenario: Written parameters only

- **WHEN** `orders` defines a custom aggregation `wsum` with formula `SUM({value} * {weight})`, `weight` defaulting
  to `id`, and a query measures `wsum(orders.amount)` and `wsum(orders.amount, weight=orders.id)`
- **THEN** their result keys are `orders.amount_wsum` and `orders.amount_wsum_weight_id`

#### Scenario: Static output names equal compiled names

- **WHEN** a query-backed dataset's last stage, rooted at `orders`, measures unnamed formulas of every kind above,
  one reading `customers.regions.population` through an edge named `hr`
- **THEN** the field names SLayer reads for it without compiling equal its compiled stage schema's names, the routed
  one spelled `customers__hr__population_sum`

#### Scenario: Static names follow the declared spelling

- **WHEN** a query-backed dataset's last stage on `ORDERS` has the dimensions `ORDERS.STATUS`, `orders.status` and
  `orders.CUSTOMERS.NAME`, buckets `orders.CREATED_AT` at `month` and `orders.created_at` at `year`, and measures
  `orders.REVENUE`, `orders.CUSTOMERS.AOV` and `sum(orders.AMOUNT)`, where `orders` declares the field `status`, the
  saved metric `revenue` and an edge to `customers` declaring `name` and the saved metric `aov`
- **THEN** the field names SLayer reads for it without compiling, and the columns the SLayer SQL catalog lists for it,
  are its compiled names `status`, `customers__name`, `created_at__month`, `created_at__year`, `revenue`,
  `customers__aov` and `amount_sum`

#### Scenario: A quoted reference keeps its exact spelling

- **WHEN** a stage on `orders` writes the dimension `orders."status"` and `orders` declares `status`
- **THEN** its output field is named `status` statically and compiled alike

#### Scenario: A stage over a stage reads that stage's compiled names

- **WHEN** a query list's stage `s1` on `orders` groups by `orders.STATUS` and measures `sum(orders.amount)` as `rev`,
  and its next stage on `s1` groups by `s1.STATUS` and measures `max(s1.REV)`
- **THEN** every static reading of the next stage — the SLayer SQL catalog's columns, the names a later stage's bare
  references are qualified against, the names legacy references convert against — names its outputs `status` and
  `rev_max`, as its compiled schema does

#### Scenario: A set query reads its first input's compiled names

- **WHEN** a query-backed dataset's last stage is a set query whose first input is itself a set query over a stage
  grouping by `orders.STATUS`
- **THEN** the columns SLayer reads for it without compiling are named `status`, as compiled
