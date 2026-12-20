# queries/measure-naming Specification

## Purpose
Governs how SLayer names result columns and SQL aliases for query measures the
user did not name: the derived-key convention, its uniformity and validity
across dialects, collision handling, and raw-formula referencing.

## Requirements

### Requirement: Unnamed formula measures derive sanitized identifier keys

The result-column key of an unaliased metric whose expression is not a plain
aggregate reference (an arithmetic composite, a transform, or a mix with
literals) SHALL be the longest common anchored prefix of its references
(`queries/references`), followed by the name the one naming rule (› One namer derives every name, at every depth)
derives for the expression relative to that prefix, folded once at the end (› Derived names fold once, at the
end). When the references share no anchor, the key SHALL be that name with every reference spelled in full and no
prefix. The query's population SHALL NOT enter the
key. The SQL projection alias SHALL use the same derived name. A rank-family `direction`
SHALL appear as its bare normalised
value (`asc` / `desc`), never as `direction=...`, with an `ntile` / `percent_rank` ascending direction left out. A
rank-family transform's name SHALL be derived from its sort keys whatever their spelling (`direction=` or
`order_by=`): the first key named as the positional value, then each later key's name followed by its direction,
always spelled, so a one-key name is the same in either spelling.

#### Scenario: Arithmetic composite

- **WHEN** an unaliased metric `sum(mart.logo_churn) / sum(mart.logo_bop)` is queried
- **THEN** its result key is `mart.logo_churn_sum_logo_bop_sum`, whatever the population

#### Scenario: Transform formula

- **WHEN** an unaliased metric `time_shift(sum(mart.cmrr_eop), -1, 'year')` is queried
- **THEN** its result key is `mart.time_shift_cmrr_eop_sum_1_year`

#### Scenario: Rank direction spelled as its bare value

- **WHEN** the unaliased metrics `rank(sum(o.a), direction='desc')`,
  `rank(sum(o.a), direction='Ascending')` and
  `rank(sum(o.a), partition_by=o.r, direction='asc')` are queried
- **THEN** their result keys are `o.rank_a_sum_desc`, `o.rank_a_sum_asc` and
  `o.rank_a_sum_partition_by_r_asc`, while `ntile(sum(o.a), n=4)` keeps
  `o.ntile_a_sum_n_4`

#### Scenario: Rank-family sort keys spelled with their directions

- **WHEN** the unaliased metrics `rank(order_by=[desc(sum(o.a))])`,
  `rank(order_by=[desc(sum(o.a)), asc(o.b)], partition_by=o.r)`, `ntile(sum(o.a), n=4, direction='desc')`,
  `ntile(sum(o.a), n=4, direction='asc')` and `ntile(n=4, order_by=[asc(sum(o.a)), desc(o.b)])` are queried
- **THEN** their result keys are `o.rank_a_sum_desc`, `o.rank_a_sum_partition_by_r_desc_b_asc`,
  `o.ntile_a_sum_n_4_desc`, `o.ntile_a_sum_n_4` and `o.ntile_a_sum_n_4_b_desc`, and each is the same whether
  derived from the written formula or from its bound value

#### Scenario: Formatting-insensitive derivation

- **WHEN** the same expression is written with different spacing (`sum(mart.logo_churn)/sum(mart.logo_bop)`)
- **THEN** it derives the identical result key

#### Scenario: Long formulas hash-fold

- **WHEN** an unaliased expression's composed name exceeds 48 characters
- **THEN** the key folds once to the `<head>_<hash8>_<tail>` form deterministically

#### Scenario: References with no common anchor

- **WHEN** an unaliased metric `sum(orders.amount) / count(customers.*)` is queried
- **THEN** its result key is `orders_amount_sum_customers_count`, with no dataset prefix

### Requirement: Derived keys are dialect-uniform and emitted aliases dialect-valid

The derived key of an unnamed formula measure SHALL be identical on every
supported dialect, and generated SQL for every supported dialect SHALL project
such a measure under an alias that is valid for that dialect after the
dialect's emission rewrites.

#### Scenario: BigQuery accepts the alias

- **WHEN** SQL is generated for BigQuery for an unnamed arithmetic or transform measure
- **THEN** every projection alias in the emitted SQL is a valid BigQuery identifier

#### Scenario: One key across all dialects

- **WHEN** the same query with unnamed formula measures is generated for each supported dialect
- **THEN** the derived result keys are identical across all of them

### Requirement: Colliding derived keys fail loudly

Two *different* unnamed formulas in one query node whose derived keys coincide
SHALL raise a clear error naming both formulas and the remedy (set `alias`);
identical formulas SHALL merge into one result column. A saved-metric reference
listed more than once without an alias SHALL merge the same way. Entries merging
into one result column SHALL agree on their resolved label, description and
coerced type (`queries/column-metadata`); otherwise the query SHALL fail with an
error suggesting an alias.

#### Scenario: Different formulas, same derived key

- **WHEN** unnamed measures `sum(a) / sum(b)` and `sum(a) * sum(b)` appear in one query
- **THEN** the query fails with an error naming both formulas and suggesting an alias

#### Scenario: Identical formulas merge

- **WHEN** the same unnamed formula appears twice in one query
- **THEN** the result contains that column once and no error is raised

#### Scenario: A repeated saved metric merges

- **WHEN** a query selects `orders.order_count` twice, or `orders.order_count` beside `{"metric": "orders.order_count", "label": "Orders"}` where "Orders" is the saved metric's label
- **THEN** the result contains `orders.order_count` once, labelled "Orders", and no error is raised

#### Scenario: Identical formulas with conflicting metadata

- **WHEN** the same unnamed formula or saved-metric reference appears twice with a different resolved `label`, `description` or coerced `datatype`
- **THEN** the query fails with an error suggesting an alias (set `alias`)

### Requirement: Raw-formula references resolve to the derived column

A `filters` or `order` entry referencing an unnamed formula measure by its raw
formula text SHALL resolve to that measure's result column.

#### Scenario: Order by raw formula text

- **WHEN** a query has the unnamed measure `sum(logo_churn) / sum(logo_bop)` and orders by `sum(logo_churn) / sum(logo_bop)`
- **THEN** the query succeeds and orders by that measure's values

### Requirement: Measures may be named after transforms
A metric's name or alias SHALL NOT be rejected for equalling a transform name (`cumsum`, `change`,
`change_pct`, `time_shift`, `lag`, `lead`, `consecutive_periods`, `rank`,
`percent_rank`, `dense_rank`, `ntile`) or `first` / `last` — for query metrics, refinement metrics, query-extension
metrics and saved metrics. A transform name SHALL act as a transform, and `first` / `last` as an aggregation, only in call position;
as a bare name it SHALL resolve like any other alias, and a qualified saved metric so named like any other
saved metric, and the entry's result key SHALL be its alias. Importers SHALL import such metrics like any
other. Custom aggregation names keep their transform-name reservation.

#### Scenario: Query measure named change
- **WHEN** a monthly query on `orders` measures `{"metric": "change(sum(orders.amount))", "alias": "change"}`
- **THEN** the result key is `change`, and its rows and SQL equal those of the same query aliasing the metric `chg` with `chg` replaced by `change`

#### Scenario: The name is referenceable
- **WHEN** that query also filters `change > 0`, orders by `change`, or an outer stage reads its column `change`
- **THEN** each reference resolves to the metric

#### Scenario: Saved measure named rank
- **WHEN** a dataset `orders` declares a metric `rank` with expression `count(*)` and a query measures `orders.rank * 2` and `rank(sum(orders.amount), direction='desc')`
- **THEN** the first reads the saved metric and the second is the rank transform

#### Scenario: Importers keep transform-named measures
- **WHEN** a dbt, Cube or OSI project defines a measure named `rank`
- **THEN** the imported dataset carries that metric

### Requirement: Aliased and aggregate-rooted metrics key by alias or anchor

An aliased metric SHALL be keyed by its bare alias. An unaliased metric that is a plain (possibly parametric, star, expression-source, filtered, or cross-dataset) aggregate reference SHALL be keyed by its anchor and route as written, followed by the aggregate's derived name (`amount_sum`, `_count` for `*`, `amount_sum_filter_status_paid` for a filtered one). An unaliased saved-metric reference SHALL be keyed `<anchor>.<route>.<metric>`. The SQL projection alias SHALL follow the key. None of these keys SHALL depend on the query's population.

#### Scenario: Explicit name wins
- **WHEN** a metric is `{"metric": "sum(mart.logo_churn) / sum(mart.logo_bop)", "alias": "churn_ratio"}`
- **THEN** its result key is `churn_ratio`

#### Scenario: Plain aggregate references key by their anchor
- **WHEN** unaliased metrics `sum(orders.revenue)` and `count(orders.*)` are queried with population `orders` and again with population `customers`
- **THEN** both queries key them `orders.revenue_sum` and `orders._count`

#### Scenario: Filtered aggregate keys by its anchor
- **WHEN** unaliased metrics `sum(orders.revenue) FILTER (WHERE orders.status = 'paid')` and `count(orders.*) FILTER (WHERE orders.status = 'paid')` are queried
- **THEN** their result keys are `orders.revenue_sum_filter_status_paid` and `orders._count_filter_status_paid`

#### Scenario: Saved metric reference keys by its anchor
- **WHEN** a dataset saves a metric `aov` and a query references it unaliased as `<dataset>.aov`
- **THEN** its result key is `<dataset>.aov`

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

### Requirement: Derived names fold once, at the end

A derived name SHALL be composed in full. Each name SLayer emits — a result key's part after its anchor prefix, a
computed dimension's or stage field's name, a SQL alias — SHALL be folded once, when it exceeds 48 characters, to
`<first 28 characters>_<8 hex digits of the SHA-256 of the full name>_<last 8 characters>`, each run of `_` at a
join collapsed to one; no part of a name SHALL
ever be folded inside it. Two entries whose composed names differ SHALL never share an emitted name: when their
emitted names coincide the query SHALL fail as for colliding derived keys. SQL identifiers SHALL still be fitted to
the dialect's byte limit afterwards (`queries/identifier-fitting`).

#### Scenario: Long name folds once

- **WHEN** an unnamed measure `sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))` is
  queried beside the dimension `sum(orders.amount, partition_by=orders.status)`
- **THEN** its result key is `orders.` followed by `amount_sum_partition_by_amount_sum_partition_by_status` folded to
  `amount_sum_partition_by_amou_<hash8>_y_status`, and the dimension's is `orders.amount_sum_partition_by_status`

#### Scenario: No hash inside a name

- **WHEN** an unnamed measure nests an aggregate whose own name exceeds 48 characters inside a longer formula
- **THEN** its emitted name carries exactly one hash, and the nested aggregate's own column, when projected, carries
  its own fold of its own full name

#### Scenario: Short names never fold

- **WHEN** a derived name has at most 48 characters
- **THEN** it is emitted unchanged

### Requirement: Old derived names resolve as deprecated spellings

A reference written in a name SLayer derived for an unnamed entry before this change — a downstream stage's field,
a bare name in a filter or order item, `partition_by=` or `main_time_dimension` — SHALL keep resolving to that entry
until SLayer 3.0 (`compatibility/removal-tripwire`). A stored query, query-backed dataset or memory SHALL be read
with each such reference within it rewritten to the entry's current name, without warnings. In fresh input (a
query, or a dataset or saved query being saved) a reference SHALL resolve by its current meaning first; only a
reference that resolves to nothing and equals an entry's old name SHALL resolve to that entry, emitting one
`FutureWarning` and one structured response warning per spelling per query or save, naming the current name and
SLayer 3.0, and a saved dataset or query SHALL be stored with the reference rewritten. SLayer SHALL never emit an
old name itself. Old names SHALL be undocumented.

#### Scenario: Downstream stage reads an old name

- **WHEN** fresh input has stage `s1` on `orders` with the unnamed measure `sum(orders.amount - 1) * 2` and a later
  stage reads `s1.sum_amount_1_2`
- **THEN** the reference reads `s1.amount_1_sum_2`, by executed values, and the response warns naming
  `amount_1_sum_2` and SLayer 3.0

#### Scenario: Stored content is migrated silently

- **WHEN** a saved query stored before this change reads an earlier stage's unnamed column by its old name
- **THEN** it loads and runs without warnings, reading the column by its current name

#### Scenario: A current name wins over an old name

- **WHEN** fresh input names a stage column whose current name equals another column's old name
- **THEN** it reads the column whose current name it is, with no warning

#### Scenario: Saving rewrites an old name

- **WHEN** a saved query whose filter reads an unnamed measure by its old name is saved
- **THEN** it is stored with the current name, and the save warns once

### Requirement: A field never blocks an aggregate named after it

An aggregate entry SHALL run whatever fields its datasets have, including a field named like the aggregate's derived name (`amount_sum`, `_count`). This SHALL hold whether the entry is aliased, unaliased or a saved-metric reference, under any population or none, and whether the aggregate is over the population or across a relationship. It SHALL also hold when the aggregate is a hidden dependency of a filter, an order key or a transform, or is read by a later stage. An aliased entry and a saved-metric reference SHALL declare no name for their formula: the entry declares only its alias or its result key (`queries/references` › A bare name is a metric). So a reference spelled as the formula's derived name SHALL resolve exactly as it would if that entry were absent: a qualified one reads the field of that name, and a bare one beside an aliased entry fails as an unknown reference when no field or entry has that name. Each entry SHALL return the same values as the same query over a dataset without the same-named field.

#### Scenario: Aliased aggregates beside fields of their derived names
- **WHEN** `orders` has the fields `amount_sum` and `_count`, and a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total` and `count(orders.*)` aliased `n`
- **THEN** it returns the rows of the same query over `orders` without those two fields, keyed `total` and `n`

#### Scenario: A saved metric beside a field of its formula's derived name
- **WHEN** `orders` has the field `amount_sum` and the metric `revenue` defined as `sum(amount)`, and a query with `population: "orders"` measures `orders.revenue` and `orders.revenue` aliased `r`
- **THEN** both return the per-group `sum(amount)`, keyed `orders.revenue` and `r`

#### Scenario: An unaliased aggregate beside a field of its derived name
- **WHEN** `orders` has the field `amount_sum`, and a query with `population: "orders"` measures `sum(orders.amount)` unaliased
- **THEN** it returns the sum of `amount` keyed `orders.amount_sum`

#### Scenario: A cross-dataset aggregate beside a field of its derived name
- **WHEN** `customers` has the fields `credit` and `credit_sum`, `orders` reaches `customers` to-one and has the field `amount_sum`, and queries grouped by the customer's region measure `sum(customers.credit)` aliased `c` and `sum(orders.amount)` aliased `t`, once with `population: "orders"` and once with `population: "customers"`
- **THEN** each returns the values of the same query over datasets without `credit_sum` and `amount_sum`

#### Scenario: Hidden and transform dependencies beside fields of their derived names
- **WHEN** `orders` has the field `amount_sum`, and queries with `population: "orders"` order by `sum(orders.amount)` while measuring only `count(orders.*)` aliased `n`, filter `sum(orders.amount) > 15` beside `sum(orders.amount)` aliased `total`, and, by month, measure `sum(orders.amount)` aliased `total` with `cumsum(total)` aliased `running`
- **THEN** each returns the rows of the same query over `orders` without `amount_sum`

#### Scenario: A later stage reads an aliased aggregate beside a same-named field
- **WHEN** `orders` has the field `amount_sum`, a stage `s1` with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total`, and the next stage measures `sum(s1.total)` aliased `grand`
- **THEN** `grand` is the sum of every order's `amount`

#### Scenario: The derived name of an aliased aggregate reads the field
- **WHEN** `orders` has the field `amount_sum` defined as `amount * 100`, and a query with `population: "orders"` grouped by `orders.status` measures `sum(orders.amount)` aliased `total` and filters `orders.amount_sum > 1500`
- **THEN** the filter keeps each order whose own `amount_sum` exceeds 1500, so each `total` sums only those orders' `amount`

#### Scenario: The derived name of an aliased aggregate is no name of the query
- **WHEN** `orders` has no field `amount_sum`, and a query with `population: "orders"` measures `sum(orders.amount)` aliased `total` and filters `amount_sum > 15`, or orders by `amount_sum`
- **THEN** it fails as an unknown reference naming `amount_sum`

### Requirement: Declared names enter a derived name as written
Inside a derived name, a declared name (a dataset, relationship, field or metric) and a query alias SHALL be carried exactly as written: never sanitised, never guarded for a leading digit, and never altered by the collapsing of `_` runs. This SHALL take precedence over the sanitising that › One namer derives every name, at every depth applies to an expression's text, which SHALL keep applying to operators, literals and function names. A derived name SHALL be composed in full, folded once when it exceeds 48 characters (› Derived names fold once, at the end), and only then spelled as a reference segment: bare when the result is a regular identifier, else double-quoted with a double quote inside it written twice. Derived names over regular names SHALL equal their names before this change. Two entries whose composed names differ SHALL never share an emitted name.

#### Scenario: An aggregate over a non-regular field
- **WHEN** unaliased metrics `sum("My Orders"."Order Total")` and `sum("My Orders"."Order_Total")` are queried
- **THEN** their result keys are `"My Orders"."Order Total_sum"` and `"My Orders".Order_Total_sum`, and no error is raised

#### Scenario: A leading digit is not guarded
- **WHEN** an unaliased metric `max(orders."1st")` is queried
- **THEN** its result key is `orders."1st_max"`

#### Scenario: A formula over non-regular names
- **WHEN** an unaliased metric `sum(o."Net Amt") / sum(o."x.y")` is queried
- **THEN** its result key is `o."Net Amt_sum_x.y_sum"`

#### Scenario: A name with a quote inside
- **WHEN** an unaliased metric `count(orders."say ""hi""")` is queried
- **THEN** its result key is `orders."say ""hi""_count"`

#### Scenario: Literals keep their sanitising
- **WHEN** an unaliased metric `time_shift(sum(mart."MRR EoP"), -1, 'year')` is queried
- **THEN** its result key is `mart."time_shift_MRR EoP_sum_1_year"`

#### Scenario: A long name folds before it is quoted
- **WHEN** an unaliased metric over the field `Größe in cm` composes a name longer than 48 characters
- **THEN** its key's derived segment is the 28-character head, the 8 hex digits and the 8-character tail of the composed name, double-quoted as one segment, and carries exactly one hash

#### Scenario: Regular derived names are unchanged
- **WHEN** an unaliased metric `sum(mart.logo_churn) / sum(mart.logo_bop)` is queried
- **THEN** its result key is `mart.logo_churn_sum_logo_bop_sum`
