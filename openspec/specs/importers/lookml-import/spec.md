# importers/lookml-import Specification

## Purpose
Importing a Looker LookML project from files on disk: how the project is resolved, what each view and explore becomes
in SLayer, which constructs import in an adapted form, and what the import report says about the rest. Every rule of
`importers/meaning-preservation` binds this importer too.

Scenarios use the **looker shop**, a DuckDB datasource `shop`:

- `orders(id, customer_id, status, amount, created_at)`: `(10, 1, paid, 100, 2025-01-05 10:00)`,
  `(11, 1, open, 50, 2025-02-10 09:00)`, `(12, 2, paid, 70, 2025-02-11 12:00)`, `(13, NULL, paid, 5, 2025-03-01 08:00)`.
- `customers(id, name, tier, region_id)`: `(1, Ann, gold, 1)`, `(2, Bob, silver, 2)`, `(3, Cy, gold, 1)`.
- `regions(id, name)`: `(1, North)`, `(2, South)`.
- `order_items(id, order_id, sku, qty, shipping)`, `shipping` repeating its order's shipping cost on every item:
  `(100, 10, a, 1, 8)`, `(101, 10, b, 2, 8)`, `(102, 11, a, 1, 4)`, `(103, 12, c, 3, 6)`.

and the **shop project**, one model `shop` with `connection: shop`:

- view `orders` over `orders`: dimensions `id` (primary key), `customer_id`, `status`, `amount`; dimension group
  `created` (`type: time`, `sql: ${TABLE}.created_at`, timeframes `raw`, `date`, `month`, `day_of_week`); measures
  `count` (`type: count`) and `total_amount` (`type: sum`, `sql: ${amount}`).
- view `customers` over `customers`: dimensions `id` (primary key), `name`, `tier`, `region_id`; measure `count`.
- view `regions` over `regions`: dimensions `id` (primary key), `name`.
- view `order_items` over `order_items`: dimensions `id` (primary key), `order_id`, `sku`, `qty`, `shipping`.
- explore `orders`: `join: customers` (`type: left_outer`, `relationship: many_to_one`,
  `sql_on: ${orders.customer_id} = ${customers.id}`) and `join: regions` (`relationship: many_to_one`,
  `sql_on: ${customers.region_id} = ${regions.id}`).

Every query through an explore names that explore as its `population`.

## Requirements

### Requirement: A LookML project imports from files

`slayer import-lookml <project> --datasource <name>` SHALL read every `.lkml` file under `<project>`, write the
datasets it converts to the storage `--storage` names, and write the import report to `--report`, by default
`lookml_import_report.json` beside the storage. It SHALL read no Looker instance and no network. A construct it cannot
convert SHALL never stop the import: the rest SHALL import, and the report SHALL name it. A project whose models
declare one `connection` SHALL import under `--datasource`. A project whose models declare several SHALL need one
`--connection <looker connection>=<datasource>` for each; a model whose connection is not mapped SHALL be skipped with
a report entry naming the model and the connection.

#### Scenario: The shop project
- **WHEN** the shop project is imported with `--datasource shop`
- **THEN** the datasets `orders_view`, `customers_view`, `regions_view` and `order_items_view` and the composite
  dataset `orders` are stored under `shop`, and `lookml_import_report.json` is written

#### Scenario: A file that does not parse
- **WHEN** the project also holds a file `broken.view.lkml` whose text is not LookML
- **THEN** the shop datasets import as before and the report names `broken.view.lkml`

#### Scenario: Two connections, one mapped
- **WHEN** a second model declares `connection: warehouse` and the import runs with `--connection shop=shop` only
- **THEN** the first model imports and the report names the second model and `warehouse` as not mapped

### Requirement: The project is resolved as Looker resolves it

Before any conversion the importer SHALL resolve, in this order: `constant` values of the manifest into every
`@{name}`; each model's `include` statements (globs, paths relative to the file, paths from the project root, and
`//<project>/…` paths into another project); refinements (`+view`, `+explore`) onto their object, in the order the
model includes them; `extends` of views and explores, the extending object winning; then `${…}` references. A view or
explore with `extension: required` SHALL contribute to what extends it and SHALL NOT import itself. Another project
named by `local_dependency` or `remote_dependency` SHALL be read from `--project-path <name>=<dir>`, else from the
directory of that name beside the project; nothing SHALL be fetched. A model that needs a project not found SHALL be
skipped with a report entry naming the project.

#### Scenario: A constant in a table name
- **WHEN** the manifest declares `constant: schema { value: "main" }` and view `orders` reads `@{schema}.orders`
- **THEN** `orders_view` reads the table `main.orders`

#### Scenario: A view the model does not include
- **WHEN** the model includes `/views/*.view` and a view file sits outside `views/`
- **THEN** that view does not import

#### Scenario: A refinement
- **WHEN** a file the model includes declares `view: +orders { measure: max_amount { type: max sql: ${amount} ;; } }`
- **THEN** `orders_view` has the metric `max_amount`, which returns 100

#### Scenario: Two refinements of one field
- **WHEN** two included files each refine the label of `orders.status`
- **THEN** the label of the file included later is the field's label

#### Scenario: An extended base that cannot be used itself
- **WHEN** view `base_orders` declares `extension: required` and view `orders` declares `extends: [base_orders]`
- **THEN** `orders_view` has the fields of both and no dataset `base_orders_view` exists

#### Scenario: A view from another project
- **WHEN** the model includes `//common/views/regions.view` and the import runs with `--project-path common=<dir>`
- **THEN** `regions_view` imports from that directory

#### Scenario: A project that is not found
- **WHEN** the same model is imported with no `common` directory given or present
- **THEN** the model is skipped and the report names `common`

### Requirement: A view imports as a hidden dataset

Each view SHALL import as a dataset named `<view>_view` with `hidden` set. A view with `sql_table_name` SHALL read
that table. A view with `derived_table.sql` SHALL read that query, each `${<view>.SQL_TABLE_NAME}` in it replaced by
that view's table, or by its query in parentheses. A view with neither SHALL read the table of its own name. A view's
`label` and `description` SHALL import. `datagroup_trigger`, `persist_for`, `sql_trigger_value`, `materialized_view`
and `aggregate_table` SHALL be reported for information and change nothing.

#### Scenario: A table view
- **WHEN** the shop project is imported
- **THEN** `orders_view` is hidden, reads the table `orders`, and `count(orders_view.*)` returns 4

#### Scenario: A SQL derived table
- **WHEN** view `paid_orders` declares `derived_table: { sql: SELECT id, amount FROM orders WHERE status = 'paid' ;; }`
  with dimensions `id` and `amount`
- **THEN** `count(paid_orders_view.*)` returns 3

#### Scenario: A derived table reading another view's table
- **WHEN** view `big` declares `derived_table: { sql: SELECT * FROM ${paid_orders.SQL_TABLE_NAME} WHERE amount > 50 ;; }`
- **THEN** `count(big_view.*)` returns 2

#### Scenario: A persisted derived table
- **WHEN** `paid_orders` also declares `persist_for: "24 hours"`
- **THEN** it imports as before and the report holds an informational entry naming `persist_for`

### Requirement: Dimensions import as fields

A dimension SHALL import as a field of its name. Its type SHALL follow `importers/meaning-preservation` (the live
database first), else its `type`: `string` and `zipcode` as `String`, `number` as `Float`, `yesno` as `Boolean`,
`date` as `Date`, `time` and `date_time` as `DateTime`. A dimension without `sql` SHALL read the column of its name.
`primary_key: yes` SHALL make the field the dataset's primary key. `tier` SHALL import as the bucket labels Looker
gives its `tiers` under its `style`. `case` SHALL import as its `when` labels and `else`. `label`, `description`,
`hidden`, `group_label` and `value_format_name` SHALL import as the field's label, description, hidden flag, group
labels and format. `location` and `distance` dimensions SHALL be dropped with a report entry.

#### Scenario: A dimension without sql
- **WHEN** dimension `status` declares no `sql`
- **THEN** grouping `orders_view` by `status` returns `open` and `paid`

#### Scenario: A yesno dimension
- **WHEN** dimension `is_big` is `type: yesno` with `sql: ${amount} >= 70`
- **THEN** it is `Boolean` and is true for orders 10 and 12

#### Scenario: A tier
- **WHEN** dimension `amount_tier` is `type: tier` over `${amount}` with `tiers: [0, 50, 100]` and `style: integer`
- **THEN** orders 13, 11, 12 and 10 read `0 to 49`, `50 to 99`, `50 to 99` and `100 or Above`

#### Scenario: A location
- **WHEN** a dimension is `type: location`
- **THEN** it is dropped, the report names it, and the view's other fields import

### Requirement: A time dimension group imports as one time field

A `dimension_group` of `type: time` SHALL import as one field named after the group, with the time role, reading the
group's `sql`. Its timeframes that truncate (`raw`, `time`, `date`, `week`, `month`, `quarter`, `year`, `hour`,
`minute`, `second`) SHALL not import as fields: a query buckets the one field. Each other declared timeframe
(`day_of_week`, `day_of_week_index`, `day_of_month`, `day_of_year`, `week_of_year`, `month_num`, `month_name`,
`quarter_of_year`, `hour_of_day`, `time_of_day`, the `fiscal_` timeframes) SHALL import as a field named
`<group>_<timeframe>` returning the value Looker documents for it, under the model's `week_start_day` and
`fiscal_month_offset`; one with no such form SHALL be dropped with a report entry. A reference `${<group>_<timeframe>}`
in other LookML SQL SHALL read the value Looker gives that timeframe on the datasource's database. The report SHALL
list, for each group, each declared Looker field name beside the SLayer form that replaces it. `datatype: epoch` and
`datatype: yyyymmdd` SHALL read the stored number as the time it encodes. `convert_tz: no` SHALL import as a field
never converted between time zones where SLayer accepts that on the field, else be reported. A group of
`type: duration` SHALL import one field per declared interval, named `<interval>s_<group>`, returning Looker's value
for it.

#### Scenario: One field, bucketed by the query
- **WHEN** the shop project is imported and `sum` of `orders_view.amount` is queried by month of `orders_view.created`
- **THEN** it returns `(2025-01, 100)`, `(2025-02, 120)`, `(2025-03, 5)`, and `orders_view` has no field
  `created_month` or `created_date`

#### Scenario: An extraction timeframe
- **WHEN** `orders_view` is grouped by `created_day_of_week`
- **THEN** order 10 reads `Sunday`

#### Scenario: A reference to a bucket timeframe
- **WHEN** dimension `is_feb` is `type: yesno` with `sql: ${created_month} = '2025-02'`
- **THEN** it is true for orders 11 and 12 and false for the others

#### Scenario: The name mapping
- **WHEN** the shop project is imported
- **THEN** the report lists `orders.created_month` as `orders_view.created` at `month`, and `orders.created_date` as
  `orders_view.created` at `day`

#### Scenario: A duration group
- **WHEN** a group `age` is `type: duration` with `sql_start: ${TABLE}.created_at`, `sql_end: TIMESTAMP '2025-03-03 08:00'`
  and `intervals: [day]`
- **THEN** the field `days_age` exists and order 13 reads 2

### Requirement: Measures import as metrics

A measure SHALL import as a metric of its name. `count`, `count_distinct`, `sum`, `average`, `min`, `max`, `median`
and `percentile` SHALL import as the SLayer aggregation over the measure's `sql`, a measure reading other measures
only (`type: number`, `string`, `yesno`, `date`) as the expression over those metrics, and raw SQL aggregates in such
a measure by `importers/meaning-preservation`. `list` SHALL import as the distinct values of its `list_field` as a
list, with an informational report entry: Looker returns them as one joined string. `period_over_period` SHALL import as its `based_on` measure shifted by its `period`, as the
difference from it, or as the relative change from it, by its `kind`. A measure whose type has no rule here, whose
`sql` is not readable, or whose references form a cycle SHALL be dropped with a report entry naming it and the reason.

#### Scenario: The plain types
- **WHEN** the shop project is imported
- **THEN** `orders_view.count` returns 4 and `orders_view.total_amount` returns 225

#### Scenario: A measure over measures
- **WHEN** measure `aov` is `type: number` with `sql: ${total_amount} / NULLIF(${count}, 0)`
- **THEN** `orders_view.aov` returns 56.25

#### Scenario: A list
- **WHEN** measure `statuses` is `type: list` with `list_field: status`
- **THEN** it returns the list `open`, `paid`, and the report holds an informational entry naming it

#### Scenario: A cycle
- **WHEN** measures `a` and `b` are `type: number` and each reads the other
- **THEN** both are dropped and the report names the cycle

### Requirement: Distinct measures count each key once

`sum_distinct`, `average_distinct`, `median_distinct` and `percentile_distinct` SHALL aggregate the measure's value
once for each distinct non-NULL value of `sql_distinct_key`, whatever rows the query's joins repeat. A measure whose
key is the view's primary key SHALL be the plain aggregate. One without `sql_distinct_key` on a view without a
primary key SHALL be dropped with a report entry.

#### Scenario: A value repeated on every item
- **WHEN** view `order_items` declares `total_shipping` as `type: sum_distinct` with `sql_distinct_key: ${order_id}`
  and `sql: ${shipping}`
- **THEN** `order_items_view.total_shipping` returns 18, and grouped by `sku` it returns `(a, 12)`, `(b, 8)`, `(c, 6)`

#### Scenario: Keyed on the primary key
- **WHEN** a `sum_distinct` over `${qty}` is keyed on `${id}`
- **THEN** it returns 7

### Requirement: Result-table measures import in their order-free form

`percent_of_total`, `running_total` and `percent_of_previous` SHALL import as metrics, each reported as adapted with
the differences from Looker stated: `percent_of_total` as its measure over that measure's total across every row
passing the query's filters; `running_total` as its measure accumulated along the query's time dimension, within each
group of the other dimensions; `percent_of_previous` as its measure against the previous time bucket present. A query
reading the latter two without a time dimension SHALL fail with the typed error SLayer gives a time-ordered transform.

#### Scenario: A share of the total
- **WHEN** measure `amount_share` is `type: percent_of_total` with `sql: ${total_amount}` and is queried by `status`
- **THEN** it returns `(paid, 100 * 175 / 225)`, `(open, 100 * 50 / 225)`, and the report marks it adapted

#### Scenario: A running total over time
- **WHEN** measure `amount_running` is `type: running_total` with `sql: ${total_amount}` and is queried by month of
  `created`
- **THEN** it returns 100, 220 and 225

#### Scenario: A running total per group
- **WHEN** the same measure is queried by month of `created` and `status`
- **THEN** `paid` reads 100, 170 and 175 and `open` reads 50 in February

#### Scenario: No time dimension
- **WHEN** `amount_running` is queried by `status` alone
- **THEN** the query fails with the typed error naming the missing time dimension

### Requirement: Measure filters import with Looker's filter expressions

A measure's `filters` SHALL restrict the rows it aggregates, by `importers/meaning-preservation` › A filtered helper
never masks its source column. Each filter value SHALL be read as a Looker filter expression for the filtered field's
type: for a number, comparisons, lists, `NOT`, ranges (`[a,b]`, `(a,b)`, `a to b`), `NULL` and `NOT NULL`; for a
string, a value, a list, `-value`, `%` wildcards, `EMPTY`, `NULL` and their negations; for a yesno, `yes` and `no`;
for a date, a day, a month, a year, `before` and `after`, `a to b`, and the relative forms (`today`, `yesterday`,
`N days`, `N days ago`, `last N <units>`, `this <unit>`, `last <unit>`, `N <units> ago for N <units>`). Several
filters on one measure SHALL all hold. A value with no SLayer form of the same meaning SHALL drop the measure with a
report entry naming the value.

#### Scenario: A string value
- **WHEN** measure `paid_amount` is `type: sum` over `${amount}` with `filters: [status: "paid"]`
- **THEN** it returns 175, and `total_amount` still returns 225

#### Scenario: A negated string keeps NULLs
- **WHEN** a `count` measure declares `filters: [status: "-open"]` and a fifth order has a NULL status
- **THEN** it returns 4

#### Scenario: A number comparison and a month
- **WHEN** a `count` measure declares `filters: [amount: ">=50", created_date: "2025-02"]`
- **THEN** it returns 2

#### Scenario: A value with no form
- **WHEN** a measure's filter value is `"FY2025"` on a date field
- **THEN** the measure is dropped and the report names the value

### Requirement: Liquid imports where SLayer has its exact form

`{% parameter <name> %}` of a parameter of `type: number`, `string`, `date` or `yesno` SHALL import as the variable
`{<name>}`, the parameter's `default_value` being the variable's default on the dataset that reads it.
`{% condition <filter> %} <sql> {% endcondition %}` in a view's SQL SHALL import as a predicate that holds for every
row when no value is given and otherwise keeps the rows whose `<sql>` is one of the values given.
`{% date_start <filter> %}` and `{% date_end <filter> %}` SHALL import as the variables `{<filter>_start}` and
`{<filter>_end}`. `{{ _user_attributes['<name>'] }}` in a value position SHALL import as the required variable
`{<name>}`. A variable SHALL take its parameter's name, prefixed `<view>_` only when two views of the import declare
the same name, the report naming the rename. Any other Liquid in SQL — `{% if %}`, `_in_query`, `_is_selected`,
`_is_filtered`, a `type: unquoted` parameter, Liquid in the position of a table or column name — SHALL drop the field,
measure or view holding it, with a report entry; where it chooses between branches, the entry SHALL name them.

#### Scenario: A parameter in a derived table
- **WHEN** view `floor_orders` declares `parameter: min_amount { type: number default_value: "0" }` and
  `derived_table: { sql: SELECT id, amount FROM orders WHERE amount >= {% parameter min_amount %} ;; }`
- **THEN** `count(floor_orders_view.*)` returns 4, and 2 with the variable `min_amount` set to 60

#### Scenario: A templated filter
- **WHEN** a derived table reads `WHERE {% condition status_pick %} status {% endcondition %}`
- **THEN** it returns 4 rows with no variable, and 1 row with `status_pick` set to `open`

#### Scenario: A selector
- **WHEN** a dimension's `sql` is `{% if pick._parameter_value == 'a' %} ${amount} {% else %} ${id} {% endif %}`
- **THEN** the dimension is dropped and the report names it and the branches `${amount}` and `${id}`

#### Scenario: A table name from a user attribute
- **WHEN** a view's `sql_table_name` is `{{ _user_attributes['schema'] }}.orders`
- **THEN** the view is dropped and the report names it

### Requirement: An explore imports as a composite dataset

Each explore SHALL import as a composite dataset (`models/composite-datasets`) named as the explore, hidden when the
explore is, with the explore's `label` and `description`. Its base member SHALL be the dataset of the view the
explore's `from` names, else its `view_name`, else its own name, under the alias `view_name`, else the explore's name.
Each join SHALL be a member under the join's name, over the dataset of the view its `from` names, else the view of the
join's name; one view joined under two names SHALL be two members. A query SHALL read a view's field through the
explore as `<explore>.<member>.<field>`. Each member SHALL also give each field and metric it exposes a name on the
composite itself, `<member>_<name>`, so the explore lists them as its columns; a member that is to-many from the
composite's rows SHALL give none, its fields and metrics being read through the member only, with an informational
report entry naming the member. An explore whose base view did not import SHALL not import, with a report entry
naming the view.

#### Scenario: The orders explore
- **WHEN** the shop project is imported and `orders.orders.total_amount` is queried by `orders.customers.tier`
- **THEN** it returns `(gold, 150)`, `(silver, 70)`, `(NULL, 5)`

#### Scenario: A second hop
- **WHEN** `orders.orders.total_amount` is queried by `orders.regions.name`
- **THEN** it returns `(North, 150)`, `(South, 70)`, `(NULL, 5)`

#### Scenario: Flat names beside member paths
- **WHEN** the shop project is imported and `orders.orders_total_amount` is queried by `orders.customers_tier`
- **THEN** it returns `(gold, 150)`, `(silver, 70)`, `(NULL, 5)`, and the SQL catalog lists `orders_total_amount`,
  `customers_tier` and `regions_name` among the columns of table `orders`

#### Scenario: A to-many member has no flat names
- **WHEN** explore `orders` also joins `order_items` on `${orders.id} = ${order_items.order_id}` with
  `relationship: one_to_many`
- **THEN** the composite has no name `order_items_sku`, `orders.order_items.sku` reads it, and the report holds an
  informational entry naming `order_items`

#### Scenario: An explore named unlike its view
- **WHEN** explore `sales` declares `from: orders`
- **THEN** the composite `sales` has the base member `sales` over `orders_view`, and `sales.sales.count` returns 4

#### Scenario: One view under two names
- **WHEN** explore `orders` joins `customers` as `buyer` (`from: customers`, on `customer_id`) and as `payer`
  (`from: customers`, on a second key column)
- **THEN** the composite has the members `buyer` and `payer`, both over `customers_view`

#### Scenario: The view stays unjoined
- **WHEN** the shop project is imported and `orders_view` is inspected
- **THEN** it declares no relationship

### Requirement: Joins import with their keys and cardinality

A join whose `sql_on` is one or more equalities `${<a>.<x>} = ${<b>.<y>}` joined by `AND`, `<b>` being the join and
`<a>` one other member, SHALL import as a member joined from `<a>` on those field pairs. `foreign_key: <f>` SHALL
import as `<f>` of the base paired with the joined view's primary key. `relationship` SHALL import as the member's
cardinality, `many_to_one` when absent. `type: left_outer`, or none, SHALL import as a left member. An explore whose
joins are all of this kind SHALL be a `base` composite. A join with `sql_where`, a join whose condition does not read
as a portable predicate, and a join whose view did not import SHALL be dropped together with every join joined from
it, with a report entry naming each; the rest of the explore SHALL import.

#### Scenario: A composite key
- **WHEN** a join's `sql_on` is `${a.k1} = ${b.k1} AND ${a.k2} = ${b.k2}`
- **THEN** the member is joined on both pairs

#### Scenario: A foreign key
- **WHEN** `join: customers` declares `foreign_key: customer_id` and no `sql_on`
- **THEN** the query by `orders.customers.tier` returns the same rows as with the `sql_on` form

#### Scenario: A to-many join keeps each measure's rows
- **WHEN** explore `orders` joins `order_items` on `${orders.id} = ${order_items.order_id}` with
  `relationship: one_to_many`, and `orders.orders.total_amount` is queried with `orders.order_items.sku`
- **THEN** `a` reads 150, `b` reads 100 and `c` reads 70

#### Scenario: A join that does not read
- **WHEN** `join: regions` declares `sql_on: MY_UDF(${customers.region_id}) = ${regions.id}`
- **THEN** the explore imports without `regions`, and the report names the join and its condition

#### Scenario: A join behind a dropped join
- **WHEN** `join: customers` is dropped
- **THEN** `regions`, joined from it, is dropped too, and the report names both

### Requirement: A join Looker applies only when read imports in its query-free form

Looker applies a join only to a query that reads the joined view, unless the explore lists it under `always_join`. A
join under `always_join` SHALL import with its own type. Any other join SHALL import so that the composite's rows do
not depend on the query, reported as adapted with the difference stated: a `type: inner` join as a left member, its
unmatched base rows reading NULL for the joined view; a `type: full_outer` or `type: cross` join, and a join whose
condition is not a conjunction of equalities, as part of a `relation` composite, joined always. An explore holding a
join of the last kind SHALL be a `relation` composite as a whole. Every measure of a view SHALL return, through either
kind of composite, the value Looker returns for it.

#### Scenario: An inner join read by the query
- **WHEN** `join: customers` is `type: inner` and `orders.orders.total_amount` is queried by `orders.customers.tier`
- **THEN** it returns `(gold, 150)`, `(silver, 70)`, `(NULL, 5)`, and the report marks the join adapted

#### Scenario: An inner join not read by the query
- **WHEN** the same explore is queried for `orders.orders.total_amount` alone
- **THEN** it returns 225

#### Scenario: An inner join under always_join
- **WHEN** the explore also declares `always_join: [customers]`
- **THEN** `orders.orders.total_amount` alone returns 220 and the report holds no adapted entry for the join

#### Scenario: A full outer join
- **WHEN** `join: customers` is `type: full_outer`
- **THEN** `orders.customers.count` returns 3, `orders.orders.total_amount` returns 225, and the report marks the join
  adapted

#### Scenario: A range join
- **WHEN** a view `bands(name, lo, hi)` with rows `(small, 0, 60)`, `(large, 60, 1000)` is joined with
  `sql_on: ${orders.amount} >= ${bands.lo} AND ${orders.amount} < ${bands.hi}`
- **THEN** `orders.orders.total_amount` by `orders.bands.name` returns `(small, 55)`, `(large, 170)`

### Requirement: Field restrictions import as what members expose

An explore's `fields:` and each join's `fields:` SHALL decide which fields and metrics each member exposes
(`models/composite-datasets` › Members expose fields and metrics by reference): `ALL_FIELDS*` as everything,
`<view>*` as everything of that view, `<view>.<set>*` as the fields the view's `set` lists (sets inside sets
included), `<view>.<field>` as that field, and each entry prefixed `-` as left out. A join's own `fields:` SHALL
narrow what the explore's allows. With neither, a member SHALL expose everything. An entry naming no field or set
SHALL be reported and ignored.

#### Scenario: A restricted join
- **WHEN** `join: customers` declares `fields: [customers.name]`
- **THEN** `orders.customers.name` reads, and `orders.customers.tier` fails with the composite's boundary error

#### Scenario: A set with an exclusion
- **WHEN** view `customers` declares `set: public { fields: [name, tier] }` and the explore declares
  `fields: [ALL_FIELDS*, -customers.tier]`
- **THEN** `orders.customers.name` reads and `orders.customers.tier` does not

### Requirement: An explore's always-applied filter imports or the explore does not

`sql_always_where` SHALL import as the composite's filters, each `${<view>.<field>}` reading that member's field.
Where the condition is not a portable expression and reads one view only, it SHALL import as a hidden `Boolean` field
on that view's dataset holding the condition, which the composite's filter reads. An explore whose `sql_always_where`
can be carried neither way, and an explore with `sql_always_having`, SHALL not import, with a report entry naming the
condition. `always_filter` and `conditionally_filter` SHALL be reported and not applied. `access_filter` SHALL be
reported as a row-level security rule that was not converted, and the explore SHALL import.

#### Scenario: A portable condition
- **WHEN** explore `orders` declares `sql_always_where: ${orders.status} = 'paid'`
- **THEN** `orders.orders.count` returns 3 and `orders.orders.total_amount` returns 175

#### Scenario: A condition with a parameter
- **WHEN** it declares `sql_always_where: ${orders.amount} >= {% parameter orders.min_amount %}`, the parameter's
  default being 0
- **THEN** `orders.orders.count` returns 4, and 2 with the variable `min_amount` set to 60

#### Scenario: A one-view condition in the database's own SQL
- **WHEN** it declares `sql_always_where: regexp_matches(${orders.status}, '^p')`
- **THEN** `orders.orders.count` returns 3, and `orders_view` has one more hidden field

#### Scenario: A filter on results
- **WHEN** it declares `sql_always_having: ${orders.count} > 1`
- **THEN** the composite `orders` is not stored, the four view datasets are, and the report names the condition

#### Scenario: An access filter
- **WHEN** it declares `access_filter: { field: customers.tier user_attribute: tier }`
- **THEN** the explore imports and the report names the rule as security not converted

### Requirement: A field that reads another view imports on the explore

A dimension or measure whose `sql` reads `${<other view>.<field>}`, and a measure with a filter on another view's
field, SHALL not import on its view's dataset. On each composite holding both views as members it SHALL import as the
composite's own field or metric named `<member>_<field>`, where it reads as a portable expression; elsewhere it SHALL
be dropped with a report entry. A field that reads a member which is to-many from the composite's rows, and any other
own field or metric the composite's save rules refuse for a reason of its own (`models/composite-datasets` › A
composite that every read would fail is refused when saved), SHALL be dropped with a report entry naming the refusal,
and the rest of the explore SHALL import with its member paths and flat names unchanged. A refusal that names a
member SHALL drop that member and every member joined from it, as a join that does not import does. Any other
refusal SHALL leave the explore not imported, with a report entry naming the refusal; no composite SHALL be stored
unresolved.

#### Scenario: A measure filtered on a joined view
- **WHEN** view `orders` declares `gold_amount` as `type: sum` over `${amount}` with `filters: [customers.tier: "gold"]`
- **THEN** `orders_view` has no metric `gold_amount`, and `orders.orders_gold_amount` returns 150

#### Scenario: A dimension over two views
- **WHEN** view `orders` declares `label_line` with `sql: CONCAT(${customers.name}, ' ', ${status})`
- **THEN** `orders.orders_label_line` reads `Ann paid` for order 10

#### Scenario: A dimension reading a to-many view
- **WHEN** explore `orders` joins `order_items` one-to-many and view `orders` declares `first_sku` with
  `sql: ${order_items.sku}`
- **THEN** `first_sku` is dropped, the report names it and `order_items`, and `orders.orders_total_amount` by
  `orders.customers_tier` still returns `(gold, 150)`, `(silver, 70)`, `(NULL, 5)`

#### Scenario: A measure filtered on a to-many view
- **WHEN** view `orders` declares `a_amount` as `type: sum` over `${amount}` with `filters: [order_items.sku: "a"]`
  and the composite's save rules refuse it
- **THEN** `a_amount` is dropped with a report entry naming the refusal, and the explore imports

### Requirement: A native derived table imports as a saved query over its explore

A view with `derived_table.explore_source` SHALL import as a dataset `<view>_view` whose rows are the result of a
query over that explore's composite: each `column` as the field or measure it names, under the column's name;
`filters` as the query's filters, read as Looker filter expressions; each `derived_column` as a further stage where
its `sql` reads as a portable expression. Where the explore joins the derived table's own view, directly or through
other derived tables, the query SHALL read a hidden composite equal to the explore's without that view's member, the
members joined from it, and the explore's own fields and metrics that read any of them; every other member, join type
and filter SHALL be kept, so the derived table reads the rows Looker gives it. Where one of the explore's filters or
`always_join` members depends on that view, Looker's own query for the derived table would need the derived table:
the derived table SHALL be dropped with a report entry naming the dependency, and its join with it. One using
`bind_filters`, `bind_all_filters` or
`expression_custom_filter`, one whose explore did not import, and one whose `derived_column` does not read SHALL be
dropped with a report entry.

#### Scenario: Totals per customer
- **WHEN** view `customer_totals` declares `explore_source: orders` with columns `customer_id` (`orders.customer_id`)
  and `total` (`orders.total_amount`)
- **THEN** `customer_totals_view` returns `(1, 150)`, `(2, 70)`, `(NULL, 5)`

#### Scenario: Joined back into its own explore
- **WHEN** explore `orders` also joins `customer_totals` with `relationship: many_to_one` and
  `sql_on: ${orders.customer_id} = ${customer_totals.customer_id}`, and `orders.orders.count` is queried by
  `orders.customer_totals.total`
- **THEN** it returns `(150, 2)`, `(70, 1)`, `(NULL, 1)`, and `customer_totals_view` returns the same three rows as
  before

#### Scenario: Joined back, with a filter on the explore
- **WHEN** the same explore also declares `sql_always_where: ${orders.status} = 'paid'`
- **THEN** `customer_totals_view` returns `(1, 100)`, `(2, 70)`, `(NULL, 5)`

#### Scenario: Joined back under always_join
- **WHEN** the explore lists `customer_totals` under `always_join`
- **THEN** `customer_totals_view` is not stored, the explore imports without that join, and the report names the
  dependency

#### Scenario: A bound filter
- **WHEN** it also declares `bind_all_filters: yes`
- **THEN** the view is dropped and the report names `bind_all_filters`

### Requirement: Names never collide and re-import is stable

Every name the importer writes — `<view>_view`, an explore's name, `<member>_<field>`, a hidden helper — SHALL be
unique where SLayer requires it. Where two would be equal, the one later in the project's resolved order SHALL take
the first free of `_2`, `_3` and so on, with a report entry naming both. Where a member's flat names would equal a
name the composite already has, that member's prefix SHALL become `<member>_2_`, then `_3_` and so on, reported; its
member paths SHALL not change. Two explores of one name in two models
mapped to one datasource SHALL import as `<model>_<explore>` each, reported. Importing the same project twice SHALL
produce the same datasets.

#### Scenario: An explore named like a view's dataset
- **WHEN** the project declares view `orders` and an explore `orders_view`
- **THEN** both import under distinct names and the report names the pair

#### Scenario: Two members whose flat names meet
- **WHEN** an explore has member `a` exposing field `b_c` and member `a_b` exposing field `c`
- **THEN** the composite has `a_b_c` for the first and `a_b_2_c` for the second, both member paths read, and the
  report names the pair

#### Scenario: Two models, one explore name
- **WHEN** models `shop` and `ops`, both mapped to `shop`, each declare explore `orders`
- **THEN** the composites `shop_orders` and `ops_orders` are stored and the report names them

#### Scenario: Re-import
- **WHEN** the shop project is imported twice
- **THEN** both imports store identical datasets

### Requirement: The report names every construct that did not import as written

The import report SHALL hold one entry for each construct dropped, each construct imported in an adapted form, and
each informational notice, naming the model, the view or explore, the field where there is one, the reason, and the
LookML fragment. An entry SHALL be marked `dropped`, `adapted`, `unconverted` or `info`. An adapted entry SHALL state
how its values can differ from Looker's. The command SHALL print the counts by marking. A construct that imports with
Looker's meaning SHALL have no entry.

#### Scenario: A clean project
- **WHEN** the shop project is imported
- **THEN** the report holds the name-mapping entries of `created` and no `dropped` or `adapted` entry

#### Scenario: One of each
- **WHEN** the project also holds a `location` dimension, a `percent_of_total` measure and a `persist_for`
- **THEN** the report holds one `dropped`, one `adapted` and one `info` entry for them, and the command prints those
  counts

### Requirement: The importer is checked against Looker's numbers

There SHALL be a LookML fixture holding every form `importers/meaning-preservation` › Every importer is checked
against the source's numbers lists, and every adapted form of this capability, whose import, executed on DuckDB,
returns the numbers Looker defines; each refusal SHALL appear in the import report.

#### Scenario: The LookML meaning-preservation fixture
- **WHEN** the fixture is imported and its measures and dimensions are queried on DuckDB
- **THEN** every value equals Looker's expected value and every refused or adapted construct has a report entry
