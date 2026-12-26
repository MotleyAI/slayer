# importers/dbt-import Specification

## Purpose
dbt-specific translation rules: how declared column `data_type`s and semantic-model measure sources become typed SLayer columns.

## Requirements

### Requirement: Declared data_type maps to SLayer types

A `data_type` declared for a column of the dbt model a semantic model reads (in its `schema.yml` or the manifest) SHALL be the declared type of the SLayer column reading that physical column, whether that column is a dimension, an entity key or a measure source, and whether or not hidden regular models are imported. It SHALL be read in the datasource's dialect when known, and SHALL map as: integer types → `INT`; floating, decimal and numeric types → `DOUBLE`; character types → `TEXT`; boolean → `BOOLEAN`; date → `DATE`; timestamp and datetime types (with or without zone) → `TIMESTAMP`; array types → a list whose element type maps by the same rules (`UNKNOWN` when the element type is not one of these or is itself a list). An unrecognised `data_type` SHALL leave the column to the next step of the typing order, with an informational report entry naming it.

#### Scenario: List data types
- **WHEN** columns declare `data_type: array<string>`, `data_type: text[]` and `data_type: ARRAY<INT64>`, and the datasource is not reachable
- **THEN** the columns are lists with element types `TEXT`, `TEXT` and `INT`

#### Scenario: Scalar data types
- **WHEN** columns declare `data_type: bigint`, `numeric(10,2)`, `varchar(255)`, `boolean`, `date` and `timestamp with time zone`, and the datasource is not reachable
- **THEN** the columns are `INT`, `DOUBLE`, `TEXT`, `BOOLEAN`, `DATE` and `TIMESTAMP`

#### Scenario: Unrecognised data type
- **WHEN** a measure-source column declares `data_type: geography`, its measure is `sum`, and the datasource is not reachable
- **THEN** the column is `DOUBLE` and the report holds an informational entry naming `geography`

### Requirement: The datasource is used whenever it resolves

`slayer import-dbt` SHALL resolve its `--datasource` and use it for column typing whenever it is configured and reachable, independent of `--include-hidden-datasets`.

#### Scenario: Typing without hidden models
- **WHEN** `import-dbt` runs without `--include-hidden-datasets` against a reachable DuckDB datasource whose `orders.tags` is a text list, and a measure counts `tags`
- **THEN** the measure's source column is a list of text

### Requirement: Relations follow dbt's quoting policy

A relation name dbt renders — a semantic model's `model` that has no SQL file, a `ref()` to such a model, a `source()` — and the table a hidden regular model is read from SHALL be read as dbt renders it: each part (database, schema, identifier) quoted when its quoting flag is on, else read with the datasource's identifier folding. The flags SHALL be the dbt adapter's defaults for the datasource dialect — off for Snowflake and Oracle, on for every other dialect. For a model's relation each flag is overridden by the project's `dbt_project.yml` `quoting:` when it sets that flag; for a `source()`, as in dbt, by the source's `quoting:` and then its table's, never by the project's. A flag value that is not a boolean SHALL be reported and ignored. A per-model `config(quoting=…)` SHALL be reported and not applied.

#### Scenario: Postgres default keeps the case
- **WHEN** a Postgres datasource holds `"OrderItems"` with an integer `qty` and the row `(4)` and `orderitems` with a text `qty` and the row `('t')`, and a semantic model's `model` is `ref('OrderItems')` with no SQL file
- **THEN** `qty` is typed `INT` and grouping by it returns `4`

#### Scenario: The project turns identifier quoting off
- **WHEN** the same project's `dbt_project.yml` sets `quoting: {identifier: false}`
- **THEN** `qty` is typed `TEXT` and grouping by it returns `t`

#### Scenario: Snowflake default folds
- **WHEN** on a Snowflake datasource a semantic model's `model` is `ref('OrderItems')` with no SQL file
- **THEN** the SQL SLayer generates reads the table `orderitems`, unquoted

#### Scenario: Snowflake with identifier quoting on
- **WHEN** the same project sets `quoting: {identifier: true}`
- **THEN** the generated SQL reads the table `"OrderItems"`

#### Scenario: Flags apply part by part
- **WHEN** on Postgres the source `raw` declares `quoting: {schema: false}`, `schema: Raw` and a table `orders` with `identifier: Orders`, and a model's SQL reads `{{ source('raw', 'orders') }}`
- **THEN** the model reads the relation `raw."Orders"`

#### Scenario: Project quoting does not reach a source
- **WHEN** on Postgres the project sets `quoting: {identifier: false}` and a model's SQL reads `{{ source('raw', 'orders') }}` declared with `identifier: Orders`
- **THEN** the model reads the relation `raw."Orders"`

#### Scenario: A per-model override is reported
- **WHEN** a regular model's SQL holds `{{ config(quoting={'identifier': false}) }}`
- **THEN** the report holds an entry naming the model and saying the override is not applied, and its relations follow the project policy

#### Scenario: A non-boolean flag is reported
- **WHEN** `dbt_project.yml` sets `quoting: {identifier: "{{ var('q') }}"}`
- **THEN** the report holds an entry naming the flag, and the adapter default applies

### Requirement: source() names the declared relation

`{{ source(g, t) }}` SHALL name the relation the project's `sources:` declares for source `g`, table `t`: the source's `database` when declared, its `schema` (by default the source name `g`) and the table's `identifier` (by default the table name `t`). A `source()` with no declaration SHALL be reported and read as `g.t`. A source declared twice SHALL be reported and its first declaration used.

#### Scenario: Declared schema and identifier
- **WHEN** a source `raw` declares `schema: raw_v2` and a table `orders` with `identifier: orders_tbl`, and a model's SQL reads `{{ source('raw', 'orders') }}`
- **THEN** the model reads the relation `raw_v2.orders_tbl`

#### Scenario: Defaults
- **WHEN** a source `raw` declares only a table `orders`
- **THEN** `{{ source('raw', 'orders') }}` reads the relation `raw.orders`

#### Scenario: Undeclared source
- **WHEN** a model's SQL reads `{{ source('legacy', 'events') }}` and no source `legacy` is declared
- **THEN** the report holds an entry naming `legacy.events`, and the model reads `legacy.events`

### Requirement: dbt entity keys read physical columns

An entity whose `expr` is a bare column (or which has no `expr`) SHALL key its semantic model's joins and primary key on a physical reader of that column (importers/meaning-preservation › One hidden reader per physical column), whichever dimensions the semantic model declares; when a dimension holds the column's name with a different definition, the dimension SHALL keep its name and definition, the key SHALL be a hidden field reading the physical column, and no report SHALL be raised.

#### Scenario: A target key named by a derived dimension
- **WHEN** semantic model `customers` has primary entity `id` and declares dimension `id` with `expr: LOWER(id)`, and `orders` has foreign entity `customer` joining it
- **THEN** `orders` imports with a relationship to `customers` keyed on a hidden field `id_raw` that reads the physical `id` and carries the primary key, `customers.id` keeps `LOWER(id)` and is not the primary key, and no warning is raised

#### Scenario: A source key named by a derived dimension
- **WHEN** semantic model `orders` has foreign entity `customer` with `expr: customer_id` and declares dimension `customer_id` with `expr: UPPER(customer_id)`
- **THEN** the relationship is keyed on a hidden field reading the physical `customer_id`, and grouping orders by `customers.name` returns each customer's order count

### Requirement: dbt percentile flags import with their meaning
A dbt `percentile` measure, and a metric whose aggregation is a percentile, SHALL import with its `agg_params`: no flag
as `percentile(x, p=…)`, `use_discrete_percentile` as `percentile_disc(x, p=…)`, `use_approximate_percentile` as
`percentile_approx(x, p=…)`, and both flags as `percentile_disc(x, p=…)` — the exact discrete value being within any
approximation of it. A percentile with no `percentile` value SHALL still be dropped with a report.

#### Scenario: Discrete percentile measure
- **WHEN** a dbt measure is `agg: percentile` with `agg_params: {percentile: 0.9, use_discrete_percentile: true}` over `amount`
- **THEN** it imports as `percentile_disc(amount, p=0.9)`

#### Scenario: Approximate percentile measure
- **WHEN** a dbt measure is `agg: percentile` with `agg_params: {percentile: 0.9, use_approximate_percentile: true}` over `amount`
- **THEN** it imports as `percentile_approx(amount, p=0.9)`

#### Scenario: Both flags
- **WHEN** a dbt measure, and a metric over a filtered percentile, set both `use_discrete_percentile` and `use_approximate_percentile` with `percentile: 0.5`
- **THEN** each imports as `percentile_disc` with `p=0.5`, with no drop reported

#### Scenario: Missing percentile value
- **WHEN** a dbt measure is `agg: percentile` with `agg_params: {use_discrete_percentile: true}`
- **THEN** it is dropped with a report naming the measure

### Requirement: dbt validity windows import as range keys and interval relationships

A semantic model with a `natural` entity and two time dimensions carrying `validity_params` (`is_start`, `is_end`)
SHALL import with a range key: `key` the natural entity's field, `start` and `end` the two dimensions, the end
exclusive, not contiguous. Each `foreign` entity of another semantic model that names the natural entity SHALL import
as a relationship to it on the entity's key with the condition that the referring model's aggregation time dimension
is at or after the start and, where the end is not NULL, before it. A referring model with no aggregation time
dimension, or whose measures use different ones, SHALL import without that relationship, with a report naming the
model, the entity and the reason. A model with `validity_params` and no natural entity SHALL import its dimensions and
no range key, with a report.

#### Scenario: A validity window and a referring model

- **WHEN** `tier_history` has natural entity `customer` (`expr: customer_id`) and dimensions `valid_from`
  (`is_start`) and `valid_to` (`is_end`), and `orders` has foreign entity `customer` and
  `defaults.agg_time_dimension: order_date`
- **THEN** `tier_history` imports with the range key `{key: [customer_id], start: valid_from, end: valid_to}`,
  `orders` imports with a many-to-one relationship to it whose condition tests `order_date` against that range, and
  grouping `orders`' revenue by the tier counts each order under the tier valid at its order date, an order after the
  last version's start with a NULL end included

#### Scenario: No aggregation time dimension

- **WHEN** `orders` declares no `agg_time_dimension` on its defaults or its measures
- **THEN** `orders` imports with no relationship to `tier_history`, and the report names `orders`, `customer` and the
  missing aggregation time dimension

#### Scenario: Measures with different aggregation time dimensions

- **WHEN** `orders` has measures aggregating on `order_date` and on `shipped_date`
- **THEN** `orders` imports with no relationship to `tier_history`, and the report names both dimensions

#### Scenario: Validity dimensions without a natural entity

- **WHEN** a semantic model has both validity dimensions and no natural entity
- **THEN** it imports with both dimensions and no range key, and the report says the window was not imported
