# importers/osi-export Specification

## Purpose
Exports one datasource's SLayer models as an Ossie (OSI) semantic-model document: everything Ossie defines with SLayer's meaning goes out as Ossie, everything SLayer-only travels in a `SLAYER` custom extension, and anything else is reported, never silently dropped.

## Requirements

### Requirement: Export writes one current-spec document per datasource
`slayer export-osi --datasource X` and the Python export API SHALL write the datasource's semantic model — every model of `X`, its datasource model included (and, on a backend without the semantic-model hooks, every standalone dataset) — as one flat current-spec Ossie document (`version: 0.3.0.dev0`) that validates against the pinned upstream Ossie schema, or, with `layout: split`, as that document split ("A split export writes a model folder"). Every dataset SHALL export by one rule: each Ossie-defined key of its stored entity exactly as stored, and, wherever the dataset's `SLAYER` entry changes what its core means (row filters, a query-backed or `sql`-structured source, SLayer-only fields and metrics), the rules below in place of the stored core for that content; a dataset with no stored entity (a backend without the semantic-model hooks) SHALL export by the rules below. When `X` holds exactly one model, none of whose entities carry such `SLAYER` content, no `--datasets` subset is given and extensions are not omitted, the output SHALL be that model as stored: its stored text unchanged when it is one flat document, and its resolved document when it references dataset documents (converted to JSON only when the output file is JSON). With `--no-extensions`, the output for such a document SHALL be that text with only its `SLAYER` entries removed, every other line kept. Otherwise the document SHALL hold every dataset, relationship and model-scoped metric of `X`; the document's `name` and `description` SHALL come from the datasource, except that when `X` holds exactly one model the document's `name`, `description`, `ai_context` and other vendors' non-portable extensions SHALL be that model's own; and each source model's `name`, `description`, `ai_context`, non-portable extensions and the names of its datasets SHALL be carried in a document-level `SLAYER` entry, so that importing the export into an empty datasource restores each source model. Datasets SHALL be ordered by name, and fields, metrics and relationships in a deterministic order, so that exporting unchanged content twice produces identical documents. Export SHALL NOT access the database directly; any metadata it needs SHALL be read through the query engine.

#### Scenario: Exported document validates
- **WHEN** a datasource with table-backed, sql-mode and query-backed models, joins and measures is exported
- **THEN** the document declares `version: 0.3.0.dev0` and validates against the pinned Ossie schema

#### Scenario: Deterministic output
- **WHEN** the same unchanged models are exported twice
- **THEN** the two documents are byte-identical

#### Scenario: No direct database access for table and sql-mode models
- **WHEN** a datasource holding only table-backed and sql-mode models is exported through an engine whose database client fails on every call
- **THEN** the export succeeds

#### Scenario: Imported source columns round trip
- **WHEN** a document whose dataset-scoped metrics read `source.quantity` and `source.amount` is imported, exported, validated, re-imported and exported again
- **THEN** both exports are byte-identical to the original document, and both metrics return the same values as before

#### Scenario: A single-document datasource exports verbatim
- **WHEN** a datasource holds only the document `sales`, whose text carries comments, and is exported to YAML
- **THEN** the output equals the stored text of `sales`

#### Scenario: No extensions strips only SLAYER entries
- **WHEN** a datasource holds only the document `sales`, one of whose datasets carries a `SLAYER` entry holding its `hidden` flag and a `DBT` entry, and is exported with `--no-extensions`
- **THEN** the output equals the stored text without the `SLAYER` entry, and the `DBT` entry and every other line are kept

#### Scenario: Two documents and a standalone dataset merge
- **WHEN** a datasource holds documents `sales` and `support` and the dataset `stores` of its datasource model with a relationship into `sales`'s dataset `orders`, and is exported and imported into an empty datasource
- **THEN** the export is one valid document holding all three models' datasets and the relationship, and the re-import restores the documents `sales` and `support` and the dataset `stores` in the datasource model

#### Scenario: A SLayer row filter exports as a filtered source
- **WHEN** dataset `orders` of the document `sales` carries the `SLAYER` row filter `status <> 'test'`, and the datasource is exported with and without extensions
- **THEN** in both exports the `source` of `orders` is a query returning exactly the rows of its table where the filter holds

#### Scenario: Stored Ossie keys export as stored
- **WHEN** a dataset of the datasource model declares a two-field `unique_keys` entry, a `Date` field with `is_time: false`, and a field whose expression carries a `DUCKDB` entry, and its DuckDB datasource is exported
- **THEN** the exported dataset carries the same `unique_keys` entry, `is_time: false` and the same expression with every dialect entry

### Requirement: Model subset

With `--datasets`, only the named models SHALL be exported. A relationship, metric, or SLayer-only entity that needs a model outside the subset SHALL be reported with a workaround naming the model to add.

#### Scenario: Join to an excluded model
- **WHEN** `orders` joins `customers` and the export runs with `--datasets orders`
- **THEN** the document holds dataset `orders` and no relationship to `customers`, and the report names the join and suggests adding `customers` to `--datasets`

### Requirement: Dataset sources

A table-backed model SHALL export with its physical table as `source`. A sql-mode model SHALL export with its SQL as a query `source`. A model with row `filters` that read only its own columns SHALL export with a query `source` selecting all of its source's rows where every filter holds. A query-backed model SHALL export with its generated SQL, under its default variable values, as a query `source`. A model with a row filter that reads a joined model SHALL NOT be exported and SHALL be reported, with the workaround of expressing the restriction in the model's SQL or in query filters. Query `source` SQL SHALL be in the datasource's dialect.

#### Scenario: Filtered table model
- **WHEN** model `active_orders` has `sql_table: orders` and filters `deleted_at IS NULL` and `status <> 'test'`
- **THEN** its dataset `source` is a query returning exactly the rows of `orders` for which both filters hold

#### Scenario: Query-backed model
- **WHEN** model `monthly_revenue` is backed by a saved query with a `{region}` variable defaulting to `US`
- **THEN** its dataset `source` is the query's generated SQL with `region` bound to `US`

#### Scenario: Filter on a joined model
- **WHEN** model `b2b_orders` has the filter `customers.segment = 'b2b'`
- **THEN** no dataset `b2b_orders` is exported and the report names the model, the filter, and the workaround

### Requirement: Fields

Every field whose definition reads only its own dataset SHALL export as a field named by the field's name. Its expression SHALL read the dataset source's physical columns, with each path to another field of the same dataset replaced by that field's definition, on the syntax of the form it appears in. A field with a `filter` SHALL export with the expression `CASE WHEN <filter> THEN <value> END`, so that it is masked in every position, and every filter SHALL be applied exactly once however many definitions are replaced into one another. A field's display label, its Ossie `label`, its `description`, its `extended_metadata` properties and its imported Ossie `ai_context` SHALL export as the field's `display_name`, `label`, `description`, `extended_metadata` and `ai_context`; text that the importer appended to a description from `ai_context` SHALL NOT be exported a second time.

#### Scenario: Renamed column
- **WHEN** field `total_amount` has `expression: o_totalprice`
- **THEN** exported field `total_amount` has the expression `o_totalprice`

#### Scenario: Derived column over another derived column
- **WHEN** `net` is `orders.gross - discount` and `gross` is `price * quantity`
- **THEN** field `net`'s expression reads only `price`, `quantity` and `discount`

#### Scenario: Filtered column
- **WHEN** field `completed_amount` has `expression: amount` and `filter: status = 'completed'`, over rows (completed, 10), (open, 5), (completed, 7)
- **THEN** exported field `completed_amount` evaluates to 10, NULL and 7 on those rows

#### Scenario: Imported description is stable
- **WHEN** a document with a field carrying `description` and `ai_context` instructions is imported and then exported
- **THEN** the exported field's `description` equals the original `description`

### Requirement: Field datatypes and time role

A field's `datatype` SHALL be `String` for TEXT, `Integer` for INT, `Float` for DOUBLE (`Decimal` when the column records an exact-numeric database type), `Boolean` for BOOLEAN, `Date` for DATE, and `DateTime` or `DateTimeTz` for TIMESTAMP according to the recorded database type; it SHALL be omitted for UNKNOWN. An imported Ossie datatype recorded on the column SHALL be used when it is consistent with the column's type. `dimension.is_time` SHALL be written only where Ossie's default from `datatype` differs from the column's time role: `false` for a temporal column recorded as not a time dimension, `true` for a non-temporal column recorded as one.

#### Scenario: Exact decimal
- **WHEN** a DOUBLE column records the database type `DECIMAL(18,2)`
- **THEN** its field's `datatype` is `Decimal`

#### Scenario: Temporal opt-out survives
- **WHEN** an imported field declared `datatype: DateTime` and `dimension: {is_time: false}` is exported
- **THEN** the exported field carries `dimension: {is_time: false}`

#### Scenario: Integer year keeps its role
- **WHEN** an imported field declared `datatype: Integer` and `dimension: {is_time: true}` is exported
- **THEN** the exported field carries `dimension: {is_time: true}`

### Requirement: Keys

A model's primary-key columns SHALL export as `primary_key`, and its single-column unique columns and imported unique-key sets as `unique_keys`, deduplicated. Every key member SHALL be an exported field that is a plain, unfiltered column; a key set naming anything else SHALL be omitted and reported individually.

#### Scenario: Key on a filtered column
- **WHEN** a unique-key set names a column that has a `filter`
- **THEN** that set is not exported and the report names it

### Requirement: Relationships

Each join SHALL export as one relationship in its declared direction, keyed by field names: `from` its model, `to` its target, with `cardinality: OneToMany` for a one-to-many join, `cardinality: OneToOne` for a one-to-one join, and no `cardinality` key for a many-to-one join. Each join SHALL export as its own relationship, also when another join relates the same datasets on the same keys, so that the document holds one relationship per edge native traversal sees. A join whose cardinality is undetermined SHALL export only when the declared keys prove one: many-to-one when only the target side's keys are its primary key or a unique key, one-to-many when only the source side's keys are, one-to-one when both are. It SHALL otherwise be reported with the workaround of setting the join's cardinality. Many-to-many joins SHALL be reported. A join that exports with its cardinality SHALL NOT be reported as lossy for that cardinality. A relationship's `name` SHALL be the join's name, else a generated name; generated names SHALL be unique in the document.

#### Scenario: Many-to-one join
- **WHEN** `orders` joins `customers` many-to-one on `[customer_id, id]`
- **THEN** the document has a relationship `from: orders`, `to: customers`, `from_columns: [customer_id]`, `to_columns: [id]` and no `cardinality` key

#### Scenario: One-to-many join
- **WHEN** `customers` joins `orders` one-to-many on `[id, customer_id]` and `orders` declares no join to `customers`
- **THEN** the document has a relationship `from: customers`, `to: orders`, `from_columns: [id]`, `to_columns: [customer_id]`, `cardinality: OneToMany`

#### Scenario: One-to-one join
- **WHEN** `orders` joins `invoices` one-to-one on `[id, order_id]`
- **THEN** the document has a relationship `from: orders`, `to: invoices`, `cardinality: OneToOne`, and the report holds no entry about its cardinality

#### Scenario: A named mirror exports as a second relationship
- **WHEN** `orders` joins `customers` many-to-one on `[customer_id, id]` and `customers` declares the join `placed_orders` to `orders` one-to-many on `[id, customer_id]`
- **THEN** the document has two relationships on those keys: one `from: orders`, `to: customers`, and `placed_orders` `from: customers`, `to: orders` with `cardinality: OneToMany`

#### Scenario: Undetermined cardinality proven by keys
- **WHEN** a join with no cardinality targets `customers` on `customers.id`, its primary key, and its source keys are no key of its model
- **THEN** it exports as a relationship to `customers` with no `cardinality` key

#### Scenario: Undetermined cardinality not provable
- **WHEN** a join with no cardinality keys on columns that are a primary or unique key on neither side
- **THEN** no relationship is exported for it and the report suggests setting its cardinality

### Requirement: Metrics

A measure SHALL export as an Ossie metric when every aggregate in it reads exactly one model and, for a measure reading several models, each of them is reachable from the measure's model by exactly one join route. Each aggregate SHALL be evaluated over the rows of the one model it reads, which is Ossie's component semantics. A measure whose aggregates all read one model SHALL export as a dataset-scoped metric on that model's dataset, with unqualified field names, and its references to other measures SHALL be expanded; any other exportable measure SHALL export as a model-scoped metric with `dataset.field` references, and its references to measures SHALL be written as `AGG(dataset.metric)` of the referenced measure's exported dataset metric. A stored model-scoped metric SHALL export as a top-level metric unchanged; one that Ossie does not define (it refers to another model-scoped metric) SHALL travel only in the `SLAYER` extension. Metric expressions SHALL be standard portable SQL (`OSSIE_SQL_2026` in `sql`); `sum_distinct` SHALL be written `SUM(DISTINCT …)` and `percentile_disc` `PERCENTILE_DISC(p) WITHIN GROUP (ORDER BY …)`; an approximate distinct count and an approximate percentile, which have no portable value, and a DISTINCT average, which Ossie does not define, SHALL be written only as a datasource-dialect entry, and so SHALL a measure containing a bucket of a datasource granularity, under "Time buckets in metrics export as standard SQL". A datasource-dialect entry SHALL be written only when it binds as a SLayer expression and calls no function SLayer registers on its own database connections; otherwise the measure SHALL be SLayer-only and reported as such. Generated metric names SHALL be unique in their scope. An identifier that would be ambiguous under case-insensitive matching SHALL be double-quoted.

#### Scenario: Dataset-scoped metric
- **WHEN** `orders` has the measure `revenue: sum(amount)`
- **THEN** dataset `orders` has the metric `revenue` with `sql: SUM(amount)`

#### Scenario: Measure over another model
- **WHEN** `orders` has the measure `customer_discount: sum(customers.discount)` and `orders` joins `customers` many-to-one
- **THEN** dataset `customers` has a metric with `sql: SUM(discount)`, and querying the re-imported measure on `orders` returns the sum over all customers, including customers with no orders

#### Scenario: Cross-model ratio
- **WHEN** `orders` has the measure `aov_per_customer: sum(amount) / count_distinct(customers.id)`
- **THEN** the document has a model-scoped metric `SUM(orders.amount) / COUNT(DISTINCT customers.id)`

#### Scenario: Measure reference expanded
- **WHEN** `orders` has measures `revenue: sum(amount)`, `n: count(*)` and `aov: revenue / n`
- **THEN** metric `aov` has `sql: SUM(amount) / COUNT(*)`

#### Scenario: Model-scoped reference to a dataset metric uses AGG
- **WHEN** `orders` has measures `revenue: sum(amount)` and `revenue_per_customer: revenue / count_distinct(customers.id)`
- **THEN** the document has a model-scoped metric `AGG(orders.revenue) / COUNT(DISTINCT customers.id)`

#### Scenario: Percentile on SQLite
- **WHEN** a SQLite datasource's model has the measure `p90: percentile(amount, 0.9)`
- **THEN** the metric's `sql` is `PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY amount)`

#### Scenario: DISTINCT sum and discrete percentile are portable
- **WHEN** a model has the measures `q: sum_distinct(qty)` and `p25: percentile_disc(amount, 0.25)`
- **THEN** metric `q` has `sql: SUM(DISTINCT qty)` and metric `p25` has `sql: PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY amount)`, and both re-import with their original values on DuckDB and SQLite

#### Scenario: DISTINCT average and approximate percentile are dialect entries
- **WHEN** a DuckDB datasource's model has the measures `a: avg_distinct(qty)` and `m: percentile_approx(amount, 0.5)`
- **THEN** neither metric has portable `sql`, each has a datasource-dialect entry, and both re-import

#### Scenario: Boolean sum
- **WHEN** a measure is `sum(is_paid)` over a BOOLEAN column
- **THEN** the metric counts the true values on every supported database

### Requirement: SLayer-only content travels in a SLAYER extension

Unless extensions are disabled, every exported entity SHALL carry exactly one `nonportable_extensions` entry with `vendor_name: SLAYER`, whose `data` is a versioned payload object holding only what Ossie has no place for: a join's type, name, cardinality and declaring models; a measure's formula, model, name, type and metadata; a column's format, granularity, allowed aggregations, metadata, and its type and value/filter split; a model's hidden flag, access tags, default time dimension, metadata, custom aggregations, source structure (table or SQL plus row filters, or saved queries plus variables), and its SLayer-only columns and measures. SLayer-only columns are those reading joined models. SLayer-only measures are those not exportable as metrics: transforms, ranked `first`/`last`, windowed or partitioned aggregates, aggregates reading several models, and measures whose route to a model is ambiguous. Each payload SHALL carry a fingerprint of the Ossie content it was exported with. Non-portable extensions of other vendors recorded on an imported entity or document, including on models stored before SLayer recorded them as objects, SHALL be re-emitted under `nonportable_extensions` with their `data` object unchanged, whether or not extensions are disabled, after validation against the schema's extension shape; one whose `data` is not a JSON-representable object SHALL be reported and omitted. No exported document SHALL carry the key `custom_extensions`.

#### Scenario: Transform measure
- **WHEN** `orders` has the measure `revenue_growth: change_pct(revenue)`
- **THEN** no metric `revenue_growth` is exported, `orders`' extension carries it, and the report lists it as SLayer-only

#### Scenario: Cross-model operand
- **WHEN** `orders` has the measure `discounted: sum(amount * customers.rate)`
- **THEN** no metric `discounted` is exported and `orders`' extension carries it

#### Scenario: Column reading a joined model
- **WHEN** `orders` has the column `segment` with `sql: customers.segment`
- **THEN** dataset `orders` has no field `segment`, and its extension carries the column

#### Scenario: Foreign extension preserved
- **WHEN** an imported field carried a non-portable extension `{vendor_name: ACME, data: {k: 1}}`
- **THEN** the exported field carries that extension with `data` unchanged, next to its `SLAYER` extension, and the document validates against the vendored schema

#### Scenario: Document-level foreign extension
- **WHEN** the exported models were imported from a document whose root carried `{vendor_name: DBT, data: {project_name: shop}}`, and the export runs with and without extensions
- **THEN** both exported documents carry that entry at their root and validate against the vendored schema

#### Scenario: Model stored before the shape change
- **WHEN** a model stored by SLayer 1.8 records a field's foreign extension as `{vendor_name: ACME, data: '{"k": 1}'}` and another as `{vendor_name: ACME, data: 'not json'}`
- **THEN** the exported field carries the first with `data: {k: 1}`, omits the second, and the report names the second as malformed

### Requirement: Exporting without extensions

With extensions disabled, no `SLAYER` extension SHALL be written. Every entity that exists only in an extension SHALL be reported as not exported, and every exported entity whose SLayer meaning a plain Ossie reader cannot restore (for example a one-to-one or one-to-many join, an inner join, or a measure exported away from its model) SHALL be reported as lossy. A model with access tags SHALL NOT be exported and SHALL be reported, because re-importing it without its tags would make it public.

#### Scenario: Access-tagged model without extensions
- **WHEN** model `payroll` has access tags and the export runs with `--no-extensions`
- **THEN** no dataset `payroll` is exported and the report names it

#### Scenario: Inner join without extensions
- **WHEN** an inner join is exported with `--no-extensions`
- **THEN** its relationship is exported and the report lists the join as lossy

### Requirement: Export report

The export SHALL return and print a report in which every entry names its entity, its reason and a workaround, with severity `dropped` for an entity not exported and `info` for an entity carried only in the extension (category `extension_only`) or exported lossily (category `lossy`). Datasource connection details, memories and sampled values SHALL NOT be exported and SHALL NOT be reported.

#### Scenario: Complete report
- **WHEN** a datasource with one many-to-many join and one transform measure is exported
- **THEN** the report holds exactly a `dropped` entry for the join and an `info`/`extension_only` entry for the measure, each with a workaround

### Requirement: Round trip
Importing an exported document with `import-osi` into an empty datasource SHALL yield datasets, relationships and model-scoped metrics on which every exported and extension-carried field and metric returns the same results as the original, grouped and ungrouped, on DuckDB and SQLite; restored metric expressions SHALL be identical to the originals, and stored documents SHALL be restored with their original text.

#### Scenario: Worked example round trip
- **WHEN** `docs/examples/13_osi_import/shop.osi.yaml` is imported, exported and imported again
- **THEN** every field and metric returns the same results after the second import as after the first, and the stored text is unchanged

#### Scenario: Formula restored
- **WHEN** a model with measure `aov: revenue / n` is exported and re-imported
- **THEN** the re-imported metric's expression is `revenue / n`

### Requirement: YAML export quotes strings other loaders would retype

A YAML export SHALL quote every string scalar that a YAML 1.1 or a YAML 1.2 core-schema loader would read as anything other than that string (a number in any sign, case, exponent, octal or hex spelling, a boolean, null, a date or timestamp, infinity or NaN), wherever it occurs in the document, so that every such loader reads back the same strings.

#### Scenario: Retypable strings round-trip
- **WHEN** a column's metadata recorded in its `SLAYER` payload holds the strings `1e3`, `1E3`, `+1e3`, `-1.5E+3`, `0o17`, `0x1F`, `.Inf`, `NULL`, `yes`, `010` and `2024-01-01`, and the export is written as YAML
- **THEN** a YAML 1.1 loader and a YAML 1.2 core-schema loader both read each value back as the same string

### Requirement: Instant comparisons export as standard SQL

A comparison of a temporal value with an instant — a date-time literal or a date-only literal, which is the instant at its midnight — SHALL export inside a metric as a standard-SQL comparison with the same operator and literal, so the metric is not dropped as SLayer-only on that account. A comparison with a period literal other than a date-only one, a single-string `in` / `not in`, or a relative token SHALL remain SLayer-only. Querying the re-imported metric SHALL return the value of the original measure.

#### Scenario: Date-only bound in a filtered measure

- **WHEN** `ev` has the measure `early: count(*) FILTER (WHERE ts <= '2024-04-10')` over rows at `2024-03-05 08:00` and `2024-04-10 09:30`
- **THEN** dataset `ev` has the metric `early` whose `sql` compares `ts <= '2024-04-10'`, and the re-imported measure returns 1, as the original does

#### Scenario: Date-time bound

- **WHEN** a measure is `count(*) FILTER (WHERE ts > '2024-04-10 09:00:00')`
- **THEN** it exports as a metric with that comparison

#### Scenario: Period and relative comparisons stay SLayer-only

- **WHEN** measures are `count(*) FILTER (WHERE ts in '2024-04-10')`, `count(*) FILTER (WHERE ts = '2025-Q1')` and `count(*) FILTER (WHERE ts >= 'last month')`, exported without extensions
- **THEN** none is exported as a metric, and each is reported as SLayer-only

### Requirement: Each expression form exports as itself

A field's portable `sql` SHALL export as the field's `sql`, and each `nonportable_dialects` entry SHALL export as a `nonportable_dialects` entry with its text; an entry tagged with the datasource's own dialect, or a field's `sql` not yet converted, SHALL export under the Ossie token for the datasource's type. Every supported datasource type SHALL map to exactly one Ossie dialect token, which the importer reads as that datasource's own dialect. Datasource-dialect text SHALL never be exported as portable `sql`. When a field's definition has another field's definition replaced into it, the result SHALL be portable `sql` only when every replaced part is portable, and otherwise the entry for the datasource's dialect.

#### Scenario: Portable expression
- **WHEN** a DuckDB field is `expression: "price * quantity"`
- **THEN** its exported field has `sql: price * quantity` and no `nonportable_dialects`

#### Scenario: Dialect-only expression
- **WHEN** a Postgres field is `{nonportable_dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`
- **THEN** its exported field has no `sql` and one `nonportable_dialects` entry `POSTGRES` holding `amount / qty`

#### Scenario: A portable field over a dialect field
- **WHEN** a Postgres field `ratio` is `expression: "orders.part * 2"` and `part` is `{nonportable_dialects: [{dialect: POSTGRES, expression: "amount / qty"}]}`
- **THEN** exported `ratio` has no `sql` and one `POSTGRES` entry reading `(amount / qty) * 2`

#### Scenario: Export and re-import keep values
- **WHEN** a dataset with a derived, a filtered, a quoted and a dialect-only field is exported and imported again into the same DuckDB datasource
- **THEN** every field returns the same values as before

### Requirement: Time buckets in metrics export as standard SQL

A time bucket inside a measure SHALL export in the metric's `sql` as `DATE_TRUNC('<UNIT>', CAST(<expr> AS TIMESTAMP))` for every built-in unit other than `week_sunday`, wrapped in `CAST(… AS DATE)` when the bucket is a DATE (a day-or-coarser bucket of a DATE expression), so that the exported value has the bucket's type on every engine. A `week_sunday` bucket SHALL export as the Monday week of the following day, one day back, written with `DATE_TRUNC('WEEK', …)` and `DATEADD(DAY, …)`. A `date_add` inside a measure SHALL export as `DATEADD(<PART>, <count>, <expr>)`. No exported metric `sql` SHALL contain an `INTERVAL` literal. A measure containing a bucket of a datasource granularity SHALL export only as a datasource-dialect entry holding the datasource's own rendering of the measure, under the dialect-entry rule of "Metrics". Querying the re-imported measure, with or without extensions, SHALL return the original measure's value, grouped and ungrouped.

#### Scenario: Month bucket of a timestamp
- **WHEN** `orders` has the measure `months: count_distinct(date_trunc('month', ordered_at))` over a TIMESTAMP `ordered_at`
- **THEN** metric `months` has `sql: COUNT(DISTINCT DATE_TRUNC('MONTH', CAST(ordered_at AS TIMESTAMP)))`, and the measure re-imported without extensions returns the original value on DuckDB and SQLite

#### Scenario: Day-or-coarser bucket of a date
- **WHEN** `orders` has the measure `last_month: max(date_trunc('month', ordered_on))` over a DATE `ordered_on`
- **THEN** metric `last_month` has `sql: MAX(CAST(DATE_TRUNC('MONTH', CAST(ordered_on AS TIMESTAMP)) AS DATE))`

#### Scenario: Every built-in unit
- **WHEN** a measure is `max(date_trunc('<unit>', x))` for each built-in unit other than `week_sunday`, with `x` a TIMESTAMP and with `x` a DATE
- **THEN** each metric's `sql` is the `DATE_TRUNC` form of that unit, cast to DATE exactly when `x` is a DATE and the unit is `day` or coarser

#### Scenario: Bucket under FILTER and inside a scalar call
- **WHEN** `orders` has the measures `january: count(*) FILTER (WHERE date_trunc('month', ordered_at) = '2026-01-01')` and `last_day: max(coalesce(date_trunc('day', ordered_at), ordered_at))`
- **THEN** both export as metrics whose `sql` holds the `DATE_TRUNC` form, and both measures re-imported without extensions return the original values on DuckDB and SQLite

#### Scenario: Bucket in a model-scoped metric
- **WHEN** `orders` joins `customers` many-to-one and has the measure `months_per_customer: count_distinct(date_trunc('month', ordered_at)) / count_distinct(customers.id)`
- **THEN** the document has the model-scoped metric `COUNT(DISTINCT DATE_TRUNC('MONTH', CAST(orders.ordered_at AS TIMESTAMP))) / COUNT(DISTINCT customers.id)`, and the re-imported measure returns the original value

#### Scenario: Exported buckets keep their type
- **WHEN** the exported bucket expressions of a DATE column at `day`, `month` and `hour` are read with the importer's portable reader and evaluated on DuckDB and on Postgres, the Postgres session running with a non-UTC `TimeZone`
- **THEN** the `day` and `month` buckets evaluate to DATE values and the `hour` bucket to a TIMESTAMP value at the date's midnight

#### Scenario: Sunday week
- **WHEN** `orders` has the measure `weeks: count_distinct(date_trunc('week_sunday', ordered_at))`
- **THEN** metric `weeks` has portable `sql` built from `DATE_TRUNC('WEEK', …)` and `DATEADD(DAY, …)` with no `INTERVAL`, and the measure re-imported without extensions returns the original value on DuckDB and SQLite

#### Scenario: Date addition
- **WHEN** `orders` has the measure `next_day: max(date_add(ordered_at, 1, 'day'))`
- **THEN** metric `next_day` has `sql` calling `DATEADD(DAY, 1, …)` with no `INTERVAL`, and the measure re-imported without extensions returns the original value on DuckDB and SQLite

#### Scenario: Extraction keeps exporting as DATE_PART
- **WHEN** `orders` has the measure `month_numbers: count_distinct(month(ordered_at))`
- **THEN** metric `month_numbers` has `sql: COUNT(DISTINCT CAST(DATE_PART(MONTH, ordered_at) AS INT))`, and the measure re-imported without extensions returns the original value on DuckDB and SQLite

#### Scenario: Custom granularity on DuckDB
- **WHEN** a DuckDB datasource defines the granularity `fiscal_year` (`base: month`, `multiple: 12`, `origin: 2024-04-01`) and `orders` has the measure `fiscal_years: count_distinct(date_trunc('fiscal_year', ordered_on))`
- **THEN** no metric `fiscal_years` is exported (DuckDB's rendering does not bind as a SLayer expression), `orders`' extension carries the measure, the report lists it as SLayer-only, and the measure re-imported with extensions returns the original value

#### Scenario: Custom granularity on SQLite
- **WHEN** a SQLite datasource defines the granularity `fiscal_year` and `orders` has the measure `fiscal_years: count_distinct(date_trunc('fiscal_year', ordered_on))`
- **THEN** no metric `fiscal_years` is exported, `orders`' extension carries the measure, and the report lists it as SLayer-only

### Requirement: Exported portable SQL is valid OSSIE_SQL_2026
Every portable `sql` the exporter emits, for fields, dataset-scoped metrics and model-scoped metrics, SHALL pass the native validity check: `INTERVAL` arithmetic SHALL be exported as `DATEADD(<unit>, <n>, <expr>)`, a subtraction as a negative `<n>`, a chain as nested calls. The exported value SHALL equal the original's. A stored document SHALL still export with its original text.

#### Scenario: An INTERVAL field exports as DATEADD
- **WHEN** a standalone DuckDB dataset stored before this change has the field `due` with expression `order_date + INTERVAL '7 days'` and is exported
- **THEN** the exported field has `sql: DATEADD(day, 7, order_date)`, the exported document passes upstream's validator, and re-importing it gives `due` the same values

### Requirement: Ontologies and mappings export as stored
`slayer export-osi --ontology NAME` SHALL write the stored ontology `NAME`, and `slayer export-osi --mapping NAME --datasource DS` the mapping `NAME` of `DS`, each as its stored text (converted to JSON only when the output file is JSON); the Python export API SHALL offer the same. An ontology stored from a document with embedded `ontology_mappings` SHALL export without them, its mappings exporting as standalone mapping documents. `--ontology` SHALL NOT be combined with `--datasource` or `--datasets`, and `--mapping` SHALL require `--datasource`. An unknown name SHALL be an error naming it.

#### Scenario: Ontology export is byte-identical
- **WHEN** `flights.ontology.yaml` is imported and exported with `--ontology Flights` to YAML
- **THEN** the output is byte-identical to the file

#### Scenario: Upgraded embedded mapping exports standalone
- **WHEN** `flights.yaml` is imported into datasource `flights` and exported with `--mapping flights_mapping --datasource flights`
- **THEN** the output is a mapping document that validates against the vendored `mapping.json`, with `ontology_ref.name: Flights` and `semantic_model_ref.name: Flights semantic model`

#### Scenario: Unknown ontology
- **WHEN** `export-osi --ontology Nope` runs
- **THEN** it fails naming `Nope`

### Requirement: Window functions export as written

A field whose portable `sql` holds a window function SHALL export under "Each expression form exports as itself". A measure whose expression is a window function over aggregates (`queries/window-functions`) SHALL export as a metric under "Metrics", its window written as `OSSIE_SQL_2026`. A windowed measure holding a SLayer-only operand — a transform, a ranked `first` / `last`, an aggregate with `partition_by=` or `window=` — and a field or measure whose exported text would hold a window function directly inside another SHALL travel only in the `SLAYER` extension and be reported as SLayer-only. An exported window SHALL be valid for upstream's expression validator.

#### Scenario: A windowed measure exports as a metric
- **WHEN** `orders` has the measure `revenue_rank: RANK() OVER (ORDER BY SUM(amount) DESC)` and the portable field `rn: ROW_NUMBER() OVER (PARTITION BY region ORDER BY ordered_at)`
- **THEN** dataset `orders` has the metric `revenue_rank` with `sql: RANK() OVER (ORDER BY SUM(amount) DESC)` and the field `rn` with that `sql`, and re-importing the document returns the same values for both

#### Scenario: A SLayer-only operand keeps the measure in the extension
- **WHEN** `orders` has the measure `r30: RANK() OVER (ORDER BY sum(amount, window='30d') DESC)`
- **THEN** no metric `r30` is exported, `orders`' extension carries it, and the report lists it as SLayer-only

#### Scenario: A window inside a window stays in the extension
- **WHEN** `orders` has the portable fields `rn: ROW_NUMBER() OVER (ORDER BY id)` and `top: MAX(orders.rn) OVER ()`
- **THEN** field `rn` is exported with its `sql`, field `top` is carried only in the extension, and the document validates against upstream's validator

### Requirement: Relationship names stay unique in a merged export
When two stored models of the exported datasource hold relationships of the same name, the merged document SHALL name the first, in the document's relationship order, as stored, and each later one `<name>_<n>` with the lowest `n` from 2 that no relationship of the document holds, and SHALL report each renaming. With extensions enabled, the document-level `SLAYER` entry SHALL record each renamed relationship's stored name in its model's boundary, and importing the export SHALL restore that name.

#### Scenario: Two models hold a relationship of the same name
- **WHEN** documents `sales` and `support` each hold a relationship named `link`, and the datasource is exported and imported into an empty datasource
- **THEN** the export is one valid document holding the relationships `link` and `link_2`, its report names the renaming, and the re-import restores a relationship named `link` in each of `sales` and `support`

### Requirement: A split export writes a model folder
`slayer export-osi --datasource X --layout split --out DIR` and the Python export API with `layout="split"` SHALL write the document "Export writes one current-spec document per datasource" defines as Ossie's multi-file models split it: into `DIR`, one split model document holding every model-level property of that document and, in `datasets`, one reference per dataset in the document's order and no inline dataset, plus one dataset document per dataset holding the document's `version` and that dataset. File names SHALL follow `models/stored-format` › Stored file names are derived from names and recorded in the reference, each reference's `iri` naming its file. Resolving the folder SHALL give a document equal to the flat export of the same content. The model document SHALL pass Ossie's split-model schema and each dataset document its dataset-document schema. An existing file of a name the export would write SHALL make the export fail with a typed error naming the file, writing nothing. `layout` SHALL default to `flat`, whose output is unchanged. A split export SHALL be YAML.

#### Scenario: A datasource exports split
- **WHEN** a datasource holding the datasets `orders` and `customers` and a relationship between them is exported with `--layout split` into an empty folder
- **THEN** the folder holds one model document whose `datasets` are references to two dataset documents, the relationship is in the model document, and resolving the folder equals the flat export

#### Scenario: Split export, import and export round-trip
- **WHEN** that folder is imported into an empty datasource and exported again with `--layout split` into another empty folder
- **THEN** both folders hold the same files with the same texts

#### Scenario: An existing file is never overwritten
- **WHEN** the target folder already holds a file named like one of the dataset documents
- **THEN** the export fails with a typed error naming that file, and no file in the folder changes

### Requirement: Display names and extended metadata export in core
Every exported field and metric SHALL carry its display label as `display_name` and its `extended_metadata` properties as Ossie defines them (`models/extended-metadata`), and no `SLAYER` entry SHALL hold a field's `hidden` flag or an exported metric's display label.

#### Scenario: A hidden field and a labelled metric export in core
- **WHEN** a dataset created through the dataset tools has field `ssn` with `hidden: true` and metric `revenue` with label `Revenue` and `desired_direction: higher_is_better`, and is exported
- **THEN** field `ssn` carries `extended_metadata: {hidden: true}`, metric `revenue` carries `display_name: Revenue` and `extended_metadata: {desired_direction: higher_is_better}`, and neither's `SLAYER` entry holds them

### Requirement: ARRAY_AGG exports as an ANSI_SQL entry

A field or metric whose expression holds `ARRAY_AGG` SHALL export with no portable `sql`, since `OSSIE_SQL_2026` does not define it, and with one `nonportable_dialects` entry tagged `ANSI_SQL` holding its expression as standard SQL. That standard-SQL text SHALL be written as for portable `sql` in every other respect. It SHALL never be a datasource-dialect entry, whose database may give `ARRAY_AGG` another meaning (Snowflake's drops NULL inputs). An expression that holds `ARRAY_AGG` and also needs a datasource-dialect entry SHALL be SLayer-only and reported as such. `collect` SHALL keep exporting only through the `SLAYER` extension.

#### Scenario: Dataset and model-scoped metrics
- **WHEN** a Snowflake datasource's model has the measures `statuses: ARRAY_AGG(DISTINCT status ORDER BY status)` and `per_region: ARRAY_AGG(status) FILTER (WHERE amount > 10)`
- **THEN** neither exported metric has `sql`, each has exactly one `ANSI_SQL` entry holding that text in standard SQL, and none has a `SNOWFLAKE` entry

#### Scenario: Round trip keeps SQL's meaning
- **WHEN** a DuckDB model with the measure `statuses: ARRAY_AGG(DISTINCT status)` is exported and imported again into the same datasource
- **THEN** `statuses` returns a list holding `'open'`, `'paid'` and one NULL over the statuses `paid`, `paid`, NULL and `open`, as before the export

#### Scenario: collect stays extension-only
- **WHEN** a model with the measure `c: collect(status)` is exported without extensions
- **THEN** `c` is left out and reported as SLayer-only, as before this change

### Requirement: Conditioned relationships and range keys export only in the SLAYER extension

A relationship with a condition SHALL NOT export as an Ossie relationship; it SHALL travel in the `SLAYER` extension
and be reported, naming the relationship and the condition. A dataset's range keys SHALL travel in the dataset's
`SLAYER` entry and SHALL NOT be reported. With extensions disabled, both SHALL be omitted, and each conditioned
relationship and each range key SHALL be reported.

#### Scenario: Export with extensions

- **WHEN** a datasource holding `orders.tier_at_sale` (a condition) and `tier_history` (a range key) is exported
- **THEN** the document has no relationship from `orders` to `tier_history`, the `SLAYER` entries hold the
  relationship and the range key, the report names `tier_at_sale`, and importing the export into an empty datasource
  restores both

#### Scenario: Export without extensions

- **WHEN** the same datasource is exported with `--no-extensions`
- **THEN** the document holds neither, and the report names the relationship and the range key

### Requirement: A composite dataset exports with its definition in the extension

A composite dataset (`models/composite-datasets`) SHALL export as a document stores it (`models/composite-datasets`
› A composite is stored as written): its core `source` its name and its `composite` definition in its `SLAYER` entry;
the export report SHALL list it once as held in the extension, with no line for each of its own fields. Exported
without extensions it SHALL be an SQL-backed dataset whose `source` returns every row of the composite, with one typed
field per field of the composite (key parts, shared relationships, own fields and flattened fields) and the
composite's primary key; the report SHALL say its members, bindings and exposure were not exported. A composite with
no field of its own SHALL be left out of an export without extensions, and the report SHALL say so. Imported back
with extensions, it SHALL load as the composite it was.

#### Scenario: A key composite with extensions
- **WHEN** the composite shop is exported and imported into a fresh store
- **THEN** the report lists `customer` once as held in the extension, `customer` loads as a `key` composite over
  `profiles`, `acquisition` and `delivery`, and `count(customer.*)` returns 5

#### Scenario: Without extensions
- **WHEN** the same export runs with extensions disabled
- **THEN** `customer` is exported as an SQL-backed dataset with fields `id`, `plan`, `channel` and `zone`, the report
  names what was left out, and the document validates against the vendored schema

#### Scenario: Every row without extensions
- **WHEN** the composite shop is exported without extensions and each exported `source` is run
- **THEN** `customer`'s returns 5 rows and `sales`'s 8

#### Scenario: Flattened fields without extensions
- **WHEN** a `base` composite over `orders` that flattens `customers` is exported without extensions
- **THEN** its fields are `id`, `name`, `tier` and `region_id`, each typed, and its `source` returns 3 rows

#### Scenario: A composite with no fields of its own
- **WHEN** `order_desk` is exported without extensions
- **THEN** it is left out of the document and the report names it
