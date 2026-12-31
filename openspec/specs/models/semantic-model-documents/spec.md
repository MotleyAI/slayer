# models/semantic-model-documents Specification

## Purpose
Stores Ossie semantic-model documents natively, as written, and decomposes each into the native datasets, relationships and model-scoped metrics of its datasource, so that every valid Ossie document is valid SLayer configuration with Ossie's meaning.

## Requirements

### Requirement: A semantic-model document is a stored entity bound to its datasource by location
Storage SHALL persist semantic-model documents per datasource, identified by `(data_source, name)`, in the layout of `models/stored-format`: in YAML storage in `semantic_models/<data_source>/`, and in SQLite storage as document text kept verbatim. The document's datasource SHALL be the one it is stored under; an Ossie document carries no connection. The document's identity SHALL be the `name` its content declares, any non-empty string; its file name SHALL follow `models/stored-format`. A document SHALL be listable, readable as its stored text, replaceable and deletable through storage. The datasource path component SHALL obey the existing datasource path rules.

#### Scenario: A document file binds to its directory's datasource
- **WHEN** `semantic_models/shop/sales.yaml` holds a valid Ossie document named `sales` declaring datasets `orders` and `customers`
- **THEN** the datasource `shop` lists the datasets `orders` and `customers`, and the document `sales` is listed for `shop`

#### Scenario: SQLite stores the text verbatim
- **WHEN** a document whose YAML text carries comments is saved to SQLite storage and read back
- **THEN** the text read back equals the text saved, comments included

#### Scenario: A document name that is not a file name
- **WHEN** a document named `Sales / EMEA` is saved to datasource `shop`
- **THEN** it is listed for `shop` as `Sales / EMEA` and reads back with that name

### Requirement: Only Ossie's current document shape is accepted natively
A stored model document SHALL be an Ossie document of version `0.3.0.dev0`, either flat (`version`, `name`, a non-empty `datasets` of datasets) or a split model document as Ossie's multi-file models define it (`version`, `name`, a non-empty `datasets` whose entries are each a dataset or a reference holding exactly `name` and `iri`), and optionally `description`, `ai_context`, `relationships`, `metrics` and `nonportable_extensions`, with every nested entity in Ossie's shape; a stored dataset document SHALL hold exactly `version` and `dataset`. A key Ossie does not define, at any level, SHALL make the document unloadable with a typed error naming the document and the key; so SHALL an unknown `version`, the legacy `semantic_model` wrapper, and the legacy `custom_extensions` key. A form an earlier SLayer wrote SHALL load as `models/stored-upgrade` › Stored documents in an earlier form SLayer wrote upgrade specifies. The error for an earlier shape SHALL name `slayer import-osi` as the upgrade path. A document whose text repeats a key within one mapping, or holds a scalar its YAML tag cannot construct (such as a malformed timestamp), SHALL be invalid with a typed reason naming the key or the value, whichever SLayer surface reads the text (storage, import, export); a YAML merge key (`<<`) SHALL keep YAML 1.1 precedence (earlier merge sources win, explicit keys beat merged ones) as upstream's loader does. An unloadable document SHALL follow `models/document-isolation`.

#### Scenario: An unknown key refuses the document
- **WHEN** a stored document's dataset carries the key `grain`
- **THEN** loading the datasource reports the document as unloadable, naming `grain`, and none of its datasets are visible

#### Scenario: A legacy wrapper names the upgrade path
- **WHEN** a file in `semantic_models/shop/` holds a `semantic_model:` wrapper
- **THEN** the document is unloadable with an error naming `slayer import-osi`

#### Scenario: A repeated key refuses the document
- **WHEN** a stored document's dataset `orders` declares `source: db.s.orders` and then `source: db.s.other`
- **THEN** the document is unloadable with an error naming the repeated key `source`, and none of its datasets are visible

#### Scenario: A malformed timestamp refuses the document
- **WHEN** a stored document holds the value `!!timestamp not-a-date`
- **THEN** the document is unloadable with a typed error naming the value, and loading the datasource does not crash

#### Scenario: Merge keys keep their precedence
- **WHEN** a document's field mapping is `<<: [*first, *second]` where both anchors set `description`
- **THEN** the field loads with the description from `*first`

#### Scenario: The earlier dialects key still loads
- **WHEN** a stored document's field expression is `{dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}`
- **THEN** the document loads, the field evaluates, and one upgrade warning names the document

#### Scenario: A split model document loads
- **WHEN** `semantic_models/shop/` holds a model document `sales` whose `datasets` are references to `orders.dataset.yaml` and `customers.dataset.yaml`, both valid dataset documents
- **THEN** the datasource `shop` lists the datasets `orders` and `customers` of document `sales`

#### Scenario: A saved text with dataset_refs is refused
- **WHEN** `save_semantic_model_text` is given a text for model `sales` holding `dataset_refs: [{name: orders, iri: orders.dataset.yaml}]`
- **THEN** the save is refused with a typed error naming the unknown key `dataset_refs`, and the stored documents are unchanged

### Requirement: Ossie's version and SLayer's stored version never collide
A document's `version` SHALL be read only as the Ossie specification version. SLayer's versioning of what it stores SHALL be the `version` of each `SLAYER` payload, as `models/stored-format` specifies; a document whose entities carry no `SLAYER` entry SHALL be read as current. Migrations SHALL apply only to `SLAYER` payloads and to the earlier forms `models/stored-upgrade` › Stored documents in an earlier form SLayer wrote upgrade lists. A load SHALL never write the document back.

#### Scenario: A hand-written document needs no SLayer entry
- **WHEN** a document with `version: 0.3.0.dev0` and no `SLAYER` entry is loaded
- **THEN** it loads as current and its file is unchanged afterwards

### Requirement: Loading a document never introspects and never writes
Reading a document from storage SHALL NOT contact the datasource and SHALL NOT write to storage.

#### Scenario: Loading with the database unreachable
- **WHEN** the datasource's database is unreachable and the datasource's datasets are listed
- **THEN** the document's datasets are listed and no connection is attempted

### Requirement: Datasets decompose into native datasets exposing exactly their declared fields
Each Ossie dataset SHALL be visible as a native dataset of the document's datasource, through every operation that reads datasets (get, load, list, inspect, query, search), exposing exactly its declared fields. Its `source` SHALL be read as a table reference or a query as Ossie defines: a string as `models/table-names` reads it, a `{kind: table, identifier: [...]}` object as `models/table-names` › A structured source names its table by its parts; each field's `expression` as the field's expression (`models/field-expressions`); `primary_key` as the dataset's primary key and each `unique_keys` entry, of one field or several, as one of the dataset's unique keys (`models/dataset-keys`); `dimension.is_time` as the field's `dimension`, exactly as written, from which `models/time-role` derives the field's time role; dataset-scoped `metrics` as the dataset's metrics; a field's or metric's `display_name` as its display label, and its `extended_metadata` as `models/extended-metadata` specifies. A field's Ossie `label` (a categorization) SHALL NOT be read as its display label, except as `models/stored-upgrade` › Labels a datasource stored before this release keep displaying specifies. A dataset declaring no fields SHALL load exposing nothing. An entity's `description`, `label`, `display_name`, `extended_metadata`, `ai_context` and non-portable extensions of any vendor SHALL be kept in the document unchanged. Each dataset's, field's, dataset metric's and relationship's `ai_context` SHALL be read as that entity's `ai_context` attribute (`search/agent-context`), and its non-`SLAYER` non-portable extensions as its `nonportable_extensions`; neither SHALL be copied into its metadata. Each field's Ossie `label` SHALL also be read into its metadata (`meta.osi_label`), so `inspect` and search show it; a save SHALL NOT write `meta.osi_label` back.

#### Scenario: A field's ai_context reaches inspect and search
- **WHEN** document field `orders.amount` carries `ai_context` synonyms `revenue` and `gross` and a `SNOWFLAKE` non-portable extension
- **THEN** `inspect` of `orders.amount` shows the synonyms, a search for `gross` finds `orders.amount`, its `nonportable_extensions` hold the `SNOWFLAKE` entry, and saving `orders` unchanged leaves the document text unchanged

#### Scenario: Undeclared source columns stay invisible
- **WHEN** dataset `orders` has source `sales.public.orders` with columns `o_orderkey` and `o_totalprice`, and declares only the field `order_id` with expression `o_orderkey`
- **THEN** `orders` exposes the field `order_id` only, and a query reading `orders.o_totalprice` fails as an unknown field

#### Scenario: A composite primary key marks every member
- **WHEN** a dataset declares `primary_key: [order_id, line_number]`
- **THEN** the dataset's primary key is `[order_id, line_number]` and neither field is a sole identifier

#### Scenario: display_name is the display label; label is a categorization
- **WHEN** a document imported by this release declares field `amount` with `display_name: Sales Amount` and `label: Finance`, and field `qty` with only `label: Inventory`
- **THEN** `amount` displays as `Sales Amount` in inspect and in query result metadata, `qty` has no display label, `inspect` shows `Finance` and `Inventory` as the fields' Ossie labels, and saving the dataset unchanged leaves the document text unchanged

#### Scenario: ai_context is an attribute, not metadata
- **WHEN** a document carries `ai_context` on dataset `orders`, on its field `amount`, on its metric `revenue` and on the relationship `orders_to_customers`, and `orders` is loaded
- **THEN** each of the four reads back with that `ai_context` as its attribute, none of them has `osi_ai_context` in its metadata, and saving `orders` unchanged leaves the document text unchanged

#### Scenario: dimension is read as written
- **WHEN** a document's field `created_at` declares `dimension: {is_time: false}`, its field `order_date` declares no `dimension`, and the dataset is loaded and saved unchanged
- **THEN** `created_at` reads back with `dimension.is_time` false, `order_date` with no `dimension`, and the document text is unchanged

### Requirement: Relationships decompose into named relationships of their declared cardinality
Each top-level relationship SHALL become a relationship on its `from` dataset, named by the relationship's `name`, targeting `to`, keyed by `from_columns` and `to_columns` (names of declared fields), with the cardinality its `cardinality` key declares (`ManyToOne` as `many_to_one`, `OneToMany` as `one_to_many`, `OneToOne` as `one_to_one`), `many_to_one` when the key is absent, and a LEFT join unless its `SLAYER` entry declares another join type. Any other `cardinality` value SHALL make the document invalid, naming the relationship. The declared cardinality SHALL prove the hop to-one as `models/join-cardinality` specifies. Relationships of standalone datasets SHALL keep their own declared cardinality. A relationship SHALL name only datasets of its own document.

#### Scenario: A declared relationship proves determination
- **WHEN** a document relates `orders` to `customers` by `orders_to_customers` on `[customer_id]` → `[id]`, and `customers` declares no primary key
- **THEN** a query of `sum(orders.amount)` by `customers.region` evaluates each order once, as attributable

#### Scenario: A one-to-many relationship loads on its from dataset
- **WHEN** a document declares `customers_to_visits` from `customers` to `visits` on `[customer_id]` → `[customer_id]` with `cardinality: OneToMany`
- **THEN** `customers` reads back with a one-to-many relationship `customers_to_visits` to `visits`, and a query of `count(visits.visit_id)` by `customers.region` evaluates each visit once

#### Scenario: An unknown cardinality refuses the document
- **WHEN** a stored document's relationship declares `cardinality: ManyToMany`
- **THEN** the document is unloadable with an error naming the relationship and the value

### Requirement: SLAYER entries are read on every load
An entity's `SLAYER` entry SHALL be applied on every load. Its content that duplicates Ossie core content SHALL apply only when the payload's fingerprint matches the entity's core content as stored; otherwise the core content SHALL apply alone. A payload that is malformed, of an unknown version, attached to an entity it does not describe, or one of several `SLAYER` entries on one entity SHALL be ignored; so SHALL a payload whose content would make its dataset invalid or names an entity the document does not hold. Each ignored payload SHALL produce a structured load warning naming the entity and the reason, visible on `inspect`, and SHALL affect no other entity. A relationship's `SLAYER` entry declaring a join type SHALL override the LEFT default. It SHALL declare no cardinality: the core `cardinality` key carries it, and the entry's fingerprint SHALL cover that key, so a hand edit of the cardinality makes the entry stale. An entry written by an earlier release SHALL upgrade per `models/stored-upgrade` › Released relationship entries upgrade to the core cardinality. A relationship's `SLAYER` entry SHALL restore exactly one relationship; an entry declaring several SHALL be ignored.

#### Scenario: A hand edit makes its payload stale
- **WHEN** a document dataset metric's core `sql` is edited by hand after its `SLAYER` entry recorded the formula `revenue / n`
- **THEN** the metric evaluates its edited core `sql`, and `inspect` shows a load warning naming the metric

#### Scenario: A relationship keeps its declared cardinality
- **WHEN** `edit_dataset` adds a `one_to_many` relationship from document dataset `customers` to document dataset `orders`
- **THEN** the relationship reads back as `one_to_many`, and the document holds it as `from: customers`, `to: orders`, `cardinality: OneToMany`

#### Scenario: An entry declaring several relationships is ignored
- **WHEN** a document relationship `orders_to_customers`'s `SLAYER` entry declares both `buyer` on `orders` and `placed` on `customers`
- **THEN** it loads as one many-to-one LEFT relationship `orders_to_customers` on `orders`, and `inspect` shows a load warning naming it

#### Scenario: A hand-edited cardinality makes the entry stale
- **WHEN** a trusted document relationship written by this release has `cardinality: OneToOne` added by hand in the stored text
- **THEN** it loads as an untrusted one-to-one relationship from its core content alone, and `inspect` shows a load warning naming it

### Requirement: Top-level metrics decompose into model-scoped metrics
Each top-level metric SHALL become a model-scoped metric of the document's datasource (`queries/model-scoped-metrics`), named by its `name`, with its `expression`, `description`, `datatype` and `ai_context` kept.

#### Scenario: A document metric answers by bare name
- **WHEN** a document declares the top-level metric `revenue_per_customer` with expression `SUM(orders.amount) / COUNT(DISTINCT customers.id)`
- **THEN** a query naming the metric `revenue_per_customer` returns that metric's value

### Requirement: Every construct the 1.x importer converted keeps its meaning natively
Each Ossie construct `slayer import-osi` converted in 1.x SHALL evaluate natively, from the stored expression, with the meaning the 1.x conversion gave it. These constructs are:
- `agg(x) FILTER (WHERE p)` for every supported aggregation (including `COUNT(*)`, `COUNT(DISTINCT x)` and percentiles), as the aggregation over the rows where `p` holds, never removing result groups;
- `STDDEV_SAMP`, `STDDEV_POP`, `VAR_SAMP`, `VAR_POP`, `CORR`, `COVAR_SAMP`, `COVAR_POP` and `APPROX_COUNT_DISTINCT`;
- `ARRAY_CONTAINS(a, v)` and `v = ANY(a)` as `contains(a, v)`, `ARRAY_LENGTH(a)` and `CARDINALITY(a)` as `length(a)`, all with SLayer's NULL conventions;
- non-bare aggregate operands;
- `COUNT(list_field)` counting non-NULL lists;
- date literals compared with temporal fields as instants (a date-only literal at its midnight);
- `source.column` in dataset-scoped metrics.

`ARRAY_AGG` in a document SHALL have SQL's meaning (`aggregations/array-agg`); a document stored before that meaning SHALL keep the reading it had, per `models/stored-upgrade` › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning.

A field or metric expression with no form SLayer can run on the datasource SHALL be translated in memory at load from the first candidate that is not skipped, and SHALL NOT be written back. A field's candidates are tried in this order: top-level `sql`, an `ANSI_SQL` entry, then any readable SQL dialect entry, in document order within each step. A metric's candidates are tried in this order: top-level `sql`, an `ANSI_SQL` entry, the entry for the datasource's own dialect, then any other readable SQL dialect entry, in document order within each step. An `OSSIE_SQL_2026` entry is a dialect entry like any other: it is a candidate of the last step only, read with SLayer's reading of Ossie SQL, and it is never the expression's portable form. A field's candidate SHALL be skipped when it does not parse in its dialect, or when it is read in a dialect other than the datasource's own and calls a function that dialect's reader does not recognise. A metric's candidate, `ANSI_SQL` included, SHALL be skipped when it does not parse in its dialect, or when its translated text does not parse as an expression SLayer reads or calls a function SLayer does not know; whether a metric's candidate is skipped thus never depends on the datasource. An expression with no candidate left SHALL load as an entity SLayer cannot evaluate yet.

A construct the 1.x importer reported as unconverted SHALL load per "Entities SLayer cannot evaluate yet still load".

#### Scenario: A FILTER aggregate keeps every group
- **WHEN** a dataset metric `paid` has expression `SUM(amount) FILTER (WHERE status = 'paid')` and a query groups it by `orders.region` where one region has no paid orders
- **THEN** that region's row is present with NULL for `orders.paid`

#### Scenario: An array function maps to the list library
- **WHEN** a field `tag_count` has expression `CARDINALITY(tags)`
- **THEN** it returns the count of non-NULL elements of `tags`, and NULL for a NULL list

#### Scenario: A metric written only as a dialect entry runs
- **WHEN** a document's model-scoped metric `gross_revenue` has only the entry `{dialect: ANSI_SQL, expression: SUM(orders.total_amount)}`
- **THEN** a query naming `gross_revenue` returns the sum of `orders.total_amount`, and the document's text is unchanged

#### Scenario: An OSSIE_SQL_2026 entry runs as a readable dialect entry
- **WHEN** a stored document's field `n` has only the entry `{dialect: OSSIE_SQL_2026, expression: "amount / 4"}` over the amounts 10, 20 and 5
- **THEN** on SQLite and DuckDB querying `n` returns 2.5, 5 and 1.25, and saving the dataset unchanged leaves the entry as written

#### Scenario: An ANSI_SQL entry is tried before an OSSIE_SQL_2026 entry
- **WHEN** a document's field `n` has no `sql` and the entries `{dialect: OSSIE_SQL_2026, expression: "amount * 2"}` and `{dialect: ANSI_SQL, expression: "amount * 3"}`, in that order
- **THEN** on DuckDB querying `n` returns 30, 60 and 15

#### Scenario: A field's entry for another database is translated
- **WHEN** a stored document's field `d` has only the entry `{dialect: SNOWFLAKE, expression: "TRY_TO_DOUBLE(amount)"}` over the amounts 10, 20 and 5
- **THEN** on SQLite and DuckDB the document loads with no warning on `d`, and querying `d` returns 10.0, 20.0 and 5.0

#### Scenario: A translation keeping an unrecognised function is skipped
- **WHEN** a stored document's field `u` has only the entry `{dialect: SNOWFLAKE, expression: "SOME_SF_UDF(amount)"}` beside a field `amount`
- **THEN** on SQLite and DuckDB the document loads with a load warning on `u` naming `SNOWFLAKE`, the datasource's dialect and the unrecognised function, a query of `orders.amount` succeeds, and a query reading `orders.u` fails with a typed error naming `u` and that reason; no query reaches the database with `SOME_SF_UDF`

#### Scenario: An own-dialect entry runs verbatim, and is not translated elsewhere
- **WHEN** a stored document's field `v` has only the entry `{dialect: DUCKDB, expression: "jaccard('abc', 'abd') + amount"}` over the amounts 10, 20 and 5
- **THEN** on DuckDB the document loads with no warning on `v` and querying `v` returns 10.5, 20.5 and 5.5; on SQLite `v` loads with a load warning naming `DUCKDB`, `SQLITE` and the unrecognised function `jaccard`, and a query reading `v` fails with a typed error naming `v`

#### Scenario: A metric's translation must name only functions SLayer knows
- **WHEN** a stored document's dataset metric `m` has only the entry `{dialect: SNOWFLAKE, expression: "SUM(TRY_TO_DOUBLE(amount))"}`
- **THEN** on SQLite and DuckDB the document loads with a load warning on `m` naming `SNOWFLAKE` and the function SLayer does not know, and a query reading `orders.m` fails with a typed error naming `m` and that reason

#### Scenario: A metric's own-dialect entry is tried before other entries
- **WHEN** a stored document's dataset metric `p` has no `sql` and the entries `{dialect: SNOWFLAKE, expression: "SUM(amount) * 2"}` and `{dialect: DUCKDB, expression: "SUM(amount) * 3"}`, in that order, over the amounts 10, 20 and 5
- **THEN** on DuckDB querying `p` returns 105, and on SQLite it returns 70

#### Scenario: A metric with sql evaluates its sql
- **WHEN** a stored document's dataset metric `q` is `{sql: "SUM(amount)", nonportable_dialects: [{dialect: DUCKDB, expression: "SUM(amount) * 3"}]}` over the amounts 10, 20 and 5
- **THEN** on SQLite and DuckDB querying `q` returns 35, and the stored metric keeps its `DUCKDB` entry

#### Scenario: Each skipped candidate is reported
- **WHEN** a stored document's field `w` has only the entries `{dialect: SNOWFLAKE, expression: "SOME_SF_UDF(amount)"}` and `{dialect: BIGQUERY, expression: "SOME_BQ_UDF(amount)"}`
- **THEN** on SQLite and DuckDB `w` loads with one load warning naming both entries, each with its unrecognised function, and a query reading `w` fails with a typed error carrying the same reasons

#### Scenario: ARRAY_AGG DISTINCT follows collect's NULL conventions
- **WHEN** a dataset metric `statuses` of a document stored by 2.3.0 has expression `ARRAY_AGG(DISTINCT status)` over the statuses `paid`, `paid`, NULL and `open`, and a query reads it once with no dimension and once grouped by a field that gives one group no rows with a non-NULL status
- **THEN** on DuckDB it returns `['open', 'paid']` with no NULL element, and the empty group gets `[]`, before and after `slayer storage upgrade` (`models/stored-upgrade` › Stored ARRAY_AGG(DISTINCT) keeps collect's meaning)

#### Scenario: ARRAY_AGG DISTINCT keeps SQL's meaning
- **WHEN** a dataset metric `statuses` of a document imported after this change has expression `ARRAY_AGG(DISTINCT status)` over the statuses `paid`, `paid`, NULL and `open`, and a query reads it once with no dimension and once grouped by a field that gives one group no input rows
- **THEN** on DuckDB the first returns a list holding `'open'`, `'paid'` and one NULL, and the empty group gets NULL; on SQLite the query fails at plan time naming `ARRAY_AGG`, SQLite and `collect(status)`

### Requirement: Entities SLayer cannot evaluate yet still load
A field or metric of a valid document whose expression SLayer cannot evaluate yet SHALL load with a structured load warning naming the entity and the reason. The warning SHALL be visible on `inspect`, `datasets_summary` and search results, and reported by `slayer import-osi`. These entities are:
- a model-scoped metric reading a field unqualified or outside an aggregate, an aggregate being a built-in aggregate call, `AGG(d.m)`, or a call to an aggregation a dataset of the document declares, recognised by its written name (compared without case); a call named like a library function is that aggregation only where the dataset owning its value declares it, and the library function elsewhere;
- a dataset-scoped or model-scoped metric calling an aggregation that a dataset of the document declares, where the dataset owning the aggregated value does not declare it, or declares it only ambiguously by case. Its reason names the aggregation and that dataset;
- a model-scoped metric applying an aggregation a dataset of the document declares under `OVER`. Its reason is the one a query reading it gives;
- a dataset-scoped or model-scoped metric whose runnable form calls a function SLayer does not know: neither built in, nor a library function, nor an aggregation a dataset of the document declares, at any depth of the expression. The runnable form is the text the load runs: its portable `sql`, a target-native entry, its load translation, or the text a `SLAYER` entry restores or holds. Its reason SHALL be `calls <name>, which SLayer does not know`, naming each such function as written, the reason the load translation gives a candidate it skips for the same call. For a model-scoped metric this reason SHALL take precedence over reading a field outside an aggregate. No such warning SHALL be given for a call whose aggregated value reads a dataset outside the document, whose declarations the load cannot see;
- an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit). A call the reader refuses as an unknown function takes the reason above instead;
- a dataset-scoped metric that evaluates a measure of its dataset's source with `AGG(source.measure)`, where the dataset's engine or source is not a supported measure relation (`compatibility/measure-relation-sources`). Its reason names the engine or the unsupported source form. Ossie requires a consumer to reject `AGG` on a column that is not a measure, and never to replace it with an ordinary aggregate;
- a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by a name the document does not declare (Ossie makes such an entry a warning, not an error);
- an expression with no form it runs on the datasource and no candidate left after the load translation's skips (written only in dialects SLayer cannot read, such as `DAX` or `MDX`, or only in entries whose translation is skipped). Its warning SHALL name each dialect the expression carries, the datasource's dialect and why each candidate was skipped;
- any model-scoped metric that reaches such an entity, directly through `AGG(d.m)` or transitively through other model-scoped metrics. Its warning SHALL name the dependency chain.

Every query reading the entity SHALL fail with a typed error naming it and the reason; no other entity SHALL be affected. A save SLayer authors that adds or changes a definition to one SLayer cannot evaluate SHALL be refused with that typed error, through every door that saves a dataset. An unchanged entity that loaded with a warning SHALL survive saves of other parts of its document. No expression's text SHALL keep its document from loading, `FILTER` over a function SLayer's readers do not know included.

A window function SHALL NOT make an entity one SLayer cannot evaluate: a windowed field, a windowed metric and a metric reading either SHALL load without a warning and SHALL be evaluated (`queries/window-functions`).

#### Scenario: A windowed field and metric load and evaluate
- **WHEN** a document declares a field `running_total` with expression `SUM(amount) OVER (ORDER BY order_date)` beside a field `amount`, and a model-scoped metric `running` with expression `SUM(SUM(sales.amount)) OVER ()`
- **THEN** the document loads with no warning on either, `slayer import-osi` reports neither as not evaluable, and queries reading `sales.running_total` and `running` return their values; neither fails

#### Scenario: An expression SLayer cannot parse loads not evaluable
- **WHEN** a document declares a field `flag` whose expression is `amount` inside 100 nested parentheses, beside a field `amount`
- **THEN** the document loads, `inspect` shows a warning on `flag` naming the parse failure, `slayer import-osi` reports `flag` as not evaluable, a query of `sum(sales.amount)` succeeds, and a query reading `sales.flag` fails with a typed error naming `flag`

#### Scenario: SQL keywords inside literals stay evaluable
- **WHEN** a document declares a field `kind` with expression `CASE WHEN status IN ('select', 'from') THEN 'where' END`
- **THEN** `kind` loads with no load warning and a query reading it succeeds

#### Scenario: A vendor metric naming another dataset loads not evaluable
- **WHEN** upstream's harvested document whose dataset `orders` declares the metric `total` with only the entry `{dialect: DATABRICKS, expression: "SUM(customers.id)"}`, and no relationship, is imported, stored, loaded, saved unchanged and exported
- **THEN** each step succeeds and reproduces the text, `slayer import-osi` reports `orders.total` as not evaluable, and a query reading `orders.total` fails with a typed error naming it

#### Scenario: A source-measure metric loads and fails only when read
- **WHEN** a document on a DuckDB datasource declares, in dataset `orders`, the metrics `revenue_total` (`AGG(source.revenue)`) and `order_count` (`COUNT(*)`)
- **THEN** the document loads, `inspect` shows on `orders.revenue_total` a warning that it evaluates a measure of its source, which DuckDB does not expose as a measure relation, a query of `orders.order_count` succeeds, and a query reading `orders.revenue_total` fails with a typed error naming `revenue_total` and that reason

#### Scenario: A model-scoped metric over a source-measure metric fails with its chain
- **WHEN** the same document declares the model-scoped metrics `revenue_per_customer` (`AGG(orders.revenue_total) / COUNT(DISTINCT customers.id)`) and `doubled` (`revenue_per_customer * 2`, stored in the `SLAYER` extension)
- **THEN** both load with warnings, and a query naming `doubled` fails with a typed error naming `doubled`, the chain through `revenue_per_customer` to `orders.revenue_total`, and the reason

#### Scenario: Authoring a source-measure metric is refused
- **WHEN** a dataset tool adds the dataset metric `revenue` with expression `AGG(source.revenue)` to dataset `orders` of a DuckDB datasource
- **THEN** the save fails with the typed error naming `revenue` and the reason, and nothing is stored

#### Scenario: An unrelated edit keeps a warned metric
- **WHEN** a dataset tool edits the description of field `orders.order_id` in a document whose `orders.revenue_total` is `AGG(source.revenue)` on a DuckDB datasource
- **THEN** the save succeeds, and the document text keeps `revenue_total` unchanged

#### Scenario: A metric written only in unreadable dialects loads not evaluable
- **WHEN** a document's dataset metric `order_count` has only the entries `{dialect: DAX, expression: "COUNTROWS(orders)"}` and `{dialect: MDX, expression: "[Measures].[Order Count]"}`
- **THEN** on SQLite and DuckDB the document loads, `inspect` shows a warning on `orders.order_count` naming `DAX`, `MDX` and the datasource's dialect, `slayer import-osi` reports it as not evaluable, and a query reading `orders.order_count` fails with a typed error naming it and that reason

#### Scenario: A model-scoped metric calling a declared aggregation loads and evaluates
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed (`orders.amount` totals 650 over 4 orders, 150 of it `completed`), has dataset `orders` declare in its `SLAYER` entry the aggregations `doubled_total` (`SUM({value}) * 2`), `wsum` (`SUM({value} * {weight})`, parameter `weight` defaulting to `1`) and `round` (`SUM({value}) * 10`), the dataset metric `dt` (`doubled_total(amount)`), and the model-scoped metrics `mdt` (`doubled_total(orders.amount)`), `upper` (`DOUBLED_TOTAL(orders.amount)`), `per_order` (`doubled_total(orders.amount) / COUNT(orders.order_id)`), `with_agg` (`AGG(orders.dt) + doubled_total(orders.amount)`), `weighted` (`wsum(orders.amount, weight = orders.amount)`), `unweighted` (`wsum(orders.amount)`), `shadowing` (`round(orders.amount)`) and `nested` (`SUM(doubled_total(orders.amount))`)
- **THEN** the document loads with no warning on any of them, and queries return `mdt` 1300, `upper` 1300, `per_order` 325, `with_agg` 2600, `unweighted` 650, `shadowing` 6500 and `nested` 1300, and `weighted` the same value as the inline `wsum(orders.amount, weight=orders.amount)`

#### Scenario: A declared aggregation's model-scoped metric evaluates under Ossie Layer 3
- **WHEN** a query with `conformance="ossie"` names `mdt` of that document
- **THEN** it returns 1300, as a query naming `orders.dt` under the same conformance returns 1300

#### Scenario: A FILTER on a declared aggregation evaluates
- **WHEN** that document also declares the model-scoped metric `completed_doubled` with expression `doubled_total(orders.amount) FILTER (WHERE orders.status = 'completed')`
- **THEN** the document loads with no warning on `completed_doubled`, and a query naming it returns 300

#### Scenario: A FILTER over a function SLayer does not know leaves the document loading
- **WHEN** a document on a SQLite or a DuckDB datasource declares the model-scoped metric `odd` with expression `foo(orders.amount) FILTER (WHERE orders.status = 'completed')` beside the model-scoped metric `total` (`SUM(orders.amount)`), where no dataset declares `foo`
- **THEN** the document loads, `odd` loads with a warning, and a query naming `total` returns 650

#### Scenario: A metric calling an aggregation its dataset does not declare loads not evaluable
- **WHEN** a document on a SQLite or a DuckDB datasource has dataset `customers` declare `doubled_total` in its `SLAYER` entry, and dataset `orders`, which declares no aggregation and relates to `customers`, holds the dataset metric `dt` (`doubled_total(amount)`), beside the model-scoped metric `mdt` (`doubled_total(orders.amount)`)
- **THEN** the document loads, `inspect` shows on `orders.dt` and on `mdt` a warning naming `doubled_total` and `orders`, queries reading `orders.dt` or `mdt` fail with a typed error naming the metric and that reason, and a query of `sum(orders.amount)` returns 650

#### Scenario: A library function named like another dataset's aggregation stays the library function
- **WHEN** a document on a SQLite or a DuckDB datasource has dataset `customers` declare `round` (`SUM({value}) * 10`) in its `SLAYER` entry, and `orders`, which declares no aggregation, holds the dataset metric `r` (`round(SUM(amount))`), beside the model-scoped metric `mr` (`round(SUM(orders.amount))`)
- **THEN** the document loads with no warning on `r` or `mr`, and queries reading `orders.r` and `mr` each return 650

#### Scenario: A declaration ambiguous by case loads not evaluable
- **WHEN** a document's dataset `orders` declares both `Doubled` and `doubled` in its `SLAYER` entry and the model-scoped metric `md` has expression `DOUBLED(orders.amount)`
- **THEN** the document loads, `inspect` shows on `md` a warning naming the ambiguous aggregation and `orders`, and a query naming `md` fails with a typed error naming `md` and that reason

#### Scenario: A declared aggregation under OVER loads not evaluable
- **WHEN** a document's dataset `orders` declares `doubled_total` in its `SLAYER` entry and the model-scoped metric `wd` has expression `doubled_total(orders.amount) OVER ()`
- **THEN** the document loads, `inspect` shows on `wd` the warning that `doubled_total` cannot run under `OVER`, and a query naming `wd` fails with a typed error naming `wd` and that reason

#### Scenario: Saving a dataset metric calling an aggregation its dataset does not declare is refused
- **WHEN** dataset `customers` declares `doubled_total` and `orders` declares none, and the dataset metric `dt` with expression `doubled_total(amount)` is added to `orders`, once through a dataset tool and once through the storage API's dataset save
- **THEN** each save fails with the typed error naming `dt`, `doubled_total` and `orders`, and the stored document is unchanged

#### Scenario: A metric calling a function SLayer does not know loads not evaluable
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed, where no dataset declares `foo` or `bar`, has dataset `orders` hold the dataset metrics `unk` (`foo(amount)`), `upper_unk` (`FOO(amount)`), `nested_unk` (`SUM(foo(amount))`), `empty_unk` (`foo()`) and `two_unk` (`foo(amount) + bar(amount)`), beside the model-scoped metric `munk` (`foo(orders.amount)`)
- **THEN** the document loads; `inspect` shows the warning `calls foo, which SLayer does not know` on `orders.unk`, `orders.nested_unk`, `orders.empty_unk` and `munk`, `calls FOO, which SLayer does not know` on `orders.upper_unk`, and `calls foo, bar, which SLayer does not know` on `orders.two_unk`; `slayer import-osi` reports each as not evaluable; a query reading any of them fails with a typed error naming that metric and its reason; and a query of `sum(orders.amount)` returns 650

#### Scenario: The reason is the load translation's
- **WHEN** a document's dataset metric `tr` has no `sql` and only the entry `{dialect: ANSI_SQL, expression: "foo(amount)"}`, beside the dataset metric `unk` with `sql` `foo(amount)`
- **THEN** `inspect` shows on `orders.tr` a warning naming the skipped candidate with the reason `calls foo, which SLayer does not know`, and on `orders.unk` exactly that reason

#### Scenario: The text the load runs is the one judged
- **WHEN** a document on a SQLite or a DuckDB datasource, over the shop seed, has the dataset metric `p` with `sql` `SUM(amount)` and the entry `{dialect: SNOWFLAKE, expression: "foo(amount)"}`, the dataset metric `n` with no `sql` and only the entry `{dialect: <the datasource's dialect>, expression: "foo(amount)"}`, and the model-scoped metrics `held` (`foo(orders.amount)`, held only in the document's `SLAYER` entry) and `restored` (core text `SUM(orders.amount)`, whose matching `SLAYER` entry restores `foo(orders.amount)`)
- **THEN** `p` loads with no warning and a query reading it returns 650; `n` loads with a warning naming its entry and the reason `calls foo, which SLayer does not know`; and `held` and `restored` load with the warning `calls foo, which SLayer does not know`

#### Scenario: A metric over another model's dataset gets no unknown-function warning
- **WHEN** dataset `orders` of a document relates, through a `SLAYER` relationship, to dataset `ext` of another document that declares the aggregation `foo`, and holds the dataset metric `x` (`foo(ext.amount)`)
- **THEN** `orders.x` loads with no warning naming `foo`

#### Scenario: Saving a metric calling a function SLayer does not know is refused
- **WHEN** the dataset metric `unk` with expression `foo(amount)` is added to dataset `orders`, where no dataset declares `foo`, once through a dataset tool and once through the storage API's dataset save
- **THEN** each save fails with the typed error naming `unk` and the reason `calls foo, which SLayer does not know`, and the stored document is unchanged

#### Scenario: An unrelated edit keeps a metric calling a function SLayer does not know
- **WHEN** a dataset tool edits the description of field `orders.order_id` in a document whose dataset metric `orders.unk` is `foo(amount)` and no dataset declares `foo`
- **THEN** the save succeeds, and the document text keeps `unk` unchanged

#### Scenario: A whole-document save keeps a metric calling a function SLayer does not know
- **WHEN** a document whose dataset metric `orders.unk` is `foo(amount)` and whose model-scoped metric `munk` is `foo(orders.amount)` is saved as whole-document text
- **THEN** the save succeeds, and the document loads with the warning `calls foo, which SLayer does not know` on `orders.unk` and `munk`

### Requirement: Dataset and model-scoped metric names are unique per datasource
Within one datasource, dataset names SHALL be unique across all documents and standalone datasets together, and model-scoped metric names SHALL be unique across all documents; a model-scoped metric name SHALL NOT equal a dataset name. Names SHALL compare as `queries/identifier-case` specifies. A save that would introduce a duplicate SHALL be refused with a typed error naming both owners. When stored files collide, the colliding entity SHALL be unloadable in every owner, and so SHALL every entity of the same document that depends on it (a relationship to or from it, a metric reading it), each with a diagnostic naming the cause; every other entity SHALL load. Nothing SHALL silently win a collision.

#### Scenario: A colliding save is refused
- **WHEN** the datasource holds a standalone dataset `orders` and a document declaring a dataset `ORDERS` is saved
- **THEN** the save fails with a typed error naming the standalone dataset and the document

#### Scenario: Hand-placed collisions quarantine dependents
- **WHEN** two stored documents both declare a dataset `orders`, and the first also declares a relationship from `orders` to `customers` and a metric reading `orders.amount`
- **THEN** `orders` is unloadable in both documents, the relationship and the metric are unloadable with diagnostics naming the collision, and `customers` loads

### Requirement: Dataset tools edit a document's datasets through the document
Every operation that writes a dataset SHALL determine the model that holds it and SHALL patch only the affected entities of that model's documents: `create_dataset`, `edit_dataset`, `delete_dataset`, the REST and CLI dataset writes, field sampling updates, drift cleanup, cardinality persistence and ingestion upserts. Content Ossie can express SHALL be written as Ossie core; SLayer-only content (row filters, `hidden`, access tags, custom aggregations, query-backed or `sql`-mode sources, field formats and granularities, many-to-many and unset-cardinality relationships, and any definition that is not valid Ossie core in its position) SHALL be written in a `SLAYER` entry of that entity's `nonportable_extensions`, never approximated in core. A relationship edited on a dataset SHALL be written, when it relates datasets of two models, to the `SLAYER` entry of the model holding its `from` dataset; otherwise to its model's top-level `relationships` when Ossie can express its cardinality, and to the dataset's `SLAYER` entry when it cannot ("Relationships Ossie cannot express live in the dataset's SLAYER entry"). Reading the patched documents SHALL yield the dataset exactly as written through the tool. A dataset created without a `semantic_model` SHALL belong to its datasource model (`models/stored-format`); on a backend that does not implement the semantic-model hooks it SHALL be standalone.

#### Scenario: Adding a SLayer-only filter to a document dataset
- **WHEN** `edit_dataset` adds the row filter `status <> 'test'` and `hidden: true` to the document dataset `orders`
- **THEN** the document's `orders` entry gains a `SLAYER` extension entry carrying the filter and the flag, its Ossie fields are unchanged, and `orders` reads back with the filter applied

#### Scenario: A new relationship lands at the document's top level
- **WHEN** `edit_dataset` adds a relationship from document dataset `orders` to document dataset `stores`
- **THEN** the document's top-level `relationships` gains that relationship and no relationship is written inside the `orders` entry

#### Scenario: A dataset without a document joins the datasource model
- **WHEN** `create_dataset` saves `returns` to datasource `shop` without a `semantic_model`
- **THEN** `returns` belongs to the datasource model `shop`

### Requirement: Saves keep the document's text outside what was edited
A save SHALL change only the nodes of the document that the edit changes. Comments, key order, quoting, blank lines and formatting of every untouched part SHALL be kept, in YAML and SQLite storage alike; a JSON document SHALL keep its key order.

#### Scenario: A comment survives an unrelated edit
- **WHEN** a document carries the comment `# owned by finance` above dataset `customers`, and `edit_dataset` changes the description of dataset `orders`
- **THEN** the saved text differs from the original only in the description of `orders`

### Requirement: Concurrent writes to one document never lose an update
Writes to one document SHALL be serialised: each write SHALL read, patch and store the document as one atomic step against the latest stored text, in YAML storage under a per-document lock and in SQLite storage in one immediate transaction.

#### Scenario: Two edits to different datasets of one document
- **WHEN** two `edit_dataset` calls change the descriptions of datasets `orders` and `customers` of one document concurrently
- **THEN** the stored document carries both new descriptions

### Requirement: Document writes invalidate every graph cache
Any change to a document's content or membership, by SLayer or by an external edit of the stored file, SHALL change the storage's `graph_fingerprint`, so engine bundles and access-filtered views rebuild. A custom backend implementing the semantic-model hooks SHALL meet the same contract.

#### Scenario: An external edit is seen on the next query
- **WHEN** a document file is edited outside SLayer to add a field, and a query reads the new field
- **THEN** the query resolves the new field without restarting the engine

### Requirement: Deleting document entities runs the dataset cascades
Deleting a document dataset SHALL run the same cascade as deleting a standalone dataset (its embeddings, its memory entities, relationships of other datasets that target it) and SHALL remove its relationships from the document, including each relationship another dataset of the document holds to it in that dataset's `SLAYER` entry; a delete that would break a model-scoped metric SHALL be refused as "Explicit changes never break a model-scoped metric" specifies. Deleting a document SHALL delete each of its datasets through that cascade, plus the embeddings of the document and of its model-scoped metrics.

#### Scenario: Deleting a document dataset strips memory entities
- **WHEN** a memory links the entity `shop.orders`, no model-scoped metric reads `orders`, and the document dataset `orders` is deleted
- **THEN** the memory no longer lists `shop.orders` and the document no longer declares `orders` or its relationships

#### Scenario: Deleting the target of a many-to-many relationship
- **WHEN** document dataset `orders` holds a many-to-many relationship to document dataset `tags` and `tags` is deleted
- **THEN** the `SLAYER` entry of `orders` no longer holds that relationship, and `orders` loads without a load warning

### Requirement: Access filtering covers documents
An access-filtered view SHALL read every document dataset the caller cannot access as deleted, prune relationships into it, and prune every model-scoped metric that reads it through any aggregate component or through other model-scoped metrics, transitively. A pruned metric SHALL fail as an unknown metric with no suggestion naming a hidden entity. A write through the view SHALL merge onto the full document, never dropping or exposing hidden entities. A stored document whose text does not read SHALL be refused to a caller without bypass on read, edit and delete, with the typed error and reasons of "A document whose text repeats a mapping key is refused", since the access of its datasets cannot be decided; a bypass caller SHALL read and delete it as stored.

#### Scenario: A metric over a hidden dataset is invisible
- **WHEN** a caller cannot access dataset `payroll`, and the model-scoped metric `cost_per_head` reads `payroll.salary`
- **THEN** the caller's query naming `cost_per_head` fails as an unknown metric that suggests no hidden name

#### Scenario: An unreadable document fails closed through the filter
- **WHEN** a stored document repeats the key `source`, and a caller without bypass reads, edits or deletes it through an access-filtered view
- **THEN** each call fails with a typed error naming `source` and its line, the stored text is unchanged, and a bypass caller can read and delete it

### Requirement: Fields without a datatype load with an unknown type
A field that declares no `datatype` SHALL load with an unknown type that no check or coercion reads. The engine SHALL resolve unknown types before binding a query that reads them, once per engine and storage fingerprint, without blocking the event loop, from the live type of the field's expression. The resolved type SHALL NOT be persisted. A save-time check that needs an unknown type SHALL be deferred to the query-time check.

On SQLite, whose values carry their own types, the live type SHALL be the one SLayer's SQLite ingestion gives, from one classification shared with ingestion:
- A field that reads one source column SHALL get the column's declared type, refined by the bounded sample of its stored values exactly as ingestion refines it. The declared type is kept when the sample is empty, all NULL or saturated, or the probe fails.
- Any other field SHALL get its type from the same bounded census over a sample of its values. With no non-NULL value in the sample it SHALL be String.

#### Scenario: An untyped numeric field aggregates
- **WHEN** a document field `amount` with expression `amount` declares no `datatype` and its source column is a decimal
- **THEN** `sum(orders.amount)` returns the column's sum and the document's text is unchanged

#### Scenario: An untyped SQLite column aggregates
- **WHEN** on SQLite a document declares the fields `amount` (expression `amount`, over a REAL column), `qty` (expression `qty`, over an INTEGER column) and `doubled` (expression `amount * 2`), none with a `datatype`
- **THEN** `sum(orders.amount)`, `sum(orders.qty)` and `sum(orders.doubled)` return the sums the source table gives, and the document's text is unchanged

#### Scenario: SQLite typing agrees with ingestion
- **WHEN** on SQLite an untyped document field reads one source column, and that table is also ingested, for each of these columns: declared INTEGER with integer values, declared INTEGER holding a real value, declared REAL in an empty table, declared INTEGER holding only NULLs, declared TEXT holding numeric text, declared TEXT holding non-numeric text, and holding a blob
- **THEN** the field's resolved type equals the type ingestion gives that column in every case

#### Scenario: An untyped SQLite expression over no rows is String
- **WHEN** on SQLite an untyped document field has expression `amount * 2` and the source table has no rows
- **THEN** the field resolves to String, as it does today

### Requirement: Surfaces create, list, inspect, edit and delete documents
MCP SHALL offer `create_semantic_model` (from Ossie document content, or from `datasets` naming datasets of any model of the datasource to move into the new document), `edit_semantic_model` (document fields, model-scoped metrics, relationships, and `add_datasets` moving datasets of any other model of the datasource in) and `delete_semantic_model`; `inspect` SHALL accept `entity_type="semantic_model"`, and `datasets_summary` SHALL show each dataset's document and each datasource's model-scoped metrics. `inspect` of a dataset a document declares SHALL show that document's name — in markdown and in JSON, compact or not, on MCP, REST, the CLI and the Python client — whether or not the document carries instructions or reads at all. REST SHALL expose `/semantic-models` (list, get by `{data_source}/{name}`, create, replace, delete); the Python client SHALL offer the same operations, sync and async; the CLI SHALL offer `slayer semantic-models list|show|delete`. Every surface SHALL treat the datasource model as a document. Moving a dataset between documents SHALL keep its content exactly, per "A dataset moves between models by its reference" of `models/stored-format`.

#### Scenario: Native authoring without an Ossie file
- **WHEN** a user with datasets `orders` and `customers` in the datasource model `shop` calls `create_semantic_model(name="sales", data_source="shop", datasets=["orders", "customers"])` and then `edit_semantic_model` adding the metric `revenue_per_customer`
- **THEN** both datasets answer queries exactly as before, now from document `sales`, and the metric answers by bare name

#### Scenario: Inspecting a dataset names its document
- **WHEN** `inspect(reference="query.emp", entity_type="dataset")` is called on the scott store, whose document `scott_model` carries no instructions, in markdown and in JSON, with `compact=true` and `compact=false`, through MCP, REST, the CLI and the Python client
- **THEN** every response names the semantic model `scott_model`; a dataset no document declares is shown with no semantic model

### Requirement: Search indexes documents and model-scoped metrics
Search SHALL index each document (its name, `description` and `ai_context`) and each model-scoped metric (its name, description and `ai_context`, canonical id `<data_source>.<metric>`), and SHALL refresh them on the same events that refresh datasets.

#### Scenario: A model-scoped metric is found by its synonym
- **WHEN** model-scoped metric `revenue_per_customer` carries the `ai_context` synonym `ARPU` and a search asks for `ARPU`
- **THEN** the results include `shop.revenue_per_customer`

### Requirement: The Ossie corpus loads, compiles and round-trips
A corpus vendored with provenance pinning one upstream apache/ossie commit SHALL consist of every semantic-model document of upstream `examples/` (YAML and JSON), `compliance/portability/` (m0–m8), the `compliance/wide_table/` models and `compliance/query/scott`, plus every document upstream's `validation/tests` assert as valid, harvested into fixture files; it SHALL also hold upstream's validator, schema, loader, the core-spec text (`spec.md`, `spec.yaml`, `expression_language.md`, `extended_metadata.md`, `relational_semantics.md`, `wide_table_semantics.md`, `spec_layers.md`), the expression grammar `core-spec/grammar/`, `extensions/function_mappings.md` and the expression fixtures `compliance/expressions/valid.txt` and `invalid.txt`. Re-vendoring SHALL be one command over an apache/ossie checkout that copies every file byte for byte, records each file's upstream blob sha and the one commit, removes only files the previous provenance listed and upstream no longer has, and leaves the previous corpus intact when any step fails. For every corpus document: upstream `validation/validate.py` SHALL pass; the native load SHALL succeed and SHALL emit no warning other than the load warnings of the entities SLayer cannot evaluate yet; every dataset-scoped and model-scoped metric SHALL bind and compile to SQL in every Tier-1 dialect, except entities SLayer cannot evaluate yet, which SHALL raise their typed error in every dialect; storing, loading, saving unchanged and exporting a single-document datasource SHALL each reproduce the document's text byte for byte. A check a corpus document does not meet yet SHALL be a strict expected failure naming its issue (`compatibility/ossie-compliance`).

#### Scenario: Every corpus document round-trips
- **WHEN** each corpus document is imported into its own empty datasource and exported
- **THEN** the export equals the original text byte for byte

#### Scenario: Every corpus document loads quietly
- **WHEN** each corpus document, `examples/minimal.json` included, is stored in its own empty datasource and its datasets are loaded
- **THEN** no upgrade warning and no other warning is emitted, apart from the load warnings of the entities the committed manifest lists

#### Scenario: The source-measure document loads and round-trips
- **WHEN** upstream's harvested document with `orders.revenue_total = AGG(source.revenue)`, `orders.revenue_per_order = AGG(source.revenue) / COUNT(DISTINCT order_id)` and `revenue_per_customer = AGG(orders.revenue_total) / COUNT(DISTINCT customers.id)` is stored, loaded, saved unchanged and exported
- **THEN** the native check accepts it, all three metrics raise the typed error for entities SLayer cannot evaluate yet, and each step reproduces its text byte for byte

#### Scenario: A failed re-vendor keeps the corpus
- **WHEN** the re-vendor command runs over a checkout whose validator tests fail during the harvest
- **THEN** the command exits non-zero and every vendored file and the provenance file are unchanged

#### Scenario: Corpus metrics compile in every Tier-1 dialect
- **WHEN** each corpus metric is compiled with a dry run on a datasource of each Tier-1 type
- **THEN** it yields SQL in every dialect, or the same typed error in every dialect

#### Scenario: The new spec files are vendored
- **WHEN** the corpus is listed
- **THEN** it holds `core-spec/extended_metadata.md`, every file of `core-spec/grammar/` and `extensions/function_mappings.md`, each with its upstream blob in the provenance

### Requirement: Upstream's wide-table cases are the query oracle
Every upstream case script `compliance/wide_table/<case>.ost` SHALL run against the model its script loads, stored as a native document over the SQL data its script connects to, seeded into each Tier-1 database (`compatibility/ossie-compliance`), with the query of its `executeLower` or `executeJson` submitted verbatim under `conformance="ossie"` (`queries/ossie-l3-binding`), an `executeLower` query with `result_binding="sql"` and an `executeJson` query with `result_binding="json"`. A row case (`a*`) of an `executeLower` script SHALL return exactly the script's expected rows, compared by position as a multiset by logical type, with the result columns named and ordered as the expected header, equal names included. A row case of an `executeJson` script SHALL return exactly the columns of the expected JSON result, in order, each with its `name` and `expression`, and with its `sql_name` where the expected column has one, and exactly the expected `rows`, compared as a multiset by logical type with every row keyed by every column's name. An error case (`e*`) SHALL raise the Ossie code its expected error starts with. The script's lowering SQL is not part of the oracle. Every row case SHALL also return exactly the expected rows under the default conformance, compared by position, unless its query gives two entries one alias.

#### Scenario: The model-scoped metric components case
- **WHEN** case `a08_model_metric_components` runs on the `retail` data and `retail_model`
- **THEN** the result equals its expected rows on every Tier-1 database

#### Scenario: Error cases raise their codes under strict
- **WHEN** case `e16_partial_dimension_reachability` runs on the `retail` data and `retail_model` under `conformance="ossie"`
- **THEN** it raises `E_PARTIAL_DIMENSION_REACHABILITY`, while the same query under the default conformance answers

#### Scenario: Output names label the strict result
- **WHEN** case `a09_aliases` runs under `conformance="ossie"` with `result_binding="sql"`
- **THEN** the result columns are named and ordered as its expected header

#### Scenario: Equal names compare by position
- **WHEN** case `a25_duplicate_output_names` runs under `conformance="ossie"` with `result_binding="sql"`
- **THEN** the header `customer_id`, `customer_id`, `customer_id` and each positional row equal the script's

#### Scenario: A NULL group matches on every database
- **WHEN** case `a17_unmatched_home_null_group` runs on SQL Server, ClickHouse and BigQuery
- **THEN** its NULL-keyed row equals the expected row on each

#### Scenario: A quoted cell keeps its text
- **WHEN** an expected table cell is written quoted, such as `"a|b"` or `""`
- **THEN** it is compared as the string it encodes, `a|b` or the empty string, not split or read as NULL

#### Scenario: A JSON result binding case
- **WHEN** case `a27_json_same_metric_name` runs under `conformance="ossie"`
- **THEN** its columns are `customers.region`, `orders.total_amount`, `returns.total_amount` in order, with the script's expressions and SQL names, and its rows keyed by those names hold NULL where the expected JSON holds `null`

#### Scenario: A wrong expression fails a JSON case
- **WHEN** a JSON case's result names its columns as expected but gives a column another `expression` or `sql_name` than the script's
- **THEN** the case fails

### Requirement: SLayer's round trip grades portable on upstream's ladder
`slayer ossie-roundtrip <in> <out>` SHALL import the input document natively into scratch storage and export it to `<out>`. Upstream's portability grader, vendored with the corpus, SHALL grade every element of rungs m0–m8 `PORTABLE` through it.

#### Scenario: The ladder grades portable
- **WHEN** the grader runs over m0–m8 through `slayer ossie-roundtrip`
- **THEN** every element is graded `PORTABLE`

### Requirement: A document whose text repeats a mapping key is refused
A stored document whose YAML or JSON text repeats an explicit mapping key, at any depth, SHALL be unloadable with a typed error naming the document and every repeated key with its line; repeated YAML merge directives SHALL be allowed. A scalar the YAML loader cannot build SHALL make the document unloadable naming the value and its line. A save or edit whose text repeats a key SHALL be refused with the same reasons, storing nothing. An unloadable document SHALL follow `models/document-isolation`.

#### Scenario: A hand-placed document with a repeated key
- **WHEN** a file in `semantic_models/shop/` declares the key `source` twice in dataset `orders`
- **THEN** loading the datasource reports the document as unloadable naming `source` and its line, none of its datasets are visible, and the datasource's other documents load

#### Scenario: A save with a repeated key
- **WHEN** a document's text saved through SLayer repeats the key `name` in a field
- **THEN** the save fails with a typed error naming `name` and its line, and the stored document is unchanged

### Requirement: Portable SQL SLayer writes is valid OSSIE_SQL_2026
Every `OSSIE_SQL_2026` text SLayer writes — a field or metric expression saved through the dataset tools or `edit_semantic_model`, a model-scoped metric saved through SLayer, a document `slayer import-osi` upgrades from an earlier shape, and every portable `sql` the exporter emits — SHALL pass the native validity check. `INTERVAL` arithmetic SHALL be written as `DATEADD(<unit>, <n>, <expr>)`, a subtraction as a negative `<n>`, and a chain as nested calls, with the same meaning; queries SHALL keep accepting `INTERVAL`. Document text SLayer does not rewrite SHALL be kept byte for byte.

#### Scenario: A saved INTERVAL field is stored as DATEADD
- **WHEN** a dataset tool saves the field `due` with expression `order_date + INTERVAL '7 days'`
- **THEN** the stored expression is `DATEADD(day, 7, order_date)`, a later save without edits stores it unchanged, and `due` returns the same values as before the change

#### Scenario: A model-scoped metric filter with INTERVAL is stored as DATEADD
- **WHEN** `edit_semantic_model` adds the metric `recent` with expression `SUM(orders.amount) FILTER (WHERE orders.ordered_at > CURRENT_DATE - INTERVAL '30 days')`
- **THEN** the document text holds `DATEADD(day, -30, CURRENT_DATE)` in that position and the document passes the native validity check

#### Scenario: A scaled or parenthesised INTERVAL is stored as DATEADD
- **WHEN** a dataset tool saves the fields `due2` with expression `order_date + INTERVAL '1 day' * 2`, `due3` with `order_date + 2 * INTERVAL '1 day'` and `next` with `order_date + (INTERVAL '1 day')`
- **THEN** the stored expressions are `DATEADD(day, 2, order_date)`, `DATEADD(day, 2, order_date)` and `DATEADD(day, 1, order_date)`, a later save without edits stores them unchanged, each returns the same values as before the change, and an export emits them as their portable `sql` and passes the native validity check

### Requirement: Trust, enforced keys and an unset cardinality round-trip
A relationship's `trusted` flag and a dataset's `enforced_keys` SHALL be written to the entity's SLAYER entry and restored on load. A relationship whose cardinality is unset SHALL NOT be written as an Ossie relationship: it SHALL be written to its dataset's SLAYER entry ("Relationships Ossie cannot express live in the dataset's SLAYER entry") and restored with no cardinality. An export SHALL write such a relationship with the cardinality its keys prove (`importers/osi-export` › Relationships), so it imports back with that cardinality. An Ossie relationship without a SLAYER entry SHALL load untrusted with the cardinality its `cardinality` key declares, `many_to_one` when absent, and a dataset without one with no enforced keys.

#### Scenario: An imported document is never trusted
- **WHEN** the Ossie retail model is stored and queried on data with customer C1 duplicated
- **THEN** EAST is 350

#### Scenario: A trusted relationship round-trips
- **WHEN** a document dataset's relationship is saved with `trusted: true`, the document is
  exported and imported again
- **THEN** the relationship is trusted and the duplicated-C1 query returns EAST 650

#### Scenario: An unset cardinality round-trips
- **WHEN** a document dataset's relationship is saved with no cardinality
- **THEN** it loads with no cardinality, not `many_to_one`, and the document's top-level `relationships` does not hold it

#### Scenario: An unset cardinality exports as the one its keys prove
- **WHEN** that relationship targets `customers` on its primary key, and the document is exported and imported again
- **THEN** the exported relationship carries no `cardinality` key, and it imports back as `many_to_one`

#### Scenario: Enforced keys round-trip
- **WHEN** a document dataset is saved with `enforced_keys: [[customer_id]]`
- **THEN** it loads with the same enforced keys

### Requirement: Explicit changes never break a model-scoped metric
A model-scoped metric's references are the datasets it reads, each field `d.f` it reads, each dataset metric it evaluates as `AGG(d.m)`, and each model-scoped metric it reads by name. A change breaks a stored model-scoped metric when, after it, the metric reaches, directly or through other model-scoped metrics, an unresolved reference it did not reach before. An explicit change SHALL be refused, writing nothing, when it breaks a stored model-scoped metric: saving, editing, deleting or moving a dataset to another datasource, saving a document dataset's SLayer extensions, and saving, editing or deleting a semantic-model document. The refusal SHALL list every model-scoped metric the change breaks, with its semantic model and the reference or dependency chain that breaks it, together with every stored ontology mapping the change breaks (`ontologies/ontology-documents`), in one error. A reference already unresolved before the change SHALL NOT cause a refusal. When a broken metric is hidden from the caller by access tags, the refusal SHALL be a hidden-content conflict that names no hidden content. Database-driven changes (ingest, drift cleanup, live-schema refinement) SHALL apply, warn naming each model-scoped metric they break and why, and move each broken metric written in the document's Ossie core into the document's `SLAYER` entry, so the stored document stays Ossie-valid. A model-scoped metric with an unresolved reference, or reading such a metric through other model-scoped metrics, SHALL be unloadable, with a diagnostic naming the reference or the dependency chain; every other entity SHALL load. Every surface SHALL report a refusal with every broken metric; REST SHALL answer it with 400.

#### Scenario: Deleting a dataset a metric reads is refused
- **WHEN** document `sales` declares the model-scoped metric `revenue_per_customer` reading `customers.customer_id`, and dataset `customers` is deleted
- **THEN** the delete is refused naming `revenue_per_customer` of `sales` and `customers`, and the document is unchanged

#### Scenario: Removing a field a metric reads is refused
- **WHEN** the model-scoped metric `amount_total` (`SUM(orders.amount)`) reads `orders.amount`, and a save of dataset `orders` drops field `amount`
- **THEN** the save is refused naming `amount_total` and `orders.amount`, and nothing is stored

#### Scenario: Renaming a field a metric reads is refused
- **WHEN** a save of dataset `orders` renames field `amount`, which `amount_total` reads, to `amount_usd`
- **THEN** the save is refused naming `amount_total` and `orders.amount`, and nothing is stored

#### Scenario: Removing a dataset metric a metric evaluates is refused
- **WHEN** `revenue_per_customer` reads `AGG(orders.total_revenue)`, and a save of dataset `orders` removes or renames the dataset metric `total_revenue`
- **THEN** the save is refused naming `revenue_per_customer` and `orders.total_revenue`, and nothing is stored

#### Scenario: Removing a metric another metric reads is refused
- **WHEN** the model-scoped metric `doubled` (`revenue_per_customer * 2`) reads `revenue_per_customer`, and `edit_semantic_model` removes `revenue_per_customer`
- **THEN** the edit is refused naming `doubled` and `revenue_per_customer`, and the document is unchanged

#### Scenario: A dependency chain is named
- **WHEN** `doubled` reads `revenue_per_customer`, and dataset `customers` is deleted
- **THEN** the delete is refused naming `revenue_per_customer`, and `doubled` with the chain through `revenue_per_customer` to `customers`

#### Scenario: Replacing a document's text without a read dataset is refused
- **WHEN** the text of document `sales` is replaced by one that keeps `revenue_per_customer` and drops dataset `customers`
- **THEN** the save is refused naming `revenue_per_customer`, and the stored text is unchanged

#### Scenario: Removing a SLayer-only field a metric reads is refused
- **WHEN** a model-scoped metric reads the field `orders.net`, held only in the dataset's `SLAYER` entry, and saving the dataset's SLayer extensions drops `net`
- **THEN** the save is refused naming the metric and `orders.net`, and nothing is stored

#### Scenario: One refusal lists a mapping and a metric
- **WHEN** a stored mapping maps `customers.region` and `revenue_per_customer` reads `customers`, and dataset `customers` is deleted
- **THEN** the delete is refused in one error naming both the mapping and `revenue_per_customer`

#### Scenario: A metric already unresolved blocks nothing new
- **WHEN** a stored model-scoped metric reads `orders.discount`, which `orders` does not declare, and a save of `orders` changes the description of field `status`
- **THEN** the save succeeds

#### Scenario: A further break of a partly unresolved metric is refused
- **WHEN** a stored model-scoped metric reads `orders.discount`, which `orders` does not declare, and `orders.amount`, and a save of `orders` drops field `amount`
- **THEN** the save is refused naming the metric and `orders.amount`

#### Scenario: Making a metric read an unresolved metric is refused
- **WHEN** a stored model-scoped metric `a` reads `orders.discount`, which `orders` does not declare, and `edit_semantic_model` changes the metric `b` to read `a`
- **THEN** the edit is refused naming `b` and the chain through `a` to `orders.discount`, and the document is unchanged

#### Scenario: A refused move writes nothing
- **WHEN** dataset `customers`, which `revenue_per_customer` reads, is moved to another datasource
- **THEN** the move is refused naming `revenue_per_customer`, the other datasource holds no `customers`, and `shop` still holds it

#### Scenario: A break of a hidden metric is a hidden-content conflict
- **WHEN** a caller cannot access dataset `payroll`, the model-scoped metric `cost_per_head` reads `payroll.salary` and `staff.head_count`, and the caller deletes the visible dataset `staff`
- **THEN** the delete is refused with a hidden-content conflict naming neither `cost_per_head` nor `payroll`, and nothing is deleted

#### Scenario: A drift cleanup that drops a field applies with a warning
- **WHEN** column `amount` is dropped from the database, `amount_total` (`SUM(orders.amount)`) is written in the document's Ossie core, `twice` (`amount_total * 2`) reads it, and the drift cleanup removes field `orders.amount`
- **THEN** the cleanup applies with a warning naming `amount_total` and `twice`, both metrics are held in the document's `SLAYER` entry, the stored document is Ossie-valid, and on load both are unloadable with diagnostics naming `orders.amount` and, for `twice`, the chain through `amount_total`

#### Scenario: A drift cleanup that drops a dataset applies with a warning
- **WHEN** table `customers` is dropped from the database and the drift cleanup deletes dataset `customers`
- **THEN** the cleanup applies with a warning naming `revenue_per_customer`, and on load `revenue_per_customer` is unloadable with a diagnostic naming `customers`, while `orders` loads

#### Scenario: REST reports a refused delete
- **WHEN** `DELETE /datasets/customers` would break `revenue_per_customer`
- **THEN** the response is a 400 naming `revenue_per_customer`, and `customers` is kept

### Requirement: Scalar functions and CASE around aggregates evaluate as written
An Ossie document's metric whose expression applies a scalar function or `CASE` to aggregates SHALL load with no load warning, SHALL NOT be reported as not evaluable by `slayer import-osi`, and SHALL return the value the same SQL returns over the source rows of each result group. This includes:
- `IFF`, `IF`, `ZEROIFNULL`, `NVL`, `NVL2`, `NULLIFZERO`, `COALESCE`, `NULLIF`, `ROUND` and `ABS` applied to aggregates or arithmetic over them;
- `CASE` with or without `ELSE`, whose conditions or branches are aggregates;
- the same around an aggregate with `FILTER (WHERE …)`.

This SHALL hold for dataset-scoped and model-scoped metrics alike. A field whose expression is a `CASE` or `IFF` over its row's values SHALL likewise load without a warning and return the row's value.

#### Scenario: Scalars around aggregates match SQL per group
- **WHEN** a document's dataset `orders` has the metrics `IFF(SUM(amount) > 0, SUM(amount), 0)`, `ZEROIFNULL(SUM(amount))`, `NVL2(MAX(amount), 1, 0)`, `NULLIFZERO(COUNT(amount))`, `ROUND(AVG(amount), 1)`, `CASE WHEN COUNT(*) > 1 THEN SUM(amount) END` and `ZEROIFNULL(SUM(amount) FILTER (WHERE status = 'paid'))`, and a group has only NULL amounts
- **THEN** grouped by `orders.status`, on DuckDB and on SQLite, each metric equals the same expression evaluated as SQL over that group's rows, and the import reports nothing for them

#### Scenario: A model-scoped CASE over aggregates evaluates
- **WHEN** a document has the model-scoped metric `CASE WHEN SUM(orders.amount) > 15 THEN 'hi' ELSE 'lo' END`
- **THEN** a query naming it, with no dimension and grouped by `orders.status`, returns the label the same SQL gives per group on DuckDB and on SQLite

#### Scenario: A CASE field evaluates per row
- **WHEN** a document field `tier` has expression `CASE WHEN amount > 10 THEN 'big' WHEN amount IS NULL THEN 'none' ELSE 'small' END`
- **THEN** grouping by `orders.tier` returns the labels the same SQL gives over the source rows, on DuckDB and on SQLite

#### Scenario: Imported first and last windows keep their window form
- **WHEN** a document declares the fields `FIRST_VALUE(id) OVER (ORDER BY at)` and `LAST_VALUE(id) OVER (ORDER BY at ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)`, each also written with `DESC` and with an explicit `NULLS FIRST`, over rows whose `at` includes NULL
- **THEN** the stored text keeps every window form, the import reports none as not evaluable, and each field returns the value the window gives under Ossie's NULL placement on DuckDB and on SQLite, which differs from `first(id, at)` / `last(id, at)` on the NULL-keyed row

### Requirement: The corpus import reports only known unevaluable entities
Importing each Ossie corpus document into its own empty datasource SHALL report as not evaluable exactly the entities a committed manifest lists, each with its reason category; so SHALL its refusals. Each manifest entry SHALL name the Ossie clause that requires or permits not evaluating the entity: an entry in `nonportable_dialects` having no meaning Ossie defines, a Layer 3 rejection with its error code, or a document rule such as qualified names in model-scoped metrics or `AGG` on a column that is not a measure. Any entity the import newly reports as not evaluable, or no longer reports, SHALL fail the corpus test until the manifest is updated.

#### Scenario: A new not-evaluable entity fails the corpus test
- **WHEN** every corpus document is imported
- **THEN** the set of (document, entity, reason category) the import reports as not evaluable equals the committed manifest

#### Scenario: Every manifest entry names its Ossie clause
- **WHEN** the committed manifest is read
- **THEN** every entry names one of the clauses above, and none names only SLayer's own limitation

### Requirement: Reads see every outside change to the stored documents
Every read of a datasource's stored documents SHALL reflect them as they are stored at the time of the read: a
document file or row edited, added or deleted outside SLayer SHALL be seen by the next load, on YAML and on SQLite
storage, without restarting the process. A storage SHALL read again only the documents that changed since it last
read them, or whose change since then it cannot rule out.

#### Scenario: A dataset document edited outside SLayer
- **WHEN** a dataset document of a datasource is loaded, then its file is edited outside SLayer to add a field
- **THEN** the next `get_dataset` returns the dataset with the new field

#### Scenario: An edit within the timestamp granularity
- **WHEN** a YAML dataset document is rewritten outside SLayer with text of the same size, keeping its modification
  time, right after SLayer read it
- **THEN** the next load returns the rewritten content

#### Scenario: A dataset document added and one deleted outside SLayer
- **WHEN** a dataset document is added to a datasource's documents with a reference to it in the datasource model,
  and another dataset's document and reference are deleted, outside SLayer
- **THEN** the next load lists the added dataset and no longer lists the deleted one

#### Scenario: A SQLite row changed by another client
- **WHEN** a stored document row of a SQLite store is updated, inserted or deleted through a raw SQL connection
- **THEN** the next load through the SLayer storage sees the change

#### Scenario: Another storage instance writes
- **WHEN** a second storage instance over the same store saves a dataset of a datasource, and the first instance
  then saves another dataset of that datasource
- **THEN** the stored documents hold both datasets

### Requirement: Saving many datasets equals saving them in turn
`save_datasets` SHALL leave the same stored texts, emit the same warnings in the same order, and report the same
failures as calling `save_dataset` for each dataset in order, each dataset that fails being reported and the others
saved. With `stop_at_first_failure`, the datasets after the first failure SHALL be neither saved nor validated, as
when a loop of `save_dataset` calls stops at the first exception. Ingestion and the dbt and Cube imports SHALL save
through it, each keeping its failure reporting.

#### Scenario: A failure in the middle of a batch
- **WHEN** a batch of three datasets is saved and the second fails validation
- **THEN** the first and third are stored as `save_dataset` would store them and the second is reported with the
  error `save_dataset` raises

#### Scenario: A dataset relating to a failed one
- **WHEN** a batch saves `orders`, which fails validation, and then `items`, whose relationship targets `orders`
- **THEN** `items` is stored as `save_dataset` stores it once `orders` has failed: with a relationship to a dataset
  the datasource does not hold

#### Scenario: Stopping at the first failure
- **WHEN** a dbt import saves five datasets and the third fails
- **THEN** the first two are stored, the last two are not, and the import raises the third's error

#### Scenario: Ingestion of many tables
- **WHEN** a datasource of twenty tables is ingested
- **THEN** the stored documents equal those of saving each ingested dataset in turn

### Requirement: A relationship is written in its declared direction
A relationship SLayer writes to a document's top-level `relationships` SHALL have its declaring dataset as `from` and its target as `to`, with `cardinality: OneToMany` for a one-to-many relationship, `cardinality: OneToOne` for a one-to-one relationship and no `cardinality` key for a many-to-one relationship. A relationship that is many-to-one, one-to-many or one-to-one, untrusted, LEFT-joined and without SLayer-only content SHALL be written without a `SLAYER` entry. A relationship a save does not change SHALL keep its stored text, an explicit `cardinality: ManyToOne` included.

#### Scenario: A one-to-one relationship needs no SLAYER entry
- **WHEN** `edit_dataset` adds a `one_to_one` relationship from document dataset `orders` to document dataset `invoices`
- **THEN** the document gains a relationship `from: orders`, `to: invoices`, `cardinality: OneToOne` with no `SLAYER` entry, and it reads back as `one_to_one`

#### Scenario: An explicit default survives an unrelated edit
- **WHEN** a document's relationship declares `cardinality: ManyToOne` and `edit_dataset` changes a field description of its `from` dataset
- **THEN** the saved text still holds `cardinality: ManyToOne`

#### Scenario: Changing the cardinality rewrites the key
- **WHEN** `edit_dataset` changes that relationship to `one_to_many` and then back to `many_to_one`
- **THEN** the document holds `cardinality: OneToMany` after the first save and no `cardinality` key after the second

### Requirement: Relationships Ossie cannot express live in the dataset's SLAYER entry
A many-to-many relationship and a relationship of unset cardinality SHALL NOT be written to a document's top-level `relationships`, where Ossie would read them as many-to-one. Each SHALL be held in the `SLAYER` entry of its declaring dataset and restored on every load, visible to native queries, `inspect` and search as a relationship of that dataset, and editable through the dataset tools. A relationship held there SHALL name only datasets of its own model; one into another model's dataset is held as "Dataset tools edit a document's datasets through the document" specifies.

#### Scenario: A many-to-many relationship stays out of the core list
- **WHEN** `edit_dataset` adds a `many_to_many` relationship from document dataset `orders` to document dataset `tags`
- **THEN** the document's top-level `relationships` does not hold it, the `SLAYER` entry of `orders` does, the document passes upstream's validator, and `orders` reads back with the relationship

#### Scenario: A many-to-many relationship gives no Ossie step
- **WHEN** that relationship is the only one between `orders` and `tags` and a strict query reads a metric of `orders` by a field of `tags`
- **THEN** it fails with `E_NO_PATH`

### Requirement: A dataset is validated in its loaded form
A dataset read from a stored document SHALL be validated once, in the form it loads as: its Ossie core with every `SLAYER` entry of the dataset and its members applied. No check SHALL read a form without some of those entries. A dataset whose loaded form is valid SHALL load; one whose loaded form is invalid SHALL fail to load with the validation error, following `models/document-isolation`.

#### Scenario: A field allows an aggregation its dataset declares
- **WHEN** a stored `orders` declares the aggregation `geomean` in its `SLAYER` entry, and its field `capped` allows `sum` and `geomean`
- **THEN** `orders` loads, `capped` offers exactly `sum` and `geomean`, and `geomean(orders.capped)` runs

#### Scenario: An invalid loaded form fails to load
- **WHEN** a stored `orders`'s field `capped` allows `geomean`, and neither Ossie core nor any `SLAYER` entry of `orders` declares `geomean`
- **THEN** `orders` fails to load with an error naming `capped` and `geomean`, and the other datasets of its datasource load

### Requirement: A source that is neither a name nor a query is refused
A dataset `source` string SHALL name a table or view, or be a query. A string that is neither, such as a function call written without `SELECT … FROM`, SHALL be refused on every engine with a typed error that names the dataset, quotes the source, and suggests writing it as `SELECT * FROM <source>`. It SHALL NOT be read as a table name.

#### Scenario: A bare table-function source is refused
- **WHEN** a document declares a BigQuery dataset `orders` with the source `GRAPH_EXPAND('ds.g')`
- **THEN** loading the dataset fails with the typed error naming `orders`, quoting `GRAPH_EXPAND('ds.g')` and suggesting `SELECT * FROM GRAPH_EXPAND('ds.g')`

#### Scenario: Names and queries still load
- **WHEN** documents declare the sources `db.sales.orders` and `SELECT * FROM GRAPH_EXPAND('ds.g')`
- **THEN** both load, the first as a table and the second as a query

### Requirement: A document in the current form loads with no upgrade warning
A stored or submitted semantic-model document already in the current form SHALL be left unchanged by the load's in-memory upgrade, which SHALL rewrite only the earlier forms `models/stored-upgrade` lists, each where it finds one. Such a document SHALL load with no upgrade warning, and a save of its unchanged datasets SHALL reproduce its text byte for byte.

#### Scenario: An empty relationships list loads quietly
- **WHEN** a stored document of version `0.3.0.dev0` declares `relationships: []` beside one dataset
- **THEN** loading it emits no upgrade warning, and saving its dataset unchanged leaves the text byte for byte, `relationships: []` included

#### Scenario: Every current-form document is a fixed point of the upgrade
- **WHEN** the in-memory upgrade runs over every Ossie corpus document and every document of the format-freeze corpus
- **THEN** it returns each document unchanged

### Requirement: A mapping key always reads as a string
Every YAML text SLayer owns SHALL read an untagged plain scalar mapping key as its own text, at any depth. That covers stored documents and datasets, query-backed datasets, the CLI's dataset and metrics files, datasource configs, the datasource priority file, memory front matter and legacy memory rows. A quoted key SHALL read as its text, and the `<<` merge key SHALL keep its merge meaning. A key carrying an explicit non-string tag SHALL make the text unreadable, with the error naming the key's line. Duplicate-key detection SHALL compare keys under this rule. Mapping values SHALL keep YAML 1.1 typing. Text that holds the same data SHALL load equal whether it is stored as YAML or as JSON. Inside a vendor payload this deliberately diverges from upstream Ossie's PyYAML loader; every Ossie-level key is a schema property, so core content reads the same under both.

#### Scenario: A composite with a bare `on:` from a CLI file
- **WHEN** `slayer datasets create` reads a file declaring a composite dataset whose member reads `{dataset: profiles, on: {id: id}}`
- **THEN** the dataset is saved, and its member's join reads `id = id`

#### Scenario: A hand-edited stored composite with a bare `on:`
- **WHEN** a stored dataset file in a YAML store is edited by hand so that a composite member reads `on: {id: customer_id}`
- **THEN** `get_dataset` returns the dataset with that member's join

#### Scenario: A joined relation with a bare `on:` in a query-backed dataset
- **WHEN** a stored query-backed dataset's population joins `{type: inner, dataset: customers, alias: c, on: "o.customer_id = c.id"}`
- **THEN** the dataset loads, and its population joins `customers` on `o.customer_id = c.id`

#### Scenario: A joined relation with a bare `on:` in a memory's query
- **WHEN** a stored memory's front matter attaches a query whose population joins a relation with a bare `on:` key
- **THEN** the memory loads with that query's join condition intact

#### Scenario: A binding for a field named `no`
- **WHEN** a document binds `{no: order_no}` and is saved and loaded again
- **THEN** the loaded binding maps `no` to `order_no`

#### Scenario: YAML and SQLite forms of one document
- **WHEN** one document containing the keys `on`, `no`, `2024` and `null` is saved to a YAML store and to a SQLite store
- **THEN** loading it from each store yields equal data, with all four keys as strings

#### Scenario: A bare and a quoted `on` in one mapping
- **WHEN** a document's mapping holds both `on:` and `'on':`
- **THEN** the document is refused as repeating the key `on`, naming both lines

#### Scenario: `on` and `true` in one mapping
- **WHEN** a document's mapping holds both `on:` and `true:`
- **THEN** it loads with two distinct keys, `on` and `true`

#### Scenario: A datasource config that repeats a key
- **WHEN** a YAML store's datasource config holds both `host:` and `'host':`
- **THEN** the datasource is treated as an unreadable config, as invalid YAML is

#### Scenario: A key with an explicit non-string tag
- **WHEN** a document's mapping holds the key `!!int 1`
- **THEN** the document is refused as unreadable, the error naming the key's line and saying that a mapping key must be a string

#### Scenario: A merge key still merges
- **WHEN** a document's mapping holds `<<: *base`
- **THEN** the mapping holds `base`'s keys, as before

#### Scenario: A value keeps YAML 1.1 typing
- **WHEN** a document's mapping holds `flag: on`
- **THEN** `flag` reads as `true`

### Requirement: SLayer quotes a key a YAML 1.1 reader would retype
Every YAML text SLayer writes SHALL quote any mapping key whose plain spelling a YAML 1.1 reader would read as something other than that string. A key the text already quotes SHALL stay quoted.

#### Scenario: An edit adding the key `on`
- **WHEN** an edit adds the key `on` to a stored document
- **THEN** the stored text writes the key quoted, and a plain YAML 1.1 reader reads it as the string `on`

#### Scenario: A new document holding the key `no`
- **WHEN** SLayer writes a new stored document holding the key `no`
- **THEN** the stored text writes the key quoted

### Requirement: An edit sees what a load reads
An edit of YAML text SLayer owns SHALL act on exactly the data a load of that text yields, keys and values alike, including when the same text is edited repeatedly. Keys and lines the edit does not change SHALL keep their text.

#### Scenario: A value an edit reads
- **WHEN** an edit reads the value of `flag: on` in a document
- **THEN** it sees `true`

#### Scenario: An edit leaves untouched keys as written
- **WHEN** only the `description` of a document holding the keys `2024:` and `null:` is edited
- **THEN** the lines holding `2024:` and `null:` are unchanged, and the reloaded document differs from the original only in `description`

#### Scenario: Consecutive edits of one text
- **WHEN** a document holding the keys `on`, `2024` and `null`, the value `flag: on` and a `<<` merge is edited twice in a row
- **THEN** the second edit sees exactly what a load of the first edit's result yields, and no key is added twice

### Requirement: SLayer's validity check agrees with upstream's validator
SLayer's validity check SHALL report a document invalid exactly when the vendored upstream `validation/validate.py` reports an error for it, on every sqlglot version SLayer supports, at load and at save alike, including:
- In a dataset-scoped `OSSIE_SQL_2026` metric, `AGG` SHALL be valid only as `AGG(source.measure)`: a single column argument qualified by `source` in any case, with no further qualifier, no `*`, a non-empty name and no `FILTER` clause, in a dataset that declares no field named `source`. Any other `AGG` call there SHALL be an error stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference; a `FILTER` clause and a field named `source` SHALL each be an error stating that cause.
- `AGG` in a field expression SHALL be an error stating that `AGG` is allowed only in metrics, as `AGG(dataset.metric)` in a model-scoped metric and `AGG(source.measure)` in a dataset-scoped metric.
- An alias at the root of an expression (`a AS b`, `a b`) SHALL be an error in every dialect the check parses.
- Only the top-level `sql` is `OSSIE_SQL_2026`. A `nonportable_dialects` entry is opaque whatever its dialect, `OSSIE_SQL_2026` included: no rule for `OSSIE_SQL_2026` below SHALL check it, and an entry of a dialect the check does not parse SHALL be reported as a warning that its expressions went unchecked, never as an error.
- In a dataset-scoped metric, a qualifier other than `source` in the top-level `sql` SHALL be an error naming the metric and the qualifier; in a non-portable entry, a qualifier that is a declared field of the dataset, or a path starting with `source`, SHALL be accepted, and any other qualifier (one naming a dataset the document declares, or a name it does not declare) SHALL be a warning naming the metric and the qualifier, never an error.
- In `OSSIE_SQL_2026` (the top-level `sql`), each of these SHALL be an error naming the construct: `INTERVAL`, an `IN` list with no value, an alias nested in the expression, `DISTINCT` without an argument, a `::` cast, a `[...]` array or subscript, a `{...}` literal, a `?`, `:name` or `@name` parameter, `LIKE ... ESCAPE`, and a `*` or `t.*` outside a function call. Other dialects SHALL be unaffected by these.
- An `OSSIE_SQL_2026` field or metric expression that is a query SHALL be an error with upstream's message stating what made it one: a `SELECT` the text writes, a set operation, a `VALUES` list, a projection list, a clause (`FROM`, `WHERE`, `GROUP BY`, …), or a subquery anywhere in the expression (`EXISTS (SELECT …)` and `x IN (SELECT …)` included). An aggregate's `FILTER (WHERE …)` and a window's `PARTITION BY`, `ORDER BY` and frame SHALL NOT count as clauses. Other dialects SHALL be unaffected.
- In an `OSSIE_SQL_2026` field expression, an aggregate call without an `OVER` clause SHALL be an error naming each such function once, in order, and stating that a field expression is scalar. An aggregate in a window's `PARTITION BY` or `ORDER BY`, or in the windowed call's argument, counts as having no `OVER` clause. `AGG` stays with the `AGG` rule, and a call inside a subquery is not checked. Other dialects SHALL be unaffected.
- In `OSSIE_SQL_2026`, comparisons SHALL NOT chain: a comparison (`=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`), an `IS` test, an `IN` test, a `BETWEEN` test or a `LIKE` / `ILIKE` test whose operand is itself one of these, unparenthesised, SHALL be an error with upstream's message stating that comparisons do not chain and to parenthesize each comparison. Comparisons that are separate arguments, list elements or partition keys (`COALESCE(x > 0, y > 0)`, `PARTITION BY a > 0, b > 0`), or that are joined by `AND` / `OR`, SHALL NOT count as chained. Other dialects SHALL be unaffected.
- Every line of the vendored `compliance/expressions/valid.txt` SHALL pass the syntax check of an `OSSIE_SQL_2026` expression, and every line of `invalid.txt` SHALL fail it.

A stored document that a tightened rule makes invalid SHALL be unloadable with that error, per `models/document-isolation`; SLayer SHALL NOT rewrite the expression.

#### Scenario: A source-measure call is accepted
- **WHEN** a dataset-scoped metric's `sql` is `COALESCE(AGG(source.revenue), 0) - AGG(source.refunds)`
- **THEN** the document is valid

#### Scenario: AGG of a field in a dataset metric is refused
- **WHEN** a dataset-scoped metric `orders.revenue_total` has `sql: AGG(total_usd)` where `total_usd` is a field
- **THEN** the document is invalid with an error naming `orders.revenue_total` and stating that `AGG` in a dataset-scoped metric takes a single `source.measure` reference

#### Scenario: A field named source blocks source measures
- **WHEN** dataset `orders` declares a field named `source` and a metric with `sql: AGG(source.revenue)`
- **THEN** the document is invalid with an error stating that the dataset declares a field named `source`

#### Scenario: Vendor dialects are unaffected
- **WHEN** a dataset-scoped metric has only the entry `{dialect: SNOWFLAKE, expression: "AGG(total_usd)"}` and a field has only `{dialect: POSTGRES, expression: "order_date + INTERVAL '7 days'"}`
- **THEN** the document is valid

#### Scenario: Portable INTERVAL is refused
- **WHEN** a field has `sql: order_date + INTERVAL '7 days'`
- **THEN** the document is invalid with an error stating that `INTERVAL` is not part of `OSSIE_SQL_2026`

#### Scenario: An aggregate in a field is refused
- **WHEN** a field `revenue` has `sql: SUM(amount)`, and separately `sql: amount / SUM(amount) OVER ()`
- **THEN** the first document is invalid with an error stating that `revenue` calls SUM without an OVER clause in a field expression, and the second is valid

#### Scenario: An alias root is refused in a vendor dialect
- **WHEN** a field has only the entry `{dialect: SNOWFLAKE, expression: "amount AS total"}`, and another only `{dialect: POSTGRES, expression: "price quantity"}`
- **THEN** each document is invalid with an error stating that an expression was expected and an alias found, while `{dialect: SNOWFLAKE, expression: "CAST(amount AS NUMBER)"}` is valid

#### Scenario: Vendor syntax in portable sql is refused
- **WHEN** a field has `sql` `amount::int`, `tags[1]`, `ARRAY[1, 2]`, `{'a': 1}`, `:start_date`, `@start_date`, `?`, `name LIKE 'a!%' ESCAPE '!'`, `*` or `orders.*`
- **THEN** each document is invalid with an error naming the construct, the `::` one saying to write `CAST(x AS type)`, while `COUNT(*)`, `CAST(amount AS INT)` and `ARRAY(1, 2)` are valid

#### Scenario: The same vendor syntax in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: POSTGRES, expression: "amount::int"}`
- **THEN** the document is valid

#### Scenario: A query in portable sql is refused
- **WHEN** a metric's `sql` is `SELECT a FROM t`, `SELECT SUM(amount)`, `SUM(amount) FROM orders`, `SUM(amount), SUM(qty)`, `SUM(amount) UNION SELECT 1`, `amount > (SELECT AVG(amount) FROM orders)`, `EXISTS (SELECT 1 FROM orders)` or `status IN (SELECT status FROM orders)`
- **THEN** each document is invalid with the error upstream's validator reports for it, and SLayer's verdict on each agrees with upstream's

#### Scenario: Expression modifiers are not clauses
- **WHEN** a metric's `sql` is `SUM(amount) FILTER (WHERE status = 'paid')`, and a field's `sql` is `SUM(amount) OVER (PARTITION BY status ORDER BY order_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)`
- **THEN** both documents are valid

#### Scenario: A released document with a tightened construct is unloadable
- **WHEN** a document stored by 2.1 holds a field with `sql: amount::int`
- **THEN** the document is unloadable with the `::` error naming the field, its text is unchanged, and the datasource's other documents and datasets load

#### Scenario: An OSSIE_SQL_2026 entry is opaque to the portable rules
- **WHEN** a field has only the entry `{dialect: OSSIE_SQL_2026, expression: "a::int"}`, and a dataset-scoped metric has only the entry `{dialect: OSSIE_SQL_2026, expression: "AGG(total_usd)"}`
- **THEN** each document is valid, with a warning that the `OSSIE_SQL_2026` entries went unchecked

#### Scenario: A vendor metric qualifier is a warning
- **WHEN** dataset `orders` declares a metric `total` with only the entry `{dialect: DATABRICKS, expression: "SUM(custmers.id)"}`, and separately one with only `{dialect: DATABRICKS, expression: "SUM(customers.id)"}` where `customers` is a declared dataset
- **THEN** both documents are valid, each with a warning naming `orders.total` and the qualifier, and the same expressions as the top-level `sql` are errors

#### Scenario: Chained comparisons in portable sql are refused
- **WHEN** a field has `sql` `a = b = c`, `FALSE = NULL IS NULL`, `x NOT IN (1, 2) = TRUE`, `x NOT BETWEEN 1 AND 2 = TRUE`, `x IS NOT NULL = TRUE` or `x = y NOT IN (1, 2)`
- **THEN** each document is invalid with an error stating that comparisons do not chain, and SLayer's verdict on each agrees with upstream's

#### Scenario: Parenthesised and separate comparisons are accepted
- **WHEN** a field has `sql` `(a = b) = c`, `FALSE = (NULL IS NULL)`, `(x IS NOT NULL) = TRUE`, `COALESCE(x > 0, y > 0)` or `IF(x IS NULL, y IS NULL, FALSE)`, and a metric's `sql` is `SUM(x) OVER (PARTITION BY a > 0, b > 0)`
- **THEN** each document is valid

#### Scenario: A chained comparison in a dialect entry is accepted
- **WHEN** a field has only the entry `{dialect: DUCKDB, expression: "a = b = c"}`
- **THEN** the document is valid

### Requirement: Unknown types over a parameterized sql source resolve from the bound source
An untyped field of a dataset whose `sql` source holds `{var}` or `{? ?}` placeholders SHALL be resolved from the source bound as a query passing no variables binds it (`models/schema-drift` › A parameterized sql source is checked as a query without variables binds it). Over a source that cannot be bound the field SHALL stay unknown, as when its probe fails.

#### Scenario: An untyped field over a block-bearing source aggregates
- **WHEN** a dataset with `sql` `SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}` declares field `rate` with no `datatype`, and `rate` is a decimal column
- **THEN** `sum(fx.rate)` returns the column's sum, with and without `as_of` passed
