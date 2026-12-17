## MODIFIED Requirements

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
- a model-scoped metric reading a field unqualified or outside an aggregate;
- an expression whose runnable form SLayer's expression reader cannot parse (for example parentheses nested past the reader's depth limit);
- a dataset-scoped metric that evaluates a measure of its dataset's source with `AGG(source.measure)`, where the dataset's engine or source is not a supported measure relation (`compatibility/measure-relation-sources`). Its reason names the engine or the unsupported source form. Ossie requires a consumer to reject `AGG` on a column that is not a measure, and never to replace it with an ordinary aggregate;
- a dataset-scoped metric whose only runnable form is a non-portable entry qualifying a name by another dataset or by a name the document does not declare (Ossie makes such an entry a warning, not an error);
- an expression with no form it runs on the datasource and no candidate left after the load translation's skips (written only in dialects SLayer cannot read, such as `DAX` or `MDX`, or only in entries whose translation is skipped). Its warning SHALL name each dialect the expression carries, the datasource's dialect and why each candidate was skipped;
- any model-scoped metric that reaches such an entity, directly through `AGG(d.m)` or transitively through other model-scoped metrics. Its warning SHALL name the dependency chain.

Every query reading the entity SHALL fail with a typed error naming it and the reason; no other entity SHALL be affected. A save SLayer authors that adds or changes a definition to one SLayer cannot evaluate SHALL be refused with that typed error. An unchanged entity that loaded with a warning SHALL survive saves of other parts of its document.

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

### Requirement: The corpus import reports only known unevaluable entities
Importing each Ossie corpus document into its own empty datasource SHALL report as not evaluable exactly the entities a committed manifest lists, each with its reason category; so SHALL its refusals. Each manifest entry SHALL name the Ossie clause that requires or permits not evaluating the entity: an entry in `nonportable_dialects` having no meaning Ossie defines, a Layer 3 rejection with its error code, or a document rule such as qualified names in model-scoped metrics or `AGG` on a column that is not a measure. Any entity the import newly reports as not evaluable, or no longer reports, SHALL fail the corpus test until the manifest is updated.

#### Scenario: A new not-evaluable entity fails the corpus test
- **WHEN** every corpus document is imported
- **THEN** the set of (document, entity, reason category) the import reports as not evaluable equals the committed manifest

#### Scenario: Every manifest entry names its Ossie clause
- **WHEN** the committed manifest is read
- **THEN** every entry names one of the clauses above, and none names only SLayer's own limitation

## ADDED Requirements

### Requirement: A document in the current form loads with no upgrade warning
A stored or submitted semantic-model document already in the current form SHALL be left unchanged by the load's in-memory upgrade, which SHALL rewrite only the earlier forms `models/stored-upgrade` lists, each where it finds one. Such a document SHALL load with no upgrade warning, and a save of its unchanged datasets SHALL reproduce its text byte for byte.

#### Scenario: An empty relationships list loads quietly
- **WHEN** a stored document of version `0.3.0.dev0` declares `relationships: []` beside one dataset
- **THEN** loading it emits no upgrade warning, and saving its dataset unchanged leaves the text byte for byte, `relationships: []` included

#### Scenario: Every current-form document is a fixed point of the upgrade
- **WHEN** the in-memory upgrade runs over every Ossie corpus document and every document of the format-freeze corpus
- **THEN** it returns each document unchanged
