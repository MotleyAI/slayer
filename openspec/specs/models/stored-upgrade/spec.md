# models/stored-upgrade Specification

## Purpose
Guarantees that a store written by any released SLayer version still loads, re-saves, re-ingests and queries with that release's results when opened by a later version. Stored documents are repaired on load; live client input keeps today's validation.

## Requirements

### Requirement: A released store opens with its release's results

A store written by SLayer 0.10.2, and a store written by SLayer 1.8.2, SHALL each load completely when opened by the current version, both with its datasource present and with the datasource entry absent. The 0.10.2 store SHALL hold every model and memory shape that release could write: ingested models, a Cube import whose foreign key is not a dimension, a multi-stage query-backed model ordering by `rank(...)`, an aggregation reading a quoted parameter, legacy time literals, and a memory with a query. The 1.8.2 store SHALL hold the list-column shapes that release could write: ingested native list columns, an `sql`-mode list column whose undeclared `element_type` 1.8.2 stored as `UNKNOWN`, a sole primary key allowing `collect`, stored measures and a query-backed model using `collect`, the list functions and list elements, and a memory with such a query. With the datasource present, every model SHALL re-save and the datasource SHALL re-ingest. Every query the release could run SHALL return the rows the release returned.

#### Scenario: The 0.10.2 corpus opens with its datasource present

- **WHEN** the committed store written by `motley-slayer==0.10.2` is opened with its DuckDB datasource present
- **THEN** every model and memory loads, every model re-saves, the datasource re-ingests, and every recorded query returns the rows recorded from 0.10.2

#### Scenario: The 0.10.2 corpus opens offline

- **WHEN** the same store is opened with its datasource entry removed
- **THEN** every model and memory loads, without any connection being attempted

#### Scenario: The 1.8.2 corpus opens with its datasource present

- **WHEN** the committed store written by `motley-slayer==1.8.2`, on both the YAML and the SQLite store, is opened with its DuckDB datasource present
- **THEN** every model and memory loads, every model re-saves, the datasource re-ingests, and every recorded query returns the rows recorded from 1.8.2

#### Scenario: The 1.8.2 corpus opens offline

- **WHEN** the same store is opened with its datasource entry removed
- **THEN** every model and memory loads, without any connection being attempted

### Requirement: Live type refinement applies only to models written before refining ingest

On load, a stored model below schema version 8 SHALL have its DOUBLE and SQLite INT base columns refined against the live datasource. At version 8 and above, ingest already wrote refined types. A stored model at version 8 or above SHALL load without consulting the datasource, keeping its stored column types. Refinement SHALL read only the model's own table, through a client of the query engine that is loading the model. A load that needs refinement while the model's datasource has a stored entry but no query engine is loading it SHALL fail with an error stating that the model must be loaded through a query engine. On SQLite, refinement SHALL keep its sampling rules: a column is narrowed to INT only when the sample positively certifies integer storage, a saturated or failed sample leaves the stored type unchanged, and stored INT is widened only on evidence of non-integer storage.

#### Scenario: A v10 model loads with no datasource entry
- **WHEN** a raw v10 model with a DOUBLE base column is loaded and its datasource has no stored entry
- **THEN** it loads with the column still DOUBLE, the stored document is unchanged, and a later `slayer storage upgrade` persists it at the current version

#### Scenario: A v10 model loads with an unreachable datasource
- **WHEN** a raw v10 model with a DOUBLE base column is loaded and its datasource is a Postgres server that refuses connections
- **THEN** it loads, and no connection to the datasource is attempted

#### Scenario: A pre-v8 model still requires its datasource
- **WHEN** a raw v5 model with a refineable DOUBLE base column is loaded and its datasource has no stored entry
- **THEN** loading fails with the error stating that the datasource is unavailable for type refinement

#### Scenario: A v7 model is still refined
- **WHEN** a raw v7 model with a DOUBLE base column backed by a live integer column is loaded through a query engine with its datasource present
- **THEN** the column loads as INT

#### Scenario: Refinement reads only the model's table
- **WHEN** a raw v7 model is loaded through a query engine whose datasource holds several tables
- **THEN** exactly one table's columns are read

#### Scenario: Refinement without a query engine is refused
- **WHEN** a raw v5 model with a refineable DOUBLE base column is loaded directly from storage, with its datasource entry present
- **THEN** loading fails with the error stating that the model must be loaded through a query engine

#### Scenario: Refinement through a gateway
- **WHEN** a raw v7 model is loaded through a query engine whose client factory returns a gateway client, with every direct connection path failing
- **THEN** the column is refined from the gateway's metadata

#### Scenario: SQLite refinement keeps its sampling rules
- **WHEN** raw v7 SQLite models are loaded through a query engine with base columns holding integers only, mixed REAL values, BLOBs, coercible text, non-coercible text, non-finite text, more rows than the sample cap, and in an attached schema with a quoted identifier
- **THEN** only the integers-only column is narrowed, stored INT columns with non-integer evidence are widened, and the saturated column keeps its stored type

#### Scenario: The 0.10.2 corpus opens through storage and through an engine
- **WHEN** the committed 0.10.2 store is opened offline, both directly from storage and through a query engine
- **THEN** every model and memory loads both ways, without any connection being attempted

### Requirement: Stored rank-family orders get an explicit direction

On load of a stored query, wherever it is stored (a model's `source_queries` and their stages, or a memory's query), every rank-family call without a direction SHALL be given `direction='desc'`. This covers order items persisted as a placeholder column with their expression text, and it SHALL also run on documents already stored at the version that first introduced the direction rewrite. A query sent by a client, without a stored version, SHALL NOT be rewritten.

#### Scenario: A 0.10.2 stage ordering by rank executes

- **WHEN** a raw 0.10.2 multi-stage query-backed model's second stage orders by an item persisted as `{column: {name: _funcstyle_pending}, direction: asc, raw_formula: "rank(rev:sum)"}`
- **THEN** the model loads and executes, ranking descending as 0.10.2 did, on both the YAML and the SQLite backends

#### Scenario: A 0.10.2 memory query ordering by rank executes

- **WHEN** a memory stored by 0.10.2, as YAML frontmatter or as a SQLite row, bundles a query whose order item is persisted with `raw_formula: "rank(rev:sum)"`
- **THEN** the memory loads and its query executes, ranking descending

#### Scenario: A document stored after the first direction rewrite is repaired

- **WHEN** a stored v13 model holds a v5 source query whose order item still carries `raw_formula: "rank(rev:sum)"` without a direction
- **THEN** it loads as the current model and query versions, with the order item ranking descending

#### Scenario: A memory stored after the first direction rewrite is repaired

- **WHEN** a stored v3 memory bundles a v5 query whose order item still carries `raw_formula: "rank(rev:sum)"` without a direction
- **THEN** it loads as the current memory and query versions, with the order item ranking descending

### Requirement: Stored legacy date ranges are repaired on load

On load of a stored query, wherever it is stored, each time dimension's `date_range` SHALL be repaired before validation:
- A range whose length is not 2 SHALL be dropped, as 0.10.x applied no filter for it.
- A bound carrying a zone offset (`Z` or `±HH:MM`) SHALL lose the offset and keep its wall-clock time, as 0.10.x databases read it.
- A slashed date `YYYY/MM/DD`, optionally followed by a time, SHALL become its dashed ISO form.
- Any other bound SHALL be left unchanged, for validation to judge.

A query sent by a client SHALL keep being rejected for these shapes.

#### Scenario: Offset bounds return the 0.10.2 rows

- **WHEN** a raw 0.10.2 query-backed model's source query has `date_range: ['2024-01-01T00:00:00Z', '2024-12-31T23:59:59Z']`
- **THEN** it loads and returns the rows 0.10.2 returned on DuckDB and on Postgres

#### Scenario: Slashed bounds return the 0.10.2 rows

- **WHEN** a raw 0.10.2 query-backed model's source query has `date_range: ['2024/01/01', '2024/12/31']`
- **THEN** it loads and returns the rows 0.10.2 returned

#### Scenario: Ranges of length other than two apply no filter

- **WHEN** a raw 0.10.2 query-backed model's source query has a `date_range` of `[]`, of one element, or of three elements
- **THEN** it loads and returns the unfiltered rows, as 0.10.2 did

#### Scenario: A memory query with an offset bound runs

- **WHEN** a memory stored by 0.10.2, as YAML frontmatter or as a SQLite row, bundles a query whose `date_range` bound carries `+02:00`
- **THEN** the memory loads and its query runs, filtering on the bound's wall-clock time

#### Scenario: Client queries keep the strict check

- **WHEN** a client sends a query without a version whose `date_range` is `[]` or has a bound with a zone offset
- **THEN** the query is rejected with today's construction error

### Requirement: Stored legacy filter literals are repaired on load

On load of a stored query, a string literal in a stored filter SHALL be repaired with the same offset and slash rules, before its whole-day upgrade and its qualified-reference upgrade, when both of these hold:
- It is a direct comparison operand (`=`, `==`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, either operand order, or any element of an all-literal `IN` or `NOT IN` list).
- The other side is a column reference that the binder reads, from the query's population by the reading its qualified-reference upgrade keeps, as a DATE or TIMESTAMP column: its own qualifier dropped, each hop over a join declared on either model, a lone unmatched hop routed by a unique short-form route, the query's extensions applied, a column an extension declares typed by its declared type, and a double-quoted segment matched by its exact spelling, else by its Ossie normalized form. A memory's query is read in the datasource its qualified-reference upgrade reads (the datasource priority applied); a population naming an earlier stage reads only the columns that stage's extension joins name, untyped.

A literal whose column cannot be typed, or that compares a non-temporal column, SHALL be left unchanged; the qualified-reference upgrade then keeps or refuses the document.

#### Scenario: An offset literal against a timestamp runs

- **WHEN** a stored query filters `ordered_at >= '2024-01-01T00:00:00Z'` where `ordered_at` is a TIMESTAMP column
- **THEN** it loads and runs, filtering on `2024-01-01 00:00:00`

#### Scenario: Every operand layout is repaired

- **WHEN** stored filters read `'2024/01/01' <= ordered_at`, `ordered_at >= '2024-01-01T00:00:00Z' and ordered_at <= '2024-06-30T00:00:00+02:00'`, `ordered_at IN ('2024/01/01', '2024/02/01')` and `customers.signed_up_at >= '2024-01-01T00:00:00Z'` (a joined TIMESTAMP column)
- **THEN** every legacy literal in them is repaired and each filter runs

#### Scenario: Non-temporal and unresolvable comparisons stay verbatim

- **WHEN** stored filters read `status = '2024/01/01'` (a TEXT column) and `ordered_at IN ('2024/01/01', status)`
- **THEN** both are left unchanged

#### Scenario: A short-form reference routed over two hops is repaired

- **WHEN** a stored query on `orders` filters `regions.opened_on >= '2024/01/01'`, where `opened_on` is a DATE column of `regions`, reached only by the route `orders → customers → regions`
- **THEN** it loads as `orders.customers.regions.opened_on >= '2024-01-01'` and runs, returning the rows of that route

#### Scenario: A hop over a join declared on the peer is repaired

- **WHEN** a stored query on `orders` filters `customers.signed_up_at >= '2024-01-01T00:00:00Z'`, where the only join between them is declared on `customers`
- **THEN** the literal is repaired and the query runs

#### Scenario: A column a query extension declares on a routed model is repaired

- **WHEN** a stored query on `orders` extends `regions` with a DATE column `founded_on` reading `opened_on`, and filters `regions.founded_on >= '2024/01/01'`, `regions` reached by short-form routing
- **THEN** it loads with the column inlined as a DATE cast compared with `'2024-01-01'`, and runs

#### Scenario: A routed non-temporal column stays verbatim

- **WHEN** a stored query on `orders` filters `regions.label = '2024/01/01'`, where `label` is a TEXT column of `regions` reached by short-form routing
- **THEN** its literal is left unchanged and the query keeps its rows

#### Scenario: Quoted segments are matched by their exact spelling

- **WHEN** a stored query on `orders` filters `"Regions"."Opened_On" >= '2024/01/01'`, where `Regions` holds the DATE column `Opened_On`, and other stored queries spell the hop `"regions"` or the leaf `"opened_on"`
- **THEN** the first loads repaired and runs, and neither of the others has its literal repaired

#### Scenario: A stage population types only its extension joins

- **WHEN** a stored query-backed model's second stage reads the first stage, extends it with a join to `customers`, and filters `ordered_at >= '2024/01/01'` and `customers.signed_up_at >= '2024-01-01T00:00:00Z'`
- **THEN** the first literal is left unchanged and the second is repaired

#### Scenario: A population inferred for a root-less query types its references

- **WHEN** a stored query with no population, whose references the qualified-reference upgrade reads from `orders`, filters `regions.opened_on >= '2024/01/01'` reached by short-form routing
- **THEN** the literal is repaired as from `orders`

#### Scenario: An unloadable model does not block an unrelated repair

- **WHEN** the datasource also stores a model that fails to load, and a stored query's routed DATE comparison does not touch it
- **THEN** the literal is repaired and the query runs

#### Scenario: A memory's query is repaired against its priority datasource

- **WHEN** a stored memory's query names a model that two datasources hold, only one of which routes to the filtered DATE column, and the datasource priority puts that one first
- **THEN** the literal is repaired and the query runs there; with the other datasource first, it is left unchanged

### Requirement: Stored query-backed models drop their cached backing SQL

A model SHALL NOT store the rendered SQL of its backing query. On load, a stored model below schema version 15 SHALL drop its `backing_query_sql` field. Inspect and REST SHALL NOT return backing SQL; a query-backed model's SQL SHALL be obtained by a `dry_run` query against it.

#### Scenario: A v14 query-backed model loads without backing SQL

- **WHEN** a stored v14 query-backed model holding `backing_query_sql` is loaded
- **THEN** it loads without the field, the stored document is unchanged, and a save or `slayer storage upgrade` persists it at the current version without it

#### Scenario: Inspect shows no backing SQL

- **WHEN** a query-backed model is inspected with `show_sql=True`
- **THEN** the output has no backing-SQL section, and a `dry_run` query on the model returns its SQL

### Requirement: Stored Mode-B text is upgraded to the SQL string and identifier rules

On load, every Mode-B surface of a stored model, saved query or memory written before this change — `DatasetMetric.expression`, and a stored query's measures, dimensions, computed-dimension expressions, time-dimension columns, order columns and expressions, `main_time_dimension` and filters, recursively through stored `source_queries`, saved queries and extension measures — SHALL be rewritten so that it means under the current grammar what it meant when stored: a double-quoted string literal becomes the equivalent single-quoted literal, a string literal using backslash escapes is re-encoded with its decoded value, a `|` concatenation becomes `||`, two minus signs written with nothing between them are separated by a space, so a double negation never becomes a comment, and a Python `#` comment becomes a `--` comment. The rewrite SHALL be token-exact: text inside string literals is never otherwise touched, and stored text that cannot be tokenised is left unchanged. Stored text that the grammar of the time it claims to be from could not have held SHALL be left unchanged, with a warning naming the document and the field. The grammar of the time SHALL be every spelling the release that wrote the text accepted on that surface: on a query filter also `=`, `<>`, `NULL`, the keywords `AND` / `OR` / `NOT` / `IS` / `IN` in any case, `[NOT] LIKE` with a single-quoted pattern and `||`; on every surface also `CASE … END` (its `WHEN` conditions with the filter spellings), `extract(<part> from x)`, `count(distinct x)`, colon aggregations, `*` arguments and `{var}` placeholders. A text is held when that release's reader parsed it; a text it refused only for what the parse means (an unknown function, a chained comparison) counts as held. Held text SHALL be upgraded with no warning. Mode-A surfaces SHALL NOT be rewritten, and a client query without a version SHALL NOT be rewritten.

#### Scenario: Double-quoted strings in a stored query

- **WHEN** a stored query written before this change filters `status == "paid"` and has measure `sum(iif(region == "EU", amount, 0))`
- **THEN** it loads as `status == 'paid'` and `sum(iif(region == 'EU', amount, 0))` and returns the rows it returned before

#### Scenario: Escapes and embedded quotes

- **WHEN** a stored filter is `name == "O'Brien"`, another `name == 'O\'Brien'`, and a stored measure formula compares with `"tab\there"`
- **THEN** they load as `name == 'O''Brien'` (twice) and a single-quoted literal containing a real tab character, and match the same rows as before

#### Scenario: Pipe concatenation

- **WHEN** a stored computed dimension is `status | region`
- **THEN** it loads as `status || region` and returns the same values

#### Scenario: Adjacent minus signs

- **WHEN** a stored measure formula is `sum(amount) --sum(refund)`, another `sum(a--b)`, and a third `sum(a- -b)`
- **THEN** they load as `sum(amount) - -sum(refund)`, `sum(a- -b)` and `sum(a- -b)` unchanged, and return the values they returned before

#### Scenario: Single equals sign in a stored filter

- **WHEN** a stored memory query and a stored saved query written before this change each filter `status = "ok"`, and another stored saved query filters `status = 'ok'`
- **THEN** the first two load as `status = 'ok'` (qualified by the later upgrades), the third loads unchanged, all three return the rows they returned before, and no warning about the grammar is logged

#### Scenario: SQL filter spellings in a stored filter

- **WHEN** stored filters written before this change are `status <> "ok"`, `status = "ok" AND NOT region = "EU"`, `region IS NULL OR status = "ok"`, `status IN ("ok", "paid")`, `name LIKE 'A%' AND status = "ok"` and `status || region = "okEU"`
- **THEN** each loads with its double-quoted literals single-quoted and the rest byte-identical, returns the rows it returned before, and no warning about the grammar is logged

#### Scenario: 1.x expression spellings in a stored measure

- **WHEN** stored measures written before this change are `sum(CASE WHEN status = "ok" THEN amount ELSE 0 END)`, `count(distinct iif(status == "ok", id, None))` and `sum(iif(extract(year from created_at) == 2024 and status == "ok", amount, 0))`
- **THEN** each loads with its double-quoted literals single-quoted and the rest byte-identical, returns the value it returned before, and no warning about the grammar is logged

#### Scenario: Mode-A text untouched

- **WHEN** a stored model has `DatasetField.sql` `"Order Total" * 2` and a model filter `status = "x"`
- **THEN** both load byte-for-byte unchanged

#### Scenario: Client queries are not rewritten

- **WHEN** a client sends a query without a version that filters `status = "paid"`
- **THEN** it is not rewritten and fails with the double-quoted-name hint unless a column named `paid` exists

#### Scenario: Released stores still open with their results

- **WHEN** the committed 0.10.2 store is opened
- **THEN** every model and memory loads and every recorded query returns the rows recorded from 0.10.2

#### Scenario: Text already in the current grammar is left alone

- **WHEN** a stored model still marked with a version before this rewrite has the measures `sum(x::int)`, `sum(a || b)`, `sum(CAST(x AS INT))` and `sum(x) FILTER (WHERE y > 1)`, and a stored query of the same era filters `x BETWEEN 1 AND 2`
- **THEN** each loads byte-for-byte unchanged and a warning names the document and each such field

#### Scenario: Spellings the old release refused stay unchanged

- **WHEN** a stored query written before this change filters `name LIKE "A%"` and another filters `status = "ok" {? AND region = {r} ?}`
- **THEN** each loads byte-for-byte unchanged and a warning names the document and the field

### Requirement: Stored time dimensions are upgraded to expression text

On load, every time dimension of a stored model's `source_queries`, a saved query or a memory's bundled query written before this change, whose `dimension` (or `column`) is stored as a column-reference object `{"name": …, "model": …}`, SHALL be rewritten to the dotted text `model.name` (`name` when `model` is absent), recursively through nested stored queries, and persisted in that form only by a save or `slayer storage upgrade`; the query SHALL return the rows it returned before. A time dimension already stored as text, and a client query without a version, SHALL NOT be rewritten.

#### Scenario: Stored object form becomes text

- **WHEN** a stored query-backed model's source query holds the time dimension `{"dimension": {"name": "created_at", "model": "customers"}, "granularity": "month"}`
- **THEN** it loads with `field` = `customers.created_at`, dumps it as that string, and returns the same rows as before

#### Scenario: Memory-bundled query

- **WHEN** a memory stored as YAML frontmatter or as a SQLite row bundles a query whose time dimension is stored in the object form
- **THEN** it loads with the dotted text and the bundled query returns the same rows

#### Scenario: The released corpus still opens

- **WHEN** the committed store written by `motley-slayer==0.10.2` is opened
- **THEN** every stored time dimension loads as text and every stored query returns its release's results

### Requirement: Library growth never invalidates a stored artefact

Every name the Mode-B library reserves — scalar and list functions, function spellings, date-part aliases, transforms, built-in granularities, built-in aggregations, and names reserved with no meaning (`agg`) — SHALL be pinned, so a newly reserved name is only accepted when it is a function or function spelling (which a model's own definition shadows) or when a stored-upgrade migration covers stored documents already using it. A stored model whose custom aggregation takes any reserved function or spelling name SHALL load and answer its aggregation, and a stored datasource whose custom granularity takes any reserved name SHALL load after migration and answer through the renamed granularity.

Every name a custom granularity may not take SHALL have a rename gate: the dataset, query and memory versions current when the library reserved it. Every name reserved when the gates were introduced SHALL have the gate dataset 30, query 19, memory 14. A gate added later SHALL be strictly higher, for each of the three, than every earlier gate, so the release that reserves a name also steps the versions its dependents are written at.

#### Scenario: Every reserved function name as a stored aggregation

- **WHEN** for each reserved function and spelling name a stored model defines a custom aggregation of that name with formula `SUM({value})`
- **THEN** each model loads and the aggregation returns the sum of its column

#### Scenario: Every reserved name as a stored granularity

- **WHEN** for each reserved name other than a built-in granularity (never storable as a custom one) a stored datasource defines a custom granularity of that name used by a stored model's time dimension written below its gate
- **THEN** the datasource and model load and the time dimension buckets by the renamed granularity

#### Scenario: An unpinned reservation is caught

- **WHEN** the library reserves a name outside the pinned set that is neither a function nor a function spelling and no migration covers it
- **THEN** the library-growth check fails, naming the unpinned name

#### Scenario: A reservation without a rename gate is caught

- **WHEN** the library reserves a name, a function included, that has no rename gate
- **THEN** the library-growth check fails, naming the name

#### Scenario: A later gate that does not step the versions is caught

- **WHEN** a newly reserved name's gate is not higher than every earlier gate for the dataset, query and memory versions
- **THEN** the library-growth check fails, naming the name

### Requirement: Stored granularities colliding with a library name are renamed

On every load, whatever the datasource's version, a stored datasource custom granularity whose name case-insensitively matches any reserved library name SHALL be renamed to `<name>_granularity`, or `<name>_granularity_<n>` with the smallest `n` ≥ 2 that is free, and the renamed granularity SHALL record its former name as `renamed_from`. A stored granularity carrying `renamed_from` SHALL keep that record. The datasource's renames SHALL be its pending renames together with its recorded ones; a record SHALL decide the new name of its former name, and when two granularities record one former name, the first in list order SHALL decide it.

A reference to a former name SHALL be rewritten to the new name, in every position a granularity name is accepted, only in a document of that datasource written below that former name's rename gate: a dataset, a saved query, a query-backed dataset's stages, or a memory. A nested stored query SHALL be judged by its own version, and a document without a version SHALL count as old. A document at or above the gate SHALL be read as written.

Each pending rename SHALL be logged as a warning naming the datasource and both names; a recorded rename SHALL log nothing. Every rename SHALL apply in memory on every load, which writes nothing. This SHALL hold on both the YAML and the SQLite store. A client saving a custom granularity with a reserved name SHALL still be refused.

#### Scenario: Granularity named left

- **WHEN** a stored datasource defines the granularity `left` and a stored model's query-backed source and a memory's query, both written below the gate, bucket `created_at` by it
- **THEN** after load the granularity is `left_granularity` with `renamed_from: left`, both documents reference `left_granularity`, a warning names the rename, both queries return the rows they returned before, and no stored document changes

#### Scenario: Granularity named collect

- **WHEN** a stored datasource defines the granularity `collect`
- **THEN** it loads as `collect_granularity`, recording `renamed_from: collect`

#### Scenario: The new name is taken

- **WHEN** a stored datasource defines the granularities `left` and `left_granularity`
- **THEN** `left` is renamed to `left_granularity_2` and references to `left_granularity` are untouched

#### Scenario: A recorded rename renames an old document that arrives later

- **WHEN** a store whose datasource was upgraded to `left_granularity` with `renamed_from: left` receives a dataset written below the gate that buckets by `left(created_at)`
- **THEN** the dataset loads reading `left_granularity(created_at)`, returns the rows it returned before, and no rename warning is logged

#### Scenario: A current document is read as written

- **WHEN** a stored datasource defines `left_granularity` with `renamed_from: left`, or still defines the pending `left`, and a dataset at version 30 calls the library function `left(name, 2)`
- **THEN** the dataset loads with `left(name, 2)` unchanged

#### Scenario: A nested stage is judged by its own version

- **WHEN** a dataset at version 30 holds a stored stage at query version 18 that buckets by `left(created_at)`, and its datasource records `renamed_from: left`
- **THEN** the stage loads reading `left_granularity(created_at)`

#### Scenario: An interrupted load completes

- **WHEN** `slayer storage upgrade` is interrupted after storing the datasource with its record but before storing some dependents, or after storing some dependents but before the datasource
- **THEN** a load in between reads every document with the new name, and the next run stores the rest, leaving one consistent store

#### Scenario: A rename converges

- **WHEN** a store whose granularity `contains` was renamed by `slayer storage upgrade` is loaded and upgraded again, on the YAML and on the SQLite store
- **THEN** no document changes and no rename warning is logged

#### Scenario: A granularity colliding with a later library addition

- **WHEN** a later library release reserves `left` with a gate above the current versions, a datasource stored at the current version defines the granularity `left`, and a stored query written at the current query version buckets by `left(created_at)`
- **THEN** on load the granularity is `left_granularity`, the query reads `left_granularity(created_at)`, and it returns the rows it returned before

#### Scenario: A new reserved-name granularity is refused

- **WHEN** a client saves a datasource defining the granularity `left`
- **THEN** the save fails naming the reserved name

### Requirement: Stored aggregations over a column named distinct are upgraded

On load, a stored model, saved query or memory written before this change whose Mode-B text aggregates a bare `distinct` (`agg(distinct)` or `agg(distinct, …)`) SHALL have that argument rewritten to the quoted identifier `"distinct"`, so it reads the column named `distinct` as it did when stored. Any other use of `DISTINCT` SHALL be untouched.

#### Scenario: Sum over a column named distinct

- **WHEN** a stored model has a column `distinct` and a measure `sum(distinct)` written by the previous release
- **THEN** it loads as `sum("distinct")` and returns the sum of that column

#### Scenario: The DISTINCT modifier is untouched

- **WHEN** a stored measure is `count(DISTINCT customer_id)`
- **THEN** it loads unchanged

### Requirement: A store written by this release omits unset fields

Every persisted model, saved query, datasource and memory, in every storage backend, SHALL omit a field whose value is unset (`None`). A backend's own document layout (a YAML memory's file name and body) SHALL be unchanged. A store written by this release is not readable by SLayer 1.x: its documents use the Ossie vocabulary.

#### Scenario: Memory with an ordered query

- **WHEN** a memory whose query orders by a field without `nulls` is saved to YAML and to SQLite
- **THEN** neither stored form contains a `nulls` key

#### Scenario: No unset field in any kind

- **WHEN** a model, a saved query, a datasource and a memory are saved to each backend
- **THEN** no stored value is `null`

### Requirement: Stored colon spellings are upgraded to the functional spelling

On load, every Mode-B surface of a stored model, saved query or memory written before this change — `DatasetMetric.expression`, and a stored query's measures, dimensions, computed-dimension expressions, time-dimension columns, order columns and expressions, `main_time_dimension` and filters, recursively through stored `source_queries`, saved queries and extension measures — SHALL have every colon span rewritten to its twin: `date_trunc('<name>', <source>)` when `<name>` is a built-in granularity, and `<name>(<source>[, <args>])` otherwise, with the source and arguments as written and colon spans inside the arguments rewritten too. Everything outside a colon span SHALL stay byte-identical, and a colon inside a string literal, a quoted identifier or a `::` cast SHALL be untouched. A stored order item whose expression is rewritten SHALL load exactly as the same order key written fresh in the functional spelling. The document SHALL return the rows and result keys it returned before; a persisted computed-dimension name SHALL be kept and keep its meaning. A datasource granularity rename SHALL apply before the rewrite. Stored text that cannot otherwise be parsed SHALL be left unchanged, with a warning naming the document and the field. Mode-A surfaces SHALL NOT be rewritten, and a client query without a version SHALL NOT be rewritten.

#### Scenario: Aggregations, stars and parameters

- **WHEN** a stored model has the measures `amount:sum`, `*:count`, `customers.*:count`, `customers.regions.population:sum`, `price:percentile(p=0.9)` and `balance:last(updated_at)`
- **THEN** they load as `sum(amount)`, `count(*)`, `count(customers.*)`, `sum(customers.regions.population)`, `percentile(price, p=0.9)` and `last(balance, updated_at)` and return the values they returned before

#### Scenario: Colon spans inside larger text

- **WHEN** a stored query has the measure `rank(rev:sum)`, the filter `amount:sum > 100 AND note = 'a:sum'` and the measure `sum(amount::INT) / *:count`
- **THEN** they load as `rank(sum(rev))`, `sum(amount) > 100 AND note = 'a:sum'` and `sum(amount::INT) / count(*)`, every other byte unchanged

#### Scenario: Order items

- **WHEN** a stored query orders by the item persisted as `{column: {name: amount_sum}, raw_formula: "amount:sum"}` descending, and by `*:count`
- **THEN** it loads exactly as a fresh query ordering by `sum(amount)` descending and by `count(*)`, and returns the rows in the order it returned them before

#### Scenario: Granularity spans

- **WHEN** a stored query orders by `created_at:month` and a stored computed dimension buckets `created_at:fiscal_quarter` on a datasource defining `fiscal_quarter`
- **THEN** they load as `date_trunc('month', created_at)` and `date_trunc('fiscal_quarter', created_at)` and return the rows they returned before

#### Scenario: A granularity renamed on load

- **WHEN** a stored datasource defines the granularity `left`, and a stored model's source query and a memory's query bucket by `created_at:left`
- **THEN** after load they read `date_trunc('left_granularity', created_at)` and return the rows they returned before

#### Scenario: Result keys and computed-dimension names are kept

- **WHEN** a stored query has the unnamed measures `amount:sum / *:count` and a measure whose derived key is long enough to carry a hash, and a computed dimension persisted with its auto-name
- **THEN** after load the result keys are the ones returned before, and the computed dimension keeps its name and is still treated as auto-named

#### Scenario: Memories

- **WHEN** a memory stored as YAML frontmatter or as a SQLite row bundles a query measuring `amount:sum`, and it is loaded twice
- **THEN** both loads give `sum(amount)` and the query's rows

#### Scenario: The released corpus returns its results

- **WHEN** the committed store written by `motley-slayer==0.10.2` is opened
- **THEN** every colon formula in it loads in the functional spelling and every recorded query returns the rows and result keys recorded from 0.10.2

#### Scenario: Client queries are refused, not rewritten

- **WHEN** a client sends a query without a version measuring `amount:sum`
- **THEN** it is not rewritten and fails with the colon-spelling error

### Requirement: Stored bucket calls are upgraded to date_trunc
On load, a stored model, saved query or memory written before this change SHALL have every Mode-B call `<g>(x)` whose callee names a built-in granularity, or a custom granularity of the datasource it belongs to, rewritten to `date_trunc('<g>', x)` — in query measures, filters, dimensions, time dimensions, order keys and `main_time_dimension`, in saved-measure formulas, and in every nested saved query, model extension and query-backed model — with the rest of the text byte-identical. Mode-A text (`DatasetField.sql`, `sql_table`, model `filters`, custom-aggregation formulas and parameter defaults), structured time dimensions, transform units and `DatasetField.granularity` SHALL be untouched. A call whose callee is a custom aggregation of the owning model and not a granularity SHALL be untouched. Every upgraded query SHALL return the rows and result keys it returned before. The custom-granularity rewrite SHALL use the datasource's settled granularity names (after any library-collision rename) and SHALL complete on the next load when a load is interrupted.

#### Scenario: Saved query bucketing by month
- **WHEN** a stored model's saved query has the dimension `month(created_at)`, the filter `year(created_at) >= '2024'` and the order key `month(created_at)`
- **THEN** after load they read `date_trunc('month', created_at)`, `date_trunc('year', created_at) >= '2024'` and `date_trunc('month', created_at)`, and the query returns the rows and result keys it returned before

#### Scenario: Custom granularity in a memory
- **WHEN** a stored datasource defines `fiscal_year` and a stored memory's query buckets `fiscal_year(order_date)`
- **THEN** after load the memory's query reads `date_trunc('fiscal_year', order_date)` and returns its earlier rows

#### Scenario: Custom aggregation is not a bucket
- **WHEN** a stored model defines the custom aggregation `fiscal_total` and a saved measure `fiscal_total(amount)`
- **THEN** the measure loads unchanged

#### Scenario: Mode-A text is untouched
- **WHEN** a stored column's `sql` is `month(created_at)` and a model filter is `year(created_at) > 2020`
- **THEN** both load unchanged

### Requirement: Stored deprecated spellings are upgraded
On load, a stored model, saved query or memory written before this change SHALL have each deprecated Mode-B spelling (`queries/expression-grammar` › Legacy spellings keep their meaning) replaced by its canonical twin in every Mode-B field and nested document, with the rest of the text byte-identical and no `FutureWarning`. The colon aggregation spelling is outside this requirement.

#### Scenario: Python spellings in a saved measure
- **WHEN** a stored saved measure is `sum(iif(status == 'paid' and region is not None, amount, None))`
- **THEN** it loads as `sum(iif(status = 'paid' and region IS NOT NULL, amount, NULL))` and returns the same value

#### Scenario: Method call and list after IN in a saved query
- **WHEN** a stored saved query has the measure `order_items.sum(price)` and the filter `region in ['EU', 'US']`
- **THEN** they load as `sum(order_items.price)` and `region in ('EU', 'US')`

### Requirement: Stored agg aggregations are renamed
On load, a stored model written before this change whose custom aggregation is named `agg` in any case SHALL have it renamed to `agg_aggregation`, and every Mode-B call `agg(` in any case in that model and in the saved queries, query-backed models and memories of the same store SHALL be rewritten to `agg_aggregation(`, with one logged warning naming the model and both names. When the model already defines `agg_aggregation`, the aggregation SHALL be left unrenamed with a logged warning, and calls to it fail per `models/aggregation-names` › agg is reserved for measure evaluation.

#### Scenario: Aggregation named agg
- **WHEN** a stored model defines the aggregation `agg` with formula `SUM({value}) * 2` and a saved query of the store measures `agg(amount)`
- **THEN** after load the aggregation is `agg_aggregation`, the saved query reads `agg_aggregation(amount)`, a warning names the rename, and the query returns twice the sum as before

#### Scenario: The new name is taken
- **WHEN** a stored model defines both `agg` and `agg_aggregation`
- **THEN** it loads with a warning, `agg` unrenamed, and a query calling `agg(amount)` fails with the reserved-name error

### Requirement: Stored root extensions move to query extensions

On load, every stored query written before this change whose `source_model` is an extension object SHALL become a query with `population` naming the extension's base model and that extension as its one `extensions` entry. This SHALL apply recursively through stored `source_queries`, saved queries and memories' queries, including a query nested in a document whose own version is current.
- The upgrade SHALL emit no deprecation warning and SHALL lose no measure or join; the extension's columns SHALL then be inlined as "Stored extension columns are inlined" specifies.
- Repeated loads SHALL change nothing further.
- The upgraded query SHALL return the rows it returned before.
- A save SHALL write the upgraded form.

#### Scenario: A stored query-backed model's stage
- **WHEN** a stored query-backed model has a stage with `source_model` = `{"source_name": "orders", "joins": [...]}`
- **THEN** it loads with `population` `orders` and one extension of `orders` carrying those joins, without a deprecation warning, and returns the rows recorded before the upgrade

#### Scenario: A memory's query in a current-version memory
- **WHEN** a memory at the current memory version holds a query marked with a version before this change whose `source_model` is an extension object
- **THEN** the query loads in the upgraded form, without a deprecation warning, with its extension intact

#### Scenario: An unversioned stored memory query
- **WHEN** a stored memory without a version holds a query whose `source_model` is an extension object
- **THEN** it loads in the upgraded form, without a deprecation warning

#### Scenario: Upgrade is idempotent
- **WHEN** an upgraded document is saved and loaded again
- **THEN** it is unchanged

### Requirement: Stored extension columns are inlined

On load, every stored query written before this change — in a stored query-backed model's `source_queries`, a saved query or a memory's query, recursively through nested stages — whose extensions carry `columns` SHALL be converted so that no extension carries `columns`, with the result keys it returned before, except that a column reached through a join keeps its name as a stage output column while its top-level result key takes the flattened spelling. The conversion SHALL bind the query against the models of its datasource, as the engine resolves them, with the extension columns present, and SHALL replace every reference that resolves to an extension column by that column's expression, qualified by the canonical path the reference resolved through:
- a dimension SHALL become a computed dimension named after the column, and a time dimension an expression time dimension named after it, the column's join path flattened with `__` when it is reached through a join (`customers__tier_label`);
- a measure reading the column SHALL carry an explicit name equal to the name it was generated before, its join path flattened with `__`;
- filters, order items, partition and ranking keys, `main_time_dimension`, extension measures and other extension columns SHALL take the expression in place, extension columns expanding in dependency order;
- an expression is the column's `sql` read as Mode B, wrapped as `iif(<filter>, <sql>, NULL)` when the column has a `filter`, and as `CAST(<expression> AS <type>)` when it declares a type other than `TEXT` or `UNKNOWN`;
- a column without `sql` SHALL become a reference to the extended model's column of its name;
- a column's `label` and `format` SHALL carry over where the converted position holds them.

Each converted column SHALL emit one structured warning naming the document and the column, stating that its text is now read as Mode B. The converted query SHALL return the rows it returned before, except where a construct's Mode-B meaning differs from the dialect's native one (`queries/string-matching`, `queries/regex`, `queries/mixed-type-coercion`).

A stored query SHALL be unconvertible, and the document holding it SHALL fail to load with a typed error naming the document and the construct, through the stored-document load boundary, and stay unchanged in storage, when it holds:
- an inline `source_model`;
- an extension column whose text is not valid Mode B;
- an extension column of type `ARRAY`;
- an extension column without `sql` whose name is not a visible column of the extended model;
- an extension column without `sql` that has a `filter`;
- an extension column with `sql` named like a column of the extended model;
- a dependency cycle among extension columns;
- an extension join whose `join_pairs` names an extension column on either side;
- a reference to an extension column in a position that holds no expression, or one the binder cannot attribute.

A converted document SHALL be converted on every load, which writes nothing; a save or `slayer storage upgrade` SHALL persist a converted query-backed model, saved query or memory at the current version.

#### Scenario: A dimension keeps its result key
- **WHEN** a stored query-backed model's stage rooted at `orders` extends `customers` with the column `tier_label` (`sql` `upper(tier)`) and selects the dimension `customers.tier_label` and `sum(amount)`
- **THEN** it loads with the computed dimension `upper(customers.tier)` named `customers__tier_label`, no extension columns, one warning naming the model and `tier_label`, and returns the rows recorded before under the stage column `customers__tier_label`

#### Scenario: A measure keeps its generated name
- **WHEN** a stored stage extends `orders` with `double_amount` (`sql` `amount * 2`, type `DOUBLE`) and selects `sum(double_amount)`
- **THEN** it loads as `sum(CAST(amount * 2 AS DOUBLE))` named `double_amount_sum` and returns the recorded value

#### Scenario: A reference through a named edge is qualified by the edge
- **WHEN** a stored stage rooted at `orders` extends `addresses` with `city_label` and selects `billing_address.city_label`
- **THEN** the expression is qualified as `billing_address.<…>` and returns the recorded rows

#### Scenario: Filtered, chained and sql-less columns
- **WHEN** a stored stage's extension has `q_amount` (`sql` `amount`, `filter` `status = 'ok'`), `q_double` (`sql` `q_amount * 2`) and a sql-less `status`, each used in a filter, an order item and a measure
- **THEN** each use takes `iif(status = 'ok', amount, NULL)`, `iif(status = 'ok', amount, NULL) * 2` and `status` respectively, and returns the recorded rows

#### Scenario: Unconvertible documents fail to load and stay untouched
- **WHEN** stored documents hold, in turn, an inline `source_model`, a column `sql` `strftime('%Y', created_at)`, a sql-less column naming a column the model does not declare, a join keyed on an extension column, and two columns referencing each other
- **THEN** each fails to load with the typed error naming the document and the construct, every other document of the store loads, and the stored bytes are unchanged

#### Scenario: A memory converts on every load
- **WHEN** a stored memory's query carries an extension column and the memory is loaded twice
- **THEN** both loads return the converted query with the warning, and the stored memory is unchanged

#### Scenario: Released stores still open with their results
- **WHEN** the committed 0.10.2 and 1.8.2 stores are opened
- **THEN** every model and memory loads and every recorded query returns the rows recorded from its release

### Requirement: Stored date-only comparisons keep their whole-day meaning

On load, a stored model, saved query or memory written before this change — judged by each nested document's own stored version, so a current document holding an older nested query, extension or memory query is upgraded where it nests — SHALL have every Mode-B comparison of a temporal operand with a date-only literal `D` rewritten to the comparison it meant before: `x <= 'D'` → `x < '<D+1>'`; `x > 'D'` → `x >= '<D+1>'`; `x = 'D'` → `x in 'D'`; `x != 'D'` → `x not in 'D'`; `x BETWEEN 'A' AND 'B'` → `(x >= 'A' and x < '<B+1>')` and `x NOT BETWEEN 'A' AND 'B'` → `(x < 'A' or x >= '<B+1>')`, each with only date-only bounds rewritten; a literal on the left mirrored. On the last representable day `9999-12-31`, `< '<D+1>'` SHALL be `<= 'D 23:59:59.999999'` and `>= '<D+1>'` SHALL be `> 'D 23:59:59.999999'`. `x >= 'D'` and `x < 'D'` SHALL be untouched. This covers query measures, filters, dimensions, time dimensions, order keys and `main_time_dimension`, saved-measure formulas, Mode-B column filters, and every nested saved query, model extension, query-backed model and memory query, with the rest of the text byte-identical and no warning on the response. Whether an operand is temporal SHALL be decided as the binder reads it, with the models of the datasource the document runs in, the built-in time spine included: a query's operand from the query's population by the reading its qualified-reference upgrade keeps (its own qualifier dropped, each hop over a join declared on either model, a lone unmatched hop routed by a unique short-form route, the query's extensions applied, a column an extension declares typed by its declared type, and a double-quoted segment matched by its exact spelling, else by its Ossie normalized form), and a saved-measure formula or column filter from its own model; a memory's query SHALL use the datasource its qualified-reference upgrade reads (the datasource priority applied): an unquoted model name spelt `time_spine` in any case SHALL name the spine unless a stored model has exactly that spelling, and SHALL be untypable when it also reaches a stored model in another case; a path SHALL reach the spine from any model, a query or extension on the spine SHALL reach the datasource's models, and a path that continues past the spine SHALL be untypable. A comparison with a non-temporal operand, an operand whose type cannot be decided (an undeclared column, a missing or unloadable model), a `BETWEEN` whose tested expression is the literal, and a comparison with a variable SHALL be left unchanged, each untypable one with a logged warning naming the document and the text. Mode-A text and `date_range` SHALL be untouched. The upgrade SHALL be idempotent and SHALL complete on the next load when a load is interrupted. Every upgraded query SHALL return the rows it returned before.

#### Scenario: Saved query with an inclusive upper bound

- **WHEN** a stored saved query on a TIMESTAMP `created_at` has the filter `created_at <= '2024-12-31'`
- **THEN** after load it reads `created_at < '2025-01-01'` and returns the rows it returned before

#### Scenario: Each operator in a memory query

- **WHEN** a stored memory's query has the filters `created_at > '2024-04-10'`, `created_at = '2024-04-10'`, `created_at != '2024-04-10'`, `'2024-04-10' >= created_at` and `created_at BETWEEN '2024-03-05' AND '2024-04-10'`
- **THEN** after load they read `created_at >= '2024-04-11'`, `created_at in '2024-04-10'`, `created_at not in '2024-04-10'`, `'2024-04-11' > created_at` and `(created_at >= '2024-03-05' and created_at < '2024-04-11')`, and the query returns its earlier rows

#### Scenario: Saved measure and column filter

- **WHEN** a stored model has the saved measure `count(*) FILTER (WHERE created_at <= '2024-04-10')` and a Mode-B column filter `created_at > '2024-04-10'`
- **THEN** after load they read `count(*) FILTER (WHERE created_at < '2024-04-11')` and `created_at >= '2024-04-11'`, and return their earlier values

#### Scenario: Unchanged comparisons

- **WHEN** a stored query has the filters `created_at >= '2024-01-01'`, `created_at < '2025-01-01'`, `code <= '2024-12-31'` on a TEXT column, `created_at <= '2024-12-31 00:00:00'` and `created_at <= '{cutoff}'`
- **THEN** each loads byte-identical

#### Scenario: Untypable operand is left and logged

- **WHEN** a stored query compares a column its model does not declare, or a column of a model that no longer exists, with `<= '2024-12-31'`
- **THEN** it loads byte-identical and a warning naming the document and the comparison is logged

#### Scenario: Current document with an older nested query

- **WHEN** a model stored at the current version holds a source query stored at the previous query version with the filter `created_at <= '2024-12-31'`
- **THEN** after load the nested filter reads `created_at < '2025-01-01'`

#### Scenario: Upgrade is idempotent

- **WHEN** an upgraded document is loaded again, and a document saved after this change holds `created_at <= '2024-12-31'`
- **THEN** neither is rewritten

#### Scenario: Spine operand in a query on a stored model

- **WHEN** a stored saved query on `orders` uses `time_spine.timestamp` as a time dimension and has the filters `orders.ordered_at <= '2024-01-31'` and `time_spine.timestamp <= '2024-01-31'`
- **THEN** after load they read `orders.ordered_at < '2024-02-01'` and `time_spine.timestamp < '2024-02-01'`, and the query returns Jan 31's bucket as before

#### Scenario: Spine spelt in another case

- **WHEN** a stored query on `orders` has the filters `TIME_SPINE.timestamp <= '2024-01-31'` and `Time_Spine.TIMESTAMP > '2024-01-31'`, and no stored model has either spelling
- **THEN** after load they read `TIME_SPINE.timestamp < '2024-02-01'` and `Time_Spine.TIMESTAMP >= '2024-02-01'`, every other byte unchanged

#### Scenario: Spine reached from a joined model, with or without a time axis of its own

- **WHEN** a stored query on `orders` has the filter `customers.time_spine.timestamp <= '2024-01-31'`, once with `customers` having a time column and once with none
- **THEN** after load it reads `customers.time_spine.timestamp < '2024-02-01'` both times

#### Scenario: Query rooted at the spine

- **WHEN** a stored query whose source model is `time_spine` (and another spelt `TIME_SPINE`) has the filters `timestamp <= '2024-01-31'`, `time_spine.timestamp <= '2024-01-31'` and `orders.ordered_at <= '2024-01-31'`
- **THEN** after load each reads `< '2024-02-01'` with its operand spelt as stored

#### Scenario: Spine operands in every stored document

- **WHEN** `time_spine.timestamp <= '2024-01-31'` appears in a stored model's saved-measure formula and Mode-B column filter, in a stored model's nested source query, in a stored memory's query naming its datasource and in one naming none, and in a query extension's column filter, including an extension whose source is `TIME_SPINE` filtering `timestamp <= '2024-01-31'`
- **THEN** after load each reads `< '2024-02-01'`

#### Scenario: Memory on the spine in a store with one datasource

- **WHEN** a store holds one datasource and a stored memory that names no datasource, rooted at `time_spine`, has the filter `orders.ordered_at <= '2024-01-31'`
- **THEN** after load it reads `orders.ordered_at < '2024-02-01'`; with a second datasource in the store also holding `orders`, it is typed in the datasource the datasource priority picks

#### Scenario: Spine reached through an extension's join

- **WHEN** a stored query on `orders` has an extension adding a join from `orders` to `customers` and the filter `customers.time_spine.timestamp <= '2024-01-31'`
- **THEN** after load it reads `customers.time_spine.timestamp < '2024-02-01'`

#### Scenario: Spine spelling that is untypable

- **WHEN** a datasource stores a model named `Time_Spine` (saved before the spine's name was reserved) and a stored query has the filter `TIME_SPINE.timestamp <= '2024-01-31'`; and a stored query has the filter `orders.time_spine.customers.created_at <= '2024-01-31'`
- **THEN** both load byte-identical, each with a warning naming the document and the comparison logged

#### Scenario: Stored names shadow the spine

- **WHEN** a stored query on `orders` filters `time_spine.code <= '2024-01-31'` where `orders` has a stored join named `time_spine` to a model whose `code` is TEXT; a stored model's source query on `orders` filters `time_spine.timestamp <= '2024-01-31'` while a sibling source query is named `time_spine`; and a datasource stores a model named exactly `time_spine` whose `timestamp` column is TEXT, read by a stored query filtering `time_spine.timestamp <= '2024-01-31'`
- **THEN** the third loads byte-identical without a warning, and the first and second load byte-identical with a warning naming the document and the comparison

#### Scenario: Legacy time literal on the spine

- **WHEN** a stored query written before legacy time literals were repaired, rooted at `time_spine`, compares `timestamp` with a legacy date literal for `2024-01-31` using `<=`
- **THEN** after load the literal is repaired and the comparison reads `timestamp < '2024-02-01'`

#### Scenario: A routed operand keeps its whole-day meaning

- **WHEN** a stored query on `orders` written before this upgrade filters `regions.opened_at = '2024-01-01'`, where `opened_at` is a TIMESTAMP column of `regions`, reached only by the route `orders → customers → regions`
- **THEN** after load the comparison reads `in '2024-01-01'` on the qualified route and the query returns the rows it returned before

#### Scenario: A quoted operand is typed by its exact spelling

- **WHEN** stored queries on `orders` filter `"Regions"."Opened_At" <= '2024-01-31'` and `"Regions"."opened_at" <= '2024-01-31'`, where `Regions` has the TIMESTAMP column `Opened_At` and no column spelt `opened_at`
- **THEN** the first reads `< '2024-02-01'` after load and the second keeps its comparison as written

### Requirement: Stored field sql converts to its expression

A stored dataset written before this version SHALL load with each field's `sql` converted to its `expression` by the rules of `models/field-expressions` › A field's sql converts to its expression, with no deprecation warning, and every query SHALL return the values it returned before. The conversion SHALL run in two phases: a context-free version step that turns a bare or double-quoted identifier into its shorthand (into its path when it reads a sibling field) and leaves any other `sql` in place, then a load step with the store's datasource and its datasets that writes each sibling reference as its path and tags the text with the datasource's own dialect. A dataset whose store holds no config for its datasource SHALL load with that `sql` unconverted (`models/field-expressions` › A field's sql waits for its dialect) and SHALL be converted on a later load that has it. A converted dataset SHALL be persisted as every other upgraded document is, by a save or `slayer storage upgrade`; `slayer storage upgrade` SHALL leave a dataset with unconverted `sql` untouched and report it.

#### Scenario: A stored dataset of every shape loads
- **WHEN** a store holding a DuckDB datasource config and a dataset `orders` written with fields `amount` (`sql: amount`), `label` (`sql: '"Label"'`), `doubled` (`sql: "amount * 2"`) and `ratio` (`sql: "doubled / qty"`) is opened
- **THEN** the fields load as `expression: amount`, `expression: '"Label"'`, `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}` and `{nonportable_dialects: [{dialect: DUCKDB, expression: "orders.doubled / qty"}]}`, no `FutureWarning` is emitted, the stored document is unchanged until `slayer storage upgrade` persists it at the current version, and every field returns its former values

#### Scenario: A stored dataset without its datasource config
- **WHEN** the same dataset is opened from a store that holds no datasource config
- **THEN** `amount` and `label` load converted, `doubled` and `ratio` keep their `sql`, `slayer storage upgrade` reports the dataset and leaves it untouched, and after the datasource config is added the upgrade converts and persists it

#### Scenario: Direct validation of a stored document
- **WHEN** a stored dataset document of the previous version is validated directly, with no store
- **THEN** its bare-identifier fields carry the shorthand and its other fields keep `sql`

### Requirement: Stored filters keep their sibling references

In a stored dataset written before this version, each bare name in a field's `filter` or a dataset's `filters` that today reads a sibling field SHALL be rewritten on load to that field's path from the dataset (`<dataset>.<field>`), so every query returns the values it returned before. The rewrite SHALL run in the context-free version step. Documents of this version or later SHALL never be rewritten this way.

#### Scenario: A filter reading a renamed field
- **WHEN** a stored `orders` written before this version declares fields `status` (`sql: state`) and `paid_amount` (`sql: amount`, `filter: "status = 'paid'"`) and the dataset filter `status <> 'x'`
- **THEN** it loads with `filter: "orders.status = 'paid'"` and the dataset filter `orders.status <> 'x'`, and `paid_amount` returns NULL and 20 for ids 1 and 2

### Requirement: Stored source-qualified paths keep their meaning

In a stored dataset written before this version, a field's `expression`, a field's `filter`, a dataset's `filters` or a metric's `expression` that reads `source.<name>` through a relationship or a dataset named `source` SHALL be rewritten on load to the same path spelled by the target dataset's name, when that spelling resolves to the same hop. When it does not, the document SHALL fail to load through the stored-document boundary, untouched on disk, with a warning naming the dataset and the definition. Documents of this version or later SHALL never be rewritten this way.

#### Scenario: A relationship named source
- **WHEN** a stored `orders` written before this version relates to `leads` through relationship `source` and declares metric `sum(source.amount)`
- **THEN** it loads with metric `sum(leads.amount)`, which returns the sum of `leads.amount` as before

#### Scenario: No unique spelling
- **WHEN** a stored `orders` written before this version relates to `leads` through relationships `source` and `referrer`, and a field reads `source.name`
- **THEN** `orders` fails to load with a warning naming `orders` and that field, and the other datasets load

#### Scenario: A current document is not rewritten
- **WHEN** a dataset saved at this version relates to `leads` through relationship `source` and its metric is `sum(source.amount)`
- **THEN** the metric sums the dataset's own source column `amount`

### Requirement: Stored queries are upgraded to qualified references
A stored query written before this change — a saved query, a query-backed model's `source_queries` stage, or a memory's query, nested or not, with or without a version of its own — SHALL load in the qualified syntax of `queries/references`, with no deprecation warning, by a conversion that reads the stored datasets:
- each reference SHALL be rewritten to the qualified spelling that has the meaning it had before this change, reading the stage's own population;
- a bare name SHALL read what it read before this change, in this order: inside a metric, dimension or time-dimension entry, or the main time dimension, the population's field, then the population's metric, then an alias of the stage other than the entry's own; in a filter or order, the population's field, then an alias of the stage, then the population's metric; a population that is a stage or a query-backed dataset SHALL offer its output columns as fields;
- a reference the new routing would send along a different path SHALL be rewritten to the explicit route from the population that keeps its old path;
- a reference whose anchor was reached by a route longer than its written path SHALL be rewritten to its explicit route from the population, so its column name is kept;
- a rewritten path SHALL be kept only if it resolves back to the same oriented sequence of relationships;
- an unaliased entry whose references share no anchor SHALL get an alias equal to its column name before this change, so every later stage, query-backed model consumer and `DatasetField.sql` reading that column keeps working;
- `count(*)` SHALL become `count(<population>.*)`.
- a double-quoted segment SHALL match its exact spelling, else its Ossie normalized form, and a rewritten reference SHALL keep each double-quoted segment of its leaf double-quoted.

A stored query that cannot be converted this way (a dataset it reads is missing, or an old path has no unique explicit spelling) SHALL fail to load through the existing unloadable-document boundary, untouched on disk, with a warning naming the document and the reference. Every stored query SHALL convert on each load, which writes nothing, and SHALL be persisted only by a save or `slayer storage upgrade`, as other migrated documents are.

#### Scenario: A saved query loads qualified with its results
- **WHEN** a store holds a saved query with `population: orders`, the dimension `status`, the metric `sum(amount)` and the filter `customers.region = 'EAST'`
- **THEN** it loads as `orders.status`, `sum(orders.amount)` and `customers.region = 'EAST'`, with no `FutureWarning`, and returns the rows it returned before

#### Scenario: A stored cycle reference keeps its path
- **WHEN** a stored query with `population: x` over the cycle `x → y → z → x` measures `sum(z.amount)`
- **THEN** it loads as `sum(x.z.amount)` and returns the value it returned before

#### Scenario: A stored stage chain keeps its column names
- **WHEN** a stored query-backed model's first stage measures `sum(amount) / count(customers.*)` unaliased and its second stage reads that column by its old name
- **THEN** the first stage's entry gets that name as its alias and the model returns the rows it returned before

#### Scenario: An unspellable old path makes the document unloadable
- **WHEN** a stored query's reference reads a dataset that its population reaches only across two unnamed parallel relationships, so its old path has no explicit spelling
- **THEN** the document fails to load, stays untouched on disk, and the warning names the document and the reference

#### Scenario: A memory's query converts on every load
- **WHEN** a stored memory holds a query with `population: orders` measuring `count(*)`
- **THEN** each load reads it as `count(orders.*)`, with no `FutureWarning`, and the stored memory is not rewritten

#### Scenario: A quoted leaf keeps its exact spelling
- **WHEN** a stored query on `orders` filters `"Regions"."Opened_At" >= '2024-01-01'`, `Regions` reached by the route `orders → customers → Regions`
- **THEN** it loads with the leaf still spelt `"Opened_At"` on its explicit route

#### Scenario: A metric alias equal to a population column reads the column
- **WHEN** a stored query-backed model's stage over the query-backed model `rev_f`, which outputs the metric column `rev`, measures `sum(rev)` aliased `rev` and filters `rev >= 0`
- **THEN** it loads as `sum(rev_f.rev)` aliased `rev` with the filter `rev_f.rev >= 0`, and returns the sum of `rev_f.rev` over the `rev_f` rows with `rev >= 0`

#### Scenario: A metric reads the population metric a sibling alias shares
- **WHEN** a stored query on `orders`, whose metric `revenue` is `sum(amount)`, has the dimension `status`, measures `count(*)` aliased `revenue` and `revenue * 10` aliased `r10`, and filters `revenue > 1`
- **THEN** it loads as `count(orders.*)` aliased `revenue`, `orders.revenue * 10` aliased `r10` and the filter `revenue > 1`, and returns, for each `status` with more than one order, `r10` equal to ten times its sum of `amount`

#### Scenario: A stage over an earlier stage reads the earlier stage's column
- **WHEN** a stored query-backed model's first stage `s1` outputs `rev`, and its second stage over `s1` measures `sum(rev)` aliased `rev` and filters `rev > 25`
- **THEN** the second stage loads as `sum(s1.rev)` aliased `rev` with the filter `s1.rev > 25`, and the model returns the sum of the `s1` rows with `rev > 25`

#### Scenario: A partition key naming a computed dimension stays bare
- **WHEN** a stored query on `orders` has the dimension `status` and the computed dimension `upper(status)` named `su`, and measures `sum(amount, partition_by=su)`
- **THEN** it loads with `partition_by=su` unchanged and returns the rows it returned before

#### Scenario: A quoted alias matches only its exact spelling
- **WHEN** a stored query on `orders`, which has the field `amount`, has the dimension `status`, measures `count(*)` aliased `"Amount"` and filters `"Amount" > 1`
- **THEN** the filter stays `"Amount" > 1`, reading the metric, and returns each `status` with more than one order

### Requirement: A stored memory whose population names no stored dataset reads one datasource

When a stored memory's query is pinned to no datasource and either names no population or names a population spelling the time spine that no stored dataset spells exactly, its datasource SHALL be the one datasource its dataset-level entities (`<datasource>.<dataset>` or `<datasource>.<dataset>.<leaf>`, naming a stored dataset) name, else the only datasource holding a stored dataset. Every load-time upgrade of it — its qualified-reference upgrade, the typing of its literals, the rewrite of its custom-granularity buckets, and the rename of a library-colliding granularity it references — SHALL read that datasource; a root-less memory SHALL infer its population there as a pinned query does and SHALL fail to load when no single dataset there reaches what it reads; no other datasource is tried. With no such datasource, its custom-granularity buckets SHALL NOT be rewritten, no granularity it references SHALL be renamed, and, when its qualified-reference upgrade is pending, it SHALL fail to load with a warning naming it and saying that its datasource cannot be determined. A stored memory whose explicit population names no stored dataset in any other spelling SHALL NOT use this datasource and SHALL fail to load naming the population. A memory's conversion SHALL run on each load and never be written back; only the rename of a library-colliding granularity SHALL be persisted, as for every stored document.

#### Scenario: A root-less memory loads on a single-datasource store

- **WHEN** the one datasource holds `orders` and `customers`, and a stored v4 memory query with no entities has the dimension `status`, the measure `sum(amount)` named `rev` and the filter `status = 'ok'`, with no population
- **THEN** it loads as `orders.status`, `sum(orders.amount)` and `orders.status = 'ok'`, returns its earlier rows (`ok`: 80), and the stored memory is unchanged

#### Scenario: Its entities pin a root-less memory's datasource over the priority

- **WHEN** datasources `shop` and `shop2` both hold `orders` and `customers`, `status` and `amount` are fields of `orders` in `shop` and of `customers` in `shop2`, `shop` is first in the priority, and the root-less memory above is stored with the entities `shop2.customers`, `shop2.customers.status` and `shop2.customers.amount`
- **THEN** it loads as `customers.status` and `sum(customers.amount)` and returns its rows when run in `shop2`

#### Scenario: A root-less memory's legacy literal is repaired

- **WHEN** the root-less memory filters `ordered_at >= '2024/01/01'` on a single-datasource store
- **THEN** it loads as `orders.ordered_at >= '2024-01-01'` and returns its earlier total (200)

#### Scenario: A root-less memory's literal is typed in the datasource it is read in

- **WHEN** datasources `shop` and `shop2` both hold `orders`, `ordered_at` is a TIMESTAMP in `shop` and TEXT in `shop2`, and the root-less memory filters `ordered_at >= '2024/01/01'`
- **THEN** with the entity `shop.orders` the literal is repaired to `'2024-01-01'`; with the entity `shop2.orders` it is left unchanged

#### Scenario: An entity-pinned memory is read only in its datasource

- **WHEN** the root-less memory reads `status`, its entity `shop.customers` names `shop`, which holds no dataset reaching `status`, and `shop2` holds one
- **THEN** the memory fails to load with a warning naming it and `status`

#### Scenario: An entity-less memory on a multi-datasource store fails to load

- **WHEN** datasources `shop` and `shop2` both hold `orders` and `customers`, and the root-less memory is stored with no entities, or with entities naming no stored dataset or naming both datasources
- **THEN** the memory fails to load with a warning naming it and saying that its datasource cannot be determined

#### Scenario: A root-less memory's custom-granularity bucket is rewritten

- **WHEN** the datasource defines the granularity `mid_month`, and a stored pre-v9 root-less memory buckets `created_at` by `mid_month` and filters `created_at:mid_month >= '2025-02-01'`
- **THEN** it loads with the filter `date_trunc('mid_month', events.created_at) >= '2025-02-01'` and returns its earlier rows

#### Scenario: A root-less memory's library-colliding granularity is renamed

- **WHEN** the datasource defines the granularity `left` and a stored root-less memory buckets `created_at` by `left`
- **THEN** it loads bucketing by `left_granularity` and returns its earlier rows

#### Scenario: An entity-pinned memory's custom granularities follow its datasource

- **WHEN** datasources `g1` and `g2` both hold `events`, only `g2` defines the granularities `left` and `mid_month`, and a stored pre-v9 root-less memory with the entity `g2.events` buckets `created_at` by `left` and filters `created_at:mid_month >= '2025-02-01'`
- **THEN** it loads bucketing by `left_granularity` with the filter `date_trunc('mid_month', events.created_at) >= '2025-02-01'`, and returns its earlier rows when run in `g2`

#### Scenario: A time-spine memory's custom granularities are upgraded

- **WHEN** a stored memory with population `time_spine` buckets `time_spine.timestamp` by the datasource's granularity `left`, or filters `events.created_at:mid_month >= '2025-02-01'` with `mid_month` defined
- **THEN** it loads bucketing by `left_granularity`, or with the filter `date_trunc('mid_month', events.created_at) >= '2025-02-01'`, and returns its earlier rows

#### Scenario: A missing explicit population gets no fallback

- **WHEN** a stored memory names the population `ordrs`, which no datasource stores, and buckets by the datasource's granularity `left`
- **THEN** no datasource is read for it, its granularity is not renamed, and it fails to load naming `ordrs`

### Requirement: Relationships stored before trust upgrade as trusted
Loading a stored model, saved query or memory written before relationships carried
`trusted` SHALL set `trusted: true` on every relationship it stores, its query-extension
relationships and those of its backing queries included, so its results and SQL are
unchanged. Stored semantic-model documents are not upgraded.

#### Scenario: A stored model keeps its inline join
- **WHEN** a model stored at the previous version declares `orders → customers` as
  `many_to_one`, and the data holds customer C1 twice
- **THEN** after loading, the relationship is trusted and `orders.total_revenue` by
  `customers.region` returns EAST 650 as before

#### Scenario: A stored query's extension relationship is trusted
- **WHEN** a saved query stored at the previous version declares a join in its query extension
- **THEN** after loading, that relationship is trusted

#### Scenario: A stored memory's query is upgraded
- **WHEN** a memory stored at the previous version carries a query declaring a join in its
  query extension
- **THEN** after loading, that relationship is trusted

### Requirement: Stored AGG calls in field expressions are unwrapped
On load, a stored model written before this change whose field's Mode-B `expression` calls `AGG(x)` in any case SHALL have each such call replaced by its argument `x`, with one logged warning naming the model and the field. A query reading the field SHALL return what it returned before the change. A call the earlier `agg` upgrade (`Stored agg aggregations are renamed`) already rewrote to `agg_aggregation(` SHALL be left unchanged, and Mode-A text SHALL be left unchanged.

#### Scenario: A stored AGG field keeps its value
- **WHEN** a stored model written by the previous release has the field `a` with expression `AGG(amount) + 1` and a query reads `orders.a`
- **THEN** after load the field's expression is `amount + 1`, a warning names the model and `a`, and the query returns `amount + 1` for each row as before

#### Scenario: A model written before the agg upgrade
- **WHEN** a stored model written before the `agg` upgrade has the metric `m` with formula `agg(amount)`
- **THEN** after load the metric's expression is `agg_aggregation(amount)`, as that upgrade defines, and this upgrade leaves it unchanged

### Requirement: A load never writes

Loading a stored dataset, semantic-model document, saved query, memory or datasource SHALL NOT write to the store, on the YAML and the SQLite store alike. Every migration, repair and conversion a stored document needs SHALL apply in memory on each load. This includes schema migrations, join-key and join-target repairs, legacy alias rewrites, field `sql` conversion, query upgrades and the library-granularity settle. The upgraded form SHALL be persisted only by a save of that document or by `slayer storage upgrade`. Datasource priority and embeddings SHALL be neither read as documents to upgrade nor rewritten. Opening a store SHALL keep its one-time layout and schema moves (the YAML pre-v4 flat-layout move, the legacy memory-file split, the SQLite table rebuilds, the embedding sidecar's kind rename), which change no document's content, except that the flat-layout move fills an empty `data_source` when exactly one datasource is registered; they are the only writes opening a store performs.

#### Scenario: Loading an old store leaves it unchanged
- **WHEN** the committed 0.10.2 and 1.8.2 stores, as YAML and as SQLite, are opened and every dataset, saved query, memory and datasource is loaded twice
- **THEN** every document loads with its upgraded content both times, the logical content of every stored document is unchanged, and no storage write hook is called

#### Scenario: A save persists the upgraded form
- **WHEN** a dataset stored below the current version is loaded and then saved
- **THEN** the stored document is at the current version with the upgraded content

#### Scenario: Opening a pre-v4 flat-layout YAML store
- **WHEN** a YAML store in the pre-v4 flat layout is opened
- **THEN** its files move into the per-datasource layout, an empty `data_source` is filled when exactly one datasource is registered, and no other content changes

### Requirement: A load warns when a document needs upgrading

Loading a stored document that the upgrade would change SHALL emit one structured warning per document per storage instance. The warning SHALL name the entity kind, the document's identity and `slayer storage upgrade`. It is emitted whether the change comes from the document's own version, from a nested stage, removed form or repair, or from a rewrite of stored input that the document's model applies while validating (at any nesting depth). Filling a default for an omitted key SHALL NOT count as a change. A document the upgrade would not change SHALL load without that warning.

#### Scenario: An old dataset warns once
- **WHEN** a dataset stored at version 15 is loaded three times through one storage instance
- **THEN** exactly one warning names the dataset, its datasource and `slayer storage upgrade`

#### Scenario: A current document with an old nested stage warns
- **WHEN** a query-backed dataset stored at the current version holds a stage written in a form the upgrade converts
- **THEN** loading it warns naming the dataset

#### Scenario: A validator-level rewrite warns and is persisted
- **WHEN** a datasource stored at the current version spells its user as `user`
- **THEN** loading it warns naming the datasource, and `slayer storage upgrade` stores it with `username`

#### Scenario: A defaulted key does not warn
- **WHEN** a datasource stored at the current version defines a custom granularity without an `origin`
- **THEN** loading it emits no upgrade warning

#### Scenario: An upgraded store is quiet
- **WHEN** a store that `slayer storage upgrade` has upgraded is loaded
- **THEN** no upgrade warning is emitted

### Requirement: slayer storage upgrade persists the current format

`slayer storage upgrade` SHALL bring every stored document that needs it to the current format, through the same upgrade a load applies. The documents are datasets, semantic-model documents, ontology documents, saved queries, memories and datasources, optionally limited by `--data-source`. Each changed document SHALL be written with its upgraded content and without the semantic checks of a client save, so a legacy document that loads (for instance one holding a cycle or a fanning reference) is upgraded rather than refused. A document SHALL be written only if its stored form is unchanged since the upgrade read it. Otherwise it SHALL be reported as a conflict and left as it is. Documents SHALL be written in no particular order, and no document SHALL be held back because another was refused, conflicted or unreadable. `--dry-run` SHALL print, per document, the difference the upgrade would make and SHALL write no document; opening the store still performs its one-time layout moves.

A document the upgrade cannot complete SHALL be reported with its identity and the reason, and SHALL be left untouched, while every other document is upgraded. The command SHALL then exit 1. Such documents include:
- one that fails to load, including a memory file that is not UTF-8 text;
- one with field `sql` waiting for a datasource dialect that neither the store nor `--datasource-type NAME=TYPE` supplies;
- one below version 8 whose datasource cannot be reached for type refinement.

`--datasource-type NAME=TYPE`, repeatable, SHALL supply the dialect of a datasource the store holds no config for.

#### Scenario: An old store upgrades
- **WHEN** `slayer storage upgrade` runs on a store holding v15 datasets, a v15 memory and a datasource
- **THEN** every document is stored at the current version, loading the store afterwards emits no upgrade warning, every query returns what it returned before, and the command exits 0

#### Scenario: A dry run shows the change and writes nothing
- **WHEN** `slayer storage upgrade --dry-run` runs on the same store
- **THEN** it prints each document's difference, every stored document's content is unchanged, and the command exits 0

#### Scenario: A legacy cycle is upgraded, not refused
- **WHEN** the store holds a dataset written before the current version whose derived fields form a cycle that a client save would refuse
- **THEN** the upgrade stores it at the current version

#### Scenario: A dataset waiting for its dialect
- **WHEN** the store holds a v15 dataset with field `sql` `UPPER(status)` and no config for its datasource
- **THEN** the upgrade reports the dataset and leaves it untouched, upgrades every other document and exits 1; run again with `--datasource-type warehouse=duckdb`, it upgrades the dataset and exits 0

#### Scenario: A corrupt document does not stop the others
- **WHEN** one stored dataset is corrupt and the others are valid
- **THEN** the valid ones are upgraded, the corrupt one is reported and untouched, embeddings are preserved, and the command exits 1

#### Scenario: An undecodable memory file does not stop the others
- **WHEN** a YAML store holds one memory file that is not UTF-8 text beside a valid v15 memory and a v15 dataset
- **THEN** a whole-store run reports that memory by its id and leaves it untouched, upgrades the others and exits 1; a `--data-source` run upgrades the dataset without failing on the memory

#### Scenario: A concurrent edit is not overwritten
- **WHEN** a document is changed in the store after the upgrade read it and before it would write it
- **THEN** the upgrade reports a conflict for it, leaves the newer content in place and exits 1

#### Scenario: An interrupted settle converges
- **WHEN** an upgrade that renames a datasource's library-colliding granularity is interrupted after writing some documents, whichever they are
- **THEN** a second run completes the rename and leaves one consistent store

#### Scenario: A refused dependent holds its datasource's rename
- **WHEN** a datasource defines the granularity `left`, one dependent dataset upgrades and another conflicts
- **THEN** the datasource is not held back: it is stored with `left_granularity` and `renamed_from: left`, which keeps the rename for the conflicted dataset; the command exits 1, the conflicted dataset still loads with `left_granularity`, and a later run that can complete it leaves one consistent store

#### Scenario: A concurrent edit of an old-shape ontology is not overwritten
- **WHEN** an ontology stored in the shape before Ossie 0.3.0 is changed after the upgrade read it and before it would write it
- **THEN** the upgrade reports a conflict for it, leaves the newer text in place and exits 1

### Requirement: Documents SLayer does not own upgrade without a store

A public entry point SHALL take one datasource's stored dataset documents, an optional datasource type and an optional datasource config, and return each document in the current format. It SHALL apply the same upgrade a load applies, open no store and write nothing. The result of each document SHALL be the same as `slayer storage upgrade` would store. A document the entry point cannot complete SHALL be reported with its identity and the reason that `slayer storage upgrade` gives for it, and SHALL not be returned upgraded, while every other document is returned. Such documents include one that fails to validate, one waiting for a dialect, and one below version 8 that needs live type refinement.

#### Scenario: A v15 model set upgrades in memory
- **WHEN** two v15 dataset documents of one datasource, one with field `sql` `UPPER(status)`, are passed with the datasource type `duckdb`
- **THEN** both come back at the current version, every key is one the dataset model declares at its level, they validate to the same datasets a store would load, and nothing is written

#### Scenario: A pre-v8 document is refused
- **WHEN** a v5 dataset document with a refineable DOUBLE field is passed
- **THEN** it is reported as needing live type refinement through `slayer storage upgrade`

#### Scenario: An invalid document is refused on its own
- **WHEN** a valid document and one whose field has an unknown data type are passed together
- **THEN** the valid one comes back upgraded and the invalid one is reported with its name and the validation reason

#### Scenario: The same refusal as the store upgrade
- **WHEN** the same pre-v8 or dialect-waiting document is upgraded through the entry point and through `slayer storage upgrade`
- **THEN** both report it with the same reason

### Requirement: A datasource save keeps its granularity rename records

Saving a datasource SHALL keep every rename the stored datasource of that name holds, pending or recorded. When no granularity of the saved config records that former name and the saved config defines its new name, the stored result SHALL carry `renamed_from` with the former name if that granularity has none; if it records another former name, the save SHALL be refused with an error naming the granularity, and nothing SHALL be written. A save SHALL NOT be refused because a rename is pending. A saved `renamed_from` SHALL name a reserved library name and SHALL be unique, case-insensitively, among the datasource's granularities; otherwise the save SHALL be refused with an error naming the granularity, and nothing SHALL be written. This SHALL hold on both the YAML and the SQLite store, through every save path.

#### Scenario: Saving a loaded datasource whose rename is pending

- **WHEN** a stored datasource defines the granularity `left`, a stored dataset written below the gate buckets by it, and the datasource as loaded (with `left_granularity`) is saved
- **THEN** the save succeeds, the stored datasource defines `left_granularity` with `renamed_from: left`, and after reopening the store the dataset still loads and buckets by `left_granularity`

#### Scenario: A config built without the record keeps it

- **WHEN** the stored datasource defines `left_granularity` with `renamed_from: left`, and a config defining `left_granularity` without `renamed_from` is saved under its name
- **THEN** the stored datasource defines `left_granularity` with `renamed_from: left`

#### Scenario: A record replaced by another former name is refused

- **WHEN** the stored datasource defines `left_granularity` with `renamed_from: left`, and a config defining `left_granularity` with `renamed_from: collect` is saved under its name
- **THEN** the save fails naming `left_granularity`, and nothing is written

#### Scenario: A record moved to another granularity is kept

- **WHEN** the stored datasource defines `left_granularity` with `renamed_from: left`, and a config defining `left_granularity` without `renamed_from` and `left_g` with `renamed_from: left` is saved under its name
- **THEN** the save succeeds and the stored datasource records `renamed_from: left` on `left_g` only

#### Scenario: A record naming no reserved name is refused

- **WHEN** a client saves a datasource whose granularity `fw` records `renamed_from: fiscal_week`
- **THEN** the save fails naming `fw`, and nothing is written

#### Scenario: Two records of one former name are refused

- **WHEN** a client saves a datasource whose granularities `left_granularity` and `left_g` both record `renamed_from: left`
- **THEN** the save fails naming the second, and nothing is written

### Requirement: Stored BigQuery instant fields load as DateTimeTz

On load, a stored dataset below schema version 31 whose datasource is BigQuery SHALL type each `DateTime` field whose `db_type` is `TIMESTAMP` as `DateTimeTz`; a load SHALL not write it back. Queries without a time zone SHALL return the same values and emit the same SQL before and after the upgrade.

#### Scenario: A stored BigQuery TIMESTAMP field
- **WHEN** a raw v30 BigQuery dataset with a `DateTime` field of `db_type` `TIMESTAMP` and a `DateTime` field with no `db_type` is loaded
- **THEN** the first is `DateTimeTz`, the second `DateTime`, and the stored document is unchanged

#### Scenario: No change without a zone
- **WHEN** a query without a time zone filters and buckets the upgraded field
- **THEN** its SQL and result equal those before the upgrade

#### Scenario: Other datasources untouched
- **WHEN** a raw v30 Postgres dataset with a `DateTime` field of `db_type` `TIMESTAMP` is loaded
- **THEN** the field stays `DateTime`

### Requirement: Standalone datasets stored by 2.0 upgrade into the stored format
A load SHALL read each 2.0 standalone dataset (YAML `models/<data_source>/<name>.yaml`, SQLite `models` rows) through the existing upgrade, and present it as a dataset of its datasource model (`models/stored-format`), with the upgrade warning of "A load warns when a document needs upgrading" and without writing. `slayer storage upgrade` SHALL, per datasource, write each such dataset as a dataset document and write the datasource model listing them, then delete the legacy files or rows. A 2.0 document already named like its datasource SHALL become the datasource model and gain, at the end of its `datasets`, one entry per dataset it adopts, inline when the document is flat and a reference when it is split; its existing entries SHALL keep their positions. On the way, a dataset's `meta` entries `osi_ai_context`, `osi_nonportable_extensions`, `osi_is_time` and `osi_unique_keys` SHALL become its core `ai_context`, `nonportable_extensions`, `dimension.is_time` and `unique_keys`, and its `sql_table` SHALL become a `source` spelled per `models/table-names`. The upgrade of a datasource SHALL run under the datasource's write serialisation and SHALL compare every participating legacy file or row and model document with what it read; on any difference it SHALL leave the datasource's legacy form intact and report a conflict. An interrupted upgrade SHALL converge when run again. A dataset the upgrade refuses SHALL stay in its legacy form while the other datasets of its datasource are upgraded. A save of a legacy standalone dataset SHALL store it in the final form and remove its legacy file or row. A store holding both forms SHALL read correctly. Backends that do not implement the semantic-model hooks, and the public entry point of "Documents SLayer does not own upgrade without a store", SHALL keep the 2.0 dataset form.

#### Scenario: A 2.0 store upgrades
- **WHEN** `slayer storage upgrade` runs on a 2.0 YAML store whose datasource `shop` holds standalone datasets `orders` (`sql_table: public.Orders` on Postgres, a composite primary key, `meta.osi_ai_context`) and `customers`, with a many-to-one relationship between them
- **THEN** `semantic_models/shop/` holds `orders.dataset.yaml`, `customers.dataset.yaml` and the model document `shop` listing both, with the relationship in its `relationships`; `orders` has `source: public."Orders"`, a dataset-level `primary_key` and its `ai_context` in core; `models/shop/` is gone; and every query returns what it returned before

#### Scenario: A relationship with no cardinality upgrades into its dataset's SLAYER entry
- **WHEN** the same 2.0 store's relationship from `orders` to `customers` declares no cardinality
- **THEN** after the upgrade it is held in the `SLAYER` entry of `orders.dataset.yaml`, the model `shop` has no `relationships`, and it loads on `orders` with no cardinality

#### Scenario: Loading before the upgrade writes nothing
- **WHEN** the same 2.0 store is loaded before the upgrade
- **THEN** `orders` and `customers` load as datasets of the datasource model `shop` with the upgrade warning, and no file changes

#### Scenario: A same-named document is adopted
- **WHEN** a 2.0 store holds the document `shop` in `semantic_models/shop/` and standalone dataset `returns` of datasource `shop`
- **THEN** the upgrade appends the dataset `returns` inline to `datasets` of the flat document `shop` and changes nothing else of its text

#### Scenario: A concurrent edit is not overwritten
- **WHEN** a legacy standalone dataset is changed after the upgrade read it and before the upgrade wrote its datasource
- **THEN** the datasource's legacy form is intact, the upgrade reports a conflict and exits 1, and a later run upgrades it

### Requirement: Stored documents in an earlier form SLayer wrote upgrade
A stored semantic-model document, dataset document, ontology document or `SLAYER` payload in an earlier form SLayer wrote that changes how its Ossie core content reads SHALL load: it SHALL be upgraded in memory on every load, the load SHALL warn per "A load warns when a document needs upgrading", and `slayer storage upgrade` SHALL store it in the current form, each part the upgrade does not change kept as written. An ordinary save SHALL store the current form of only the entities it edits. The forms SHALL be exactly these, each read as its requirement specifies: an expression's `dialects` key ("Stored dialects keys are renamed"), a version 1–3 relationship entry ("Released relationship entries upgrade to the core cardinality") and an ontology document in the shape before Ossie 0.3.0 (`ontologies/ontology-documents` › The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored). Because Ossie's own `version` did not change with these forms, a form SHALL be recognised by its content. A `SLAYER` payload's structural version steps (the version-1 vocabulary, a version-1 or -2 field `sql`, a version-3 payload without `source_kind`) SHALL stay governed by its version (`models/stored-format` › Each Ossie construct is stored as Ossie defines it) and read silently; the listed forms warn wherever they appear, inside an older payload included. A document's `ARRAY_AGG(DISTINCT x)` is no content-recognised form: it SHALL upgrade by its datasource's stored version, per "Stored ARRAY_AGG(DISTINCT) keeps collect's meaning". Any other key Ossie does not define SHALL refuse the document per `models/semantic-model-documents` › Only Ossie's current document shape is accepted natively.

#### Scenario: Only listed forms upgrade
- **WHEN** a stored document holds a field expression with the key `dialects` and another stored document holds a model document key `dataset_refs`
- **THEN** the first loads with one upgrade warning naming it, and the second is unloadable with an error naming the unknown key `dataset_refs`

#### Scenario: The upgrade keeps the rest of the text
- **WHEN** `slayer storage upgrade` runs on a store whose split model's dataset document holds a field with `dialects`
- **THEN** that dataset document holds `nonportable_dialects` and every other byte of every stored file is unchanged

#### Scenario: A stored old-shape ontology upgrades
- **WHEN** `slayer storage upgrade` runs on a store holding ontology `Flights` in the shape before Ossie 0.3.0, written with comments and quoted names
- **THEN** its stored text holds `concepts` and each concept's `name`, every other byte is unchanged, and the next load warns nothing

### Requirement: Stored dialects keys are renamed
On load, an expression stored with the key `dialects` SHALL be read with `nonportable_dialects`, entries unchanged, without a `FutureWarning`: in a stored dataset, in a stored semantic-model document's core content, and in a `SLAYER` payload. A semantic-model document is included although the key is Ossie core content, because released SLayer versions wrote it. The rename SHALL count as a change the upgrade makes, so the load warns per "A load warns when a document needs upgrading" and `slayer storage upgrade` stores the new key. A stored expression carrying both keys SHALL make its document unloadable, naming both.

#### Scenario: A stored dataset
- **WHEN** a dataset stored by 2.1 holds the field `{dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}`
- **THEN** it loads as `{nonportable_dialects: [{dialect: DUCKDB, expression: "amount * 2"}]}` with one upgrade warning and no `FutureWarning`, the stored document is unchanged, and the field returns its former values

#### Scenario: A stored semantic-model document
- **WHEN** a document stored by 2.1 holds a field whose expression is `{sql: "amount", dialects: [{dialect: SNOWFLAKE, expression: "amount::NUMBER"}]}`
- **THEN** the document loads, its datasets are visible, one upgrade warning names the document, and the stored text is unchanged

#### Scenario: The upgrade persists the new key
- **WHEN** `slayer storage upgrade` runs on that store
- **THEN** the dataset and the document are stored with `nonportable_dialects`, every other part of the document's text is unchanged, and loading the store afterwards emits no upgrade warning

### Requirement: Stored metric aggregations are renamed
On load, a stored model written before this change whose custom aggregation is named `metric` in any case SHALL have it renamed to `metric_aggregation`, and every Mode-B call `metric(` in any case in that model and in the saved queries, query-backed models and memories of the same store SHALL be rewritten to `metric_aggregation(`, with one logged warning naming the model and both names. When the model already defines `metric_aggregation`, the aggregation SHALL be left unrenamed with a logged warning, and calls to it fail per `models/aggregation-names` › metric is reserved for metric definition.

#### Scenario: Aggregation named metric
- **WHEN** a stored model defines the aggregation `metric` with formula `SUM({value}) * 2` and a saved query of the store measures `metric(amount)`
- **THEN** after load the aggregation is `metric_aggregation`, the saved query reads `metric_aggregation(amount)`, a warning names the rename, and the query returns twice the sum as before

#### Scenario: The new name is taken
- **WHEN** a stored model defines both `metric` and `metric_aggregation`
- **THEN** it loads with a warning, `metric` unrenamed, and a query calling `metric(amount)` fails with the reserved-name error

### Requirement: Released relationship entries upgrade to the core cardinality
A relationship `SLAYER` entry written before this change SHALL be matched against the relationship's core content as that version fingerprinted it (`from`, `to` and the two key lists), so an entry that matched before still matches. On load, such an entry's `one_to_one` or `one_to_many` cardinality SHALL be read as the relationship's declared cardinality, on the dataset the entry declares it on, exactly as the core `cardinality` key would declare it. Such an entry declaring `many_to_many` or no cardinality SHALL be read as a relationship of its declaring dataset that the core `relationships` list does not hold (`models/semantic-model-documents` › Relationships Ossie cannot express live in the dataset's SLAYER entry). Either reading SHALL count as a change the upgrade makes. `slayer storage upgrade` SHALL store the relationship in its declared direction with the core `cardinality` key, without a cardinality in its entry, and SHALL move a many-to-many or unset relationship out of the core list. A save that edits other entities SHALL leave such a relationship's stored text as it is.

#### Scenario: A released one-to-one entry
- **WHEN** a document stored by 2.1 holds `orders_to_invoices` (`from: orders`, `to: invoices`) with a `SLAYER` entry declaring it `one_to_one` on `orders`
- **THEN** it loads as a one-to-one relationship of `orders` with no load warning about the entry, one upgrade warning names the document, and under `ossie` `invoices` reaches `orders` as well as `orders` reaches `invoices`

#### Scenario: A released flipped one-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship `from: orders`, `to: customers` whose `SLAYER` entry declares it `one_to_many` on `customers`
- **THEN** it loads as a one-to-many relationship of `customers`, the stored text is unchanged, and `slayer storage upgrade` stores it as `from: customers`, `to: orders`, `cardinality: OneToMany` with its key lists swapped

#### Scenario: A released many-to-many entry
- **WHEN** a document stored by 2.1 holds a relationship between `orders` and `tags` whose `SLAYER` entry declares it `many_to_many` on `orders`
- **THEN** it loads as a many-to-many relationship of `orders`, and `slayer storage upgrade` removes it from the core `relationships` list and stores it in the `SLAYER` entry of `orders`

#### Scenario: A hand edit still makes a released entry stale
- **WHEN** the `to_columns` of that one-to-one relationship is edited by hand in the stored text
- **THEN** it loads as a many-to-one relationship from its core content alone, and `inspect` shows a load warning naming it

#### Scenario: An unrelated save keeps the stored text
- **WHEN** `edit_dataset` changes the description of another dataset of the document holding the released one-to-one entry
- **THEN** the saved text differs from the original only in that description

### Requirement: A stored query's filter upgrades to filters
On load, a stored query written before this version — a saved query, every stage of a stored multi-stage query, a query in a dataset's `source_queries` and a query in a memory — whose row filters are spelled `filter` SHALL read them as `filters`, the conditions and their shape unchanged, with no deprecation warning, and SHALL be persisted with `filters` as every other migrated document of its kind is. A stored document written in this version SHALL save back byte for byte.

#### Scenario: A saved query written with filter loads
- **WHEN** a store holds a saved query written before this version with `filter: ["status = 'paid'"]`, and a query-backed dataset whose `source_queries` stage has `filter: "amount > 0"`
- **THEN** both load with `filters` holding the same conditions in the same shape, no `FutureWarning` is emitted, and their queries return the rows they returned before

#### Scenario: A current stored query round-trips
- **WHEN** a saved query written in this version with `filters: ["status = 'paid'"]` is loaded and saved unchanged
- **THEN** its stored text is unchanged

### Requirement: Labels a datasource stored before this release keep displaying
A datasource whose config was stored before this release (config `version` below 5) SHALL have each field of its stored documents that carries a `label` and no `display_name` read with that `label` copied into `display_name`, the `label` kept; a load SHALL NOT write it. `slayer storage upgrade`, and the first write to the datasource's documents after this release (an import included), SHALL persist the copy for every document of the datasource and set its config `version` to 5, in one write under `models/stored-format` › Writes to a datasource's documents are serialised and recoverable. The copy SHALL run once per datasource: a datasource whose config is at version 5 SHALL read every `label` as Ossie's categorization only (`models/semantic-model-documents` › Datasets decompose into native datasets exposing exactly their declared fields). A 1.x or 2.0 standalone dataset upgraded into the stored format SHALL store its label as `display_name` only.

#### Scenario: A 2.3 document keeps its display labels
- **WHEN** a store written by 2.3 holds datasource `shop`, whose document `sales` declares field `amount` with `label: Sales Amount` and no `display_name`, and it is opened
- **THEN** `amount` displays as `Sales Amount`, and the stored text of `sales` is unchanged

#### Scenario: Persisting the copy
- **WHEN** `slayer storage upgrade` runs on that store, and the store is opened again
- **THEN** field `amount` carries both `label: Sales Amount` and `display_name: Sales Amount`, the config of `shop` is at version 5, no upgrade warning is emitted, and a second `slayer storage upgrade` changes nothing

#### Scenario: A document imported later is not copied
- **WHEN** after the upgrade a document whose field `qty` carries only `label: Inventory` is imported into `shop`
- **THEN** `qty` has no display label, and its stored text is unchanged

#### Scenario: The first write after the release persists the copy
- **WHEN** a document is imported into the not yet upgraded datasource `shop`
- **THEN** `sales` is stored with `amount`'s `display_name` copied, the imported document is stored as written, and the config of `shop` is at version 5

#### Scenario: A released standalone dataset
- **WHEN** a 2.0 standalone dataset with column label `Order Total` is upgraded into the stored format
- **THEN** its stored field carries `display_name: Order Total` and no `label`

### Requirement: Every released store upgrades into a quiet store that a save leaves unchanged
A committed store written by each of SLayer 0.10.2, 1.8.2, 1.10.0, 2.0.0, 2.1.0, 2.2.0 and 2.3.0 itself, in YAML and in SQLite, SHALL be upgraded whole by `slayer storage upgrade`. The 2.1.0, 2.2.0 and 2.3.0 stores SHALL each hold an ontology and a mapping document, the releases that store them. For each store:
- the upgrade SHALL exit 0, except that the 2.1.0 store exits 1 reporting only its document holding `::`, which stays unloadable per "Stored documents in an earlier form SLayer wrote upgrade";
- a load afterwards SHALL emit no upgrade warning, and every mapping SHALL resolve;
- saving every dataset, model, ontology and mapping unchanged SHALL leave every stored file and row byte-identical, SLayer's own files included;
- a second upgrade SHALL change no byte;
- every resolved model, ontology and mapping document SHALL pass upstream's validator;
- every query recorded from the release SHALL return the release's rows.

#### Scenario: A released store upgrades and stays put
- **WHEN** `slayer storage upgrade` runs on the committed 2.3.0 store, the store is reloaded, and every entity is saved unchanged
- **THEN** the upgrade exits 0, the reload warns nothing, the ontology and its mapping resolve, every file and row is byte-identical to the upgraded store, and every recorded query returns 2.3.0's rows

#### Scenario: The 2.1.0 store reports only its tightened document
- **WHEN** `slayer storage upgrade` runs on the committed 2.1.0 store
- **THEN** it exits 1 reporting only the document holding `amount::int`, every other document is upgraded, and the reload warns nothing

### Requirement: Stored ARRAY_AGG(DISTINCT) keeps collect's meaning

Every `ARRAY_AGG(DISTINCT x)` (the callee and `DISTINCT` in any letter case) in text stored before `ARRAY_AGG` took SQL's meaning SHALL keep the meaning it had: `collect(x)`. This SHALL hold at every nesting depth and in every place stored Mode B text lives:
- a stored dataset's fields, metrics and filters, and the stages of its `source_queries`;
- a saved query, all its stages included;
- a memory's queries.

A custom aggregation's formula is SQL the database runs as written; it SHALL NOT be rewritten.

These SHALL be upgraded by their own version (the `SlayerModel`, `SlayerQuery` and `Memory` versions this change introduces), rewriting the text in place to `collect(x)`.

A stored semantic-model or dataset document SHALL be upgraded when its datasource was stored at a datasource version below the one this change introduces:
- Text an entity's `SLAYER` entry already holds SHALL be rewritten in place to `collect(x)`.
- An Ossie core expression holding it — a field's or a metric's `sql`, an `OSSIE_SQL_2026` entry or an `ANSI_SQL` entry, on a dataset field, a dataset metric or a model-scoped metric — SHALL keep its text byte for byte. SLayer's reading SHALL be held instead in that entity's `SLAYER` entry, as SLayer's own definition fingerprinted against the core expression, so a later change to the core text by another tool drops it.

The upgrade SHALL apply in memory on every load and warn per "A load warns when a document needs upgrading". `slayer storage upgrade`, and the first write to the datasource's documents (an import included), SHALL persist it for every document of the datasource and stamp the datasource's version, in one write under `models/stored-format` › Writes to a datasource's documents are serialised and recoverable; no other write, a datasource config save included, SHALL stamp that version. After it, a reload SHALL warn nothing, and saving every entity unchanged SHALL store every file byte for byte as before. Fresh input SHALL keep SQL's meaning: a query, a save, variable-bound text, and every `slayer import-osi` import or re-import, which carries no earlier override.

#### Scenario: A stored dataset metric keeps its value
- **WHEN** a DuckDB dataset stored by 2.3.0 has the metric `statuses` with expression `array_agg(distinct status)` over the statuses `paid`, `paid`, NULL and `open`
- **THEN** a query reading it returns `['open', 'paid']`, loading it warns naming the dataset, and after `slayer storage upgrade` its stored expression is `collect(status)`

#### Scenario: A nested stage and a memory keep their values
- **WHEN** a saved query stored by 2.3.0 has a second stage measuring `ARRAY_AGG(DISTINCT status)`, and a memory stored by 2.3.0 holds the same query
- **THEN** both return `['open', 'paid']` before and after `slayer storage upgrade`, which stores each with `collect(status)`

#### Scenario: A stored document keeps its core text
- **WHEN** a DuckDB datasource stored by 2.3.0 holds a document whose dataset metric `statuses` and model-scoped metric `all_statuses` have the portable `sql` `ARRAY_AGG(DISTINCT status)` and `ARRAY_AGG(DISTINCT orders.status)`
- **THEN** both return `['open', 'paid']` before and after `slayer storage upgrade`; afterwards each core `sql` is unchanged byte for byte, each entity's `SLAYER` entry holds `collect`, and a reload emits no upgrade warning

#### Scenario: A quiet, byte-stable upgraded store
- **WHEN** a store upgraded by `slayer storage upgrade` is loaded and every entity is saved unchanged
- **THEN** no upgrade warning is emitted and every stored file is byte for byte as before

#### Scenario: A re-import takes SQL's meaning
- **WHEN** the same document is imported again with `slayer import-osi` after the upgrade
- **THEN** `statuses` returns a list holding `'open'`, `'paid'` and one NULL, and the document holds no `collect` override

#### Scenario: A core text edited elsewhere drops the override
- **WHEN** after the upgrade another tool changes the core `sql` of `statuses` to `ARRAY_AGG(DISTINCT region)`
- **THEN** a query reading `statuses` takes SQL's meaning of the new text

### Requirement: Pre-2.0 stored forms load with a 3.0 deprecation

A stored form is pre-2.0 when no SLayer 2.x release wrote it: a dataset stored below version 30, a datasource config below version 3, a memory below version 14 or an embedding below version 2 (the versions SLayer 2.0.0 wrote); a query a document embeds follows its document. Loading a pre-2.0 dataset, memory or datasource SHALL still upgrade it in memory, and its upgrade warning (› A load warns when a document needs upgrading) SHALL also report the upgrade path as deprecated, removed in SLayer 3.0, naming `slayer storage upgrade`: its structured form SHALL carry `removal` `"3.0"`, and it SHALL be emitted as a `FutureWarning` that is still the stored-upgrade warning, one per document per storage instance, so the CLI prints it as one `Deprecated: …` line. A document in a form SLayer 2.x writes, every semantic-model document and every ontology document SHALL warn exactly as before, with no `removal` and no `FutureWarning`.

Opening a store SHALL keep performing its one-time pre-2.0 moves (the YAML pre-v4 flat-layout move, the legacy memory-file split, the legacy embedding and counter file renames, and each SQLite table rebuild of a schema no SLayer 2.x release wrote), and reading an embedding below version 2 SHALL still convert it; each SHALL emit exactly one `FutureWarning` per store open when it applies, naming SLayer 3.0. A store-opening move of a schema SLayer 2.x wrote SHALL emit no `FutureWarning`.

`slayer storage upgrade` and the entry point for documents SLayer does not own SHALL emit none of these warnings, the store-opening moves included.

#### Scenario: A pre-2.0 dataset warns with the deprecation
- **WHEN** a dataset stored at version 15 is loaded three times through one storage instance
- **THEN** exactly one warning is emitted; it is a `FutureWarning`, its structured form is `stored_upgrade_needed` with `removal` `"3.0"`, and its message names the dataset, its datasource, SLayer 3.0 and `slayer storage upgrade`

#### Scenario: A pre-2.0 memory and datasource warn with the deprecation
- **WHEN** a memory stored at version 4 and a datasource config stored at version 2 are loaded
- **THEN** each emits exactly one `FutureWarning` stored-upgrade warning with `removal` `"3.0"`, naming the document, SLayer 3.0 and `slayer storage upgrade`

#### Scenario: A 2.x form warns as before
- **WHEN** a dataset stored at version 30, a memory at version 14 and a datasource config at version 3 are loaded
- **THEN** each emits its stored-upgrade warning as before, with no `removal` and no `FutureWarning`

#### Scenario: Released stores fall on the right side of the boundary
- **WHEN** the committed 0.10.2, 1.8.2 and 1.10.0 stores and the committed 2.0.0 store are each opened and fully loaded
- **THEN** every document of the 1.x and 0.10.2 stores that warns carries the 3.0 deprecation, and no document of the 2.0.0 store does

#### Scenario: Semantic-model and ontology upgrades stay undeprecated
- **WHEN** a semantic-model document with a `dialects` key and an ontology in the shape before Ossie 0.3.0 are loaded
- **THEN** each emits its stored-upgrade warning with no `removal` and no `FutureWarning`

#### Scenario: A pre-v4 flat-layout store warns once when opened
- **WHEN** a YAML store in the pre-v4 flat layout is opened
- **THEN** its files move as before and exactly one `FutureWarning` naming SLayer 3.0 reports the move; opening it again emits none

#### Scenario: A v1 embedding warns once per store open
- **WHEN** a store holding several embeddings stored at version 1 is opened and they are read through single, batch and per-dataset reads
- **THEN** they convert as before and exactly one `FutureWarning` naming SLayer 3.0 is emitted

#### Scenario: The CLI prints one line per pre-2.0 document
- **WHEN** a CLI command loads a store holding two pre-2.0 datasets
- **THEN** stderr carries exactly one `Deprecated: …` line per dataset

#### Scenario: The upgrade command is quiet
- **WHEN** `slayer storage upgrade` runs on a pre-v4 flat-layout YAML store holding version-15 datasets, a version-4 memory and version-1 embeddings
- **THEN** it upgrades the store and emits no `FutureWarning` and no stored-upgrade warning

### Requirement: Queries SLayer does not store upgrade through a public entry point

A public async entry point SHALL take stored queries a host keeps outside a SLayer store, keyed by the host's own ids, each value one stored query dict or a list of stored stage dicts as written; a store holding the datasets; and an optional datasource name. It SHALL return, per id, the value in the current form and in the shape given, plus the refused ids with their reasons. It SHALL open no store of its own, write nothing, and read the store only through its read methods, so it works on a read-only store, an access-filtered view and a store that offers only loaded datasets and datasource configs.

Each value SHALL be upgraded on its own, with the result a load gives the same stage list stored as a memory's query or a query-backed dataset's stages: its colon spellings and 1.x keys converted, the granularity renames of the datasource it reads applied, its custom-granularity bucket calls spelt `date_trunc`, its legacy filter literals repaired, its date-only comparisons given their whole-day meaning, its extension fields inlined, and its references qualified along their 1.x path, keeping an unaliased entry's old column name as its alias where its references share no anchor. Each stage SHALL be gated by its own stored version, a stage without one read as version 1; later stages SHALL read earlier stages of the same list by name, never as stored datasets. Each returned stage SHALL carry the current version, and a returned value SHALL upgrade to itself.

With a datasource name, every value SHALL read only that datasource's datasets and the time spine, and when the store holds no dataset in that datasource, as the caller sees the store, the call SHALL raise a typed error naming the datasource before upgrading any value. Without one, each value SHALL be read in the datasource its population names, as a memory's query with a population is (the datasource priority applied).

A value that cannot be upgraded — one reading a missing or inaccessible dataset, one whose old path has no explicit spelling, one holding an unconvertible extension, one failing to validate, or, without a datasource name, one whose datasource cannot be determined — SHALL be refused with the reason a memory's load gives for the same query, and every other value SHALL still be returned.

The call SHALL emit no stored-upgrade warning and no 3.0 deprecation; each warning the conversion itself emits for a construct SHALL name the value's id.

#### Scenario: A 1.x query upgrades with its stored meaning
- **WHEN** the id `chart-1` maps to a version-6 query with `source_model: orders`, the measure `amount:sum`, the dimension `status` and the filter `created_at <= '2024-12-31'`, `created_at` a TIMESTAMP field of `orders`
- **THEN** `chart-1` comes back with `population: orders`, the metric `sum(orders.amount)`, the dimension `orders.status`, the filter `orders.created_at < '2025-01-01'` and the current version, returns the rows it returned in 1.x, and nothing is written

#### Scenario: The result equals a memory's load
- **WHEN** a query dict carrying its own version is passed under an id, and the same dict is stored as a memory's query in the same store
- **THEN** the returned query equals the query the memory loads with

#### Scenario: A stored extension field is inlined
- **WHEN** a version-6 query on `orders` extends `orders` with the column `tier_label` whose `sql` is `upper(tier)` and has the dimension `tier_label`
- **THEN** it comes back with the computed dimension `upper(orders.tier)` named `tier_label`, no extension carries `columns`, the inlining warning names the id, and it returns the rows it returned before

#### Scenario: An unaliased entry keeps its old column name
- **WHEN** a version-6 query on `orders` measures `sum(amount) / count(customers.*)` unaliased
- **THEN** the entry comes back qualified with its old column name as its alias

#### Scenario: One unconvertible query is refused alone
- **WHEN** three ids are passed and one reads a dataset across two unnamed parallel relationships, so its old path has no explicit spelling
- **THEN** that id is refused with the reason a memory holding that query fails to load with, and the other two come back upgraded

#### Scenario: A version-less query is read as version 1
- **WHEN** a query dict without `version` filters `created_at <= '2024-12-31'` on a TIMESTAMP `created_at`
- **THEN** it comes back as the version-1 dict does, with the filter `orders.created_at < '2025-01-01'` and the current version

#### Scenario: A result upgrades to itself
- **WHEN** an upgraded value is passed to the entry point again
- **THEN** it comes back unchanged

#### Scenario: A store that refuses writes
- **WHEN** the store raises on every write
- **THEN** every query comes back upgraded and no write is attempted

#### Scenario: An inaccessible dataset reads as missing
- **WHEN** the store is an access-filtered view that hides `customers` but not `orders`, and one query reads `customers.region`
- **THEN** that query is refused naming `customers`, and a query reading only `orders` comes back upgraded

#### Scenario: An explicit datasource without datasets raises
- **WHEN** the datasource name is `shop2`, and the store holds no dataset in `shop2`, or an access-filtered view hides every one of them
- **THEN** the call raises the typed error naming `shop2` and returns nothing

#### Scenario: The call is quiet
- **WHEN** version-6 queries are upgraded
- **THEN** no stored-upgrade warning and no `FutureWarning` is emitted

#### Scenario: Datasource granularities apply
- **WHEN** the datasource defines the granularities `left` and `mid_month`, and a version-6 query buckets `created_at` by `left` and filters `created_at:mid_month >= '2025-02-01'`
- **THEN** it comes back bucketing by `left_granularity` with the filter `date_trunc('mid_month', orders.created_at) >= '2025-02-01'`

#### Scenario: Stages of one list at different versions
- **WHEN** a list holds a version-6 stage and a current-version stage
- **THEN** the version-6 stage is upgraded and the current stage comes back unchanged

#### Scenario: A later stage reads an earlier stage
- **WHEN** a list's first version-6 stage, named `s1`, outputs `rev`, and its second version-6 stage has `source_model: s1`, measures `rev:sum` and filters `rev > 25`
- **THEN** the second stage comes back with `population: s1`, the metric `sum(s1.rev)` and the filter `s1.rev > 25`, `s1` is not looked up as a stored dataset, and the list returns the rows it returned before

#### Scenario: Without a datasource name each query reads its population's datasource
- **WHEN** datasources `shop` and `shop2` hold `orders` and `customers` respectively, no datasource name is given, and one query has `source_model: orders` and another `source_model: customers`
- **THEN** each comes back qualified against the datasource holding its population

#### Scenario: Without a datasource name an unknown population is refused
- **WHEN** no datasource name is given and one query names the population `ordrs`, which no datasource stores
- **THEN** that query is refused naming `ordrs`, and the others come back upgraded

#### Scenario: Without a datasource name the priority picks a shared population's renames
- **WHEN** datasources `shop` and `shop2` both hold `orders`, the datasource priority lists `shop` first, `shop` defines the granularity `left`, no datasource name is given, and a version-6 query on `orders` buckets `created_at` by `left`
- **THEN** it comes back bucketing by `left_granularity`, as a memory holding that query loads

### Requirement: A store without raw stored documents upgrades from its loaded ones

When a store offers no raw stored dict for a dataset, every load-time upgrade of a stored query that reads that dataset's field types — the whole-day typing of an extension's own texts included — SHALL read them from the loaded dataset. When it offers no raw stored dict for a datasource, the granularity renames of a stored query written below a rename gate that reads that datasource SHALL be read from the rename records of its loaded datasource config. Reading a loaded dataset SHALL never re-enter the upgrade of that same dataset.

#### Scenario: A snapshot store keeps the whole-day reading in an extension
- **WHEN** a store offering only loaded datasets holds `orders` with a TIMESTAMP `created_at`, and a version-6 query extends `orders` with a measure whose formula is `sum(iif(created_at <= '2024-12-31', 1, 0))`
- **THEN** the upgraded query reads `created_at < '2025-01-01'` in that text

#### Scenario: A snapshot store applies its granularity renames
- **WHEN** a store offering only loaded datasource configs holds one whose granularity `left_granularity` records `renamed_from: left`, and a version-6 query buckets by `left`
- **THEN** the upgraded query buckets by `left_granularity`

#### Scenario: A memory through a snapshot store
- **WHEN** a memory whose version-10 query holds both cases above is loaded through a store offering only loaded datasets and datasource configs
- **THEN** it loads with the whole-day reading and the renamed granularity

#### Scenario: A query-backed dataset in a snapshot store
- **WHEN** a store offering only loaded datasets holds a query-backed dataset, and a query reading it is upgraded
- **THEN** the upgrade completes without re-entering that dataset's own upgrade

### Requirement: The stored-stage qualification method is deprecated

`StorageBackend.qualified_stored_queries` SHALL keep its behaviour — only the stages its versions mark as written before qualified references are qualified, a stage without a version counting as current — and SHALL emit a deprecation, removed in SLayer 3.0, naming the public entry point for queries SLayer does not store.

#### Scenario: The method warns and keeps its result
- **WHEN** `qualified_stored_queries` is called with one stage at version 6, one at the current version and one without a version
- **THEN** it emits one `FutureWarning` naming SLayer 3.0 and the entry point, qualifies only the version-6 stage, and returns the other two unchanged
