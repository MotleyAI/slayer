# compatibility/ossie-vocabulary Specification

## Purpose
SLayer's names in Ossie's vocabulary (dataset, field, metric, relationship, expression, population) across stored documents, queries, Python names and every entry point, and how each pre-2.0 spelling keeps working, with a deprecation, until SLayer 3.0.

## Requirements

### Requirement: Datasets are written in Ossie's vocabulary

A dataset SHALL hold its fields under `fields`, its metrics under `metrics` and its relationships under `relationships`. A field and a metric SHALL carry their type under `datatype`, a field, a metric and a custom aggregation their definition under `expression`, and a relationship its target dataset under `to` and its keys under `from_columns` and `to_columns`. A table-backed or SQL-backed dataset SHALL carry its table or query under `source`, its primary key under the dataset's `primary_key` (a list of field names) and its unique keys under the dataset's `unique_keys` (a list of such lists); a dataset, a field, a metric and a relationship SHALL carry Ossie's `ai_context` and other vendors' `nonportable_extensions` under those names. A dataset SHALL carry exactly one of `source` and `source_queries`. A dataset's `filters`, `aggregations`, `source_queries` and `meta` SHALL keep their names; a dataset's `sql_table` and `sql`, a field's `primary_key` and `unique`, and the `osi_ai_context`, `osi_nonportable_extensions` and `osi_unique_keys` entries of `meta` are deprecated spellings ("Pre-Ossie dataset keys convert with a deprecation"); a field's `sql` is a deprecated spelling of its `expression` (`models/field-expressions` › A field's sql converts to its expression).

#### Scenario: A dataset is dumped
- **WHEN** a dataset with a field, a metric, a custom aggregation and a relationship is serialized
- **THEN** it carries `fields`, `metrics`, `relationships`, `datatype`, `expression` (on the field and on the metric), `to`, `from_columns` and `to_columns`, and none of `columns`, `measures`, `joins`, `type`, `formula`, `target_model`, `join_pairs` or a field-level `sql`

#### Scenario: A dataset is dumped with Ossie's keys
- **WHEN** a table-backed dataset with a two-field primary key, a one-field and a two-field unique key, `ai_context` on itself and on a field, and a `SNOWFLAKE` entry in a metric's `nonportable_extensions` is serialized by `model_dump`, REST `GET /datasets/{name}`, CLI `datasets show` and `inspect` in JSON
- **THEN** each carries `source`, the dataset's `primary_key` and `unique_keys`, `ai_context` and `nonportable_extensions`, and none of `sql_table`, a dataset-level `sql`, a field-level `primary_key` or `unique`, or an `osi_*` key in any `meta`

#### Scenario: Kept keys are unchanged
- **WHEN** a dataset with row filters is serialized
- **THEN** it carries `filters` under that name

### Requirement: Queries are written in Ossie's vocabulary

A query SHALL name its population `population`, its metrics `metrics` and its row filters `filters`. A query's metric entry SHALL be a string or carry `metric` and an optional `alias`, a dimension entry SHALL be a string or carry `field` and an optional `alias`, a time dimension SHALL name what it reads `field` and its result `alias`, an order item SHALL name what it sorts by `field`, and a query extension SHALL name its target `dataset` and carry `metrics` and `relationships`. This SHALL hold for a query, every stage of a multi-stage query, a nested query, a refinement and a REST query request.

#### Scenario: A query is dumped
- **WHEN** a two-stage query with a population, an aliased metric entry, an aliased dimension entry, a filter, an aliased time dimension, an order item and an extension is serialized
- **THEN** every stage carries `population`, `metrics` with `metric` and `alias`, `dimensions` with `field` and `alias`, `filters`, the time dimension's `field` and `alias`, the order item's `field` as text, and the extension's `dataset`, `metrics` and `relationships`, and none of `source_model`, `measures`, `filter`, `formula`, `expression`, `name`, `model`, `dimension`, `column`, `source_name` or `joins` outside a dataset metric definition

#### Scenario: A refinement uses the new keys
- **WHEN** a saved query is run by name with a refinement carrying `metrics` entries with `metric` and `alias`, and `filters`
- **THEN** the refinement is applied as before this change

### Requirement: The rename changes no result

A query SHALL return the same rows, values, result keys and column order whether it is written in the pre-2.0 or the Ossie vocabulary.

#### Scenario: Old and new spellings give the same result
- **WHEN** a query is run once in the pre-2.0 spelling and once in the new spelling
- **THEN** both responses carry identical rows, values and result keys

#### Scenario: A multi-stage query keeps its keys
- **WHEN** a multi-stage query with metric entries, field references and an order item is run in both spellings
- **THEN** both responses carry identical result keys

#### Scenario: A refinement matches the same entries
- **WHEN** a saved query is run by name with a refinement written in the pre-2.0 spelling and with one written in the new spelling
- **THEN** both runs return identical results

### Requirement: Response metadata names metrics

A response's `attributes` SHALL describe the query's metric columns under `metrics`, and a serialized response SHALL carry no `measures` key in `attributes`. The response's `columns` SHALL keep its name. The HTTP client SHALL read `attributes.metrics`.

#### Scenario: Attributes name metrics
- **WHEN** a query with one metric is run and its response is serialized
- **THEN** `attributes.metrics` describes that metric's column and `attributes` has no `measures` key

#### Scenario: The HTTP client reads metrics
- **WHEN** the HTTP client runs a query with one metric against the REST server
- **THEN** its returned response's `attributes.metrics` describes that metric's column

### Requirement: Stored documents migrate to the new vocabulary

A document is stored when it carries a `version` key or is nested in a stored document; any other input is fresh. A stored dataset, saved query or memory written by a pre-2.0 release SHALL load in its Ossie form, shapes and datatype values included, with no deprecation warning, including queries nested in a dataset's `source_queries` or in a memory, whether or not the nested query carries a version of its own. A migrated stored document SHALL be persisted as every other migrated document of its kind is. A stored embedding row of kind `model`, `column` or `measure` SHALL become kind `dataset`, `field` or `metric` in place, in both storage backends, and SHALL stay so across restarts; a row SHALL be re-embedded only when its rendered text changed (a field's datatype now reads by its Ossie name).

#### Scenario: A pre-2.0 dataset loads
- **WHEN** a store holding a dataset with `columns`, `measures`, `joins` (with `target_model` and `join_pairs`), `type` values `TIMESTAMP` and `DOUBLE`, and `formula` is opened
- **THEN** the dataset loads with `fields`, `metrics`, `relationships` (with `to`, `from_columns` and `to_columns`), `datatype` values `DateTime` and `Float`, and `expression`, and no `FutureWarning` is emitted

#### Scenario: A nested stored query without a version
- **WHEN** a stored dataset's `source_queries` holds a query with `source_model` and `measures` and no `version` key
- **THEN** it loads with `population` and `metrics`, and no `FutureWarning` is emitted

#### Scenario: A memory's query migrates
- **WHEN** a stored memory holds a query with `filters`, a metric entry `{"formula": …, "name": …}` and a dimension entry `{"name": …, "model": …}`
- **THEN** the query loads with `filters`, a metric entry `{"metric": …, "alias": …}` and a dimension entry `{"field": …}`, and no `FutureWarning` is emitted

#### Scenario: Stored embedding kinds are renamed in place
- **WHEN** a YAML and a SQLite store whose embeddings hold rows of kinds `model`, `column` and `measure` are opened, closed and opened again
- **THEN** every row reads with kind `dataset`, `field` or `metric`, only the rows whose rendered text changed are re-embedded, and every other content hash is unchanged

#### Scenario: The 1.x upgrade stores still open
- **WHEN** the stored fixtures written by 0.10.2 and by 1.8.2 are opened
- **THEN** every document loads in its Ossie form and its queries return the results they returned before

### Requirement: Pre-2.0 spellings in fresh input convert with a deprecation

Fresh input carrying a pre-2.0 spelling SHALL be converted to its Ossie twin, with exactly one `FutureWarning` and one structured `deprecated_input` warning per distinct pre-2.0 spelling per input document, however often that spelling recurs across the document's nested parts (fields, metrics, relationships, extensions, stages, a refinement), each naming the old spelling, its replacement and SLayer 3.0. One request to an MCP tool SHALL count as one input document. The converted input SHALL behave, and be stored, exactly as the new spelling. This covers every dataset key and query key renamed in 2.0, a metric entry's `formula` and `name`, a dimension entry's `name` and `model` and an expression dimension's `expression` and `name`, a time dimension's `dimension` and `column`, an order item's `column`, an extension's `source_name`, a relationship's `join_pairs` and the pre-2.0 datatype values. A spelling that only a pre-release build of 2.0 accepted SHALL NOT be converted.

#### Scenario: An old query key converts
- **WHEN** a query is submitted with `source_model: "orders"` and `measures: ["sum(amount)"]`
- **THEN** it runs as the query with `population: "orders"` and `metrics: ["sum(amount)"]`
- **AND** the response carries one `deprecated_input` warning for `source_model` and one for `measures`, and one `FutureWarning` is emitted for each

#### Scenario: An old key used many times warns once
- **WHEN** a dataset given as fresh input has five fields that each spell `type`
- **THEN** exactly one `FutureWarning` and one `deprecated_input` warning name `type`

#### Scenario: An old key used across nested parts warns once
- **WHEN** a fresh two-stage query spells `measures` in both stages and in a query extension
- **THEN** the response carries exactly one `deprecated_input` warning naming `measures`, and exactly one `FutureWarning` names it

#### Scenario: Two old forms across nested parts warn once each
- **WHEN** a fresh dataset spells `columns` at its root and `type` on three of its fields
- **THEN** exactly two `FutureWarning`s and two `deprecated_input` warnings are emitted, one naming `columns` and one naming `type`

#### Scenario: An old key repeated in a refinement warns once
- **WHEN** a saved query is run by name with a refinement whose two metric entries each spell `formula`
- **THEN** the response carries exactly one `deprecated_input` warning naming `formula`, and exactly one `FutureWarning` names it

#### Scenario: An old key repeated in one MCP request warns once
- **WHEN** `edit_dataset` is called with three relationships that each spell `join_pairs`
- **THEN** the reply carries exactly one `deprecated_input` warning naming `join_pairs`, and exactly one `FutureWarning` names it

#### Scenario: An old field reference converts
- **WHEN** a query has the dimension entry `{"name": "region", "model": "customers"}`
- **THEN** it runs as `{"field": "customers.region"}` with a `deprecated_input` warning naming `model`

#### Scenario: A pre-release spelling is refused
- **WHEN** a fresh query has the metric entry `{"expression": "sum(amount)", "name": "total"}`
- **THEN** it is refused with a typed error naming the unsupported key `expression` and the key `metric`, and nothing runs

#### Scenario: A converted dataset is saved in the new vocabulary
- **WHEN** a dataset written with `columns`, `target_model` and `join_pairs` is saved through any surface
- **THEN** the stored document has `fields`, `to`, `from_columns` and `to_columns`, and the save reports the `deprecated_input` warnings

#### Scenario: A save surface reports the warning
- **WHEN** a dataset with `measures` is created through the MCP tool, the REST route and the Python client
- **THEN** each reports one `deprecated_input` warning naming `measures` and `metrics`

### Requirement: An old and a new spelling together are refused

Input that supplies both the pre-2.0 spelling and the Ossie-vocabulary spelling of one concept, in one object, SHALL be refused with a typed error naming both and saying to keep only the new one.

#### Scenario: Both query keys are given
- **WHEN** a query has both `source_model` and `population`
- **THEN** it is refused with a typed error naming `population` and `source_model`

#### Scenario: Both dataset keys are given
- **WHEN** a dataset has both `columns` and `fields`
- **THEN** it is refused with a typed error naming `fields` and `columns`

### Requirement: Python names follow the vocabulary

The public Python names SHALL follow the vocabulary, among them `SlayerDataset`, `DatasetField`, `DatasetMetric`, `DatasetRelationship`, `DatasetExtension`, `QueryMetric`, `QueryDimension`, `DatasetFieldCycleError` and `PopulationRecommendation`, and the public methods of the engine, the storage backends and the HTTP client SHALL say `dataset`, `field` and `population` where they said `model`, `column` and `root model`. Until 3.0 each pre-2.0 class, method and attribute name on SLayer's published list of deprecated names SHALL keep working: a class name SHALL resolve to its replacement, a method SHALL delegate to its replacement, and an attribute SHALL read and write its replacement, each emitting one `FutureWarning` naming the replacement and SLayer 3.0. `ColumnRef` and `ComputedDimension` SHALL resolve to `QueryDimension` and accept their pre-2.0 constructor keywords. Each listed name SHALL also be declared deprecated to type checkers, typed as its replacement, and SLayer's own type check SHALL fail on any use of one. A module path renamed here SHALL raise an `ImportError` naming its new path.

#### Scenario: An old class name still imports
- **WHEN** code imports `SlayerModel` from `slayer.core.models`
- **THEN** it receives `SlayerDataset`, and one `FutureWarning` names `SlayerDataset` and SLayer 3.0

#### Scenario: An old entry class still builds an entry
- **WHEN** code builds `ColumnRef(name="region", model="customers")` and `ComputedDimension(expression="upper(status)", name="s")` and puts both in a query's dimensions
- **THEN** the query holds the entries `{"field": "customers.region"}` and `{"field": "upper(status)", "alias": "s"}`, with one `FutureWarning` per class name

#### Scenario: An old method still works
- **WHEN** code calls the storage backend's `get_model` and the engine's `recommend_root_model`
- **THEN** each returns what `get_dataset` and `recommend_population` return, and each emits one `FutureWarning`

#### Scenario: Old attribute names still read
- **WHEN** code reads `.columns` on a dataset, `.source_model` on a query and `.join_pairs` on a relationship
- **THEN** it receives the values of `.fields`, `.population` and the relationship's key pairs, each with one `FutureWarning`

#### Scenario: Old attribute names still write
- **WHEN** code assigns to `.columns` on a dataset and to `.join_pairs` on a relationship
- **THEN** `.fields` holds the assigned value and the relationship's `from_columns` and `to_columns` hold the pairs' sides in order, one `FutureWarning` is emitted for each, and the dumps carry neither `columns` nor `join_pairs`

#### Scenario: Every listed name works
- **WHEN** every class, method and attribute name on the published list is used
- **THEN** each reaches its replacement with one `FutureWarning`

#### Scenario: A type checker flags old names
- **WHEN** a module that imports `SlayerModel`, reads `.columns` on a dataset and calls `get_model` on a storage backend is type-checked under SLayer's configuration
- **THEN** each of the three uses is reported as deprecated, naming its replacement

#### Scenario: A renamed module path names its new location
- **WHEN** `slayer.core.join_walker` is imported
- **THEN** an `ImportError` is raised whose message names `slayer.core.join_walker`, its new path and SLayer 2.0

### Requirement: Custom storage backends written for 1.x keep working

A storage backend subclass that overrides the pre-2.0 method names SHALL keep working until 3.0: calls to the new method names SHALL reach its overrides, with one `FutureWarning` per backend class naming the methods to rename.

#### Scenario: A 1.x backend is used unchanged
- **WHEN** a backend subclass overriding `save_model`, `get_model`, `list_models` and `delete_model` is given to the engine
- **THEN** saving, reading, listing and deleting a dataset go through those overrides
- **AND** exactly one `FutureWarning` is emitted for that class

### Requirement: Surfaces follow the vocabulary

The MCP server SHALL register the tools `datasets_summary`, `create_dataset`, `edit_dataset`, `delete_dataset`, `validate_datasets`, `recommend_population` and `ingest_datasource`, and SHALL NOT register their pre-2.0 names. Inside every tool, a pre-2.0 argument name (`model_name`, `model`, `columns`, `measures`, `joins`, `source_model`), a pre-2.0 `inspect` kind or section, and a pre-2.0 help reference (`memory:help.models`, `memory:help.joins`) SHALL convert with a `deprecated_input` warning; the help references SHALL convert to `help:datasets` and `help:relationships`. The REST API SHALL serve its dataset routes under `/datasets`, and the CLI SHALL offer `datasets`, `validate-datasets`, `recommend-population`, `ingest` and the flags `--dataset`, `--datasets` and `--include-hidden-datasets`. Until 3.0 each pre-2.0 REST route, CLI command and CLI flag SHALL behave as its replacement and report a deprecation: the route with a `Deprecation` response header, plus a `deprecated_input` warning wherever its response carries warnings; the command or flag with one `Deprecated: …` line on stderr. Help topics, tool descriptions and messages SHALL use the new words.

#### Scenario: Only the new tools are listed
- **WHEN** the MCP tool list is read
- **THEN** it contains the seven new tool names and none of `models_summary`, `create_model`, `edit_model`, `delete_model`, `validate_models`, `recommend_root_model` or `ingest_datasource_models`

#### Scenario: An old inspect kind converts
- **WHEN** `inspect` is called with the kind `model`
- **THEN** it returns what the kind `dataset` returns, with a `deprecated_input` warning

#### Scenario: An old tool argument converts
- **WHEN** `edit_dataset` is called with `model_name` and `columns`
- **THEN** it behaves as with `dataset_name` and `fields`, and reports a `deprecated_input` warning for each

#### Scenario: An old help reference resolves
- **WHEN** `inspect` is called with the reference `memory:help.joins`
- **THEN** it returns the topic `help:relationships`, with a `deprecated_input` warning

#### Scenario: Retired help topics leave a warm store
- **WHEN** a store seeded before the rename, holding the memory rows `help.models` and `help.joins`, is opened by a server, and `slayer storage upgrade` then runs over it
- **THEN** the server lists and returns neither row and serves `help:datasets` and `help:relationships`, and after the upgrade neither row nor its embedding remains

#### Scenario: An old REST route still answers
- **WHEN** `GET /models` is requested
- **THEN** it returns what `GET /datasets` returns, with a `Deprecation` response header

#### Scenario: An old CLI command still runs
- **WHEN** `slayer models list` is run
- **THEN** it prints what `slayer datasets list` prints, and stderr carries one `Deprecated: …` line

### Requirement: Search speaks the vocabulary

Search results SHALL report the kinds `dataset`, `field` and `metric`, and the search graph SHALL label its nodes `Dataset`, `Field`, `Metric` and `DatasetField` where it labelled them `Model`, `Column`, `Measure` and `ModelColumn`. Until 3.0 a kind filter (`kinds`) or a Cypher filter that names a pre-2.0 kind or label SHALL be read as its replacement, with a `deprecated_input` warning.

#### Scenario: Results carry the new kinds
- **WHEN** a search matches a dataset, one of its fields and one of its metrics
- **THEN** the hits' kinds are `dataset`, `field` and `metric`

#### Scenario: An old kind filter converts
- **WHEN** a search is restricted to the kind `column`, with `kinds=["column"]` and with a Cypher filter naming the label `Column`
- **THEN** each returns what a search restricted to `field` returns, with a `deprecated_input` warning

#### Scenario: An old label in Cypher converts
- **WHEN** a search carries a Cypher filter naming the label `ModelColumn`
- **THEN** it is evaluated as the same filter naming `DatasetField`, with a `deprecated_input` warning

### Requirement: Warnings use the vocabulary

Every structured warning's payload fields and `kind` value SHALL use the new words, among them the kinds `extension_field_inlined` and `spine_relationship_dropped`.

#### Scenario: A warning kind is renamed
- **WHEN** a stored dataset whose relationship into the time spine is dropped is loaded
- **THEN** the warning emitted carries the kind `spine_relationship_dropped` and names the `dataset` and `relationship`

### Requirement: The Ossie export payload carries the vocabulary

The `SLAYER` vendor payload of an exported Ossie document SHALL be written at payload version 3, in the Ossie vocabulary and shapes, with a field's definition carried under `expression`. The importer SHALL read payload versions 1, 2 and 3 with the same result: a version-1 payload's fingerprint SHALL be checked against its content as written, and its pre-2.0 keys and shapes SHALL then convert with no deprecation warning; a field `sql` in a version-1 or version-2 payload SHALL convert as a stored field `sql` does (`models/field-expressions` › A field's sql converts to its expression), with the import's datasource dialect.

#### Scenario: An export uses the new keys
- **WHEN** a dataset with a relationship, a SLayer-only field and a SLayer-only metric is exported to Ossie
- **THEN** every `SLAYER` payload is version 3 and carries no pre-2.0 key or shape and no field-level `sql`, and every relationship carries `from_columns` and `to_columns`

#### Scenario: A pre-2.0 export still imports
- **WHEN** an Ossie document exported before this change (payload version 1) is imported
- **THEN** every payload's fingerprint matches, no `FutureWarning` is emitted, and the imported datasets equal those imported from the same datasets exported at version 3

#### Scenario: A version-2 export still imports
- **WHEN** an Ossie document exported at payload version 2, whose SLayer-only field `amount_x2` carries `sql: amount * 2`, is imported into a DuckDB datasource
- **THEN** `amount_x2` carries the DuckDB dialect entry `amount * 2`, no `FutureWarning` is emitted, and it returns twice each order's `amount`

### Requirement: Query entries take Ossie's form

A query's metric entry SHALL be a string or an object with `metric` (a saved metric's reference or an aggregate expression) and optional `alias`, `label`, `description`, `datatype` and `meta`. A dimension entry SHALL be a string or an object with `field` (a field reference or a row-level expression) and optional `alias` and `label`. An entry object with any other key SHALL be refused with a typed error naming the key. A dimension entry that is a bare reference with no `alias` or `label` SHALL be serialized as its string. An entry's result key SHALL be its `alias` when given, and otherwise the key the same entry received before this change.

#### Scenario: An Ossie query runs as written
- **WHEN** the query `{"dimensions": ["customers.region", {"field": "status", "alias": "s"}], "metrics": ["revenue", {"metric": "count(*)", "alias": "n"}], "filters": ["status = 'paid'"]}` is run with `population: "orders"` added
- **THEN** it returns the rows, values and result keys of the same query written in the pre-2.0 spelling, with no deprecation warning

#### Scenario: An alias names a reference's column
- **WHEN** a dimension entry is `{"field": "customers.region", "alias": "r"}`
- **THEN** the result column is named `r` and the entry reads `customers.region` along its relationship path

#### Scenario: An alias equal to the default name changes nothing
- **WHEN** a query has the dimension entry `{"field": "region", "alias": "region"}` and the same query has `"region"`
- **THEN** both return identical rows, values and result keys

#### Scenario: A bare reference dumps as text
- **WHEN** a query with the dimension entry `{"field": "customers.region"}` is serialized
- **THEN** that entry is the string `"customers.region"`

#### Scenario: An unknown entry key is refused
- **WHEN** a query has the metric entry `{"metric": "sum(amount)", "nmae": "total"}`
- **THEN** it is refused with a typed error naming `nmae`

#### Scenario: Results are unchanged by the new form
- **WHEN** a battery of single- and multi-stage queries with named and unnamed metric entries, reference and expression dimensions, order items and refinements is run in the pre-2.0 spelling and in the Ossie form
- **THEN** both give rows, values, result keys and column order identical to those recorded before this change

### Requirement: Time dimensions, order items and extensions use Ossie's words

A time dimension SHALL name its result `alias`. An order item's `field` SHALL be a text reference or expression. A query extension SHALL name the dataset or stage it extends `dataset`. A time dimension's `name` and an order item's `{"name", "dataset"}` reference object, which only pre-release builds of 2.0 accepted, SHALL be refused with a typed error. An extension's `source_name` SHALL convert with a deprecation.

#### Scenario: A time dimension is aliased
- **WHEN** a query has the time dimension `{"field": "ordered_at", "granularity": "month", "alias": "m"}`
- **THEN** its result column is named `m`

#### Scenario: An order item sorts by dotted text
- **WHEN** a query is ordered by `{"field": "customers.region", "direction": "desc"}`
- **THEN** it sorts by that field along its relationship path, and the order item serializes with `field` as that text

#### Scenario: An extension names its dataset
- **WHEN** a query has the extension `{"dataset": "orders", "metrics": [{"name": "aov", "expression": "avg(amount)"}]}`
- **THEN** the metric `aov` is available on `orders` for that query

#### Scenario: An old extension key converts
- **WHEN** a fresh query has the extension `{"source_name": "orders", "metrics": [...]}`
- **THEN** it runs as `{"dataset": "orders", "metrics": [...]}` with one `deprecated_input` warning naming `source_name`

### Requirement: Relationships carry parallel key lists

A relationship SHALL carry its keys as `from_columns` and `to_columns`: lists of field names of equal, non-zero length, the n-th entries forming one key pair. The order the author wrote SHALL be kept in storage, dumps, exports and generated SQL. A relationship with empty key lists SHALL be refused with the typed error that names the aggregate remedy, one whose lists differ in length SHALL be refused with a typed error naming both lengths, and one carrying `join_pairs` beside either list SHALL be refused with a typed error naming both spellings. Two relationships to the same dataset whose key pairs differ only in order SHALL be the same relationship. Relationship references on MCP tools and in drift payloads SHALL carry `to`, an optional `name`, `from_columns` and `to_columns`, and a query extension's relationships SHALL take the same shape.

#### Scenario: A composite key keeps its order
- **WHEN** a relationship with `from_columns: ["a", "b"]` and `to_columns: ["x", "y"]` is saved, dumped and exported to Ossie, and a query joins along it
- **THEN** the dump and the export list `["a", "b"]` and `["x", "y"]` in that order, and the generated join condition pairs `a` with `x` and `b` with `y`

#### Scenario: Unequal key lists are refused
- **WHEN** a dataset is saved with a relationship whose `from_columns` has two entries and `to_columns` one
- **THEN** it is refused with a typed error naming both lengths

#### Scenario: Both key spellings are refused
- **WHEN** a relationship carries `join_pairs` and `from_columns`
- **THEN** it is refused with a typed error naming `from_columns` and `join_pairs`

#### Scenario: Reordered pairs are the same relationship
- **WHEN** a dataset declares a relationship with `from_columns: ["a", "b"]` and `to_columns: ["x", "y"]`, and `edit_dataset` removes the relationship edge `{"to": …, "from_columns": ["b", "a"], "to_columns": ["y", "x"]}`
- **THEN** that relationship is removed

### Requirement: A query filter is a string or a list

A query's and a refinement's `filters` SHALL be one condition string or a list of condition strings, all of which must hold. Omitted, `null` and `[]` SHALL all mean no filter and SHALL be omitted when the query is serialized. A filter SHALL otherwise be serialized in the shape it was written. A refinement's conditions SHALL be appended to the saved query's, skipping any the saved query already has; when a refinement adds a condition, the merged filter SHALL be a list.

#### Scenario: A string filter runs and dumps as written
- **WHEN** a query with `filters: "status = 'paid'"` is run and serialized
- **THEN** it returns the rows of the list form `["status = 'paid'"]`, and it serializes with `filters` as that string

#### Scenario: An empty filter means none
- **WHEN** queries are run with `filters` omitted, `null` and `[]`
- **THEN** all three return the same rows, and none serializes a `filters` key

#### Scenario: A refinement appends to a string filter
- **WHEN** a saved query with `filters: "a > 1"` is run by name with a refinement whose `filters` is `"b < 2"`
- **THEN** the run applies both conditions, and the merged query's `filters` is `["a > 1", "b < 2"]`

#### Scenario: A refinement adding nothing keeps the saved filter
- **WHEN** a saved query with `filters: "a > 1"` is run by name with a refinement whose `filters` is `"a > 1"`
- **THEN** the merged query's `filters` is the string `"a > 1"`

### Requirement: Datasets refuse unknown keys

A fresh dataset carrying a key that SLayer does not read, on the dataset or on any nested field, metric, relationship, aggregation or aggregation parameter, SHALL be refused with a typed error naming the key, its path and the dataset, after any pre-2.0 spelling has converted. This SHALL hold for nested parts built as Python objects before the dataset, on every save surface, and for Ossie keys SLayer does not read yet. A stored dataset carrying such keys SHALL load without them, with one structured warning per document, emitted as a Python warning and carried on the response or save that loaded it, naming the dataset and every dropped key's path.

#### Scenario: A fresh unknown key is refused
- **WHEN** a dataset is created through the MCP tool, the REST route and the Python client with a field carrying `primaryKey: true`
- **THEN** each refuses it with a typed error naming `primaryKey`, the field's path and the dataset

#### Scenario: A prebuilt nested object keeps its stray key for the refusal
- **WHEN** a Python `DatasetMetric` is built with a stray keyword and placed in a fresh dataset
- **THEN** building it or the dataset is refused with a typed error naming the stray key

#### Scenario: An Ossie key SLayer does not read yet is refused
- **WHEN** a fresh dataset carries `custom_extensions`, a key of an earlier Ossie version
- **THEN** it is refused with a typed error naming `custom_extensions`

#### Scenario: A stored unknown key is dropped with one warning
- **WHEN** a store holding a current-version dataset with an unknown key at its root and another on one of its relationships is opened and queried
- **THEN** the dataset loads without both keys, and exactly one structured warning names the dataset and both key paths

### Requirement: Datatype values are Ossie's names

A `datatype` or list element type SHALL be one of `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, `Time`, `DateTime`, `DateTimeTz`, `Opaque` and `Array` (a list), matched by exact case, and SHALL be stored, dumped, exported and displayed as written. `Decimal` SHALL behave in queries as the exact decimal type (`queries/exact-decimals`), `Float` as the double type, `DateTime` and `DateTimeTz` as the timestamp type (without a time zone, `queries/time-zones`), `Time` as the time of day (`queries/time-of-day`) and `Opaque` as the opaque type. A pre-2.0 value SHALL convert: `TEXT`, `INT`, `BOOLEAN`, `DATE`, `UNKNOWN` and `ARRAY` (and their lowercase legacy spellings) to `String`, `Integer`, `Boolean`, `Date`, `Opaque` and `Array`; `DOUBLE` and `number` to `Decimal` when the field's database type is exact numeric, else `Float`; `TIMESTAMP` and lowercase `time` to `DateTimeTz` when the field's database type carries a time zone, else `DateTime`. Ingestion and drift SHALL assign the finer value from the database type by the same rule, SHALL also assign `DateTimeTz` to BigQuery `TIMESTAMP`, ClickHouse `DateTime(tz)` / `DateTime64(p, tz)` and MySQL `TIMESTAMP` columns, which hold instants, and SHALL assign `Time` to a time-of-day column without a time zone. A re-ingest SHALL re-type a stored `DateTime` field whose live column holds instants to `DateTimeTz`, SHALL re-type a stored field whose live column is a time of day to `Time`, and SHALL leave every other stored type as it is. The Ossie importer SHALL keep an Ossie datatype as written.

#### Scenario: Ossie's types are kept as written
- **WHEN** a dataset with fields typed `Decimal`, `DateTimeTz` and `Time` is saved, loaded, dumped and exported to Ossie
- **THEN** each field still carries its type as written

#### Scenario: Behaviour follows the old kind
- **WHEN** a query filters a `DateTimeTz` field by a date range
- **THEN** the results equal those of the same dataset typed `TIMESTAMP` before this change

#### Scenario: A pre-2.0 type converts by database type
- **WHEN** a fresh dataset has a field typed `DOUBLE` with database type `NUMERIC(18, 2)`, a field typed `TIMESTAMP` with database type `TIMESTAMPTZ`, a field typed `DOUBLE` with no database type and a metric typed `TIMESTAMP`
- **THEN** they are stored as `Decimal`, `DateTimeTz`, `Float` and `DateTime`, with one `deprecated_input` warning for `DOUBLE` and one for `TIMESTAMP`

#### Scenario: Case matters
- **WHEN** fresh datasets type a field `Time` and another `time`
- **THEN** the first is stored as `Time`, and the second as `DateTime` with a `deprecated_input` warning naming `time`

#### Scenario: A list type shows its element
- **WHEN** a list field of strings is inspected
- **THEN** its type is shown as `Array<String>`

#### Scenario: Instant columns ingest as DateTimeTz
- **WHEN** a BigQuery `TIMESTAMP`, a ClickHouse `DateTime('UTC')`, a ClickHouse `DateTime64(3, 'Asia/Tokyo')` and a MySQL `TIMESTAMP` column are ingested, beside a BigQuery `DATETIME`, a ClickHouse `DateTime` and a MySQL `DATETIME`
- **THEN** the first four are `DateTimeTz` and the last three `DateTime`

#### Scenario: Re-ingest re-types an instant column
- **WHEN** a stored MySQL dataset has a `DateTime` field over a `TIMESTAMP` column and a `DateTime` field over a `DATETIME` column, and the datasource is re-ingested
- **THEN** the first becomes `DateTimeTz` and loses any `time_zone`, the second stays `DateTime`, and every other attribute of both is unchanged

#### Scenario: A Time field is a time of day
- **WHEN** a query groups by a `Time` field and takes its `min`
- **THEN** it runs and returns times of day

### Requirement: Queries refuse unknown keys

A query, a query refinement, and every dimension, metric, time dimension, order and extension entry of either SHALL treat a key it does not read as follows. A key whose camelCase-to-snake_case form is a key the object accepts — canonical or a pre-2.0 spelling — SHALL be read as that key, silently, before any pre-2.0 spelling converts, so a camelCase pre-2.0 spelling converts on to its canonical key with that spelling's deprecation warning. Two keys of one object that resolve to the same canonical key SHALL be refused as a spelling conflict naming both. Any other key SHALL be refused with a typed error naming the key, giving its location in the input, and listing the keys the object takes; keys the object reads internally SHALL stay accepted but SHALL NOT be listed. This SHALL hold on every query surface (REST answering 422, MCP, Python client) and for objects built as Python values. A stored query SHALL follow the same rules on load: a camelCase key SHALL convert and the query SHALL serialize with the canonical key; any other unknown key SHALL make that stored document fail to load with the typed error while every other document of the store loads. Dataset-side objects nested in a query (an extension's metrics and relationships, an inline dataset) SHALL keep the dataset rules.

#### Scenario: A camelCase key converts silently
- **WHEN** a query is run with `timeDimensions`, `mainTimeDimension` and `wholePeriodsOnly`, a saved query is run with a refinement carrying `timeDimensions`, and both are run again in snake_case
- **THEN** each pair returns the same rows and SQL, the camelCase run carries no warning, and the camelCase query serializes with the snake_case keys

#### Scenario: A camelCase pre-2.0 spelling converts on to its canonical key
- **WHEN** a query is given `sourceModel: "orders"`
- **THEN** it runs as `population: "orders"` with the one deprecation warning `source_model` raises

#### Scenario: Two spellings of one key conflict
- **WHEN** a query carries both `sourceModel` and `population`, and a time dimension carries both `dateRange` and `date_range`
- **THEN** each is refused with a spelling-conflict error naming both keys

#### Scenario: A null setting reads as its default
- **WHEN** a query (not a refinement) gives a setting that cannot be null, such as `whole_periods_only` or `distinct_dimension_values`, the value null, through REST, MCP, the Python client or as a Python value
- **THEN** the setting takes its default, and a key given as null still counts for spelling conflicts, so `"time_dimensions": null` beside `"timeDimensions"` is refused as a spelling conflict on every surface

#### Scenario: An unknown key is refused with what the object takes
- **WHEN** queries are given an unknown key at the root, on a dimension entry, a metric entry, a time dimension, an order entry, an extension and a refinement, through REST, MCP and the Python client
- **THEN** each is refused with a typed error naming the key and its location and listing the object's keys, REST answers 422, and no internal key is listed

#### Scenario: An unrelated camelCase key stays unknown
- **WHEN** a time dimension carries `sortOrder`
- **THEN** it is refused with the typed unknown-key error

#### Scenario: Internal keys still round-trip
- **WHEN** a query ordering by an expression is saved, loaded and dumped
- **THEN** it loads and dumps unchanged, including the order entry's internal keys

#### Scenario: Stored queries follow the same rules
- **WHEN** a store holds one saved query whose time dimension carries `dateRange`, one whose dimension entry carries an unknown key, and others, each at the current version and at an older version that migrates
- **THEN** the `dateRange` queries load, apply the range and dump with `date_range`; the unknown-key queries fail to load with the typed error naming the key; every other document loads

### Requirement: Query objects validate assignments

A query, a query refinement, and every dimension, metric, time dimension, order and extension entry SHALL validate a value assigned to one of their attributes after construction with the checks construction applies. A failed assignment SHALL raise and SHALL leave the object exactly as it was before the assignment.

#### Scenario: An invalid assignment is refused and leaves the object unchanged
- **WHEN** a time dimension with a valid `date_range` is assigned `date_range = ["2024-01-01", 5]`, then `date_range = ["bogus"]`, and a query is assigned `limit = "abc"`
- **THEN** each assignment raises, and the time dimension and query keep their previous values

#### Scenario: A valid assignment still applies
- **WHEN** a time dimension is assigned a valid granularity and a one-sided `date_range`
- **THEN** both apply and the time dimension runs with them

### Requirement: Dataset objects validate assignments

A dataset, a datasource, and every field, metric, relationship, aggregation, aggregation parameter, source-dataset origin, extension note, number format and expression object reachable from them SHALL validate a value assigned to one of their attributes after construction with the checks construction applies, the object's cross-attribute checks included. A refused assignment SHALL raise and SHALL leave the object exactly as it was, including any list it holds. Each such object SHALL offer `assign(**changes)`, which applies several attribute changes together, validates the final state once, and on refusal leaves every attribute unchanged. Normalizations construction applies SHALL keep their results, and placing a prebuilt object in a dataset SHALL NOT modify that object.

#### Scenario: An invalid assignment is refused and leaves the object unchanged
- **WHEN** a field is assigned `label = 5`, a relationship with one `to_columns` entry is assigned `from_columns = ["a", "b"]`, a dataset is assigned two fields of the same name, and a datasource is assigned `port = "abc"`
- **THEN** each assignment raises, and each object keeps every attribute value it had before

#### Scenario: A valid assignment applies
- **WHEN** a field is assigned a new label and a dataset a new description
- **THEN** both apply and a query over the dataset runs with them

#### Scenario: Linked attributes change together
- **WHEN** a table-backed dataset calls `assign(sql="SELECT ...", sql_table=None)` and a relationship calls `assign(from_columns=["a", "b"], to_columns=["c", "d"])`
- **THEN** both apply, although each attribute alone would leave the object invalid

#### Scenario: A refused multi-attribute change leaves every attribute unchanged
- **WHEN** a dataset calls `assign` with one valid and one invalid change
- **THEN** it raises and neither attribute has changed

#### Scenario: The deprecated key-pairs attribute writes both key lists
- **WHEN** a relationship's deprecated `join_pairs` attribute is assigned two pairs, in place of one
- **THEN** both key lists hold the two pairs' sides, with the deprecation warning

#### Scenario: Editing a dataset's source switches it in every direction
- **WHEN** the MCP `edit_dataset` tool switches a dataset from `sql_table` to `sql`, from `sql` to `sql_table`, from `sql_table` to `source_queries`, and from `source_queries` to `sql_table`
- **THEN** each edit applies, and an edit the final state refuses leaves the dataset unchanged

#### Scenario: Construction normalizations keep their results
- **WHEN** a field is built with the deprecated `sql` naming one column, a currency number format is built without a symbol, and an sql-mode dataset is built with a list field that has no element type from a prebuilt field object
- **THEN** the field reads that column as its expression and is marked as written with `sql`, the format carries the default currency symbol, the dataset's list field has element type `Opaque`, and the prebuilt field object is unchanged

#### Scenario: Assigning a deprecated sql after construction stays as written
- **WHEN** a built field is assigned `sql = "amount"`
- **THEN** the field holds `sql` as written, as before this change

### Requirement: The singular filter converts with a deprecation

Fresh input whose query or refinement spells its row filters `filter` (a query, every stage of a multi-stage query, a nested query, a refinement, a REST query request and an MCP request) SHALL be converted to `filters`, with exactly one `FutureWarning` and one structured `deprecated_input` warning per input document, however often the spelling recurs, each naming `filter`, `filters` and SLayer 3.0; the converted input SHALL behave, and be stored, exactly as written with `filters`. Input supplying both `filter` and `filters` in one object SHALL be refused with a typed error naming both and saying to keep only `filters`. Until 3.0 the Python query's and refinement's `filter` constructor keyword and attribute SHALL read and write `filters`, each emitting one `FutureWarning` naming `filters` and SLayer 3.0, and SHALL be declared deprecated to type checkers. A stored query's `filter` SHALL convert silently (`models/stored-upgrade`).

#### Scenario: A singular filter converts
- **WHEN** a query is submitted with `filter: ["status = 'paid'"]` and another with `filters: ["status = 'paid'"]`
- **THEN** both return the same rows, the first with one `FutureWarning` and one `deprecated_input` warning naming `filter` and `filters`, the second with none

#### Scenario: Every stage counts once
- **WHEN** a two-stage query whose stages each spell `filter`, run by name with a refinement spelling `filter`, is submitted once
- **THEN** exactly one `FutureWarning` and one `deprecated_input` warning are emitted

#### Scenario: Both spellings are refused
- **WHEN** a query has both `filter` and `filters`
- **THEN** it is refused with a typed error naming `filters` and `filter`

#### Scenario: The Python attribute delegates
- **WHEN** code builds a query with `filter="a > 1"`, reads `.filter` and assigns `.filter = ["b < 2"]`
- **THEN** `.filters` reads `"a > 1"` and then `["b < 2"]`, each use emits one `FutureWarning`, and the dump carries `filters` and no `filter`

### Requirement: Pre-Ossie dataset keys convert with a deprecation
Fresh dataset input carrying one of these spellings SHALL be converted to its Ossie key, with the one `FutureWarning` and one structured `deprecated_input` warning per spelling per input document that "Pre-2.0 spellings in fresh input convert with a deprecation" specifies, each naming SLayer 3.0, on the Python model, the REST routes, the CLI and the MCP tools:
- a dataset's `sql_table` as the `source` naming the same table: each part SLayer's table-name rule reads exactly is quoted, so Ossie's identifier rule reads the same name;
- a dataset's `sql` as the `source` holding that query; a `sql` text Ossie's rule would read as a table name SHALL convert to `SELECT * FROM <text>`, so the dataset stays SQL-backed with the same rows;
- a field's `primary_key: true` as membership of the dataset's `primary_key`, the members in field order;
- a field's `unique: true` as a one-field entry of the dataset's `unique_keys`;
- `meta["osi_ai_context"]`, `meta["osi_nonportable_extensions"]` and `meta["osi_unique_keys"]`, on a dataset and, for the first two, on a field, a metric and a relationship, as `ai_context`, `nonportable_extensions` and `unique_keys`; every other `meta` entry stays in `meta`.

The converted dataset SHALL behave, be stored and be printed exactly as one written with the Ossie keys. An old spelling together with its Ossie key in one dataset SHALL be refused as "An old and a new spelling together are refused" specifies: `sql_table` or `sql` with `source`, a field flag with the dataset-level key it converts to, a `meta` entry with the key it converts to. A stored document carrying these spellings SHALL convert silently. Each conversion SHALL be tagged for removal in 3.0 (`compatibility/removal-tripwire`).

Until 3.0 the Python attributes `SlayerDataset.sql_table`, `SlayerDataset.sql`, `DatasetField.primary_key` and `DatasetField.unique` SHALL stay readable and assignable, `assign` included, each use reporting one deprecation: a read returns what the Ossie keys say (the table as SLayer's table-name rule spells it, the query, whether the field is a member of the primary key, whether the field alone is a unique key), and an assignment changes the Ossie key. They SHALL NOT appear in any serialized dataset.

#### Scenario: sql_table converts on every surface
- **WHEN** a dataset with `sql_table: public.orders` is created through `SlayerDataset(...)`, `POST /datasets`, `slayer datasets create` and the MCP `create_dataset` tool
- **THEN** each stores the dataset with `source: public.orders`, and each reports one `deprecated_input` warning naming `sql_table` and `source`

#### Scenario: An exactly-read table name is quoted
- **WHEN** a dataset with `sql_table: Sales.Orders` is saved on a Postgres datasource
- **THEN** its `source` is `"Sales"."Orders"` and it reads the table it read before

#### Scenario: sql converts and stays a query
- **WHEN** one dataset is created with `sql: SELECT id FROM orders WHERE amount > 0` and another with `sql: orders`
- **THEN** the first has that text as its `source`, the second has `source: SELECT * FROM orders`, both are SQL-backed, and each creation reports one `deprecated_input` warning naming `sql`

#### Scenario: Field flags convert to dataset keys
- **WHEN** a fresh dataset has fields `order_id` and `line_no` with `primary_key: true` and a field `email` with `unique: true`
- **THEN** it has `primary_key: [order_id, line_no]` and `unique_keys: [[email]]`, its serialized fields carry neither flag, and exactly one `deprecated_input` warning names `primary_key` and one names `unique`

#### Scenario: Stashed Ossie metadata converts
- **WHEN** a fresh dataset carries `meta: {owner: finance, osi_ai_context: {synonyms: [sales]}, osi_unique_keys: [[a, b]]}`
- **THEN** it has `ai_context: {synonyms: [sales]}`, `unique_keys: [[a, b]]` and `meta: {owner: finance}`, with one `deprecated_input` warning per converted entry

#### Scenario: Both spellings are refused
- **WHEN** a dataset has both `sql_table` and `source`, or a field with `primary_key: true` beside a dataset-level `primary_key`
- **THEN** each is refused with a typed error naming both spellings

#### Scenario: The Python attributes keep working
- **WHEN** Python code reads `dataset.sql_table` of a dataset with `source: public.orders`, reads `field.primary_key` of a primary-key member, and runs `dataset.assign(sql_table="public.items")`
- **THEN** the reads return `public.orders` and `True`, the dataset's `source` becomes `public.items`, each use emits one `FutureWarning`, and `dataset.model_dump()` holds no `sql_table`

#### Scenario: A released store converts silently
- **WHEN** a store written by 2.3, whose datasets carry `sql_table` and field flags, is opened and queried
- **THEN** no deprecation is reported and each dataset reads the table and keys it did

### Requirement: Dataset tools take Ossie's keys
The MCP tools `create_dataset` and `edit_dataset` SHALL take `source`, `primary_key`, `unique_keys`, `ai_context` and `nonportable_extensions` as declared arguments, and `create_dataset` SHALL take `meta`. `sql_table` and `sql` SHALL NOT be declared arguments; given, they SHALL convert as "Pre-Ossie dataset keys convert with a deprecation" specifies. On `edit_dataset`, `primary_key` and `unique_keys` SHALL replace the dataset's current value, an empty list clearing it, and `source` SHALL switch the dataset to that table or query as `sql_table` and `sql` did.

#### Scenario: create_dataset takes the Ossie keys
- **WHEN** `create_dataset` is called with `source: public.orders`, `primary_key: [order_id, line_no]`, `unique_keys: [[email]]`, `ai_context` and `meta`
- **THEN** the stored dataset holds each of them

#### Scenario: edit_dataset replaces a key
- **WHEN** `edit_dataset` is called with `unique_keys: [[first_name, last_name]]` on a dataset whose unique keys are `[[email]]`, and again with `primary_key: []`
- **THEN** the dataset's unique keys are `[[first_name, last_name]]`, it has no primary key, and the reply names both changes

#### Scenario: An old tool argument converts
- **WHEN** `create_dataset` is called with `sql_table: public.orders`
- **THEN** the dataset is created with `source: public.orders` and the reply carries one `deprecated_input` warning naming `sql_table`

### Requirement: A dataset surface reads a SLAYER entry it is given
A fresh dataset whose `nonportable_extensions` hold a `SLAYER` entry SHALL be read as a semantic-model document's dataset is (`models/semantic-model-documents` › SLAYER entries are read on every load): the entry's settings become the dataset's own keys, and the dataset's `nonportable_extensions` hold only the other vendors' entries. A setting given both in the entry and as a key of the same input with a different value SHALL be refused with a typed error naming the setting. An entry that does not verify against the dataset's content SHALL be refused with a typed error, never skipped.

#### Scenario: An exported dataset is created as it was
- **WHEN** a dataset with a row filter, `hidden: true` and a `SNOWFLAKE` extension is exported, and the exported dataset entity is passed unchanged to `POST /datasets`
- **THEN** the created dataset has the row filter and `hidden: true` as its own keys, and its `nonportable_extensions` hold the `SNOWFLAKE` entry only

#### Scenario: A conflicting setting is refused
- **WHEN** that entity is passed with `hidden: false` beside the `SLAYER` entry
- **THEN** it is refused with a typed error naming `hidden`

#### Scenario: An entry that does not verify is refused
- **WHEN** that entity's field expression is edited by hand, so the entry's fingerprint no longer matches, and it is passed to `slayer datasets create`
- **THEN** it is refused with a typed error naming the `SLAYER` entry, and nothing is stored
