## ADDED Requirements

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

## MODIFIED Requirements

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
