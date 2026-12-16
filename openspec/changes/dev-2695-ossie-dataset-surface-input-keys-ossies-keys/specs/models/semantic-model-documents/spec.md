## MODIFIED Requirements

### Requirement: Datasets decompose into native datasets exposing exactly their declared fields
Each Ossie dataset SHALL be visible as a native dataset of the document's datasource, through every operation that reads datasets (get, load, list, inspect, query, search), exposing exactly its declared fields. Its `source` SHALL be read as a table reference or a query as Ossie defines: a string as `models/table-names` reads it, a `{kind: table, identifier: [...]}` object as `models/table-names` › A structured source names its table by its parts; each field's `expression` as the field's expression (`models/field-expressions`); `primary_key` as the dataset's primary key and each `unique_keys` entry, of one field or several, as one of the dataset's unique keys (`models/dataset-keys`); `dimension.is_time` and Ossie's default from `datatype` as the field's time role; dataset-scoped `metrics` as the dataset's metrics; a field's or metric's `display_name` as its display label, and its `extended_metadata` as `models/extended-metadata` specifies. A field's Ossie `label` (a categorization) SHALL NOT be read as its display label, except as `models/stored-upgrade` › Labels a datasource stored before this release keep displaying specifies. A dataset declaring no fields SHALL load exposing nothing. An entity's `description`, `label`, `display_name`, `extended_metadata`, `ai_context` and non-portable extensions of any vendor SHALL be kept in the document unchanged. Each dataset's, field's, dataset metric's and relationship's `ai_context` and non-`SLAYER` non-portable extensions SHALL also be read as its `ai_context` and `nonportable_extensions`, and each field's Ossie `label` into its metadata (`meta.osi_label`), so `inspect` and search show them; a save SHALL NOT write `meta.osi_label` back.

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
