## MODIFIED Requirements

### Requirement: Datasets decompose into native datasets exposing exactly their declared fields
Each Ossie dataset SHALL be visible as a native dataset of the document's datasource, through every operation that reads datasets (get, load, list, inspect, query, search), exposing exactly its declared fields. Its `source` SHALL be read as a table reference or a query as Ossie defines: a string as `models/table-names` reads it, a `{kind: table, identifier: [...]}` object as `models/table-names` › A structured source names its table by its parts; each field's `expression` as the field's expression (`models/field-expressions`); `primary_key` as the primary-key flag on each named field (a composite key marks every member); a `unique_keys` entry naming one field as that field's `unique` flag; `dimension.is_time` as the field's `dimension`, exactly as written, from which `models/time-role` derives the field's time role; dataset-scoped `metrics` as the dataset's metrics; a field's or metric's `display_name` as its display label, and its `extended_metadata` as `models/extended-metadata` specifies. A field's Ossie `label` (a categorization) SHALL NOT be read as its display label, except as `models/stored-upgrade` › Labels a datasource stored before this release keep displaying specifies. A `unique_keys` entry naming several fields SHALL be kept in the document and SHALL NOT be used as a uniqueness proof. A dataset declaring no fields SHALL load exposing nothing. An entity's `description`, `label`, `display_name`, `extended_metadata`, `ai_context` and non-portable extensions of any vendor SHALL be kept in the document unchanged. Each dataset's, field's, dataset metric's and relationship's `ai_context` SHALL be read as that entity's `ai_context` attribute (`search/agent-context`), and SHALL NOT be copied into its metadata. Each entity's non-`SLAYER` non-portable extensions, and each field's Ossie `label`, SHALL also be read into its metadata (`meta.osi_nonportable_extensions`, `meta.osi_label`), as the 1.x import recorded them, so `inspect` and search show them; a save SHALL NOT write these keys back.

#### Scenario: A field's ai_context reaches inspect and search
- **WHEN** document field `orders.amount` carries `ai_context` synonyms `revenue` and `gross` and a `SNOWFLAKE` non-portable extension
- **THEN** `inspect` of `orders.amount` shows the synonyms, a search for `gross` finds `orders.amount`, its metadata holds the `SNOWFLAKE` entry, and saving `orders` unchanged leaves the document text unchanged

#### Scenario: Undeclared source columns stay invisible
- **WHEN** dataset `orders` has source `sales.public.orders` with columns `o_orderkey` and `o_totalprice`, and declares only the field `order_id` with expression `o_orderkey`
- **THEN** `orders` exposes the field `order_id` only, and a query reading `orders.o_totalprice` fails as an unknown field

#### Scenario: A composite primary key marks every member
- **WHEN** a dataset declares `primary_key: [order_id, line_number]`
- **THEN** both fields carry the primary-key flag and neither is a sole identifier

#### Scenario: display_name is the display label; label is a categorization
- **WHEN** a document imported by this release declares field `amount` with `display_name: Sales Amount` and `label: Finance`, and field `qty` with only `label: Inventory`
- **THEN** `amount` displays as `Sales Amount` in inspect and in query result metadata, `qty` has no display label, `inspect` shows `Finance` and `Inventory` as the fields' Ossie labels, and saving the dataset unchanged leaves the document text unchanged

#### Scenario: ai_context is an attribute, not metadata
- **WHEN** a document carries `ai_context` on dataset `orders`, on its field `amount`, on its metric `revenue` and on the relationship `orders_to_customers`, and `orders` is loaded
- **THEN** each of the four reads back with that `ai_context` as its attribute, none of them has `osi_ai_context` in its metadata, and saving `orders` unchanged leaves the document text unchanged

#### Scenario: dimension is read as written
- **WHEN** a document's field `created_at` declares `dimension: {is_time: false}`, its field `order_date` declares no `dimension`, and the dataset is loaded and saved unchanged
- **THEN** `created_at` reads back with `dimension.is_time` false, `order_date` with no `dimension`, and the document text is unchanged
