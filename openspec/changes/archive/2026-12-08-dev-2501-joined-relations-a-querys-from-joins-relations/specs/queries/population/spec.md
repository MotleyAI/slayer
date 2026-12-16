## MODIFIED Requirements

### Requirement: A population is named, and typed at construction

A query's `population` SHALL accept exactly two forms — a saved model or stage name (a string), or a joined relation
(`queries/joined-relations` › A population may be a joined relation) — or be omitted, and SHALL be validated when the
query is constructed, before any engine resolution. An object carrying `alias`, or a `joins` list whose every entry
carries `type` (an empty list included), is a joined relation; an object whose `joins` entries are relationships is a
legacy root extension, and a `joins` list mixing the two SHALL be rejected naming the entry. Any
other object without `source_name` SHALL be rejected at construction with an error stating that inline models are not
accepted and that `population` names a stored model or stage, or joins them, with `extensions` for query-local measures
and joins. Any other object carrying `source_name` is a legacy root extension: it SHALL be converted into `extensions`
as the `queries/extensions` capability specifies. Any other value SHALL be rejected at construction. Validation errors
SHALL name the offending keys of the form the object was classified as. The query's JSON schema SHALL describe
`population` as a string, a joined relation, or null.

#### Scenario: Extension object validates as a typed extension

- **WHEN** a query is constructed without a version with `population` =
  `{"dataset": "orders", "metrics": [{"name": "double_amount", "expression": "sum(amount * 2)"}]}`
- **THEN** the query's `population` is `orders`, its `extensions` hold one typed extension
  of `orders` whose `metrics` are typed objects, and the query executes exactly as before

#### Scenario: Joined relation validates as a typed joined relation

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "alias": "o", "joins": [{"type": "left", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}`
- **THEN** the query's `population` is a typed joined relation of `orders` as `o` and `customers` as `c`, it carries no
  extension, and no deprecation warning is emitted

#### Scenario: Inline model object is rejected

- **WHEN** a query is constructed with `population` =
  `{"name": "ad_hoc", "sql_table": "things", "data_source": "ds", "fields": [...]}`, as a
  dict or as a `SlayerDataset` instance, directly, via REST or via the MCP query tool
- **THEN** construction fails with the inline-model error, and nothing executes

#### Scenario: Copies keep the name form

- **WHEN** a query is copied (without re-validation) with a replacement `population` string
- **THEN** `population_name` follows the replacement

#### Scenario: Unknown extension key is rejected

- **WHEN** a query is constructed with an extension
  `{"dataset": "orders", "filters": ["subtotal > tax_paid * 5"]}`, in `extensions` or
  in the legacy `population` form
- **THEN** construction fails with a validation error naming `filters` as an unexpected
  key, and nothing is silently dropped

#### Scenario: Object with source_name plus model keys is an extension, never a model

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "name": "x", "sql_table": "t", "data_source": "ds"}`
- **THEN** construction fails with a validation error naming `name`, `sql_table`, and
  `data_source` as unexpected extension keys

#### Scenario: Joined relation with an unknown key is rejected

- **WHEN** a query is constructed with `population` =
  `{"dataset": "orders", "joins": [], "metrics": [{"name": "m", "expression": "sum(amount)"}]}`
- **THEN** construction fails with a validation error naming `metrics` as an unexpected joined-relation key

#### Scenario: Non-spec value is rejected

- **WHEN** a query is constructed with `population` = `42` or `[1, 2]`
- **THEN** construction fails with a validation error

#### Scenario: Legacy inline shapes still migrate before validation

- **WHEN** a stored version-1 query carries an extension object spelled with `dimensions`
  (the pre-v2 key), directly or inside a stored query-backed model's stages
- **THEN** the migrations rewrite it to `columns`, move it into `extensions`, and inline its
  columns as `models/stored-upgrade` › Stored extension columns are inlined specifies, and
  the query validates with a typed extension

#### Scenario: Typed spec round-trips through serialization

- **WHEN** a query holding extensions, or a joined-relation population, is dumped (python or JSON mode) and validated
  again
- **THEN** the result equals the original; dumping with none-valued fields excluded adds
  no null-valued keys, and an extension or joined relation carrying only non-defaulted values dumps back to
  exactly the object the author supplied

#### Scenario: Schema advertises a name or null

- **WHEN** the query's JSON schema is generated
- **THEN** `population` is described as a string, a joined relation, or null, with no `SlayerDataset`
  reference, `extensions` as a list of `DatasetExtension` references — and the MCP query tool's
  input schema carries the same definitions

#### Scenario: REST body rejects a malformed spec at validation

- **WHEN** `POST /query` carries a `population` that is neither a name, a joined relation nor a legacy
  extension, or an extension with an unknown key
- **THEN** the request is rejected with HTTP 422 by body validation, before the query
  reaches the engine; an inline-model body is rejected the same way, and well-formed
  extension and joined-relation bodies still execute
