## MODIFIED Requirements

### Requirement: Queries are written in Ossie's vocabulary

A query SHALL name its population `population`, its metrics `metrics` and its row filters `filters`. A query's metric entry SHALL be a string or carry `metric` and an optional `alias`, a dimension entry SHALL be a string or carry `field` and an optional `alias`, a time dimension SHALL name what it reads `field` and its result `alias`, an order item SHALL name what it sorts by `field`, and a query extension SHALL name its target `dataset` and carry `metrics` and `relationships`. This SHALL hold for a query, every stage of a multi-stage query, a nested query, a refinement and a REST query request.

#### Scenario: A query is dumped
- **WHEN** a two-stage query with a population, an aliased metric entry, an aliased dimension entry, a filter, an aliased time dimension, an order item and an extension is serialized
- **THEN** every stage carries `population`, `metrics` with `metric` and `alias`, `dimensions` with `field` and `alias`, `filters`, the time dimension's `field` and `alias`, the order item's `field` as text, and the extension's `dataset`, `metrics` and `relationships`, and none of `source_model`, `measures`, `filter`, `formula`, `expression`, `name`, `model`, `dimension`, `column`, `source_name` or `joins` outside a dataset metric definition

#### Scenario: A refinement uses the new keys
- **WHEN** a saved query is run by name with a refinement carrying `metrics` entries with `metric` and `alias`, and `filters`
- **THEN** the refinement is applied as before this change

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

## ADDED Requirements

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
