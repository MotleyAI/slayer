## MODIFIED Requirements

### Requirement: Every use of a key reads the dataset's key sets
Every proof and check that uses a dataset's keys SHALL read the dataset's key sets, so a composite unique key counts wherever a primary key or a one-field unique key does: a relationship hop is provably to-one when its target-side fields cover a key set (`models/join-cardinality` › Composite keys prove arity only when fully covered); a grain covering a key set that is a cell key determines the dataset's fields (`models/join-cardinality` › A grain determines a dataset only through a cell key); a step is one Ossie precedence takes (`queries/semantics`); an export writes the cardinality the key sets prove (`importers/osi-export` › Relationships); and an ontology's identifiers are checked, and its concept queries rewritten, against them (`ontologies/ontology-use`), a concept query reading a dataset directly through a proving key keeping only the rows whose identifier fields without non-null evidence are non-NULL (`ontologies/concept-queries` › An ontology reads as data through its mappings). A key set SHALL prove nothing when only part of it is covered.

Row identity is unchanged: a dataset's rows are identified by its primary key, composite or not, and a dataset with unique keys only by the per-query row number (`queries/attribution-modes` › Per-query row identity for keyless homes), because a unique key may hold NULLs. Identifiers are unchanged (`models/identifier-columns`): a member of a composite key, and a field that is only a unique key, is not an identifier.

Every scenario below SHALL be executed on DuckDB and on SQLite.

#### Scenario: A composite unique key proves a to-one hop
- **WHEN** `people` has primary key `[id]` and `unique_keys: [[first_name, last_name]]`, `badges` relates to `people` on `[first_name, last_name]` with no declared cardinality, and a query groups `sum(badges.points)` by `people.city`
- **THEN** the hop is provably many-to-one, each city's total is exact and no broadcast warning is raised

#### Scenario: Part of a composite unique key proves nothing
- **WHEN** `badges` relates to `people` on `first_name` alone
- **THEN** the hop is unproven

#### Scenario: A grain covering a composite unique key determines the dataset
- **WHEN** `first_name` and `last_name` declare `not_null: true`, and a query over `people` has the dimensions `first_name`, `last_name` and `city` and the metric `sum(badges.points)`
- **THEN** `city` is determined by the grain, and each row's total equals the total of that person's badges

#### Scenario: A composite primary key determines and associates
- **WHEN** `order_lines` has `primary_key: [order_id, line_no]`, `shipments` relates to it on both fields, and one query groups `sum(shipments.weight)` by `order_lines.order_id`, `order_lines.line_no` and `order_lines.sku`, and another counts `order_lines.*` per `shipments.carrier`
- **THEN** in the first `sku` is determined and each total is exact, and in the second each order line is counted once per carrier however many shipments it has

#### Scenario: Distinct counting over a composite primary key
- **WHEN** `order_lines` holds three lines of two orders, each line with two shipments, and a query returns `count(order_lines.*)` and `count_distinct(order_lines.sku)` per `shipments.carrier`
- **THEN** each line and each sku is counted once per carrier

#### Scenario: Distinct counting over a dataset with a composite unique key only
- **WHEN** `people` declares no primary key and `unique_keys: [[first_name, last_name]]`, two people have a NULL `last_name`, and a query counts `people.*` per `badges.kind`
- **THEN** each person is counted once per kind, the two NULL-named people included

### Requirement: A key is dropped whole when a member field is removed
When an edit of a dataset removes a field that is a member of a key, the whole key SHALL be dropped, never narrowed to its remaining members, together with the enforced key of the same fields and the `enforced_not_null` entry of every field no remaining unique key holds, and the edit's result SHALL name each dropped key and entry: among the changes `edit_dataset` reports, and among the edits schema drift reports and applies when a member's column is gone. A replacement of the whole dataset (the Python model, `POST` and `PUT /datasets`, `datasets create`) that lists a key naming a field it does not hold SHALL be refused, as "A dataset declares its keys as lists of field names" specifies.

#### Scenario: Removing a member drops the key
- **WHEN** `edit_dataset` removes the field `line_no` from a dataset with `primary_key: [order_id, line_no]`
- **THEN** the dataset has no primary key, `order_id` is not an identifier, and the reply lists the dropped primary key `(order_id, line_no)`

#### Scenario: Drift drops a key with a vanished member
- **WHEN** the column behind `last_name` is dropped from the live table of a dataset with `unique_keys: [[first_name, last_name]]`, and drift is applied
- **THEN** drift reports the removed field and the dropped unique key, and the dataset keeps no unique key

#### Scenario: A replacement keeping the key is refused
- **WHEN** a dataset is replaced through `PUT /datasets/{name}` without the field `line_no` but with `primary_key: [order_id, line_no]`
- **THEN** it is refused with a typed error naming the key and `line_no`

#### Scenario: Dropping a key drops its members' enforced non-null entries
- **WHEN** `edit_dataset` removes the field `last_name` from a dataset with `unique_keys: [[first_name, last_name], [email]]` and `enforced_not_null: [first_name, last_name, email]`
- **THEN** the dataset keeps `unique_keys: [[email]]` and `enforced_not_null: [email]`, and the reply lists the dropped unique key and the dropped entries `first_name` and `last_name`

## ADDED Requirements

### Requirement: A field may declare that it holds no NULL
A dataset field SHALL accept `not_null`, a boolean defaulting to `false`, declaring that its values are never NULL, on every surface that writes a field (the Python model, REST, MCP `create_dataset` and `edit_dataset`, the CLI) and in every store. Re-ingestion and schema drift SHALL never set or clear it. Its only effect SHALL be as non-null evidence (`models/join-cardinality` › A grain determines a dataset only through a cell key, `ontologies/concept-queries` › An ontology reads as data through its mappings); on data holding NULL in a field declaring it, the result is undefined. `inspect` SHALL show, for each field with non-null evidence, which evidence it has: declared, or enforced by the database.

#### Scenario: The declaration round-trips
- **WHEN** a dataset whose field `email` declares `not_null: true` is saved through the Python model, REST, MCP `create_dataset` and the CLI, into a YAML store and into a SQLite store, and loaded
- **THEN** `email` declares `not_null: true` on every load, and a field that never set it reads `false`

#### Scenario: An edit sets the declaration
- **WHEN** `edit_dataset` sets `not_null: true` on `people.last_name`
- **THEN** the stored field declares it and a grain covering a unique key whose other members have evidence now determines the dataset

#### Scenario: The declaration survives re-ingestion and drift
- **WHEN** a field declaring `not_null: true` reads a live column the database reports nullable, and the datasource is re-ingested and its drift applied
- **THEN** the field still declares `not_null: true`

#### Scenario: Inspect shows the evidence
- **WHEN** `inspect` renders a dataset whose `email` declares `not_null` and whose `phone` is listed in `enforced_not_null`
- **THEN** it shows `email` as non-null, declared, and `phone` as non-null, enforced by the database
