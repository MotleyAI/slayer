# models/dataset-keys Specification

## Purpose
A dataset's keys: its primary key and its unique keys, each a list of field names declared on the dataset, composite keys included; how they are checked, where every consumer reads them, and what happens to a key when a member field goes away.

## Requirements

### Requirement: A dataset declares its keys as lists of field names
A dataset SHALL hold its primary key as `primary_key`, a list of its field names, and its unique keys as `unique_keys`, a list of such lists, each of one field or several, as Ossie defines them. A save SHALL refuse, with a typed error naming the key and the member, a key that names a field the dataset does not have, names one field twice, or is empty; members SHALL be matched to fields as Ossie resolves names (exact spelling, else case-insensitively), so `[email, EMAIL]` names one field twice. A `unique_keys` entry naming the same fields as another entry or as the primary key SHALL be kept and reported with a structured warning. A dataset's key sets SHALL be its primary key and each of its unique keys, and nothing else.

#### Scenario: Composite keys are declared
- **WHEN** a dataset is saved with `primary_key: [order_id, line_no]` and `unique_keys: [[email], [first_name, last_name]]`
- **THEN** it loads with the same keys from a YAML store and from a SQLite store

#### Scenario: A key naming no field is refused
- **WHEN** a dataset with fields `id` and `email` is saved with `unique_keys: [[email, phone]]`
- **THEN** the save fails with a typed error naming the key and `phone`

#### Scenario: A field named twice is refused
- **WHEN** a dataset is saved with `primary_key: [email, EMAIL]`
- **THEN** the save fails with a typed error naming the key and the repeated field

#### Scenario: A restated unique key warns
- **WHEN** a dataset is saved with `unique_keys: [[a, b], [b, a]]`
- **THEN** the save succeeds with one structured warning naming the restated key

### Requirement: Every use of a key reads the dataset's key sets
Every proof and check that uses a dataset's keys SHALL read the dataset's key sets, so a composite unique key counts wherever a primary key or a one-field unique key does: a relationship hop is provably to-one when its target-side fields cover a key set (`models/join-cardinality` › Composite keys prove arity only when fully covered); a grain covering a key set determines the dataset's fields; a step is one Ossie precedence takes (`queries/semantics`); an export writes the cardinality the key sets prove (`importers/osi-export` › Relationships); and an ontology's identifiers are checked, and its concept queries rewritten, against them (`ontologies/ontology-use`). A key set SHALL prove nothing when only part of it is covered.

Row identity is unchanged: a dataset's rows are identified by its primary key, composite or not, and a dataset with unique keys only by the per-query row number (`queries/attribution-modes` › Per-query row identity for keyless homes), because a unique key may hold NULLs. Identifiers are unchanged (`models/identifier-columns`): a member of a composite key, and a field that is only a unique key, is not an identifier.

Every scenario below SHALL be executed on DuckDB and on SQLite.

#### Scenario: A composite unique key proves a to-one hop
- **WHEN** `people` has primary key `[id]` and `unique_keys: [[first_name, last_name]]`, `badges` relates to `people` on `[first_name, last_name]` with no declared cardinality, and a query groups `sum(badges.points)` by `people.city`
- **THEN** the hop is provably many-to-one, each city's total is exact and no broadcast warning is raised

#### Scenario: Part of a composite unique key proves nothing
- **WHEN** `badges` relates to `people` on `first_name` alone
- **THEN** the hop is unproven

#### Scenario: A grain covering a composite unique key determines the dataset
- **WHEN** a query over `people` has the dimensions `first_name`, `last_name` and `city` and the metric `sum(badges.points)`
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
When an edit of a dataset removes a field that is a member of a key, the whole key SHALL be dropped, never narrowed to its remaining members, together with the enforced key of the same fields, and the edit's result SHALL name each dropped key: among the changes `edit_dataset` reports, and among the edits schema drift reports and applies when a member's column is gone. A replacement of the whole dataset (the Python model, `POST` and `PUT /datasets`, `datasets create`) that lists a key naming a field it does not hold SHALL be refused, as "A dataset declares its keys as lists of field names" specifies.

#### Scenario: Removing a member drops the key
- **WHEN** `edit_dataset` removes the field `line_no` from a dataset with `primary_key: [order_id, line_no]`
- **THEN** the dataset has no primary key, `order_id` is not an identifier, and the reply lists the dropped primary key `(order_id, line_no)`

#### Scenario: Drift drops a key with a vanished member
- **WHEN** the column behind `last_name` is dropped from the live table of a dataset with `unique_keys: [[first_name, last_name]]`, and drift is applied
- **THEN** drift reports the removed field and the dropped unique key, and the dataset keeps no unique key

#### Scenario: A replacement keeping the key is refused
- **WHEN** a dataset is replaced through `PUT /datasets/{name}` without the field `line_no` but with `primary_key: [order_id, line_no]`
- **THEN** it is refused with a typed error naming the key and `line_no`

### Requirement: Ingestion declares every reflected key
Ingestion and re-ingestion SHALL declare a table's reflected primary key as the dataset's `primary_key` and each reflected unconditional unique key set, of one column or several, as an entry of its `unique_keys`, and SHALL record each as an enforced key as `models/fk-ingestion` › Ingestion records enforced keys specifies. Re-ingestion SHALL add a missing key and never remove one. Schema drift SHALL treat a composite unique key's enforcement record as it treats any other (`models/schema-drift` › Drift clears a vanished enforced key).

#### Scenario: A composite unique constraint is declared
- **WHEN** a DuckDB table with `PRIMARY KEY (id)` and `UNIQUE (first_name, last_name)` is ingested
- **THEN** the dataset has `unique_keys: [[first_name, last_name]]`, records it as an enforced key, and a relationship onto both fields is trusted

#### Scenario: Re-ingestion adds the key to a stored dataset
- **WHEN** a dataset ingested before this release from that table is re-ingested
- **THEN** it gains `unique_keys: [[first_name, last_name]]` and its other keys are unchanged

#### Scenario: A dropped composite constraint clears its enforcement
- **WHEN** the `UNIQUE (first_name, last_name)` constraint is dropped and drift is applied
- **THEN** the enforced key is removed and the declared unique key stays
