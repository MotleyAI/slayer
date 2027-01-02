# models/join-keys Specification

## Purpose
Defines the spelling contract of a join's key columns: how `from_columns` / `to_columns` name columns, which columns may serve as keys, where the physical spelling is applied, how stored spellings are canonicalised on load, and what the importers emit.

## Requirements

### Requirement: Join keys name model columns

Each entry of a join's `from_columns` and `to_columns` SHALL name a column of the model on its side by that column's `name` — never by its physical spelling — and SHALL obey the column-name rules (no `.` or `:`). Each named column MUST be a declared field without a `filter` whose expression reads only its own dataset's source columns: a physical reader (`models/field-expressions`), or a computed field, as Ossie allows relationship keys to name any declared field. A model whose join names an undeclared or filtered source-side column, or a source-side column whose expression reads another dataset, SHALL be rejected when the model is constructed, with an error naming the model, the join target, the column and the remedy; the same check SHALL apply to joins added by a query-level model extension. A join whose target-side key is not such a field of the target model SHALL be rejected at save time with a typed error, and model validation SHALL report such a join on an already-stored model with the remedy.

#### Scenario: A renamed source key is written by its column name

- **WHEN** a model declares `DatasetField(name="region_id", expression="region_fk")` and a join with `from_columns: ["region_id"]` and `to_columns: ["id"]`
- **THEN** the model saves, and queries crossing the join execute against the physical column `region_fk`

#### Scenario: An undeclared source key is rejected at construction

- **WHEN** a model's join names a source-side column the model does not declare
- **THEN** construction fails with an error naming the model, the join target, the column and the remedy to declare it

#### Scenario: An expression source key is rejected at construction

- **WHEN** a model's join names a source-side column whose `expression` reads a field of another dataset (`customers.region_id`)
- **THEN** construction fails with an error naming the column and the remedy to key on a field of the model's own source

#### Scenario: A computed source key joins on its expression

- **WHEN** a model declares `DatasetField(name="customer_key", expression="CAST(cust_fk AS INT)")` and a join with `from_columns: ["customer_key"]` to the target's `id`
- **THEN** the model saves, and a query crossing the join executes with the ON clause comparing `CAST(cust_fk AS INT)` to the target key, returning the hand-computed values

#### Scenario: A filtered source key is rejected at construction

- **WHEN** a model's join names a source-side column that carries a `filter`
- **THEN** construction fails with an error naming the column

#### Scenario: A dotted key entry is rejected

- **WHEN** a join is constructed with a `from_columns` or `to_columns` entry containing `.`
- **THEN** construction fails with the column-name rule error

#### Scenario: An expression target key is rejected at save time

- **WHEN** a model is saved whose join names a target-side column whose `expression` reads another dataset on the target model
- **THEN** the save fails with a typed join-key error naming the target model, the column and the remedy

#### Scenario: Model validation reports an undeclared target key

- **WHEN** model validation runs over a stored model whose join names a target-side column the target does not declare
- **THEN** the report carries a finding for that join naming the column and the remedy

#### Scenario: An extension join with an undeclared source key is rejected

- **WHEN** a query extension adds a join whose source-side key is not a column of the extended model
- **THEN** the query fails with the same construction error, before any SQL is generated

### Requirement: The physical spelling is applied once, at emission

Join-graph reasoning — provable arity, grain determination, the entity and foreign-key seeds, the association kernel's entity keys — SHALL compare key fields, grain members and unique-key sets by field `name`. The physical spelling (the source column a physical reader reads, unquoted, else the field's `name`; `models/field-expressions` › A physical reader is a bare source column without a filter) SHALL be applied only where a key becomes SQL: the join ON clause, the semi-join correlation spine, and cardinality profiling; a computed key SHALL be emitted at those same places as its expression over its own dataset's source. A mixed-case physical identifier SHALL be quoted exactly as any other emitted column identifier of the dialect. Emission SHALL fail closed with a typed error rather than emit SQL for a key it cannot resolve to a declared field of its own dataset.

#### Scenario: A renamed source foreign key executes

- **WHEN** `orders` joins `customers` on the field `customer_id` with `expression: cust_fk` → `id` and a query rooted at `orders` groups a measure by `customers.name`
- **THEN** the query executes on SQLite and DuckDB with the hand-computed per-customer values, joining on `cust_fk`

#### Scenario: A renamed target primary key proves the hop and executes

- **WHEN** `customers` declares the field `id` with `expression: customer_pk` and `primary_key: true`, and `orders` joins it on `customer_id` → `id` with no cardinality declaration
- **THEN** the hop is provably many-to-one, the dimension keeps exact attributed values with no broadcast warning, and the query executes with the hand-computed values

#### Scenario: Renames on both sides across two hops execute

- **WHEN** `orders → customers → regions` are joined with a renamed key on each side of each hop
- **THEN** a query rooted at `orders` grouping by `customers.regions.name` executes with the hand-computed values

#### Scenario: Association over a renamed primary-key root executes

- **WHEN** the aggregation's home dataset declares its primary key as the field `id` with `expression: customer_pk` and `primary_key: true`, and the query runs in associate mode over an unattributable dimension
- **THEN** the query executes with the distinct-entity values, the entity key referenced by its field name

#### Scenario: Population pushdown over renamed keys executes

- **WHEN** a row filter restricts the population across a hop whose keys are renamed on both sides, so the restriction is pushed as a correlated semi-join
- **THEN** the query executes with the correctly restricted population, the spine correlating on the physical columns

#### Scenario: Cardinality detection profiles renamed keys

- **WHEN** cardinality detection runs over a join whose keys are renamed physical readers on both sides
- **THEN** it profiles the physical columns and detects `many_to_one` for a unique target key

#### Scenario: A mixed-case physical key is quoted at every emitter

- **WHEN** a join key's physical spelling is mixed-case (`expression: '"CustPK"'`)
- **THEN** the ON clause, the semi-join spine and the cardinality-profiling SQL all quote it, per the dialect's quoting of any other emitted column

#### Scenario: A computed key correlates a pushed-down restriction

- **WHEN** a row filter restricts the population across a hop keyed on a computed field, so the restriction is pushed as a correlated semi-join
- **THEN** the spine correlates on the computed key's expression and the query returns the correctly restricted population

#### Scenario: An unresolvable target key fails closed at emission

- **WHEN** a stored dataset's relationship names a target-side field that is not a declared field of the target and a query crosses that relationship
- **THEN** planning fails with the typed join-key error, and no SQL is generated

### Requirement: Stored physical spellings are canonicalised on load

WHEN a stored model below the current schema version carries a `join_pairs` entry that names no declared column of its side but equals exactly one declared base column's unquoted `sql` rename, THEN the entry SHALL be rewritten to that column's `name` on load. The source side is matched against this model's columns, the target side against the target model's stored columns, and the model SHALL be persisted at the current version only by a save or `slayer storage upgrade`. An entry naming a declared column SHALL be left untouched.

An entry that matches no declared column and no rename, and that is a valid column name, SHALL become a declared hidden base column of its own side's model when that side's document is loaded below the current schema version:
- a source-side key is added to the loading model;
- a target-side key is added to the target model, when that model is loaded, from the incoming joins stored in its datasource's sibling documents.

The added column's type SHALL be the stored type of the opposite key column when that is a valid type, and the default type otherwise. A document SHALL only ever add columns to itself. Query-backed models SHALL NOT receive such columns, and a sibling document that cannot be read SHALL be skipped by that scan. An ambiguous entry, or one that is not a valid column name (e.g. dotted), SHALL be left verbatim for validation to judge.

The canonicalisation SHALL precede exact-inverse join deduplication, and the counterpart comparison SHALL use canonicalised spellings on both sides.

#### Scenario: A source-side physical spelling is rewritten on load

- **WHEN** a v10 stored model declares `DatasetField(name="customer_id", sql="cust_fk")` and its join carries `join_pairs: [["cust_fk", "id"]]`
- **THEN** after loading, the join carries `[["customer_id", "id"]]`, and `slayer storage upgrade` stores the document at the current version with the rewritten entry, on both the YAML and the SQLite backends

#### Scenario: A target-side physical spelling is rewritten on load

- **WHEN** a v10 stored `orders` carries `join_pairs: [["customer_id", "customer_pk"]]` and the stored `customers` declares `DatasetField(name="id", sql="customer_pk")`
- **THEN** after loading `orders`, the join carries `[["customer_id", "id"]]`

#### Scenario: A mirror pair spelled two ways collapses to one edge

- **WHEN** a v10 store holds `orders → customers` on `[["customer_id", "customer_pk"]]` and `customers → orders` on `[["id", "customer_id"]]`, where `customers.id` has `sql="customer_pk"`
- **THEN** after loading, exactly one edge connects the pair

#### Scenario: An unmatched entry is left for validation

- **WHEN** a v10 stored model's join names a source-side key `orders.customer_id`, which is not a valid column name and neither is declared nor equals any column's rename
- **THEN** loading fails with the construction error naming the column and the remedy, and sibling models still load

#### Scenario: An undeclared source-side key becomes a hidden column

- **WHEN** a v10 stored `orders` declares columns `order_id, status, ordered_at, amount` and joins `customers` on `[["customer_id", "id"]]`, as SLayer 0.10.2's Cube importer wrote it for a cube without a `customer_id` dimension
- **THEN** `orders` loads with a hidden base column `customer_id`, and `slayer storage upgrade` persists it at the current version, on both the YAML and the SQLite backends
- **AND** a query of `customers.region` by `sum(amount)` returns the rows SLayer 0.10.2 returned, with a join condition carrying no casts
- **AND** loading it again changes nothing, and re-saving it passes save-time validation

#### Scenario: An undeclared target-side key becomes a hidden column

- **WHEN** a stored `orders` joins `customers` on `[["customer_id", "id"]]` and the stored `customers`, at v10 or at v13, declares no `id`
- **THEN** after loading, `customers` carries a hidden base column `id`, and the `customers.region` by `sum(amount)` query returns the rows SLayer 0.10.2 returned

#### Scenario: An unreadable sibling does not block the target-side scan

- **WHEN** a SQLite store holds one model whose stored JSON is corrupt, beside valid models that are join targets
- **THEN** every valid model loads, and only the corrupt model fails to load

### Requirement: Drift and refinement resolve base columns by their physical spelling

Schema drift and type refinement SHALL treat exactly the physical readers (`models/field-expressions` › A physical reader is a bare source column without a filter) as base fields, a double-quoted bare identifier included, and SHALL compare each against the live schema by the unquoted source column it reads. A field whose definition reads another field by path SHALL NOT be compared against the live schema as a base field.

#### Scenario: A quoted self-name column present in the live table is not drift

- **WHEN** a dataset declares the field `legalEntityType` with `expression: '"legalEntityType"'` and the live table has the column `legalEntityType`
- **THEN** schema drift reports no missing column and keeps a join keyed on it

#### Scenario: A quoted base column is type-refined

- **WHEN** a stored `DOUBLE` field whose expression is a double-quoted bare identifier names a live integer column
- **THEN** type refinement on load narrows it exactly as it would an unquoted base field

### Requirement: Importers emit logical key names

Every importer SHALL emit `from_columns` / `to_columns` in field-`name` spelling naming declared physical readers on both sides (`models/field-expressions` › A physical reader is a bare source column without a filter). An importer SHALL key a join on a physical column through a physical reader of that column, added as a hidden field when none exists (`importers/meaning-preservation` › One hidden reader per physical column), on the dataset and on any view facade carrying the join, whichever members or dimensions hold the column's name. The Cube importer SHALL keep join keys as member names where the member is a physical reader, and SHALL drop a join, with a conversion-report warning, when an ON operand is a member reference whose definition is not a physical reader. The dbt importer SHALL skip, with a warning, a join whose entity `expr` is not a single identifier. The OSI importer SHALL check both sides of a relationship against the contract before adding it and SHALL skip a violating relationship with its existing warning. Auto-ingestion SHALL apply its field renaming to join keys so a generated join always names the generated field.

#### Scenario: Cube join keys are member names

- **WHEN** a Cube join's ON is `{CUBE}.customer_id = {customers.id}` and the `id` member's `sql` is `{CUBE}.cust_pk`
- **THEN** the imported relationship carries `from_columns: ["customer_id"]` and `to_columns: ["id"]`, and the imported `id` field carries `expression: cust_pk`

#### Scenario: A Cube ON operand naming no member synthesises a hidden key column

- **WHEN** a Cube join's ON references a target column that is not a declared member of the target cube
- **THEN** the joined dataset carries a hidden physical reader of that column and the relationship keys name it

#### Scenario: dbt synthesises a hidden foreign-key column

- **WHEN** a dbt semantic model declares a foreign entity whose `expr` no physical reader covers
- **THEN** the converted dataset carries a hidden physical reader of that column and the relationship keys name it

#### Scenario: Ingestion's column rename applies to join keys

- **WHEN** an ingested table has a foreign-key column named `_count`
- **THEN** the generated field and the generated relationship key are both spelled `count_col`

### Requirement: A query-backed dataset's key is judged as any dataset's

A relationship key naming a field of a query-backed dataset, on either side, SHALL be judged by › Join keys name
model columns, the dataset's output columns being its source columns: an output column and a declared field that
reads only output columns MAY be a key; a declared field that reads another dataset, or carries a `filter`, SHALL
be refused with the same error.

Scenarios use `qb` of `models/field-expressions` › A query-backed dataset declares derived fields.

#### Scenario: A computed key of a query-backed dataset
- **WHEN** `qb` declares `cid` = `customer_id + 0` and a relationship `buyer` to `customers` from `cid`, and is
  queried for `qb.cid` and `qb.buyer.tier`
- **THEN** it saves, and the query returns `(1, gold)`, `(2, silver)`, `(NULL, NULL)`

#### Scenario: A computed key on the target side
- **WHEN** `customers` declares a relationship `spend` to `qb` on `id` → `cid` and a query with population
  `customers` selects `customers.id` and `customers.spend.amount_sum`
- **THEN** it saves, and the query returns `(1, 150)`, `(2, 70)`, `(3, NULL)`

#### Scenario: A key reading another dataset
- **WHEN** `qb` declares `tier` = `customers.tier` and relates to `regions` from `tier`
- **THEN** the save is refused with the error an expression key reading another dataset gets, naming `tier`
