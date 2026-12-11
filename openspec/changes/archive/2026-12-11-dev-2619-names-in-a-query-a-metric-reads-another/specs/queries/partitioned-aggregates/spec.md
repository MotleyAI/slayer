## ADDED Requirements

### Requirement: A dataset as a partition key is its row identity

A `partition_by=` key of an aggregation or of a rank-family transform written `D.*`, or `A.<route>.*` reaching dataset `D`, SHALL stand for `D`'s primary-key fields, each reached by the same path as `D`; a composite primary key SHALL stand for all of its fields. Grain, attribution and association SHALL treat these keys exactly as the same fields written out. A key written `D` or `A.<route>` that is no name the query declares, no model-scoped metric and no field, and that names a dataset or reaches one, SHALL be read as its star form, and the response SHALL carry one `DATASET_PARTITION_KEY` normalization warning naming the written key and its star form. A dataset key whose dataset declares no primary key SHALL fail with `PartitionKeyWithoutPrimaryKeyError` naming the dataset and suggesting declaring `primary_key` on it; a keyless dataset's other uses SHALL behave as before.

#### Scenario: A dataset key equals its primary key
- **WHEN** `partsupp` (primary key `part_key`, `supp_key`) has a relationship to `part` (primary key `part_key`), and a query with `population: "partsupp"` grouped by `part.manufacturer` measures `avg(min(partsupp.supply_cost, partition_by=part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=partsupp.part_key`

#### Scenario: A dataset key through a path
- **WHEN** `lineitem` has a relationship to `part`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(max(lineitem.quantity, partition_by=lineitem.part.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A composite primary key stands for all its fields
- **WHEN** `lineitem` has a relationship to `partsupp`, and a query with `population: "lineitem"` grouped by `lineitem.ship_mode` measures `avg(count(lineitem.*, partition_by=lineitem.partsupp.*))`
- **THEN** it returns the same rows and values as the same query with `partition_by=[lineitem.partsupp.part_key, lineitem.partsupp.supp_key]`

#### Scenario: A rank-family transform takes a dataset key
- **WHEN** a query with `population: "lineitem"` grouped by `lineitem.part.part_key` and `lineitem.ship_mode` measures `rank(sum(lineitem.quantity), partition_by=lineitem.part.*, direction='desc')`
- **THEN** it returns the same rows and values as the same query with `partition_by=lineitem.part.part_key`

#### Scenario: A bare dataset key is read as its star form
- **WHEN** the queries of "A dataset key equals its primary key" and "A dataset key through a path" are written with `partition_by=part` and `partition_by=lineitem.part`
- **THEN** each returns the rows of its star form, and its response carries one `DATASET_PARTITION_KEY` warning naming the written key and its star form

#### Scenario: A keyless dataset is refused as a key
- **WHEN** `orders` has a relationship to `notes`, which declares no primary key, and a query measures `sum(orders.amount, partition_by=orders.notes.*)`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming `notes` and suggesting declaring `primary_key` on it
