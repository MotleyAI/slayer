# queries/dataset-dimensions Specification

## Purpose
Defines a dataset written as a query dimension (`D.*`): the query, or the stage, groups by that dataset's row identity without naming its key and without showing it.

## Requirements

### Requirement: A dataset as a dimension groups by its row identity and shows no column

A `dimensions` entry written `D.*`, or `A.<route>.*` reaching dataset `D`, SHALL be a **dataset dimension**: it adds `D`'s row identity (`queries/partitioned-aggregates` › A dataset as a partition key is its row identity) to the query's grain, each field reached by the same path as `D`, and SHALL add no column to the result. Every rule that reads the query's dimensions — the grain of an ungrained aggregate, a relative `partition_by=`, the combined-consumer partition-key rule, attribution, association, the dimension anchor and the grain guarantee — SHALL treat it exactly as those key fields written as dimensions. A row-identity field that is also a written dimension SHALL be one grain member, shown once. A key field marked `hidden` SHALL serve and SHALL NOT be shown.

Scenarios marked "the twins fixture" use `customers(id, name, region)` with primary key `id` and rows (1, Ann, N), (2, Ann, N), (3, Bob, S), and `orders(id, customer_id, amount)` with a relationship to `customers` on `customer_id` and rows (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 7).

#### Scenario: Rows alike in every shown column stay apart
- **WHEN** on the twins fixture a query over `orders` has dimensions `orders.customers.*` and `orders.customers.name` and the metric `sum(orders.amount)`
- **THEN** it returns the three rows (Ann, 30), (Ann, 5), (Bob, 7), and its columns are exactly the name and the sum

#### Scenario: A dataset dimension equals its key fields minus their columns
- **WHEN** the same query is written with `orders.customers.id` in place of `orders.customers.*`
- **THEN** it returns the same rows and values in the columns both queries show

#### Scenario: A composite key stands for all its fields
- **WHEN** a query over `lineitem` has the dimension `lineitem.partsupp.*` and the metric `count(lineitem.*)`, `partsupp` having the primary key `part_key`, `supp_key`
- **THEN** it returns the count column of the same query with dimensions `lineitem.partsupp.part_key` and `lineitem.partsupp.supp_key`, one row per `partsupp` row, and no key column

#### Scenario: A hidden key field serves
- **WHEN** on the twins fixture `customers.id` is marked `hidden` and the query of "Rows alike in every shown column stay apart" runs
- **THEN** it returns the same three rows

#### Scenario: A key field also written is one grain member
- **WHEN** on the twins fixture a query has dimensions `orders.customers.id` and `orders.customers.*`
- **THEN** it returns the rows, values and columns of the same query with `orders.customers.id` alone

#### Scenario: A relative grain removes a dataset dimension
- **WHEN** on the twins fixture a query with dimensions `orders.customers.*` and `orders.customers.region` measures `sum(orders.amount, partition_by=except(orders.customers.*))`
- **THEN** customers 1 and 2 read 35 and customer 3 reads 7

#### Scenario: The grain determines what the dataset determines
- **WHEN** on the twins fixture a query with the dimension `orders.customers.*` alone measures `sum(orders.amount, partition_by=orders.customers.region)`
- **THEN** it executes without a partition-key error and reads 35, 35 and 7

#### Scenario: A dataset dimension anchors a query without metrics
- **WHEN** on the twins fixture a query has dimensions `customers.*` and `customers.name` and no metrics
- **THEN** it returns the three rows Ann, Ann, Bob

### Requirement: A bare dataset in dimension position is read as its star form

A `dimensions` entry written `D` or `A.<route>` that is no name the query declares, no model-scoped metric and no field, and that names a dataset or reaches one, SHALL be read as its star form, and the response SHALL carry one `DATASET_PARTITION_KEY` normalization warning naming the written entry and its star form. An entry that binds as anything else SHALL keep that meaning.

#### Scenario: A path to a dataset is its star form
- **WHEN** the query of "Rows alike in every shown column stay apart" is written with `orders.customers` in place of `orders.customers.*`
- **THEN** it returns the same rows, and its response carries one `DATASET_PARTITION_KEY` warning naming `orders.customers` and `orders.customers.*`

#### Scenario: The star form carries no warning
- **WHEN** the query is written with `orders.customers.*`
- **THEN** its response carries no `DATASET_PARTITION_KEY` warning

### Requirement: A dataset dimension is refused where it cannot group

Each of these SHALL fail before any SQL runs, with a typed error naming the entry and the fix:
- a dataset dimension whose dataset has no row identity: `PartitionKeyWithoutPrimaryKeyError`, as for a partition key;
- a dataset dimension carrying an `alias` or a `label`: it shows no column to name;
- a dataset dimension in a query with `distinct_dimension_values: false`: raw rows are not grouped;
- an outermost query whose result would hold no column: every dimension a dataset dimension and no metric.

A dataset written in `order`, `filter` or `time_dimensions` SHALL stay refused. A stage that is not the outermost query MAY show no column.

#### Scenario: A keyless dataset is refused as a dimension
- **WHEN** `orders` has a relationship to `notes`, which declares no primary key, and a query lists the dimension `orders.notes.*`
- **THEN** it fails with `PartitionKeyWithoutPrimaryKeyError` naming `notes` and suggesting declaring `primary_key` on it

#### Scenario: An alias or a label is refused
- **WHEN** a query lists `{"field": "orders.customers.*", "alias": "c"}`, or the same entry with a `label`
- **THEN** each fails with a typed error naming the entry and saying a dataset dimension shows no column

#### Scenario: Raw rows refuse a dataset dimension
- **WHEN** a query with `distinct_dimension_values: false` lists the dimension `orders.customers.*`
- **THEN** it fails with a `QueryTypeError` naming the entry and the fix (name the fields to list, or group)

#### Scenario: A result with no column is refused
- **WHEN** an outermost query has the dimension `customers.*` alone and no metric
- **THEN** it fails with a `QueryTypeError` saying the result would hold no column and naming the fix (add a dimension or a metric)

#### Scenario: Other positions stay refused
- **WHEN** a query writes `orders.customers.*` as an `order` field, as a `filter`, or as a `time_dimensions` field
- **THEN** each fails as it does today

### Requirement: A stage grouped by a dataset is keyed by it

A stage with a dataset dimension over `D` SHALL be read by later stages as a dataset keyed by `D`'s row identity together with its other dimensions: the stage is unique on it, `S.*` as a partition key or a dimension stands for it, and the stage inherits its edge to `D` (`queries/multi-stage` › Stages inherit edges on pass-through keys). The key's columns SHALL NOT be fields a later stage can name, and SHALL NOT appear among the stage's listed fields. A saved query-backed dataset whose final stage has a dataset dimension SHALL behave the same wherever it is read, the query stored as written.

#### Scenario: A later stage reaches the dataset through the stage
- **WHEN** on the twins fixture stage `s1` (population `orders`) has the dimension `orders.customers.*` and the metric `sum(orders.amount)` aliased `spend`, and the next stage (population `s1`) has the dimension `s1.customers.region` and the metrics `sum(s1.spend)` and `count(s1.*)`
- **THEN** N reads 35 and 2, and S reads 7 and 1

#### Scenario: The stage's own rows are a dataset dimension
- **WHEN** the next stage instead has dimensions `s1.*` and `s1.customers.name` and the metric `sum(s1.spend)`
- **THEN** it returns (Ann, 30), (Ann, 5), (Bob, 7)

#### Scenario: A stage may show no column
- **WHEN** stage `big` (population `orders`) has the dimension `orders.customers.*` alone and the filter `sum(orders.amount) > 6`, and the next stage (population `big`) has the dimension `big.customers.region` and the metric `count(big.*)`
- **THEN** N reads 1 and S reads 1

#### Scenario: The key is no field of the stage
- **WHEN** a stage after `s1` names `s1.id`, `s1.customer_id` or `s1.customers__id`
- **THEN** each fails as an unknown reference, and `s1`'s listed fields are `spend` alone

#### Scenario: A saved query grouped by a dataset reads the same
- **WHEN** the query of "A later stage reaches the dataset through the stage" has its first stage saved as the query-backed dataset `per_customer`, reloaded from storage, and the second stage reads `per_customer`
- **THEN** it returns the same rows, and the stored query holds the dimension as `orders.customers.*`
