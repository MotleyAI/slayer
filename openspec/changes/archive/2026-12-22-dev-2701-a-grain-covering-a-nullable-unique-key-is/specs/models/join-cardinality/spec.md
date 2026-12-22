## ADDED Requirements

### Requirement: A grain determines a dataset only through a cell key
A dataset's **cell keys** — keys no cell holds two rows of — SHALL be its primary key, each key unique by construction (a stage's complete grain, a keyless home's per-query row number), and each unique key every member of which has **non-null evidence**: the field declares `not_null: true`, or the dataset lists it in `enforced_not_null`. A primary key SHALL be a cell key by declaration; data holding NULL in a primary-key column violates the declaration, and the result is then undefined. A grain SHALL pin a dataset — determine its fields and, over provably to-one hops, what they reach (`Determination through to-one chains`) — only when its members at that dataset cover one of its cell keys. A grain covering only unique keys that are not cell keys SHALL NOT pin the dataset, and the fields it would otherwise determine SHALL resolve per `to_many_handling`. Provable to-one arity, Ossie steps, the cardinality an export writes, ontology identifier checks and row identity SHALL keep reading every declared key set, a join never matching NULL.

When a grain covers a unique key that is not a cell key, the `associated` warning, and the refusal under `to_many_handling: error`, SHALL name, as structured fields, each such key: its dataset, its members, and the members without non-null evidence; their messages SHALL suggest declaring `not_null` on those members or re-ingesting.

Every scenario below SHALL be executed on DuckDB and on SQLite.

#### Scenario: A nullable unique field does not determine
- **WHEN** `people` has primary key `[id]` and `unique_keys: [[email]]`, two people with NULL `email` live in `Oslo` and `Bern`, and a query over `people` returns `sum(count(people.*, partition_by=[people.email]))` by `people.email` and `people.city`
- **THEN** `city` is not determined by the grain: the default mode returns `2` on both NULL-email rows with an `associated` warning naming `city` and the key `[email]` with `email` unproven, and under `to_many_handling: error` the query is refused naming `city` and the key

#### Scenario: A composite unique key with a NULL member does not determine
- **WHEN** `people` has `unique_keys: [[first_name, last_name]]`, two people `(Kim, NULL)` live in `Oslo` and `Bern`, and a query returns `sum(count(people.*, partition_by=[people.first_name, people.last_name]))` by `people.first_name`, `people.last_name` and `people.city`
- **THEN** the Kim rows hold `2` with an `associated` warning naming `city` and the key `[first_name, last_name]` with both members unproven, and under `to_many_handling: error` the query is refused

#### Scenario: Declared non-null members determine
- **WHEN** the same `people` holds no NULL name, `first_name` and `last_name` declare `not_null: true`, and the same query runs under `to_many_handling: error`
- **THEN** `city` is determined, each person's count is `1` and no `associated` warning is raised

#### Scenario: Enforced non-null members determine
- **WHEN** `people` is ingested from a table with `UNIQUE (email)` and `email` declared `NOT NULL`, and a query groups `sum(badges.points)` by `people.email` and `people.city` under `to_many_handling: error`
- **THEN** `email` is listed in `enforced_not_null`, `city` is determined and each total is exact

#### Scenario: A primary key determines as before
- **WHEN** `people` has primary key `[id]`, no member declares `not_null`, and a query returns `sum(badges.points)` by `people.id` and `people.city` under `to_many_handling: error`
- **THEN** `city` is determined and each total is exact

#### Scenario: A stage grain with a NULL group still determines
- **WHEN** a dataset `by_name` is created from a query over `people` with dimension `last_name`, two people having a NULL `last_name`, and metric `count(*)` aliased `n`, and a query over `by_name` has dimensions `last_name` and `n` and metric `sum(count(by_name.*, partition_by=[by_name.last_name]))` under `to_many_handling: error`
- **THEN** the grain determines `n`, the NULL group is one row, and every row's value is `1`

#### Scenario: A nullable unique key still proves a to-one hop
- **WHEN** `badges` relates to `people` on `email`, `people` has `unique_keys: [[email]]` with no non-null evidence, and a query over `badges` groups `sum(badges.points)` by `people.city`
- **THEN** the hop is provably many-to-one and each city's total is exact with no `associated` or `broadcast` warning
