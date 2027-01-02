## MODIFIED Requirements

### Requirement: A query-backed dataset's keys come from its backing query
Saving a dataset backed by a backing query SHALL refuse a `primary_key` or `unique_keys` entry that is not one of
the keys its backing query determines, naming the entry. The keys a backing query determines SHALL be those of its
last stage: its grain, or the keys it derives when it does not group (`models/join-cardinality` › Stage outputs carry
their provable uniqueness). A key with a member whose name a derived field takes (`models/field-expressions` › A
query-backed dataset declares derived fields) SHALL NOT be one of them, in the stored dataset and wherever the dataset
is read. An annotation of a member (`models/field-expressions` › A query-backed dataset annotates an output column
under its name) SHALL leave every key the member is part of as it is without the annotation. The stored dataset SHALL
carry the keys its backing query determines, a derived key among its unique keys whichever entry declared it. A key
the backing query does not determine SHALL be refused whatever the data holds.

The refusal SHALL name what stops the key, at the first stage that loses it: a member that stage does not show
unchanged, or whose name a derived field takes; else the join that may repeat rows, by the alias whose rows it repeats, the alias it adds and its condition
as written, as the `repeated_rows` warning names them (`queries/joined-relations` › An aggregation over rows a join may
have repeated is warned); else the dataset, stage or alias that has no key.

#### Scenario: A key the backing query does not determine is refused
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [amount_sum]`
- **THEN** the save fails naming `[amount_sum]`

#### Scenario: A key the backing query determines is kept
- **WHEN** a dataset backed by a query grouped by `status` is saved with `primary_key: [status]`, or is loaded and
  saved again
- **THEN** the save succeeds and the stored dataset carries the keys its backing query determines

#### Scenario: An ungrouped backing query's key is inferred
- **WHEN** `cells` has primary key `[month, region]` and a dataset backed by `SELECT c.month AS month, c.region AS region, c.target AS target, coalesce(t.amount, 0) AS amount FROM cells c LEFT JOIN totals t ON t.month = c.month AND t.region = c.region`, `totals` a stage grouping `sales` by `month` and `region`, is saved with no key
- **THEN** the stored dataset has `unique_keys: [[month, region]]`

#### Scenario: A declared key an ungrouped backing query derives is kept
- **WHEN** that dataset, and one backed by `SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c`, are each saved with `primary_key: [month, region]`
- **THEN** each save succeeds, and the stored dataset has `unique_keys: [[month, region]]` and no primary key

#### Scenario: A stored dataset gains its key when saved again
- **WHEN** such a dataset stored with no key by an earlier version is loaded, saved again, and then made the base of a composite
- **THEN** the stored dataset has the derived key and the composite saves

#### Scenario: A key lost to a join names the join
- **WHEN** a dataset backed by `SELECT o.id AS id, l.qty AS qty FROM orders o JOIN lines l ON l.order_id = o.id` is saved with `primary_key: [id]`
- **THEN** the save fails naming `[id]`, the alias `o` whose rows are repeated, the alias `l` and the condition `ON l.order_id = o.id`

#### Scenario: A key lost to an expression names the member
- **WHEN** a dataset backed by `SELECT CAST(c.month AS DATE) AS month, c.region AS region FROM cells c` is saved with `primary_key: [month, region]`
- **THEN** the save fails naming `[month, region]` and the member `month`, which the stage does not show unchanged

#### Scenario: A declared field over a key column drops the key
- **WHEN** a dataset backed by `SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c` declares `region` = `substr(region, 1, 1)`, and again with `primary_key: [month, region]`
- **THEN** the first is stored with no key, and the second save fails naming `[month, region]` and the member `region`

#### Scenario: An annotated key column keeps the key
- **WHEN** a dataset backed by that statement, and one backed by the same rows grouped by `c.month` and `c.region`, each declares `month` = `month` with `meta: {provenance: copied}` and is saved with no key, and a composite is saved with each as its base
- **THEN** each stored dataset has the key over `[month, region]` it has without the declaration, its expansion carries the same key, and each composite saves

#### Scenario: A declared key over annotated columns is accepted
- **WHEN** the dataset backed by that statement declares `month` = `month` with that `meta` and is saved with `primary_key: [month, region]`
- **THEN** the save succeeds, and the stored dataset has `unique_keys: [[month, region]]` and no primary key

#### Scenario: Every column annotated
- **WHEN** a dataset backed by `SELECT c.month AS month, c.region AS region FROM cells c` declares `month` = `month` and `region` = `region`, each with that `meta`
- **THEN** the stored dataset has `unique_keys: [[month, region]]`

#### Scenario: Another spelling or a filter over a key column drops the key
- **WHEN** the dataset backed by that statement declares, on DuckDB, `month` = `"Month"`, and again `month` = `month` with `filter: region = 'north'`
- **THEN** each is stored with no key

#### Scenario: A dataset annotated under an earlier version regains its key
- **WHEN** a dataset stored by an earlier version with `month` annotated, no key and `month` typed `String`, is loaded and its own fields are saved again
- **THEN** the stored dataset has `unique_keys: [[month, region]]`, `month` is typed `Date`, and it keeps its `meta`

#### Scenario: A key lost in an earlier stage names that stage
- **WHEN** a dataset's last stage selects `month` and `region` from stage `held`, a `UNION ALL` of two stages, and is saved with `primary_key: [month, region]`
- **THEN** the save fails naming `[month, region]` and the stage `held`, which has no key
