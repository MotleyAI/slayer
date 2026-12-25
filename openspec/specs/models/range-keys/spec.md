# models/range-keys Specification

## Purpose
Defines a dataset's range keys: the declaration that rows agreeing on some key fields hold disjoint ranges, the as-of
form whose end is the next start, the proof that a relationship reading one instant against a range key is to-one,
and the data check that reports rows violating the declaration.

## Requirements

### Requirement: A dataset declares range keys

A dataset SHALL accept `range_keys`, a list of entries each holding `key` (a list of fields, possibly empty), `start`
and `end` (fields), `end_inclusive` (default false) and `contiguous` (default false). An entry SHALL state that no
two rows agreeing on `key` have overlapping ranges, a row's range being `[start, end)`, or `[start, end]` when
`end_inclusive`. A NULL `end` SHALL read as the greatest value its type holds in the database. Saving SHALL refuse an
entry naming an undeclared field, an entry whose `start` and `end` are one field or have different types, and an
entry whose type is not orderable. `start` and `end` MAY be of any orderable type.

#### Scenario: A tier history

- **WHEN** `tier_history` declares `range_keys: [{key: [customer_id], start: valid_from, end: valid_to}]`
- **THEN** the dataset saves, and `inspect` shows the range key

#### Scenario: A band table

- **WHEN** `salgrade` declares `range_keys: [{key: [], start: losal, end: hisal, end_inclusive: true}]` over integer
  fields
- **THEN** the dataset saves

#### Scenario: Mismatched bound types

- **WHEN** a range key names a `Date` start and a `String` end
- **THEN** the save is refused with a typed error naming both fields and their types

### Requirement: An end defined as the next start makes an as-of key

A range key whose `end` field's portable definition is `lead(<start>) over (partition by <key fields> order by
<start>)`, in any order of the partition fields, SHALL be an as-of key: each row is valid from its start until the next start of the
same key, and the last row has no end. A range key with any other `end`, or whose `end` has no portable definition,
SHALL be an ordinary range key. An as-of key with `end_inclusive: true` SHALL be refused at save time: each row's
range would hold the next row's start. On an as-of
key, of two rows with one key and one start, at most one SHALL match any instant.

#### Scenario: A change log

- **WHEN** `tier_changes(customer_id, tier, changed_at)` declares the field
  `valid_to = lead(changed_at) over (partition by customer_id order by changed_at)` and the range key
  `{key: [customer_id], start: changed_at, end: valid_to}`
- **THEN** the range key is an as-of key, and each row's `valid_to` is the next `changed_at` of its customer

#### Scenario: An inclusive as-of key

- **WHEN** the same range key sets `end_inclusive: true`
- **THEN** the save is refused with a typed error naming the range key

#### Scenario: An end defined only for one dialect

- **WHEN** `valid_to` holds the same `lead(...)` only as a `DUCKDB` entry, with no portable definition
- **THEN** the range key is an ordinary range key, not an as-of key

#### Scenario: A different window is an ordinary range key

- **WHEN** `valid_to` is defined as `lead(changed_at, 2) over (partition by customer_id order by changed_at)`
- **THEN** the range key is not an as-of key

### Requirement: An interval hop is provably to-one

A hop traversed in its declared direction SHALL be an interval hop when its equality pairs' target fields cover a
range key's `key` and its condition has, among its top-level conjuncts, a test that one value of the source row is at
or after `start` and a test that the same value is before `end` (at or before it, when `end_inclusive`), the second
with or without an `end is null or` guard. That value SHALL be the hop's instant: an expression over the source row's
fields, a constant, the query's current date or time, or an expression over `as_of()`. An interval hop SHALL be
provably to-one. It SHALL be trusted when the range key is an as-of key or the relationship is marked `trusted`. An
upper test at or before an exclusive `end`, or a condition with only one of the two tests, SHALL NOT make an interval
hop. Saving SHALL refuse a relationship whose instant's type cannot be compared with the range key's.

#### Scenario: Tier at the order date

- **WHEN** `orders.tier_at_sale` joins `tier_history` on `customer_id` with condition
  `order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to)`,
  and a query groups `sum(orders.amount)` by `orders.tier_at_sale.tier`
- **THEN** each order is counted once, under the version valid at its order date; an order dated exactly at a change
  takes the new version, and an order before the first version lands in the NULL group

#### Scenario: A constant instant

- **WHEN** `orders.tier_now` uses the instant `current_date()` in the same test
- **THEN** the hop is an interval hop, and each order is counted under its customer's version valid today

#### Scenario: Overlapping versions are not double counted

- **WHEN** `tier_history` holds two overlapping versions for one customer, `tier_at_sale` is not trusted, and a query
  measures `sum(orders.amount)` grouped by `orders.tier_at_sale.tier` and, separately, with no dimensions
- **THEN** the ungrouped total counts each order once, and no group counts an order more than once

#### Scenario: An inclusive test against an exclusive end

- **WHEN** the condition's upper test is `order_date <= tier_at_sale.valid_to` and the range key's end is exclusive
- **THEN** the hop is not an interval hop, and its cardinality is judged as for any other conditioned hop

#### Scenario: An as-of hop is trusted

- **WHEN** `orders` joins the as-of key of `tier_changes` with the interval test on `order_date`, and `tier_changes`
  holds two rows with one customer and one `changed_at`
- **THEN** each order joins at most one of them, and every aggregate counts each order once

#### Scenario: An incomparable instant

- **WHEN** the instant is a `String` field and the range key's bounds are `Date`
- **THEN** the save is refused with a typed error naming the relationship, the instant and the range key

### Requirement: validate_datasets reports range-key violations

`validate_datasets` SHALL, on every surface, check each range key against the data and report, without changing
anything, one finding per range key and kind of violation: `overlap` (two rows of one key whose ranges overlap),
`duplicate_start` (two rows of one key with one start), `inverted` (a row whose end precedes its start, or equals it
when the end is exclusive), and, only when `contiguous`, `gap` (a row whose start is after the previous row's end). A
finding SHALL name the dataset, the range key, the kind, the number of violating rows and sample key values. An as-of
key SHALL be checked for `duplicate_start` only. A range key with no violation SHALL produce no finding.

#### Scenario: Overlap

- **WHEN** `tier_history` holds `[2023-01-01, 2025-06-01)` and `[2025-01-01, NULL)` for customer 7
- **THEN** `validate_datasets` reports an `overlap` finding for the range key, with customer 7 among its samples

#### Scenario: Gap on a contiguous key

- **WHEN** the range key is `contiguous` and customer 7's versions are `[2023-01-01, 2024-01-01)` and
  `[2024-03-01, NULL)`
- **THEN** a `gap` finding is reported; with `contiguous: false` none is

#### Scenario: Duplicate start on an as-of key

- **WHEN** `tier_changes` holds two rows for customer 7 with one `changed_at`
- **THEN** a `duplicate_start` finding is reported, and no `overlap` or `inverted` finding

#### Scenario: Clean data

- **WHEN** every key's ranges are disjoint
- **THEN** the range key produces no finding
