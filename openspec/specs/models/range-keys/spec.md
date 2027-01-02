# models/range-keys Specification

## Purpose
Defines a dataset's range keys: the declaration that rows agreeing on some key fields hold disjoint ranges, the as-of
form whose end is the next start, the proof that a relationship reading one instant against a range key is to-one,
and the data check that reports rows violating the declaration.

## Requirements

### Requirement: A dataset declares range keys

A dataset SHALL accept `range_keys`, a list of entries each holding `key` (a list of fields, possibly empty), `start`
and `end`, `end_inclusive` (default false) and `contiguous` (default false). `start` and `end` SHALL each be a field
or a non-empty ordered list of fields, a **point**; a single field SHALL be a point of one. Points SHALL be compared
lexicographically: by their first fields, and by each later field only where all earlier ones are equal. An entry
SHALL state that no two rows agreeing on `key` have overlapping ranges, a row's range being `[start, end)`, or
`[start, end]` when `end_inclusive`. An end whose first field is NULL SHALL read as the greatest point, whatever its
later fields hold. Saving SHALL refuse an entry naming an undeclared field, an entry whose `start` and `end` differ in
length, an entry naming one field twice among its `start` and `end` fields, an entry whose start field and end field
at one position have different types, and an entry naming a field whose type is not orderable. Bound fields MAY be of
any orderable type.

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

#### Scenario: A change log ordered by date and sequence

- **WHEN** `levels` declares
  `range_keys: [{key: [account, line], start: [date, seq], end: [next_date, next_seq]}]`
- **THEN** the dataset saves, and `inspect` shows the range key with both bounds as lists

#### Scenario: Bounds of different lengths

- **WHEN** a range key declares `start: [date, seq]` and `end: next_date`
- **THEN** the save is refused with a typed error naming the range key and both lengths

#### Scenario: Mismatched types at one position

- **WHEN** a range key declares `start: [date, seq]` and `end: [next_date, next_label]`, `seq` an integer and
  `next_label` a string
- **THEN** the save is refused with a typed error naming `seq`, `next_label` and their types

#### Scenario: A field named twice

- **WHEN** a range key declares `start: [date, seq]` and `end: [next_date, seq]`
- **THEN** the save is refused with a typed error naming `seq`

### Requirement: An end defined as the next start makes an as-of key

A range key SHALL be an as-of key when each of its `end` fields has the portable definition
`lead(<the start field at its position>) over (partition by <key fields> order by <start fields, in order>)`, in any
order of the partition fields: each row is valid from its start until the next start of the same key, and the last
row has no end. A range key with any other `end` field, or with an `end` field that has no portable definition, SHALL
be an ordinary range key. An as-of key with `end_inclusive: true` SHALL be refused at save time: each row's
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

#### Scenario: A change log ordered by date and sequence is an as-of key

- **WHEN** `levels` declares `next_date = lead(date) over (partition by account, line order by date, seq)`,
  `next_seq = lead(seq) over (partition by account, line order by date, seq)` and the range key
  `{key: [account, line], start: [date, seq], end: [next_date, next_seq]}`
- **THEN** the range key is an as-of key

#### Scenario: One end field ordered differently

- **WHEN** `next_seq` is instead `lead(seq) over (partition by account, line order by date)`
- **THEN** the range key is an ordinary range key, not an as-of key

### Requirement: An interval hop is provably to-one

A hop traversed in its declared direction SHALL be an interval hop when its equality pairs' target fields cover a
range key's `key` and its condition has, among its top-level conjuncts, a lower test that one point of the source row
is at or after `start` and an upper test that the same point is before `end` (at or before it, when `end_inclusive`),
the second with or without an `<first end field> is null or` guard. That point SHALL be the hop's instant: each of its
values an expression over the source row's fields, a constant, the query's current date or time, or an expression
over `as_of()`.

A test of a point of one value SHALL be a single comparison. A test of a point of several values SHALL be the
expanded lexicographic comparison, `a > x or (a = x and b >= y)` for a lower test on two fields, nested once more for
each further field, with `<` in place of `>` and `>=` for an upper test, the operands of each comparison and the
branches of each `or` and `and` in either order. A guarded upper test MAY hold its guard as one more branch of the
same `or`. No other spelling of the comparison SHALL make an interval hop. A source row one of whose instant's values
is NULL SHALL join no row.

An instant MAY have fewer values than the range key's bounds have fields. It SHALL then be tested against the leading
fields of `start` and of `end`, as many as it has values, and its upper test SHALL be exclusive whatever
`end_inclusive` says; the hop SHALL relate each source row to the last row in effect at that value. An instant
with more values than the bounds have fields SHALL NOT make an interval hop.

An interval hop SHALL be provably to-one. It SHALL be trusted when the range key is an as-of key or the relationship
is marked `trusted`. An upper test at or before an exclusive `end`, or a condition with only one of the two tests,
SHALL NOT make an interval hop. Saving SHALL refuse a relationship one of whose instant's values has a type that
cannot be compared with the bound field it is tested against. Of several range keys a condition matches, the first
declared SHALL be the hop's.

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

#### Scenario: The level in effect at a step

- **WHEN** a stage `k(account, line, day, seq)` declares a query-scoped relationship `cur` to `levels` on
  `[account, line]` with condition
  `(day > cur.date or (day = cur.date and seq >= cur.seq)) and (cur.next_date is null or day < cur.next_date or (day = cur.next_date and seq < cur.next_seq))`,
  `levels` holds for one account line the rows `(2026-03-01, 1, bronze)`, `(2026-03-01, 2, silver)` and
  `(2026-03-05, 1, gold)`, and a query with `distinct_dimension_values: false` reads `levels.tier` as a dimension
- **THEN** the query returns one row per step: bronze for the step `(2026-03-01, 1)`, silver for `(2026-03-01, 2)`
  and `(2026-03-03, 1)`, gold for `(2026-03-05, 4)`, and NULL for `(2026-02-01, 9)`

#### Scenario: A step with a NULL value

- **WHEN** the stage `k` of "The level in effect at a step" also holds the steps `(2026-03-03, NULL)`,
  `(2026-03-01, NULL)` and `(NULL, 1)`
- **THEN** each of them reads a NULL `levels.tier`

#### Scenario: Operands and branches in another order

- **WHEN** the lower test is written `(cur.date = day and cur.seq <= seq) or cur.date < day`, and the upper test
  `(day = cur.next_date and seq < cur.next_seq) or day < cur.next_date or cur.next_date is null`
- **THEN** the hop is an interval hop with the same instant

#### Scenario: A test on three fields

- **WHEN** a range key's bounds have three fields and the lower test is
  `a > t.x or (a = t.x and (b > t.y or (b = t.y and c >= t.z)))`, with the matching upper test
- **THEN** the hop is an interval hop with the instant `(a, b, c)`

#### Scenario: Two independent ranges are not a point test

- **WHEN** the condition is `day >= cur.date and seq >= cur.seq and (cur.next_date is null or day < cur.next_date)`
- **THEN** the lower test reads one value, so the hop is judged as a hop with the instant `day`, and `seq >= cur.seq`
  is an ordinary further conjunct

#### Scenario: Different points in the two tests

- **WHEN** the lower test reads `(day, seq)` and the upper test `(day, other_seq)`
- **THEN** the hop is not an interval hop

#### Scenario: A date against a date-and-sequence range key

- **WHEN** `periods.level_at` joins `levels` on `[account, line]` with condition
  `last_day >= level_at.date and (level_at.next_date is null or last_day < level_at.next_date)`, and `levels`
  declares only the range key on `[date, seq]`
- **THEN** the hop is an interval hop with the instant `last_day`; a period ending `2026-03-01` joins silver, the last
  row of that date, and never bronze

#### Scenario: A shorter instant with an inclusive upper test

- **WHEN** the range key on `[date, seq]` is `end_inclusive`, and the condition's upper test is
  `last_day <= level_at.next_date`
- **THEN** the hop is not an interval hop

#### Scenario: An incomparable value of a point

- **WHEN** the instant is `(day, label)`, `label` a `String` field, against bounds `[date, seq]` with `seq` an integer
- **THEN** the save is refused with a typed error naming the relationship, `label` and `seq`

#### Scenario: A point hop on an as-of key is trusted

- **WHEN** `levels`' range key on `[date, seq]` is an as-of key, and a query measures an aggregate of the stage `k`
  grouped by `levels.tier` across `cur`
- **THEN** every aggregate counts each step once

### Requirement: validate_datasets reports range-key violations

`validate_datasets` SHALL, on every surface, check each range key against the data and report, without changing
anything, one finding per range key and kind of violation: `overlap` (two rows of one key whose ranges overlap),
`duplicate_start` (two rows of one key with one start), `inverted` (a row whose end precedes its start, or equals it
when the end is exclusive), `partial_end` (a row whose end has a non-NULL first field and a NULL later field), and,
only when `contiguous`, `gap` (a row whose start is after the previous row's end). Starts and ends SHALL be compared
as points. A row counted as `partial_end` SHALL be counted under no other kind. A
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

#### Scenario: Rows sharing a date do not overlap

- **WHEN** an ordinary range key on `[date, seq]` holds for one key `[(2026-03-01, 1), (2026-03-01, 2))`,
  `[(2026-03-01, 2), (2026-03-05, 1))` and `[(2026-03-05, 1), NULL)`
- **THEN** the range key produces no finding

#### Scenario: Overlap decided by the second field

- **WHEN** the same range key holds `[(2026-03-01, 1), (2026-03-01, 5))` and `[(2026-03-01, 3), (2026-03-05, 1))`
- **THEN** an `overlap` finding counts both rows

#### Scenario: Duplicate start on a point

- **WHEN** two rows of one key both start at `(2026-03-01, 2)`
- **THEN** a `duplicate_start` finding is reported; two rows starting at `(2026-03-01, 1)` and `(2026-03-01, 2)`
  produce none

#### Scenario: Inverted by the second field

- **WHEN** a row's range is `[(2026-03-01, 4), (2026-03-01, 2))`
- **THEN** an `inverted` finding is reported

#### Scenario: Gap on a contiguous point key

- **WHEN** the range key is `contiguous` and holds `[(2026-03-01, 1), (2026-03-01, 2))` and
  `[(2026-03-01, 3), NULL)`
- **THEN** a `gap` finding is reported

#### Scenario: A partly NULL end

- **WHEN** a row's end is `(2026-03-05, NULL)`
- **THEN** a `partial_end` finding is reported for it and no other kind counts it; a row whose end is
  `(NULL, 3)` is open and produces no finding

### Requirement: A query-backed dataset is read with its range keys

A query-backed dataset SHALL be read with the range keys it declares, as declared: an entry states the same about its
rows as an entry of a table-backed dataset does, and is not proven. Its `key`, `start` and `end` SHALL name columns
the dataset's backing query defines or fields the dataset declares. A hop into a query-backed dataset SHALL be an
interval hop under the rule for any dataset (`An interval hop is provably to-one`): provably to-one, and trusted when
the range key is an as-of key or the relationship is marked `trusted`.

Saving a query-backed dataset SHALL refuse a range key naming a column that is neither, whether or not the stored
dataset lists its output columns. A query reading a query-backed dataset stored with such a range key SHALL be
refused with the same typed error.

#### Scenario: An interval hop into a query-backed dataset is to-one

- **WHEN** `tier_qb` is backed by a query over `tier_history` showing `customer_id`, `tier`, `valid_from` and
  `valid_to`, declares `range_keys: [{key: [customer_id], start: valid_from, end: valid_to}]`, `orders.tier_at_sale`
  joins it on `customer_id` with the interval condition on `order_date`, and a query groups `sum(orders.amount)` by
  `orders.tier_at_sale.tier`
- **THEN** each order is counted once, under the version valid at its order date, with the values the same hop into
  `tier_history` returns, and the hop is judged to-one

#### Scenario: A range key naming a column the backing query lacks

- **WHEN** a query-backed dataset over `tier_history` is saved with `range_keys: [{key: [nope], start: valid_from,
  end: valid_to}]`, through the engine or straight into storage
- **THEN** the save is refused with a typed error naming the range key and `nope`

#### Scenario: A stored range key naming a missing column is refused when read

- **WHEN** a query-backed dataset is stored with a range key naming a column its backing query does not define, and a
  query reads the dataset
- **THEN** the query is refused with the typed error naming the range key and the column

#### Scenario: A range key over a declared field

- **WHEN** a query-backed dataset declares `valid_to` as a field over its output columns and a range key ending at
  `valid_to`
- **THEN** the range key is kept, and reads the declared field
