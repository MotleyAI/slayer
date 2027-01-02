# sql/conditioned-joins Specification

## Purpose
Defines the SQL a conditioned hop is lowered to: the join condition, the bound an open-ended range is compared with,
the native as-of join and when it applies, and the databases on which a conditioned hop is limited.

## Requirements

### Requirement: A conditioned hop joins on its pairs and its condition

A conditioned hop SHALL be emitted as one join of the relationship's join type whose `ON` is the conjunction of its
key equalities and its condition, built as a syntax tree, on every Tier 1 database. A hop with a condition and no
pairs SHALL join on the condition alone. An `as_of()` in the condition SHALL be emitted as the carried instant's
expression over the alias of the join that bound it.

#### Scenario: Equality and range in one ON

- **WHEN** a query reads `orders.tier_at_sale.tier` on DuckDB
- **THEN** the statement joins `tier_history` once, `LEFT`, with `ON` holding `customer_id` equality and both range
  comparisons

#### Scenario: A carried instant reads the first hop's source

- **WHEN** a query reads `orders.plan_at_sale.plan.name`
- **THEN** the join of `plans` compares `orders.order_date` with `plans`' range fields

#### Scenario: Every Tier 1 database returns the same rows

- **WHEN** the tier-at-sale and tier-now queries of `models/range-keys` run live on each Tier 1 database
- **THEN** each returns the same groups and sums

### Requirement: An open end is compared with the type's greatest value

For an interval hop whose tests read one start field and one end field, dates or timestamps, where the condition's
portable form is the one emitted, the upper test SHALL be emitted as a
comparison of the instant with `COALESCE(end, <greatest value>)`, the greatest value being the greatest the database's
type holds (its infinity where the type has one; on Snowflake, whose timestamps have no greatest value, the last
instant of its greatest date), with no `OR`. An instant equal to that greatest value SHALL
therefore match no open-ended row with an exclusive end. A hop testing one value against the first fields of a range
key of several fields SHALL be emitted the same way. A range key of any other type SHALL keep the test as
written, a test reading several fields of each bound SHALL be emitted as written, joined by `AND` with an
`IS NOT NULL` test of each of the instant's values after the first, and a dialect entry SHALL be emitted
as written. A condition whose upper test omits the `end is null or` guard SHALL be emitted as written, so its
open-ended rows match nothing.

#### Scenario: The emitted bound

- **WHEN** the tier-at-sale query is generated for DuckDB and for SQL Server
- **THEN** each statement's `ON` compares `order_date` with `COALESCE(valid_to, <that database's greatest date>)` and
  holds no `OR`

#### Scenario: The boundary instant

- **WHEN** an order is dated at the database's greatest date and its customer's last version is open-ended
- **THEN** on every Tier 1 database the order joins no version

#### Scenario: A dialect entry is not rewritten

- **WHEN** `tier_at_sale` holds the interval test as portable `sql` and as a `POSTGRES` entry, and is generated for
  Postgres and for DuckDB
- **THEN** the Postgres `ON` holds the entry as written, and the DuckDB `ON` the `COALESCE` form

#### Scenario: A numeric band keeps its test

- **WHEN** a band lookup's range key is over integers and its condition is `sal >= g.losal and (g.hisal is null or sal <= g.hisal)`
- **THEN** the `ON` holds the test as written

#### Scenario: A test on date and sequence keeps its test

- **WHEN** the step query of `models/range-keys` (the hop `cur` on the instant `(day, seq)`) is generated for a
  database with no native as-of join
- **THEN** the `ON` holds the lower and the upper test as written and `seq IS NOT NULL`, and no `COALESCE`

#### Scenario: A date against a date-and-sequence range key

- **WHEN** `periods.level_at` tests `last_day` against the first fields of `levels`' range key on `[date, seq]`
- **THEN** the `ON` compares `last_day` with `COALESCE(next_date, <greatest date>)` and holds no `OR`

#### Scenario: An unguarded test on date and sequence

- **WHEN** the upper test of `cur` omits `cur.next_date is null or`
- **THEN** the `ON` holds the test as written, and a step after an account line's last change joins no row

### Requirement: A pure as-of hop uses the native as-of join

On DuckDB, MotherDuck, ClickHouse and Snowflake, an interval hop whose tests read one start field SHALL be emitted as
the database's native as-of join
when the range key is an as-of key of one start field, the hop's equality pairs are exactly the range key's key
fields, the condition's portable form is the one emitted and its
conjuncts are exactly the two interval tests, the instant is not
a constant, and, on ClickHouse, the hop has at least one equality pair. On DuckDB and MotherDuck, an interval hop
whose instant has several values SHALL be emitted as the native as-of join under the same conditions when its instant
has as many values as the as-of key's bounds have fields, each start field after the first is declared not NULL
(`not_null`, or listed in `enforced_not_null`), and the hop has at least one equality pair. Every other hop,
and every other database, SHALL use the join of the first requirement over the windowed end. Both forms SHALL return
the same rows, except that of two rows with one key and one start either form may pick either.

#### Scenario: Native on DuckDB

- **WHEN** `orders` joins the as-of key of `tier_changes` at `order_date`, on DuckDB
- **THEN** the statement holds an `ASOF` join on `customer_id` equality and `order_date >= changed_at`, and no `LEAD`
  for that hop

#### Scenario: Native on Snowflake

- **WHEN** the same query is generated for Snowflake
- **THEN** the statement holds `ASOF JOIN … MATCH_CONDITION (… >= …) ON …`

#### Scenario: A constant instant takes the generic form

- **WHEN** the hop's instant is `current_date()`
- **THEN** on each of the four databases the statement joins on the windowed end and holds no `ASOF`

#### Scenario: An extra conjunct takes the generic form

- **WHEN** the condition adds `and t.tier <> 'gold'`
- **THEN** the statement holds no `ASOF`, and an order whose valid version is gold joins no version

#### Scenario: A pair beyond the key takes the generic form

- **WHEN** a hop onto an as-of key also pairs a field that is not one of the key's fields, on DuckDB
- **THEN** the statement holds no `ASOF`, and a row whose version was superseded by a version with another value of
  that field joins no version

#### Scenario: Parity

- **WHEN** the as-of query runs live on DuckDB, ClickHouse and Snowflake in both forms, over data with a key that has
  no versions, an order before the first version, an order exactly at a change, a NULL instant and a NULL start
- **THEN** both forms return the same rows

#### Scenario: Date and sequence, native on DuckDB

- **WHEN** the step query of `models/range-keys` is generated for DuckDB, `levels`' range key on `[date, seq]` being
  an as-of key and `levels.seq` declaring `not_null`
- **THEN** the statement holds an `ASOF` join for `cur`, and no `LEAD` for that hop

#### Scenario: Date and sequence on Snowflake and ClickHouse

- **WHEN** the same query is generated for Snowflake and for ClickHouse
- **THEN** each statement joins on the windowed end and holds no `ASOF`

#### Scenario: A shorter instant takes the generic form

- **WHEN** `periods.level_at` tests `last_day` against the first fields of the as-of key on `[date, seq]`, on DuckDB
- **THEN** the statement holds no `ASOF`

#### Scenario: Parity on date and sequence

- **WHEN** the step query runs on DuckDB in both forms, over data with a key that has no rows, a step before the
  first row, a step exactly at a row's start, a step between two rows of one date, a step with a NULL `day`, a step
  with a NULL `seq` and a row with a NULL `date`
- **THEN** both forms return the same rows

#### Scenario: A nullable later start field takes the generic form

- **WHEN** `levels.seq` declares no `not_null`, on DuckDB, and one key holds the starts `(2026-03-01, 1)` and
  `(2026-03-01, NULL)`
- **THEN** the statement holds no `ASOF`, and the step `(2026-03-01, 2)` joins no row

### Requirement: Limits are documented and refused before the query runs

Where a database, or a server version of it, cannot run a conditioned hop, the query SHALL fail before it runs with a
typed error naming the feature and the database, and `docs/database-support.md` SHALL list the limit. ClickHouse SHALL
have a documented least server version for conditioned hops.

#### Scenario: An old ClickHouse server

- **WHEN** a conditioned hop is queried on a ClickHouse server below the documented version
- **THEN** the query fails before it runs, with a typed error naming the feature and the version it needs
