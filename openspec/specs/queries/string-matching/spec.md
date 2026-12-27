# queries/string-matching Specification

## Purpose
Defines how Mode-B compares and pattern-matches strings: which comparisons follow the column's collation, which are guaranteed case-insensitive, and one LIKE pattern language on every Tier-1 dialect.

## Requirements

### Requirement: Comparisons follow the column's collation

`=`, `<>`, `<`, `<=`, `>`, `>=`, `IN` and `LIKE` over TEXT SHALL follow the database's collation for the operands, except on SQLite, where Mode-B `LIKE` SHALL be case-sensitive whatever the column's declared collation. `ILIKE` and the regex `'i'` flag SHALL be the case-insensitive forms on every dialect. Mode-A SQL (`DatasetField.sql`, model `filters`) SHALL keep the database's own meaning.

#### Scenario: SQLite LIKE is case-sensitive

- **WHEN** a filter is `name LIKE 'ada%'` on SQLite over rows holding `'ada'` and `'Ada'`
- **THEN** it keeps `'ada'` only

#### Scenario: ILIKE is case-insensitive everywhere

- **WHEN** a filter is `name ILIKE 'ADA%'` over rows holding `'ada'` and `'Ada'`
- **THEN** it keeps both, on every Tier-1 dialect

#### Scenario: Mode-A LIKE on SQLite unchanged

- **WHEN** a model column has `sql` `name LIKE 'ada%'` on SQLite and a row holds `'Ada'`
- **THEN** the column is true for that row, as SQLite's own `LIKE` is

### Requirement: One LIKE pattern language

In Mode-B `LIKE` and `ILIKE` patterns, `%` SHALL match any sequence of characters (newlines included) and `_` exactly one character; a backslash SHALL make the following `%`, `_` or `\` literal and SHALL be literal before any other character; every other character, `[` included, SHALL be literal — on every Tier-1 dialect, for literal, variable and column-valued patterns.

#### Scenario: Escaped wildcard

- **WHEN** a filter is `code LIKE 'a\_%'` over rows holding `'a_1'` and `'ab1'`
- **THEN** it keeps `'a_1'` only, on every Tier-1 dialect

#### Scenario: Bracket is literal

- **WHEN** a filter is `code LIKE '[ab]%'` over rows holding `'[ab]1'` and `'a1'`
- **THEN** it keeps `'[ab]1'` only, on SQL Server as everywhere

#### Scenario: Lone backslash is literal

- **WHEN** a filter is `path LIKE 'c:\x%'` over a row holding `'c:\x1'`
- **THEN** it keeps the row on every Tier-1 dialect

#### Scenario: Column-valued pattern

- **WHEN** a filter is `name LIKE prefix || '%'` over a row where `prefix` is `'a_'` and `name` is `'a_b'`, and over a row where `name` is `'axb'`
- **THEN** both rows match, `_` in the column value being a wildcard

#### Scenario: GLOB metacharacters on SQLite

- **WHEN** a filter is `code LIKE 'a*?%'` on SQLite over rows holding `'a*?1'` and `'abc1'`
- **THEN** it keeps `'a*?1'` only

### Requirement: A comparison with a value the field does not hold is announced

When a comparison the query writes — in its metrics, filters or order keys, in any emitted stage, or in the SLayer SQL
statement it was converted from — tests a text value that is absent from the field's complete sample list, the
response SHALL carry one `absent_value` warning per field and value, and the query SHALL run exactly as without it.

- The comparisons are `=`, `!=`/`<>`, `IN`, `NOT IN`, and list membership: `contains`, `contains_any`,
  `contains_all`, `x in list`, `x = ANY(list)`, `list.value = x`, and their negations. Each compares a text literal,
  written or bound from a variable, with a plain row-level reference to a TEXT field or to the elements of a list of
  TEXT. Aggregates, transforms, post-aggregate values and stage outputs SHALL never be checked, nor SHALL the
  dataset's stored definitions (its filters, derived fields and saved metrics).
- A field's sample list is complete when its distinct-value count is known and equals the number of stored values; a
  list field's samples are its elements'. A field with no samples, or an incomplete list, SHALL never warn.
- A value is absent unless the database's default text equality matches it to a sample: exact on every Tier-1
  database except MySQL, MariaDB and SQL Server, where a value matching a sample once case, accents and trailing
  spaces are ignored SHALL NOT be absent.
- The warning SHALL name the field by its qualified reference, the value, and where the comparison was written: the
  query part for a query object, the statement part as written for a SLayer SQL statement. It SHALL suggest, when
  one exists, the sample matching the value once case, accents and trailing spaces are ignored, else the closest
  sample. A negated comparison's message SHALL say it excludes nothing.
- The warning SHALL appear on dry runs, explains, cache hits and data runs alike, and SHALL be raised as a Python
  warning too.

#### Scenario: Wrong case in a query object

- **WHEN** `orders.status` has the complete samples `completed`, `refunded`, `cancelled` on DuckDB, and a query
  filters `orders.status = 'Completed'`
- **THEN** it returns 0 with one `absent_value` warning naming `orders.status`, `Completed`, the filter, and the
  suggestion `completed`

#### Scenario: Wrong case in SLayer SQL

- **WHEN** the same field is read by `SELECT COUNT(*) FROM orders WHERE status = 'Completed'`
- **THEN** the response carries the same warning, placed at the statement's `status = 'Completed'` as written

#### Scenario: A value missing outright

- **WHEN** a query filters `orders.status = 'returned'`
- **THEN** it carries an `absent_value` warning for `returned`

#### Scenario: An exact match is quiet

- **WHEN** a query filters `orders.status = 'completed'`
- **THEN** it carries no `absent_value` warning

#### Scenario: One missing value in an IN list

- **WHEN** a query filters `orders.status IN ('completed', 'Refunded')`
- **THEN** it carries exactly one `absent_value` warning, for `Refunded`, suggesting `refunded`

#### Scenario: A negated comparison

- **WHEN** a query filters `orders.status != 'Completed'`, or `orders.status NOT IN ('Completed')`
- **THEN** it carries an `absent_value` warning whose message says the condition excludes nothing

#### Scenario: A comparison inside a metric

- **WHEN** a query's metric counts `orders.*` filtered on `orders.status = 'Completed'`
- **THEN** it carries an `absent_value` warning for `Completed`

#### Scenario: List membership

- **WHEN** `orders.item_skus` has the complete element samples `JAF-001`, `JAF-002`, and a query filters
  `contains(orders.item_skus, 'jaf-001')`
- **THEN** it carries an `absent_value` warning for `jaf-001`, suggesting `JAF-001`

#### Scenario: An incomplete list is quiet

- **WHEN** a field's samples stop at the cap, so its distinct-value count is unknown, and a query filters on a value
  absent from them
- **THEN** the query carries no `absent_value` warning

#### Scenario: No samples are quiet

- **WHEN** a field was never sampled and a query filters on any value of it
- **THEN** the query carries no `absent_value` warning

#### Scenario: A case-insensitive database skips a case-only mismatch

- **WHEN** the same samples live on MySQL and a query filters `orders.status = 'Completed'`, and another filters
  `orders.status = 'returned'`
- **THEN** the first carries no `absent_value` warning, and the second carries one

#### Scenario: An aggregate is never checked

- **WHEN** a query filters `first(orders.status) = 'Completed'`
- **THEN** it carries no `absent_value` warning

#### Scenario: A boolean field is never checked

- **WHEN** a query filters a BOOLEAN field against a text literal
- **THEN** it carries no `absent_value` warning

#### Scenario: A dry run announces it

- **WHEN** a query filtering `orders.status = 'Completed'` runs with `dry_run`
- **THEN** its response carries the `absent_value` warning
