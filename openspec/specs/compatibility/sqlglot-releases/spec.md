# compatibility/sqlglot-releases Specification

## Purpose
Which sqlglot releases SLayer supports, and the guarantee that a SLayer version emits the same SQL and reads every
text the same on each of them, proven by CI at both ends of the range.

## Requirements

### Requirement: SLayer supports every sqlglot release from 30.20
The package SHALL depend on `sqlglot[c]` from 30.20 with no upper bound, and SHALL install and pass its unit suite
with every final, non-yanked `sqlglot[c]` release from 30.20 to the newest that publishes wheels for a supported
Python.

#### Scenario: A fresh install resolves the newest sqlglot
- **WHEN** `pip install motley-slayer[all]` runs in a clean environment
- **THEN** it resolves the newest `sqlglot[c]` release, and SLayer's unit suite passes with it

#### Scenario: The floor installs
- **WHEN** SLayer is installed with `sqlglot[c]==30.20.0`
- **THEN** it installs, and SLayer's unit suite passes with it

### Requirement: Emitted SQL does not depend on the sqlglot release
For a given query and datasource, the SQL SLayer emits SHALL be byte-identical on every sqlglot release the range
allows. Where sqlglot renders a construct differently inside the range, SLayer SHALL emit one form on every release,
and that form SHALL return the construct's specified result on its database.

#### Scenario: A BigQuery running total keeps its null placement
- **WHEN** a running total ordered ascending by a column holding NULLs runs on BigQuery, on 30.20 and on the newest release
- **THEN** both releases emit the same SQL, NULLs sort last, and the running totals are equal

#### Scenario: A MySQL hour difference renders the same
- **WHEN** an hour difference between two timestamps is queried on MySQL, on 30.20 and on the newest release
- **THEN** both releases emit the same SQL and the database returns the whole number of hours between the truncated timestamps

#### Scenario: ClickHouse percentile_approx stays approximate
- **WHEN** `percentile_approx` runs on ClickHouse, on 30.20 and on the newest release
- **THEN** both releases emit ClickHouse's own approximate quantile function

#### Scenario: A Trino timestamp literal renders the same
- **WHEN** a typed timestamp literal with fractional seconds is rendered for Trino, on 30.20 and on the newest release
- **THEN** both releases emit the same SQL, and Trino returns the fractional seconds

#### Scenario: The unit suite renders the same statements
- **WHEN** every statement the unit suite renders is captured on 30.20 and on the newest release
- **THEN** each statement is byte-identical across the two

### Requirement: Parsed text reads the same on every sqlglot release
Every text SLayer parses — a field or filter expression, a statement the SQL client receives, a statement a wire
protocol receives — SHALL mean the same on every sqlglot release the range allows.

#### Scenario: A list comprehension's variable is not a field
- **WHEN** a field `LEN([e FOR e IN tags IF e IS NOT NULL])` is queried on DuckDB, on 30.20 and on the newest release
- **THEN** `e` is read as the comprehension's variable, never as a field of the dataset, and the query returns each row's count of non-NULL tags

#### Scenario: TABLE t is refused on every release
- **WHEN** the SQL client receives the Postgres text `TABLE t`, on 30.20 and on the newest release
- **THEN** it refuses the text with a write-statement refusal naming `TABLE`, and sends nothing

#### Scenario: A signed SET value is captured
- **WHEN** the Postgres wire protocol receives `SET x = +5`, on 30.20 and on the newest release
- **THEN** the session setting `x` is captured with the value `5`

### Requirement: CI proves the range
CI SHALL run the full unit suite at the `pyproject.toml` floor and at the newest `sqlglot[c]` release, on
the lowest and the highest supported Python, on every pull request that changes dependencies and every night, and SHALL offer a by-hand run on
one named release or on every release in range.

#### Scenario: The floor leg reads the declared floor
- **WHEN** the latest-deps workflow runs
- **THEN** one leg on each of the lowest and the highest supported Python installs `sqlglot[c]` at the floor `pyproject.toml` declares and runs the full unit suite

#### Scenario: The nightly run tests the newest release
- **WHEN** the latest-deps workflow runs on its schedule
- **THEN** it resolves the newest `sqlglot[c]` release on PyPI and runs the full unit suite with it

#### Scenario: A by-hand run covers every release
- **WHEN** the latest-deps workflow is dispatched with `sqlglot` set to `all`
- **THEN** it runs the full unit suite, on the lowest and the highest supported Python, with each final, non-yanked `sqlglot[c]` release from the floor to the newest that publishes wheels for that Python, and fails if any of them fails
