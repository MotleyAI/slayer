## Why

A filter that restricts rows across a to-many relationship, and can hold on a row with no related row, is emitted as
a correlated `EXISTS` whose subquery joins a derived table carrying the outer row's keys. Presto, Trino, ClickHouse,
Spark 3.5, Snowflake and Redshift reject that statement, and Oracle answers it wrongly (the rows with no related row
are dropped). A dataset filter across a to-many hop always takes this shape; a query filter takes it whenever it can
hold on a null-extended row. The shape is built twice and patched per dialect by three unrelated flags, and a dialect
that declares nothing gets the shape most engines reject.

## What Changes

- A new semi-join form, the **keyed join**: the restriction is computed as a relation over a second read of the
  restricted rows' source, and joined back on the source columns it reads, null-safely. It has no correlated
  subquery and runs on every engine.
- Each dialect declares one fact — where a correlated subquery may read the outer row — which selects the form:
  - nowhere (ClickHouse): the keyed join for every to-many restriction;
  - a subquery's `WHERE` only (the default; Trino, Presto, Spark, Snowflake, Redshift, BigQuery): the flat `EXISTS` where it is
    valid today, the keyed join otherwise;
  - a join's `ON` (MariaDB, Oracle): the flat `EXISTS`, else MariaDB's present form;
  - a derived table (Postgres, MySQL, SQL Server, SQLite, DuckDB, MotherDuck): unchanged SQL.
- Dataset filters and query-filter semi-joins are emitted by one builder.
- **BREAKING** (ClickHouse): the correlated-subquery gate is removed. A filter across a to-many relationship no
  longer needs server 25.4, `allow_experimental_correlated_subqueries`, or a user who may set it; SLayer sends no
  such setting and refuses no query for it. `ServerProfile.correlated_subqueries` stays accepted and is ignored.
- Oracle returns the right rows for a filter that holds on a null-extended related row.
- A filter pushed inside an expanded query-backed stage runs on ClickHouse (it bypassed the gate before).

## Capabilities

### New Capabilities

None.

### Modified Capabilities

- `sql/statement-assembly`: a requirement for the semi-join forms and the every-engine result is added; the ClickHouse
  list refusal scenario now states the query runs. MariaDB's null-extended scenario moves into the new requirement.
- `database/client-contract`: the ClickHouse profile-denial scenario now states the query runs whatever the profile
  reports.
- `queries/cross-model-aggregates`: the four ClickHouse gate scenarios of "Producer filter routing" now state the
  pushdown runs on any server and for a read-only user.

A `MODIFIED` requirement cannot drop or rename a published scenario, so this change retitles those scenarios, and
deletes MariaDB's moved one, directly in `openspec/specs/`; their bodies change through the deltas.
- `sql/forced-filters`: "Join rules scope without changing server settings" names the database by the new fact.
- `queries/semantics`: one scenario of "Filters restrict by association or fail loudly" stops naming the semi-join
  correlated.

## Impact

- `pyproject.toml` / `poetry.lock`: sqlglot `>=30.20,<30.21`, the first `sqlglot[c]` that parses consecutive ClickHouse
  `GLOBAL` joins.
- `slayer/sql/generator.py` (both semi-join builders, the seven places a semi-join restricts a body, association
  stamping), `slayer/sql/dialects/` (`base`, `clickhouse`, `mysql`, `oracle`, `trino`, `presto`, `spark`,
  `snowflake`, `redshift`, `bigquery`), `slayer/sql/session_policy.py`, `slayer/engine/query_engine.py`,
  `slayer/database/server_profiles.py`.
- Emitted SQL changes on ClickHouse (every to-many restriction), and for null-extended restrictions on Trino, Presto,
  Spark, Snowflake, Redshift, BigQuery and Oracle. It is unchanged on Postgres, MySQL, SQL Server, SQLite and DuckDB.
- Docs: `docs/database-support.md` (ClickHouse requirements), `docs/configuration/sql-clients.md` (`ServerProfile`).
- Fixes DEV-1993 as a consequence.
