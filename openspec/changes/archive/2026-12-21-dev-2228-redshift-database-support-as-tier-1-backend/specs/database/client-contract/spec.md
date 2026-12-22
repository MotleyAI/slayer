## MODIFIED Requirements

### Requirement: Schemas cross the client contract as locations

A client SHALL provide `list_schema_locations()`, returning every visible schema as a location — its name and, where the database names schemas within catalogs, its catalog — and `list_schema_objects(location)`, returning the tables, views and materialized views of the schema at `location` (`None`: the connection default). Each part of a location SHALL be exactly one name: a dot in it is part of the name. The default client SHALL serve both for every Tier 1 database on which a schema name may hold a dot (DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake, Redshift), and its column, key, comment and existence reads SHALL read such a schema as one name. `DelegatingSqlClient` SHALL forward both, and the client conformance check SHALL exercise both.

#### Scenario: A dotted schema is listed as one location
- **WHEN** a DuckDB database holds schema `"sales.v1"` and the default client lists its schema locations
- **THEN** the listing holds a location named `sales.v1` in catalog `memory`, and listing does not fail

#### Scenario: A dotted schema's objects are listed
- **WHEN** schema `"sales.v1"` holds a table `orders` and a view `orders_v`, on any of DuckDB, SQLite, Postgres, MySQL, MariaDB, ClickHouse, SQL Server, Trino, Presto, Snowflake or Redshift
- **THEN** `list_schema_objects` at that schema's location reports the table `orders` as a table and the view `orders_v` as a view

#### Scenario: A dotted schema's table is reflected
- **WHEN** a table in schema `"sales.v1"` has columns, a primary key, a foreign key, a unique key and a comment, on a database that records each of them
- **THEN** the default client reads every one of them for that table, and reports the table as existing

#### Scenario: A delegating client forwards the location methods
- **WHEN** a `DelegatingSqlClient` subclass overrides neither location method nor either string schema method
- **THEN** both are served by the wrapped client

#### Scenario: Conformance exercises the location methods
- **WHEN** the client conformance check runs against the default client
- **THEN** it reports results for listing schema locations and for listing one schema's objects
