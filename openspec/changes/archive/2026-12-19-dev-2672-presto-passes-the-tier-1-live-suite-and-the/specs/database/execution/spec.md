## ADDED Requirements

### Requirement: Presto applies the statement timeout as a session property
On a `presto` datasource, every query execution and column-type probe SHALL run with the session property `query_max_run_time` set to the caller's statement timeout, sent with the statement itself, on the synchronous and asynchronous paths alike; no `SET SESSION` statement SHALL be sent. After the call, the connection's session properties SHALL be what they were before it, including when the timed statement raised.

#### Scenario: Presto
- **WHEN** a query runs with a 120-second timeout on a `presto` datasource
- **THEN** the query runs with the session property `query_max_run_time` set to 120 seconds, and no `SET SESSION` statement is sent

#### Scenario: Presto timeout is enforced
- **WHEN** a query that runs longer than 2 seconds runs with a 1-second timeout on a `presto` datasource, synchronously and asynchronously
- **THEN** the query fails with Presto's `EXCEEDED_TIME_LIMIT` error

#### Scenario: Presto setting does not outlive its call
- **WHEN** a timed query has run on a pooled Presto connection, once succeeding and once raising, and a later statement runs on the same connection outside the client's timed paths
- **THEN** that statement runs under the server's default `query_max_run_time`

#### Scenario: The Presto type probe is timed
- **WHEN** the column-type probe runs on a `presto` datasource, synchronously and asynchronously
- **THEN** a 60-second `query_max_run_time` is in force for the probe

### Requirement: Presto result cells are their logical values
A result cell the Presto driver returns as text SHALL reach every output path as the logical value its column type names, as on Trino: a `date` as a date; a `timestamp` as a naive timestamp and a `timestamp with time zone` as a zoned one, each at millisecond precision; a `time` as a time of day; an `array` as a list whose elements are decoded by the array's element type, nested arrays included, a `decimal` element as an exact decimal; a `map` or `row` as an object keyed by its keys or field names. A NULL cell, and a NULL element inside a list, SHALL stay NULL. A `json` cell SHALL be the server's JSON text, as on every other database. A cell whose text does not read as its column type SHALL fail the query with a typed error naming the column, never pass through as text.

#### Scenario: Temporal cells are typed
- **WHEN** a query on Presto returns a `date`, a `timestamp`, a `timestamp with time zone` and a `time` column
- **THEN** their cells are a date, a naive timestamp, a zoned timestamp and a time of day, holding the stored milliseconds

#### Scenario: List cells are lists
- **WHEN** a query on Presto returns an `array(varchar)` cell `["Oslo", "Rome"]`, an `array(decimal(10,2))` cell, an `array(array(bigint))` cell and an `array(bigint)` cell holding a NULL element
- **THEN** they arrive as the lists `['Oslo', 'Rome']`, a list of exact decimals, a list of lists of integers, and a list holding a NULL

#### Scenario: Map and row cells are objects
- **WHEN** a query on Presto returns a `map(varchar, bigint)` cell and a `row(a bigint, b varchar)` cell
- **THEN** they arrive as objects keyed by the map's keys and by the row's field names

#### Scenario: A JSON cell keeps the server's text
- **WHEN** a query on Presto returns a `json` column
- **THEN** each cell is the server's JSON text, as on Trino

#### Scenario: A malformed cell fails the query
- **WHEN** the Presto driver returns a `timestamp` cell whose text does not read as a timestamp
- **THEN** the query fails with a typed error naming the column

### Requirement: A Presto statement returns once the server has its result
A statement on a `presto` datasource SHALL ask the server for its next result at an interval of at most 50 milliseconds while the statement runs, rather than the driver's default of one second, so a statement the server completes at once returns at once.

#### Scenario: A warm statement returns promptly
- **WHEN** `SELECT 1` runs three times on a warm pooled `presto` connection
- **THEN** each run returns in under half a second

#### Scenario: The engine sets the poll interval
- **WHEN** an engine is built for a `presto` datasource, from typed fields and from a `connection_string`
- **THEN** its driver connections poll at an interval of at most 50 milliseconds

### Requirement: Presto ingestion imports comments
Ingesting a `presto` datasource SHALL import each column's comment from the catalog's `information_schema.columns` and each table's comment from the connector's `"<table>$properties"` table. A connector that keeps no such table SHALL give the table no comment, with no warning; any other failure reading it SHALL fail as every metadata read does.

#### Scenario: Comments on a Hive table
- **WHEN** a Presto `hive` catalog holds table `orders` created with the table comment `All orders` and the column comment `Order amount` on `amount`, and the datasource is ingested
- **THEN** the dataset's description is `All orders` and field `amount`'s description is `Order amount`

#### Scenario: A connector without table properties
- **WHEN** a Presto `memory` catalog table is ingested
- **THEN** ingestion succeeds, the dataset has no description, and no warning is reported
