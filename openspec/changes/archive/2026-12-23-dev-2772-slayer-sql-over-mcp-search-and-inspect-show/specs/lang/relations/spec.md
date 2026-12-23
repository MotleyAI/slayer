## MODIFIED Requirements

### Requirement: A relation is a dataset named through its semantic model
In `FROM`, a relation name SHALL be `<model>.<dataset>`, `<datasource>.<dataset>` or the bare `<dataset>`, each part
an identifier or a double-quoted identifier. `<model>` SHALL be the name of the semantic model holding the dataset, the
datasource model included, and SHALL never be read as a relationship path. The datasource model, named as the
datasource, SHALL hold every dataset of the datasource that no semantic model declares; where a semantic model has
that name, those datasets SHALL be named through it beside the datasets it declares, and its model-scoped metrics
SHALL apply to them as to its own. `<datasource>` SHALL name every dataset of that datasource, the built-in time spine
included, as the ids `search` and `inspect` show do; it SHALL qualify the relation's columns as written
(`query.emp.sum_sal` over `FROM query.emp`), and a dataset read through it SHALL be the same relation, with the same
model-scoped metrics, as through its model. Where a semantic model has the name a datasource has, the model SHALL be
read first: a dataset the model holds SHALL be read through the model, and only a dataset it does not hold SHALL be
read through the datasource; a datasource name covering datasets of several datasources SHALL be narrowed as a
native query's `population` is. The datasource names SHALL NOT be listed as schemas by any discovery surface
(`facade/discovery`). A bare name SHALL resolve as a native query's `population` does. A name matching no dataset, a
`<model>` or `<datasource>` that does not hold the dataset, and a bare name matching datasets of several models with
no rule choosing one SHALL each fail with a typed error naming the name and the candidates. A semantic model's own
name SHALL NOT be a relation. A CTE name SHALL shadow a dataset of the same bare name for the rest of the statement.
These names SHALL resolve alike through every SQL door: MCP, REST, the CLI, the Python client, the Postgres wire and
Flight SQL.

#### Scenario: Two-part and bare names
- **WHEN** `SELECT AGG(emp_count) AS n FROM scott_model.emp` and `SELECT AGG(emp_count) AS n FROM emp` run on the scott model
- **THEN** both return the one row `n = 14`

#### Scenario: Quoted parts
- **WHEN** `SELECT AGG(emp_count) AS n FROM "scott_model"."emp"` runs
- **THEN** it returns `n = 14`

#### Scenario: Unknown relation and wrong model
- **WHEN** `SELECT 1 AS x FROM scott_model.nosuch` and `SELECT 1 AS x FROM other_model.emp` run
- **THEN** each fails with the typed error naming the name; the first lists the model's datasets

#### Scenario: A semantic model is not a relation
- **WHEN** `SELECT AGG(sum_sal) AS sum_sal FROM scott_model` runs
- **THEN** it fails with the typed error naming `scott_model`, before any database is read

#### Scenario: A CTE shadows a dataset
- **WHEN** `WITH emp AS (SELECT deptno FROM scott_model.dept) SELECT deptno FROM emp` runs
- **THEN** it returns the four department numbers, read from the CTE

#### Scenario: A standalone dataset beside a model named like its datasource
- **WHEN** datasource `sales` holds a semantic model `sales` declaring `orders`, a dataset `returns` is then saved with no semantic model, and `SELECT COUNT(*) AS n FROM sales.returns`, `SELECT COUNT(*) AS n FROM returns` and `SELECT COUNT(*) AS n FROM sales.orders` run
- **THEN** each returns its dataset's count; `returns` is a member of `sales` (its datasource model), so a model-scoped metric of `sales` applies to it as to `orders`

#### Scenario: The datasource names a model's dataset
- **WHEN** the scott model's datasource is `query` and `SELECT AGG(query.emp.sum_sal) AS s FROM query.emp`, `SELECT AGG(emp_count) AS n FROM "query"."emp"` and `DESCRIBE query.emp` run through MCP, REST, the CLI, the Python client, the Postgres wire and Flight SQL
- **THEN** on every door the first returns `s = 29025`, the second `n = 14`, and the third the fields, measures and relationships `DESCRIBE scott_model.emp` lists

#### Scenario: The time spine through its datasource
- **WHEN** `SELECT date_trunc('year', timestamp) AS y FROM query.time_spine WHERE timestamp >= DATE '1981-01-01' AND timestamp < DATE '1983-01-01' GROUP BY 1 ORDER BY 1` runs
- **THEN** it returns the years 1981 and 1982, as the same statement over `time_spine` does

#### Scenario: A model named like another datasource
- **WHEN** datasource `query` holds the scott datasets, datasource `other` holds a semantic model named `query` declaring a dataset `orders`, and `SELECT AGG(emp_count) AS n FROM query.emp` and `SELECT COUNT(*) AS n FROM query.orders` run, each with no `data_source` and with `data_source="query"`
- **THEN** with no `data_source` the first returns `n = 14` through datasource `query` and the second counts `other`'s `orders` through the model; with `data_source="query"` the first returns `n = 14` and the second fails with the typed error naming `query.orders`

#### Scenario: Datasource names are not listed
- **WHEN** a Postgres-wire client reads `information_schema.schemata` and a Flight SQL client lists the schemas of the scott store
- **THEN** each lists `scott_model` and neither lists `query`
