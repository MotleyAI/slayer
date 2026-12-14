## MODIFIED Requirements

### Requirement: A relation is a dataset named through its semantic model
In `FROM`, a relation name SHALL be `<model>.<dataset>` or the bare `<dataset>`, each part an identifier or a
double-quoted identifier. `<model>` SHALL be the name of the semantic model holding the dataset, the
datasource model included, and SHALL never be read as a relationship path. The datasource model, named as the
datasource, SHALL hold every dataset of the datasource that no semantic model declares; where a semantic model has
that name, those datasets SHALL be named through it beside the datasets it declares, and its model-scoped metrics
SHALL NOT apply to them. A bare name SHALL resolve as a
native query's `population` does. A name matching no dataset, a `<model>` that does not hold the dataset, and
a bare name matching datasets of several models with no rule choosing one SHALL each fail with a typed error
naming the name and the candidates. A semantic model's own name SHALL NOT be a relation. A CTE name SHALL shadow a
dataset of the same bare name for the rest of the statement.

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
- **WHEN** datasource `sales` holds a semantic model `sales` declaring `orders`, and a dataset `returns` no model declares, and `SELECT COUNT(*) AS n FROM sales.returns`, `SELECT COUNT(*) AS n FROM returns` and `SELECT COUNT(*) AS n FROM sales.orders` run
- **THEN** each returns its dataset's count, and a model-scoped metric of `sales` is no column of `returns`
