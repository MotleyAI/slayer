## MODIFIED Requirements

### Requirement: Trailing settings set a query's settings
A query — the outermost statement or a CTE body — SHALL take one trailing `WITH (k = v, …)` after its `ORDER BY`,
`LIMIT` and `OFFSET`, whose keys set the native query's fields of the same name: `name`, `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`,
`population_inferred` and `ontology`. A key
SHALL mean what the native field means. `name` SHALL be accepted only on the outermost statement; a CTE's name is its
stage's name. `ontology` SHALL name the catalog the query reads: its `FROM` relation, when it has one, and the head
of each of its names are then a concept of that ontology or an earlier CTE (`ontologies/concept-queries`); it SHALL
change no rule by which the statement is read. An unknown key, a repeated key, `name` in a CTE, or a value of the
wrong type SHALL fail with a typed
error naming the key, before any database is read. `variables` given here SHALL be overridden by the `variables`
argument of the run, as a native query's are.

The key `native_names` is deprecated and SHALL be removed in 3.0. Until then it SHALL be accepted with a boolean
value and SHALL change nothing: the statement SHALL be read, and SHALL return, exactly as without it. A query
carrying it SHALL get one deprecation warning naming the key and 3.0, and naming, for each of these the query holds,
the spelling to write: a placeholder inside a string literal (the placeholder unquoted, concatenated where the
string holds more); a plain aggregate whose argument reads a path (`AGG(<aggregate>)`); a bare name that a column of
`FROM` and a select alias or model-scoped metric both have (the column is read). The warning SHALL be written in
the statement's terms.

#### Scenario: Settings convert to their fields
- **WHEN** `SELECT AGG(emp.emp_count) AS n FROM scott_model.emp WITH (name = 'headcount', time_zone = 'UTC', whole_periods_only = TRUE, to_many_handling = 'error', variables = (d = 10))` is converted
- **THEN** the query's `name` is `headcount`, `time_zone` is `UTC`, `whole_periods_only` is true, `to_many_handling` is `error` and `variables` is `{"d": 10}`

#### Scenario: A setting applies as its native field does
- **WHEN** `SELECT AGG(emp.emp_count) AS n FROM scott_model.emp WHERE emp.deptno = {d} WITH (variables = (d = 10))` runs, and runs again with the argument `variables={"d": 20}`
- **THEN** the first returns `n = 3` and the second `n = 5`

#### Scenario: Refused settings
- **WHEN** statements carry `WITH (nosuch = 1)`, `WITH (time_zone = 'UTC', time_zone = 'UTC')`, `WITH (whole_periods_only = 'yes')`, and a CTE body carrying `WITH (name = 's')`
- **THEN** each fails with the typed error naming the key

#### Scenario: The ontology setting
- **WHEN** `SELECT Carrier.name, AGG(count(Flight.*)) AS n FROM Carrier GROUP BY 1 WITH (ontology = 'Flights')` and `SELECT Carrier.name, AGG(count(Flight.*)) AS n GROUP BY 1 WITH (ontology = 'Flights')` are converted and run
- **THEN** each gives a query whose `ontology` is `Flights`, the first with the population `Carrier` and the second with none, and each returns the rows of that JSON query

#### Scenario: A concept and a dataset in one statement
- **WHEN** a CTE carrying `WITH (ontology = 'Flights')` selects `Route.id AS route` and `avg(Flight.departure_delay) AS d`, and the outer query, with no setting, selects `max(per_route.d)` from it
- **THEN** it returns the largest per-route average, as the JSON stage list does

#### Scenario: The deprecated key
- **WHEN** `SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 HAVING total > 9000 ORDER BY 1` runs with and without `WITH (native_names = TRUE)`, and with `WITH (native_names = 'yes')`
- **THEN** the first two return `(20, 10875.00)`, `(30, 9400.00)`, the run with the key adding one deprecation warning naming `native_names` and 3.0; the third fails with the typed error naming the key

#### Scenario: The warning names what the key used to change
- **WHEN** `SELECT COUNT(*) AS n FROM orders WHERE status = '{s}' WITH (variables = (s = 'paid'), native_names = TRUE)` and `SELECT sum(customers.id * 1) AS s FROM orders WITH (native_names = TRUE)` run
- **THEN** the first warning names `'{s}'` and the spelling `{s}`, and the second names `sum(customers.id * 1)` and the spelling `AGG(sum(customers.id * 1))`; neither holds a query-object term

## REMOVED Requirements

### Requirement: native_names reads a SELECT as a native query
**Reason**: A setting gave a statement a second reading. Every meaning it carried now has a spelling in the one
reading: a name `FROM` does not capture is read as a JSON query reads it (`lang/relations`), `AGG(<aggregate>)` is
the aggregation counted once (`lang/measures`), and `{name}` is a parameter (`lang/statements`).
**Migration**: Remove `native_names = TRUE`. Where the statement holds a placeholder inside a string literal, write
the placeholder unquoted (`'{s}'` as `{s}`, `'%{q}%'` as `'%' || {q} || '%'`). Where a plain aggregate reads a path
(`sum(customers.credit)`), write `AGG(sum(customers.credit))`. A CTE's columns are still read by the names a JSON
stage gives them. The key is accepted without effect, with a warning, until 3.0.
