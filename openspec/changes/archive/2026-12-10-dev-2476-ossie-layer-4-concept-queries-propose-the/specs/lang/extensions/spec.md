## MODIFIED Requirements

### Requirement: Trailing settings set a query's settings
A query — the outermost statement or a CTE body — SHALL take one trailing `WITH (k = v, …)` after its `ORDER BY`,
`LIMIT` and `OFFSET`, whose keys set the native query's fields of the same name: `name`, `main_time_dimension`,
`whole_periods_only`, `distinct_dimension_values`, `to_many_handling`, `time_zone`, `variables`,
`population_inferred` and `ontology`, plus `native_names` (`lang/extensions` › native_names reads a SELECT as a native query). A key
SHALL mean what the native field means. `name` SHALL be accepted only on the outermost statement; a CTE's name is its
stage's name. `ontology` SHALL be accepted only on a query that also sets `native_names = TRUE`, whose `FROM` relation
is then a concept or an earlier CTE (`ontologies/concept-queries`). An unknown key, a repeated key, `name` in a CTE,
`ontology` without `native_names = TRUE`, or a value of the wrong type SHALL fail with a typed
error naming the key, before any database is read. `variables` given here SHALL be overridden by the `variables`
argument of the run, as a native query's are.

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
- **WHEN** `SELECT Carrier.name, count(Flight.*) AS n FROM Carrier GROUP BY 1 WITH (ontology = 'Flights', native_names = TRUE)` is converted, and the same statement without `native_names` is converted
- **THEN** the first gives a query whose `ontology` is `Flights` and whose population is `Carrier`, and the second fails with the typed error naming `ontology`
