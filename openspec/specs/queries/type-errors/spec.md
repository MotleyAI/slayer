# queries/type-errors Specification

## Purpose
Defines the error contract for query type errors: every well-formedness violation the query type checker rejects surfaces as one typed, stably formatted error family that callers can catch as a whole or per rule family.

## Requirements

### Requirement: Query type errors are typed and stably formatted
Every query type error the checker raises SHALL be an instance of a concrete rule-family class under the `QueryTypeError` base (itself a `SlayerError`, and so a `ValueError`); the base itself SHALL never be raised, and constructing it directly SHALL fail. The families are `TimeAxisError` (with `TimeDimensionFieldError` beneath it), `WindowDurationError`, `PartitionKeyError`, `UnsafeRelationshipInputError`, `UnanalyzableDependencyError`, `TransformInputError`, `ComputedDimensionError`, `AssociationError`, `ParameterGrainError`, `ReaggregationError`, `NameCollisionError` (with `DuplicateMetricNameError` beneath it), `DimensionTypeError`, `DatasetFilterError`, `PositionTypingError` and `DistinctDimensionValuesError`. The retired `CanonicalAliasShadowsFieldError` SHALL stay a `NameCollisionError` subclass that nothing raises (`compatibility/removal-tripwire` › One marker for code scheduled for removal). The error's text SHALL be: a first line `<ClassName>: <summary>` naming the defect; then, when the error has a subject (a measure, filter, dimension, order item, transform, time dimension or model filter), a line `  at <subject>`; then, when a remedy exists, a line `  suggestion: <remedy>`. The summary, subject and remedy SHALL also be exposed as the error's `summary`, `location` and `suggestion` attributes (`None` when absent).

#### Scenario: A partition key that is not a query dimension
- **WHEN** a query's rank-family transform declares a `partition_by=` column that is neither a query dimension nor a time dimension
- **THEN** the query fails with a `PartitionKeyError` whose first line is `PartitionKeyError: ` followed by its summary, whose `at` line names the transform (`transform '<op>'`), and whose `suggestion:` line names the remedy and the available dimensions

#### Scenario: The whole family is catchable as one type and as ValueError
- **WHEN** any query type error is raised
- **THEN** it is an instance of `QueryTypeError`, `SlayerError` and `ValueError`, and callers that catch `ValueError` keep catching it

#### Scenario: A subject-less error has no at line
- **WHEN** a windowed measure's query has no resolvable time dimension
- **THEN** the query fails with a `TimeAxisError` whose text has no `at` line and whose `location` is `None`

#### Scenario: The base is never raised directly
- **WHEN** code constructs `QueryTypeError` itself rather than a family class
- **THEN** construction fails

### Requirement: The time-axis violation is a type error, not an unimplemented feature
A time-ordered transform (`cumsum`, `lag`, `lead`, `time_shift`, `change`, `change_pct`, `consecutive_periods`) whose operand grain does not contain its time axis — the query's active time bucket, or the finer bucket an inner level adds (`queries/transforms` › The time axis of an inner level) — SHALL fail with a `TimeAxisError`, never a `NotImplementedError`, in every position: dimension, measure, filter, order key, aggregation-source constituent and aggregation parameter, nested inside arithmetic, a scalar call or another transform included. The operand grain SHALL be the union of the operand's inner grains: an aggregate's explicit `partition_by=` (a raw time column naming the active bucket's column counts as that bucket), else the query grain; a windowed aggregate adding the active time bucket; a nested `first` / `last` over an aggregate contributing its own grain, its ranking key dropped (`queries/semantics` › A ranked aggregation's grain drops its ranking key); a nested transform contributing its own operand grain. A `first` / `last` over an aggregate whose defaulted ranking key, the active time bucket, is not in its operand grain SHALL fail with the same `TimeAxisError` in every position (`aggregations/functional-form` › Default ranking key). The error's suggestion SHALL name including the time key in the inner aggregate's `partition_by=`. The REST query endpoint SHALL answer it with HTTP 400 carrying the error text, and the Flight SQL server SHALL report it as an invalid-argument error, not as unimplemented.

#### Scenario: Time axis missing from an aggregated transform's grain
- **WHEN** a measure aggregates a time-ordered transform (such as `cumsum`) over an inner aggregate whose `partition_by=` omits the query's time dimension
- **THEN** the query fails with a `TimeAxisError` that is not a `NotImplementedError`, whose suggestion is to include the time key in the aggregate's `partition_by=`

#### Scenario: Calendar-step transforms over a time-less operand fail in every position
- **WHEN** a query on `orders` by `region` over a month time dimension on `ordered_at` uses `time_shift(sum(amount, partition_by=region), -1)`, `change(sum(amount, partition_by=[]))` or `change_pct(sum(amount, partition_by=region))` as a measure, in a filter, as an order key, inside arithmetic beside `sum(amount)`, inside `rank(…, direction='desc')`, as the source of `max(…)`, as the `weight=` parameter of `weighted_avg(sum(amount, partition_by=[region, ordered_at]), weight=…)`, or inside a dimension expression `CASE WHEN … > 0 THEN 1 ELSE 0 END`
- **THEN** every query fails with a `TimeAxisError` whose suggestion is to include the time key in the aggregate's `partition_by=`, exactly as `cumsum` over the same operand does

#### Scenario: A calendar-step operand that keeps the axis executes
- **WHEN** the same query selects `time_shift(sum(amount, partition_by=[region, ordered_at]), -1)`
- **THEN** it executes, each row reading the same value as `time_shift(sum(amount), -1)` by executed values on SQLite and DuckDB

#### Scenario: A nested first/last drops the axis in every position
- **WHEN** a query by `region` over a month time dimension uses `time_shift(last(sum(amount, partition_by=[region, ordered_at])), -1)` or `cumsum(last(sum(amount, partition_by=[region, ordered_at])))` as a measure, as the source of `max(…)`, or inside a dimension expression
- **THEN** every query fails with a `TimeAxisError` that is not a `NotImplementedError` — the `last` drops its ranking key, the month bucket, from its grain

#### Scenario: A windowed inner carries the axis in every position
- **WHEN** a query by `region` over a month time dimension uses `cumsum(sum(amount, window='90d', partition_by=region))` as a measure, as the source of `max(…)`, and inside a dimension expression `CASE WHEN … > 0 THEN 1 ELSE 0 END`
- **THEN** every query executes; `max(…)` reads the measure form's value in each `(region, month)` cell and the dimension reads 1 exactly in the cells where the measure form is positive, by executed values on SQLite and DuckDB

#### Scenario: The axis is the query's active time bucket
- **WHEN** a time-ordered transform's inner aggregate is partitioned by a raw time column whose bucket is the active one (at a built-in or a custom granularity), by a downstream stage's own time dimension in that stage, or by the time-spine bucket in a spine query
- **THEN** the query executes; and with two time dimensions where `main_time_dimension` selects one, an inner partitioned only by the other time column fails with a `TimeAxisError`

#### Scenario: REST answers the time-axis violation with 400
- **WHEN** the same query is posted to the REST query endpoint
- **THEN** the response is HTTP 400 and its detail starts with `TimeAxisError:`

#### Scenario: Flight SQL reports the violation as invalid argument
- **WHEN** a type error is raised while planning a Flight SQL query
- **THEN** the client receives an invalid-argument error carrying the error text, not an unimplemented error

#### Scenario: A ranked aggregation over an operand without the axis fails in every position
- **WHEN** a query on `orders` by `region` over a month time dimension uses
  `last(sum(amount, partition_by=region))` as a measure, in a filter, as an order key or as
  the source of `max(…)`, and a query with no time dimension selects `last(sum(amount))`
- **THEN** every query fails with a `TimeAxisError`, never a `NotImplementedError` or a
  value

#### Scenario: The axis of an inner level
- **WHEN** a query by `customers.region` with no time dimension selects `max(cumsum(sum(orders.amount, partition_by=plus(orders.customer_id))))`
- **THEN** it fails with a `TimeAxisError` whose suggestion names including a time bucket in the inner aggregate's `partition_by=`, the operand grain holding no time column

### Requirement: Malformed window durations raise one typed error
Every malformed `window=` duration — a non-string value, an empty string, a malformed or gapped string, or a non-positive part — SHALL fail with a `WindowDurationError`, whether it reaches the query or the duration parser directly.

#### Scenario: A malformed duration in a query
- **WHEN** a query declares the measure `sum(revenue, window='90x')`
- **THEN** the query fails with a `WindowDurationError` naming the value and the accepted syntax

#### Scenario: The duration parser rejects every malformed input the same way
- **WHEN** the duration parser receives a non-string value, `''`, `'d90'`, or `'0d'`
- **THEN** each fails with a `WindowDurationError`

### Requirement: Raw-rows mode rejections are query type errors at every firing point
The rejections of `distinct_dimension_values=False` — whether raised when the query is constructed or when it is type-checked — SHALL be `DistinctDimensionValuesError` instances in the stable format and members of the `QueryTypeError` family.

#### Scenario: Raw-rows mode with measures fails at construction
- **WHEN** a query sets `distinct_dimension_values=False` and supplies a measure
- **THEN** construction fails with an error whose text starts with `DistinctDimensionValuesError: ` and whose underlying error is a `QueryTypeError`

### Requirement: MCP error text does not repeat the class name
MCP tool errors that prefix an error with its class name SHALL not repeat the prefix when the error's text already starts with `<ClassName>: `.

#### Scenario: A stably formatted error through an MCP tool
- **WHEN** an MCP tool renders a stably formatted error
- **THEN** the class name appears once, at the start of the error text

### Requirement: An error names fields as the query wrote them
Every error raised for a query over a joined population SHALL name each field of that population as `alias.field`,
the alias and the field as the population declares them, and an alias's row identity as `alias._id`, in its summary,
its fix and every other line. It SHALL never show the name of a column the joined relation holds the field in, nor
the joined relation's generated dataset name. This SHALL hold for a native query and for a SLayer SQL statement, for
every error type, and whether an alias's operand is a dataset, a query stage, an unnest operand or the same dataset
as another alias's. A field read under a time bucket, a cast or a list read SHALL be named the same way inside that
expression.

A fix that lists the query's dimensions SHALL name each as the error's summary names a field: a dimension with an
alias by its alias, a reference without one as the reference displays (its path by dots), a computed dimension
without one by its derived name. This SHALL hold over every population.

A query reading a raw-row stage over a joined population SHALL have its errors name that stage's columns as the
query wrote them, and a field reached through an alias the stage carries as `alias.field`.

The SQL a query generates, its result column names, its result keys and its response metadata SHALL be the same as
before this requirement, and so SHALL every error over a population of one dataset reading no other.

#### Scenario: A partition key not among the dimensions, native
- **WHEN** a query whose population joins `dept` as `d` to `emp` as `e` on `e.deptno = d.deptno`, with dimension `d.dname` and the metric `sum(e.sal, partition_by=e.job)` aliased `x`, runs
- **THEN** it fails with `PartitionKeyError: The partition_by field 'e.job' is not a query dimension.`, placed at `metric 'x'`, its fix `Add it to dimensions/time_dimensions, or choose one of: d.dname.`

#### Scenario: A partition key not among the dimensions, in a statement
- **WHEN** `WITH c AS (SELECT deptno, job, sal FROM scott_model.emp WHERE sal > 0) SELECT d.dname, sum(c.sal, partition_by=c.job) AS x FROM scott_model.dept d JOIN c ON c.deptno = d.deptno GROUP BY 1` runs
- **THEN** it fails with `PartitionKeyError: The partition_by field 'c.job' is not a query dimension.`, placed at `x`, its fix `Add c.job to GROUP BY, or partition by one of: d.dname.`

#### Scenario: A row-level field beside an aggregate
- **WHEN** the joined query of `d` and `e` selects the metric `sum(e.sal) + e.sal` by `d.dname`
- **THEN** it fails with `PositionTypingError` whose summary names `e.sal`, and no line names `e__sal`

#### Scenario: A transform over a row-level field
- **WHEN** the joined query selects `cumsum(e.sal)` by `d.dname` and the year of `e.hiredate`, natively and as the statement `SELECT d.dname, date_trunc('year', c.hiredate) AS y, cumsum(c.sal) AS x FROM … GROUP BY 1, 2` over the CTE `c`
- **THEN** each fails with `TransformInputError` whose summary names `e.sal` (the statement's, `c.sal`), the native fix `cumsum(sum(e.sal))` and `'e.sal'`, the statement's fix `cumsum(SUM(c.sal))` and `add c.sal to GROUP BY`

#### Scenario: A partition bucket not among the time dimensions
- **WHEN** the joined query selects `sum(e.sal, partition_by=date_trunc('year', e.hiredate))` by `d.dname`, natively and as a statement over the CTE `c`
- **THEN** each fails with `PartitionKeyError` naming the bucket `date_trunc('year', e.hiredate)` (the statement's, `date_trunc('year', c.hiredate)`) in its summary and, in the statement, in its fix

#### Scenario: An error outside the type-error family
- **WHEN** the joined query selects `sum(e.ename)` by `d.dname`
- **THEN** it fails with `AggregationNotAllowedError` naming the field `e.ename` and suggesting `sum(TRY_CAST(e.ename AS DOUBLE))`

#### Scenario: An alias's row identity
- **WHEN** the joined query selects `sum(e.sal, partition_by=e._id)` by `d.dname`
- **THEN** it fails with `PartitionKeyError` naming `e._id`

#### Scenario: A self-join
- **WHEN** a query whose population joins `emp` as `e` to `emp` as `m` on `e.mgr = m.empno` selects `sum(e.sal, partition_by=m.job)` by `e.ename`
- **THEN** it fails with `PartitionKeyError` naming `m.job`, its fix listing `e.ename`

#### Scenario: A derived field of an operand
- **WHEN** a dataset holding a field defined by an expression is joined as `e`, and a query partitions an aggregate by that field without grouping by it
- **THEN** it fails with `PartitionKeyError` naming `e.<field>`

#### Scenario: Two stages whose joined relations hold one column name
- **WHEN** one query's stages each read a joined population, the first joining an alias `e` whose operand has a field `m__sal` and the second an alias `e__m` whose operand has a field `sal`, and each stage is refused for partitioning by that field
- **THEN** the first refusal names `e.m__sal` and the second `e__m.sal`

#### Scenario: A flattened name written by the query
- **WHEN** the joined query of `d` and `e` names the dimension `e__job`
- **THEN** it fails with `UnknownMetricError`, and no line names a dataset the query did not

#### Scenario: A fix lists dimensions over a plain population
- **WHEN** a query over `emp` with dimensions `emp.deptno` and `emp.dept.dname`, the year of `emp.hiredate`, and the metric `sum(emp.sal, partition_by=emp.job)` runs
- **THEN** its fix lists `deptno`, `emp_to_dept.dname` and `hiredate`; and with the second dimension aliased `nm`, lists `nm` in its place

#### Scenario: A fix lists dimensions over a joined population
- **WHEN** the joined query with dimensions `d.dname`, `e.ename` aliased `who` and `e.dept.loc`, the year of `e.hiredate`, and the metric `sum(e.sal, partition_by=e.job)` runs
- **THEN** its fix lists `d.dname`, `who`, `e.emp_to_dept.loc` and `e.hiredate`

#### Scenario: A stage reading a raw-row stage over a joined population
- **WHEN** a raw-row stage `t` over the joined population projects `d.dname`, `e.job` and `e.sal`, and a query over `t` selects `sum(t.sal, partition_by=t.job)` by `t.dname`, and another selects `sum(t.e.sal, partition_by=t.e.job)` by `t.dname`
- **THEN** the first fails naming `job` and the second naming `e.job`, each fix listing `dname`

#### Scenario: Accepted queries are unchanged
- **WHEN** the joined query with dimensions `d.dname` and `e.dept.loc`, the year of `e.hiredate` and the metric `sum(e.sal)` aliased `x` runs
- **THEN** its SQL, its columns `d.dname`, `e.emp_to_dept.loc`, `e.hiredate`, `x` and its response metadata are those it returned before

#### Scenario: A single-dataset refusal is unchanged
- **WHEN** a query over `emp` with dimension `emp.deptno` and the metric `sum(emp.sal, partition_by=emp.job)` aliased `x` runs
- **THEN** it fails with `PartitionKeyError: The partition_by field 'job' is not a query dimension.`, placed at `metric 'x'`, its fix `Add it to dimensions/time_dimensions, or choose one of: deptno.`
