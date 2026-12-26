## ADDED Requirements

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
