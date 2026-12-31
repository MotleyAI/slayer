# queries/positions Specification

## Purpose
Defines how filter and order-target expressions are typed and evaluated: every expression in a query is either a field (row-level) or a measure (an aggregation expression legal in the same query), and positions — returned, masked on, sorted by — differ only in what happens to the value.

## Requirements

### Requirement: Position expressions type as field or measure
Every query-filter conjunct (after splitting a filter string on top-level AND) and every order target SHALL be typed as exactly one of a **field** or a **measure**. A filter conjunct SHALL type, judged from the conjunct itself and never from sibling dimensions or filters: as a field when it is aggregate-free — a sub-expression equal to a whole query dimension counting as that dimension's value; else as a measure when it is legal as a declared measure in the same query, under all measure legality rules (partition keys included); else as a field over its **attached constituents** — every aggregate or transform in it outside dimension values, each typed by its grain (its `partition_by=`, else the query's dimensions; a transform's result grain) and broadcast onto the rows of the conjunct's home — when that home exists or the conjunct restricts by association; else it SHALL fail with the typing error. A row-level windowed column is aggregate-free. An order target SHALL type as a field when aggregate-free and legal as a projected field expression, else as a measure when legal as a declared measure in the same query.

#### Scenario: A plain dimension reference types as field
- **WHEN** a query over dimensions `[region]` with measure `sum(amount)` filters on `region <> 'EU'`
- **THEN** the predicate masks host rows before aggregation, and each surviving group's aggregate equals the same query with the excluded rows absent from the source

#### Scenario: An aggregate expression types as measure
- **WHEN** the same query filters on `sum(amount) > 100`
- **THEN** the predicate masks result cells after evaluation at query grain, and surviving cells keep the values the unfiltered query gives them

#### Scenario: A computed dimension's own aggregate resolves to its attached value and types as field
- **WHEN** a query over dimensions `[region]` declares a computed dimension banding `sum(amount, partition_by=city)` and filters on `sum(amount, partition_by=city) > 5000`
- **THEN** the filter types as a field over its attached constituent — `city` is not a query dimension, so it is not a measure — and keeps exactly the rows whose city total exceeds 5000, every measure reading only those rows

#### Scenario: A row-level field compared with an attached aggregate types as field
- **WHEN** a query over dimensions `[region]` filters on `amount > avg(amount, partition_by=region)`, or on the ungrained `amount > avg(amount)`
- **THEN** the conjunct types as a field over its attached constituent (the ungrained one grained by `[region]`), never as a typing error

#### Scenario: A measure-legal aggregate filter stays a measure
- **WHEN** a query over dimensions `[region, city]` filters on `sum(amount, partition_by=city) > 45` and also selects `sum(amount, partition_by=[])`
- **THEN** the conjunct types as a measure: failing cells are dropped and the grand total keeps its unfiltered value

### Requirement: Mask and sort points follow the typing
A field-typed filter SHALL mask host rows before aggregation. A measure-typed filter SHALL mask result cells after the expression evaluates at query grain. A field-typed order target SHALL sort rows at row grain (raw-rows queries); a measure-typed order target SHALL sort result cells by the value evaluated at query grain. The masked or sorted value is computed exactly as the same expression would be in field/measure position.

#### Scenario: Field mask restricts the aggregated population
- **WHEN** a query with measure `sum(amount)` filters on `status = 'ok'`
- **THEN** every aggregate is computed over only the passing rows

#### Scenario: Measure mask prunes cells only
- **WHEN** a query grouped by `[region]` filters on `sum(amount) > 100`
- **THEN** failing groups are dropped and surviving groups' values are unchanged

### Requirement: Position values agree with measure position
A filter's or order target's compiled value SHALL equal the value of the same expression declared as a measure (or projected as a field) in the same query. Masking keeps exactly the rows where the predicate value is TRUE — a FALSE or NULL predicate value drops the row.

#### Scenario: Twin-query law
- **WHEN** query Q filters on measure-typed predicate E, and query Q' instead declares E as a measure with no filter
- **THEN** Q's rows are exactly Q's rows in Q' where E is TRUE, with all shared column values identical

#### Scenario: NULL predicate values drop rows
- **WHEN** a filter predicate evaluates to NULL for a cell
- **THEN** that cell is dropped, exactly as SQL WHERE semantics dictate

### Requirement: Position support cannot lag measure support
Any expression legal as a measure in a query SHALL be legal as a filter conjunct and as an order target in that query, with mask/cell semantics per its typing and no position-specific support required.

#### Scenario: A measure-legal expression filters and orders
- **WHEN** an expression executes correctly as a declared measure in a query
- **THEN** the same expression is accepted as a filter and as an order target in that query, with the filter pruning cells by the same value and the order sorting by it

### Requirement: Hidden position values are invisible in results
An expression used only for filtering or ordering SHALL be computed but not returned: result columns, their order, and row values match the same query without the hidden expression. Generated SQL for shapes legal before this change SHALL stay byte-identical, except divergences individually approved and recorded.

#### Scenario: Filter-only and order-only expressions add no columns
- **WHEN** a query filters on one undeclared aggregate and orders by another
- **THEN** the response projects only the declared dimensions and measures, in declared order

#### Scenario: Golden baselines hold
- **WHEN** the golden-SQL suites for previously supported filter and order shapes run
- **THEN** every baseline matches byte-for-byte

### Requirement: Declared measures type at query grain
Every declared measure SHALL be typed at query grain: each row-level reference outside an aggregation SHALL be a query dimension's value (see "A dimension value reads the dimension's grouped value in every position") or a field the query grain determines (semantics Axiom 5) — a singleton's column (`queries/unrelated-datasets` › A singleton is read row-level across a product hop), a field the grain's members pin over provably to-one hops, or a row-level combination of these. The same rule SHALL type an order key and a measure-typed filter. A violation SHALL fail at plan time with the typing error naming the consuming position and the offending row-level references — never an internal error, a render error, or an internal placeholder name. A measure whose every row-level reference is a dimension value or a determined field SHALL be legal whether or not it contains an aggregation, evaluating once per result cell, inside a transform's operand or a window as anywhere else.

A determined field SHALL read, in each result cell, the value the cell's members pin: never as a grouping key and never as an aggregate, unaffected by the query's field filters (the dataset's own filters still apply), NULL where the pinned row is absent. It SHALL supply no rows: adding it to a query SHALL NOT add, remove or multiply a result row. Where the pin rests on a key the planner may not trust (semantics Axiom 4: not unique by construction, enforced by the database, or marked trusted), a cell whose members hold several values of the field SHALL read NULL, and no result row SHALL be repeated.

The typing error SHALL NOT pre-empt an error an existing measure rule raises for the same measure (partition keys, transform inputs, re-aggregation).

#### Scenario: A measure mixing a non-dimension column with an aggregate fails as a typing error
- **WHEN** a query over dimensions `[region]` declares the measure `amount + sum(amount)` named `m`
- **THEN** planning fails with the position typing error at `metric 'm'` naming the row-level reference `amount` as not available at the query grain, and the message contains no internal placeholder name

#### Scenario: An aggregate-free measure over a non-dimension column keeps the aggregation remedy
- **WHEN** a query over dimensions `[region]` declares the measure `round(amount, 2)`
- **THEN** planning fails with the position typing error naming `amount`, whose message says it needs an aggregation inside an expression and suggests wrapping it (e.g. `sum(amount)`)

#### Scenario: A raw time column under a bucketed time dimension is not a dimension value
- **WHEN** a query with a monthly time dimension on `ordered_at` declares a measure combining the raw `ordered_at` column with `count(*)`
- **THEN** planning fails with the position typing error naming `ordered_at`, exactly as the same expression fails as a filter

#### Scenario: A joined column that is not a dimension fails as a typing error
- **WHEN** a `corders` query over dimensions `[customers.regions.name]` declares the measure `customers.region_id * sum(amount)`
- **THEN** planning fails with the position typing error naming `customers.region_id`

#### Scenario: An aggregate-free measure over a dimension is legal
- **WHEN** a query over dimensions `[quantity]` declares the measure `quantity + 1`
- **THEN** the query executes and each row's measure equals its `quantity` plus 1

#### Scenario: A measure combining a singleton's column with an aggregate is legal
- **WHEN** a one-row stage `s` (`population: emp`, metric `emp.avg_sal` as `v`) precedes a query on `emp` over dimensions `[emp.deptno]` that declares the measure `emp.sum_sal / s.v`
- **THEN** the query executes and each row's measure is its department's salary sum divided by the overall average salary

#### Scenario: A measure mixing a singleton's column with a non-dimension column still fails
- **WHEN** the same `s` precedes a query on `emp` over dimensions `[emp.deptno]` that declares the measure `emp.sal / s.v + emp.sum_sal`
- **THEN** planning fails with the position typing error naming `emp.sal`, and not `s.v`, as not available at the query grain

#### Scenario: A field its row's primary key pins is legal beside an aggregate
- **WHEN** a scott query on `emp` over dimensions `[emp.empno]` declares the measure `emp.sum_sal / length(emp.ename)`
- **THEN** the query executes with one row per employee, each its salary divided by the length of its name (`1250` for KING)

#### Scenario: A field a grouping key pins over a to-one hop is legal beside an aggregate
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname)`
- **THEN** it returns `875`, `1359.375` and `1880` for departments 10, 20 and 30

#### Scenario: A field the grain does not pin still fails beside a determined one
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname) + emp.sal`
- **THEN** planning fails with the position typing error naming `emp.sal`, and not `emp.emp_to_dept.dname`

#### Scenario: A key that is not a cell key pins nothing
- **WHEN** a query's dimensions cover only a unique key with a member not known to be non-null, or reach a dataset only over a hop that is not provably to-one, and a measure reads another field of that dataset beside an aggregate
- **THEN** planning fails with the position typing error naming that field

#### Scenario: Measure, filter and order agree on a determined expression
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` reads `emp.sum_sal / length(emp.emp_to_dept.dname)` as a measure, as the measure filter `emp.sum_sal / length(emp.emp_to_dept.dname) > 1000`, and as a descending order key
- **THEN** the measure is `875`, `1359.375`, `1880`; the filter keeps departments 20 and 30; and the order is 30, 20, 10

#### Scenario: A field filter changes the aggregate, never the determined read
- **WHEN** the query of "A field a grouping key pins over a to-one hop" adds the field filter `emp.job = 'CLERK'`
- **THEN** it returns `130`, `237.5` and `190` for departments 10, 20 and 30: the clerks' salaries over the full department names

#### Scenario: A determined read supplies no rows
- **WHEN** a scott query on `emp` over dimensions `[emp.empno]` declares only the aggregate-free measure `length(emp.ename)`, and an inferred query over dimensions `[dept.deptno]` declares `emp.emp_count` and `length(dept.dname)`
- **THEN** the first returns the same 14 rows the query without the measure returns, each with its name's length; the second returns departments 10, 20 and 30 only, with counts `3`, `5`, `6` and lengths `10`, `8`, `5` — not department 40

#### Scenario: A determined read under a product population
- **WHEN** a scott query over dimensions `[emp.deptno, salgrade.grade]` declares the measure `emp.sum_sal / length(emp.emp_to_dept.dname)`
- **THEN** each of the 15 rows carries its department's value (`875`, `1359.375` or `1880`), the same for every grade

#### Scenario: A measure filter over a determined field leaves a coarser sibling unchanged
- **WHEN** a scott query on `emp` grouped by `emp.deptno` and `emp.job` declares the metrics `emp.sum_sal` and `sum(emp.sal, partition_by=emp.deptno)` as `dept_total`, and the filter `emp.sum_sal > length(emp.emp_to_dept.dname) * 250`
- **THEN** it returns the five cells `(10, PRESIDENT)`, `(20, ANALYST)`, `(20, MANAGER)`, `(30, MANAGER)`, `(30, SALESMAN)`, and `dept_total` is `8750`, `10875` and `9400` for departments 10, 20 and 30: every row of each department

#### Scenario: A determined field inside transforms and windows
- **WHEN** a scott query on `emp` over dimensions `[emp.deptno]` declares `rank` of `emp.sum_sal / length(emp.emp_to_dept.dname)` descending, and a measure window summing the same expression over every cell; and a query adding a yearly time dimension on `emp.hiredate` declares `lag` of the same expression
- **THEN** the ranks are 3, 2, 1 for departments 10, 20, 30; the window reads `4114.375` in every row; and each `lag` cell equals the same department's value in its previous year, NULL where there is none

#### Scenario: A coarser time bucket of a member bucket is determined
- **WHEN** a scott query on `emp` over a monthly time dimension on `emp.hiredate` declares a measure combining the yearly bucket of `emp.hiredate` with `emp.emp_count`
- **THEN** the query executes and each month's row reads that month's year

#### Scenario: A declared key the data breaks reads NULL, never a repeated row
- **WHEN** a dataset `t` with primary key `k`, not enforced by the database, holds rows `(k=1, name='a')`, `(k=1, name='bb')` and `(k=2, name='ccc')`, and a query over dimensions `[t.k]` declares the measure `length(t.name) * count(t.*)`
- **THEN** it returns exactly two rows: `k = 1` with the measure NULL, and `k = 2` with `3`

### Requirement: A dimension value reads the dimension's grouped value in every position
A sub-expression of a measure, an order target or a filter that is equal to an entire query dimension — a plain, joined or stage column, or a computed dimension's whole expression, including a partitioned aggregate, a re-aggregation or a transform — SHALL evaluate as that dimension's value in the result cell, in every position and on every supported dialect, a transform-bearing computed dimension in measure position included. The same expression SHALL yield the same value as a measure, a measure-typed filter and an order target. A reference inside an aggregation's source, arguments or partition keys SHALL remain a row-level input of that aggregation, never the dimension's grouped value.

#### Scenario: A plain dimension combined with an aggregate
- **WHEN** a `sales` query over dimensions `[quantity]` declares the measure `quantity * count(*)`
- **THEN** the measure is 4, 12, 9, 4, 5 for quantities 1 through 5; ordering by `quantity * count(*)` descending puts quantity 2 first and 3 second; and the filter `quantity * count(*) > 5` keeps exactly quantities 2 and 3

#### Scenario: A conditional over a dimension
- **WHEN** a `sales` query over dimensions `[region]` declares the measure `iif(region = 'North', sum(amount), 0)`
- **THEN** the measure is 90 for North and 0 for every other region

#### Scenario: A computed plain dimension combined with an aggregate
- **WHEN** a `sales` query over dimensions `[region, q2]`, with `q2` = `quantity * 2`, declares the measure `quantity * 2 + count(*)`
- **THEN** each row's measure equals its `q2` plus the row count of its cell

#### Scenario: A joined dimension combined with an aggregate
- **WHEN** a `corders` query over dimensions `[customers.regions.name]` declares `iif(customers.regions.name = 'North', sum(amount), 0)`, and another over `[customers.region_id]` declares `customers.region_id * sum(amount)`
- **THEN** the first is North 70 and South 0, the second is 70 for region 1 and 200 for region 2, and each expression orders and filters by the same values

#### Scenario: A stage-backed dimension combined with an aggregate
- **WHEN** a stage sums `amount` by `[region, city]` as `tot` and the next stage, over dimensions `[region]`, declares `iif(region = 'North', sum(tot), 0)`
- **THEN** the measure is 90 for North and 0 for every other region

#### Scenario: A dimension value inside an aggregation stays that aggregation's input
- **WHEN** a `sales` query over dimensions `[region, rd]`, with `rd` = `sum(amount, partition_by=region)`, declares the measure `sum(sum(amount, partition_by=region)) + sum(amount, partition_by=region)`
- **THEN** the outer sum re-aggregates over the partition cells exactly as it does without the dimension, the added term is `rd`, and the measure is North 180, South 280, East 360, Gap 40, Void NULL

#### Scenario: Measure, filter and order agree on a dimension value
- **WHEN** a measure-typed filter or an order target uses an expression over a dimension value that also executes as a declared measure in the same query
- **THEN** the filter keeps exactly the rows where the declared measure's predicate is TRUE and the order sorts by the declared measure's values

#### Scenario: A transform dimension's expression as a measure reads the dimension
- **WHEN** a query over `[region, city, channel]` declares the computed dimension `mr` = `rank(sum(amount, partition_by=region) - sum(amount, partition_by=city), direction='desc')` and also selects that expression as a measure
- **THEN** each row's measure equals its `mr`, and the measure alone, without the dimension, reads the same union-grain ranks

### Requirement: An order column object may carry an expression
An order entry whose `field` is an object with `name` as its only key, where `name` is not a valid
column name but is an aggregation, transform or other expression the string form accepts, SHALL be
an exact equivalent of the string form `{"field": "<name>"}` — same sort, columns, rows and SQL — in
query `order` and in a refinement's `order`. An object that also carries `dataset` or `label` SHALL keep
the invalid-name error.

#### Scenario: Expression in the object form
- **WHEN** a query on `orders` grouped by `region` orders by `{"field": {"name": "sum(amount)"}, "direction": "desc"}`
- **THEN** its columns, rows and SQL equal those of the same query ordering by `{"field": "sum(amount)", "direction": "desc"}`

#### Scenario: Expression in a refinement's order
- **WHEN** a saved query runs with refinement `{"order": [{"field": {"name": "sum(amount)"}}]}`
- **THEN** it equals the refinement ordering by `{"field": "sum(amount)"}`

#### Scenario: Object with a model keeps the error
- **WHEN** an order entry is `{"field": {"name": "sum(amount)", "dataset": "orders"}}`
- **THEN** the query is rejected with the invalid-name error

### Requirement: Order items carry an explicit NULL placement
An order item SHALL accept `nulls` set to `first` or `last`. With it, the sorted rows SHALL place NULL values first or last on every Tier-1 dialect, SQL Server included, for every kind of order target — a projected field, a hidden filter- or order-only value, a measure, a transform or an expression. Without it, NULL placement SHALL be unchanged. `nulls` SHALL survive serialisation, saved-query refinement and the stage rewrites that rebuild order items.

#### Scenario: NULLS FIRST on a descending order
- **WHEN** a raw-rows query on `orders` orders by `{"field": "discount", "direction": "desc", "nulls": "first"}`
- **THEN** the rows with a NULL discount come first, then the rest by discount descending, on every Tier-1 dialect

#### Scenario: NULLS LAST on a hidden aggregate
- **WHEN** a query groups by `region` and orders by `{"field": "max(discount)", "direction": "asc", "nulls": "last"}` without projecting `max(discount)`
- **THEN** regions whose `max(discount)` is NULL come last, and the hidden value is not returned

#### Scenario: SQL Server honours the policy over an aliased target
- **WHEN** the same two queries run on SQL Server
- **THEN** they return the same row order as on Postgres

#### Scenario: Refinement keeps the policy
- **WHEN** a saved query ordering with `"nulls": "first"` is run with a refinement adding a filter
- **THEN** the refined result keeps NULLs first

#### Scenario: Invalid policy
- **WHEN** an order item has `"nulls": "middle"`
- **THEN** the query is rejected at construction naming the allowed values

### Requirement: A typing failure names why each typing failed
A conjunct or order target valid in none of its typings SHALL fail with a clear typing error stating why each typing failed — the aggregates or transforms blocking a plain field, the row-level references or measure legality rule blocking a measure, and for a filter the constituent or home blocking a field over attached constituents — never an internal error, and never a silently wrong result.

#### Scenario: A row-level read across an unrelated dataset fails as a typing error
- **WHEN** a filter compares a row-level field of a dataset no join path reaches from the population with an attached aggregate
- **THEN** the query fails with the typing error naming why each typing failed

#### Scenario: Raw-rows queries refuse aggregates in filters and order
- **WHEN** a query with `distinct_dimension_values: false` filters on `amount > avg(amount, partition_by=region)` or orders on `sum(amount)`
- **THEN** the query fails with the clear error that raw rows reject aggregate references

#### Scenario: An order key finer than the query grain is rejected
- **WHEN** a query over dimensions `[region]` orders by `sum(amount, partition_by=city)`
- **THEN** the query fails with a typed error naming the partition key that is not a query dimension, never a silently unsorted result

### Requirement: Filter conjuncts stratify by position
A query window (`queries/window-functions` › A window with no aggregate-valued operand is homed on one dataset), wherever it appears, and an aggregate inside a dimension or a field-typed filter conjunct SHALL read the rows kept by the field-typed conjuncts that read no aggregate and no query window, not even through a dimension; a field-typed conjunct reading either SHALL keep or drop rows after they are computed. Every aggregation in measure position — a declared measure, a measure-typed filter or an order target, whether grouped at the query grain, partitioned, a grand total, windowed, cross-dataset, a re-aggregation or time-shifted — SHALL read the rows every field-typed conjunct keeps. A measure-typed conjunct SHALL mask result cells after all values are computed; adding one MUST NOT change any surviving cell's values. A time-shifted measure SHALL read the rows kept by every field-typed conjunct with its attached constituents evaluated before the frame moves: one whose grain has no time bucket keeps its in-frame value, one whose grain includes the time bucket is read in the moved frame.

#### Scenario: Aggregate-free conjunct reaches every producer
- **WHEN** a query with a row-level filter `status = 'ok'` selects a partitioned aggregate, a windowed aggregate, and a cross-model aggregate
- **THEN** each aggregate reads only rows (or related rows, by association) passing the filter, by executed values

#### Scenario: A filter over an attached value reaches every measure
- **WHEN** a query over dimensions `[region]` filters on `amount > avg(amount, partition_by=region)` and selects `count(*)`, `sum(amount)` and `sum(amount, partition_by=[])`
- **THEN** every measure, the grand total included, reads only the rows the filter keeps

#### Scenario: A filter on a computed dimension reaches every measure
- **WHEN** a query declares the computed dimension `above` = `CASE WHEN amount > avg(amount, partition_by=region) THEN 1 ELSE 0 END`, filters on `above == 1`, and selects `sum(amount, partition_by=[])`
- **THEN** the grand total reads only the rows with `above` = 1

#### Scenario: Constituents read the aggregate-free rows
- **WHEN** a query filters on `status = 'ok'` and on `amount > avg(amount, partition_by=region)`, and also declares a computed dimension over `avg(amount, partition_by=region)`
- **THEN** every region average — in the filter and in the dimension — is computed over the rows with `status = 'ok'` only, and the result does not depend on the order of the filter conjuncts

#### Scenario: The same aggregate in field and measure position
- **WHEN** a query over dimensions `[region]` filters on `amount > avg(amount, partition_by=region)` and selects `avg(amount, partition_by=region)` as a measure
- **THEN** the filter compares each row with the region average over all rows passing the aggregate-free filters, while the measure is the region average over the rows the filter keeps

#### Scenario: A time-shifted measure under a filter over an attached value
- **WHEN** a query bucketed by month filters on `amount > avg(amount, partition_by=region)` and selects `time_shift(sum(amount), -1)`
- **THEN** the shifted value reads the prior month's rows the filter keeps, each compared with its region average evaluated in the query's own frame

#### Scenario: Query windows and dimension aggregates share a stratum
- **WHEN** a query over the `queries/window-functions` orders has the dimensions `orders.id` and `sum(orders.amount, partition_by=orders.region)` and the filters `orders.id > 1` and `ROW_NUMBER() OVER (PARTITION BY orders.region ORDER BY orders.ordered_at) <= 2`
- **THEN** it returns orders `2` and `3` with `50`, `4` and `5` with `150`, and `7` with `70`: the windows number the orders `orders.id > 1` keeps, and the regional sums read those same orders, order `6` included

#### Scenario: Measure-typed filters are value-preserving
- **WHEN** any supported query adds a measure-typed filter — plain, partitioned, cross-model, or windowed
- **THEN** every surviving cell's values equal the unfiltered query's values for that cell

### Requirement: A filter over attached constituents equals the computed-dimension route
A filter conjunct typed as a field over attached constituents SHALL return exactly the rows and values of the same query that instead declares the computed dimension `CASE WHEN <conjunct> THEN 1 ELSE 0 END` — each aggregate in the conjunct that declares no grain written with the query's dimensions as its `partition_by=` — and filters on it equal to 1, for every measure in the query, without projecting anything extra. A NULL predicate value SHALL drop the row. A conjunct whose row-level operands cross a non-determining path SHALL restrict by association, each restricted row counted once, whatever its constituents' grain members read: fields of the restricted dataset, fields of a dataset it joins, list elements, or other attached values.

#### Scenario: The issue's filter
- **WHEN** a query over orders `(region, city, amount)` = `(North, A, 10)`, `(North, A, 20)`, `(North, B, 40)`, `(North, NULL, 30)`, `(South, C, 25)`, `(South, C, 25)`, `(NULL, D, 60)`, grouped by `[region]`, filters on `amount > avg(amount, partition_by=region)` and selects `count(*)`, `sum(amount)` and `sum(amount, partition_by=[])`
- **THEN** the only row is North with 2, 70 and 70, equal to the computed-dimension route, on every supported dialect

#### Scenario: A finer-grained aggregate alone
- **WHEN** the same query filters on `sum(amount, partition_by=city) > 35` and selects `sum(amount)`
- **THEN** the rows are North 40, South 50 and NULL 60

#### Scenario: A cross-dataset row operand and a grained transform
- **WHEN** a query filters on a row-level field reached over a to-one join compared with an attached aggregate, or on a row-level field compared with a transform over a partitioned aggregate
- **THEN** each executes and equals its computed-dimension route for every measure, host, grand-total, cross-dataset and windowed alike

#### Scenario: Mixed boolean predicates
- **WHEN** a filter conjunct is an `OR` or a `NOT` mixing an attached aggregate with a row-level field that is not a query dimension, including a nullable field
- **THEN** it executes as a field over attached constituents, rows whose predicate is FALSE or NULL are dropped, and the result equals the computed-dimension route

#### Scenario: A row operand across a fanning hop restricts by association
- **WHEN** a query on `customers` filters on an order's amount compared with an attached aggregate of orders
- **THEN** each customer with an order satisfying the predicate is kept once, and no measure is multiplied

#### Scenario: An ungrained aggregate is grounded at the query's dimensions
- **WHEN** the issue's query, grouped by `[region]`, filters on `amount > avg(amount)`
- **THEN** it returns the rows and values of the route through the computed dimension `CASE WHEN amount > avg(amount, partition_by=region) THEN 1 ELSE 0 END` — North with 2 and 70 — while the computed dimension `CASE WHEN amount > avg(amount) THEN 1 ELSE 0 END` stays refused for declaring no grain

#### Scenario: A home reached only through the restriction
- **WHEN** customers `(id, region)` = `(C1, EAST)`, `(C2, EAST)`, `(C3, WEST)`, `(C4, NORTH)` have orders `(id, customer, amount, status)` = `(O1, C1, 100, completed)`, `(O2, C1, 200, open)`, `(O3, C2, 50, completed)`, `(O4, C3, 300, open)` and returns `(customer, amount)` = `(C1, 25)`, `(C4, 10)`, and a query with no population grouped by `[customers.region]` selects only the sum of returns and filters on `orders.amount > avg(orders.amount, partition_by=customers.region)`, or on the same comparison partitioned by `lower(customers.region)`
- **THEN** the only row is EAST with 25, on every supported dialect

#### Scenario: A grain key that reads another attached value
- **WHEN** the same data is queried with no population, grouped by `[customers.region]`, filtered on `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=customers.region) > 300 THEN 1 ELSE 0 END)`, selecting the sum of orders, the sum of returns, or both
- **THEN** the only row is EAST, with 200 for orders and 25 for returns, and a re-aggregation selected beside the filter reads the same kept rows

#### Scenario: A constituent keyed across the restricting hop multiplies nothing
- **WHEN** a query on `customers` over the same data, grouped by `[customers.region]`, selects `count(customers.*)` and filters on `orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, partition_by=orders.status) > 250 THEN 1 ELSE 0 END)`
- **THEN** the rows are EAST 1 and WEST 1, equal to the filter `orders.order_id IN ('O1', 'O4')`, and the same holds when that grain key is itself read by one more attached aggregate's grain key

#### Scenario: A constituent keyed by a list element
- **WHEN** contractors `(name, team, rate, skills)` = `(Ann, A, 10, [go, sql, go])`, `(Bob, A, 20, [sql, NULL])`, `(Cid, B, 30, [])`, `(Dee, B, 40, NULL)`, `(Eve, B, 50, [go])` are grouped by `[team]`, counted, and filtered on `count(contractors.skills.*, partition_by=contractors.skills.value) > 2`, on the same count partitioned by `upper(contractors.skills.value)`, or on `contractors.rate > avg(contractors.rate, partition_by=contractors.skills.value)`
- **THEN** the first two keep Ann and Eve and the third keeps Bob and Eve, one row per team with count 1 each time; and assignments joined to those contractors, filtered on the first predicate, keep exactly the assignments of Ann and Eve
