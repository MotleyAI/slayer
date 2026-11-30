## MODIFIED Requirements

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

## ADDED Requirements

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
An aggregate inside a dimension or a field-typed filter conjunct SHALL read the rows kept by the field-typed conjuncts that read no aggregate, not even through a dimension. Every aggregation in measure position — a declared measure, a measure-typed filter or an order target, whether grouped at the query grain, partitioned, a grand total, windowed, cross-dataset, a re-aggregation or time-shifted — SHALL read the rows every field-typed conjunct keeps. A measure-typed conjunct SHALL mask result cells after all values are computed; adding one MUST NOT change any surviving cell's values. A time-shifted measure SHALL read the rows kept by every field-typed conjunct with its attached constituents evaluated before the frame moves: one whose grain has no time bucket keeps its in-frame value, one whose grain includes the time bucket is read in the moved frame.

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

#### Scenario: Measure-typed filters are value-preserving
- **WHEN** any supported query adds a measure-typed filter — plain, partitioned, cross-model, or windowed
- **THEN** every surviving cell's values equal the unfiltered query's values for that cell

### Requirement: A filter over attached constituents equals the computed-dimension route
A filter conjunct typed as a field over attached constituents SHALL return exactly the rows and values of the same query that instead declares the computed dimension `CASE WHEN <conjunct> THEN 1 ELSE 0 END` and filters on it equal to 1, for every measure in the query, without projecting anything extra. A NULL predicate value SHALL drop the row. A conjunct whose row-level operands cross a non-determining path SHALL restrict by association, each restricted row counted once.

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

## REMOVED Requirements

### Requirement: A typing failure names both failed typings
**Reason**: A filter now has a third typing (a field over attached constituents), so the mixed-grain `OR` this requirement's scenario refuses is legal.
**Migration**: See "A typing failure names why each typing failed"; mixed predicates follow "A filter over attached constituents equals the computed-dimension route".

### Requirement: Filter conjuncts stratify
**Reason**: Its attached-value conjunct no longer exempts producers: every measure-position aggregation reads the rows all field filters keep.
**Migration**: See "Filter conjuncts stratify by position".
