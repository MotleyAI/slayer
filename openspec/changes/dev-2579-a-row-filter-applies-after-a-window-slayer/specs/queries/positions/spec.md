## MODIFIED Requirements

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
