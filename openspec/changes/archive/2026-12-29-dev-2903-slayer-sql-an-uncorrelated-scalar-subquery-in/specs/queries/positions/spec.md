## MODIFIED Requirements

### Requirement: Declared measures type at query grain
Every declared measure SHALL be typed at query grain: each row-level reference outside an aggregation SHALL be a query dimension's value (see "A dimension value reads the dimension's grouped value in every position") or a singleton's column (`queries/unrelated-datasets` › A singleton is read row-level across a product hop). A violation SHALL fail at plan time with the typing error naming the consuming position and the offending row-level references — never an internal error, a render error, or an internal placeholder name. A measure whose every row-level reference is a dimension value or a singleton's column SHALL be legal whether or not it contains an aggregation, evaluating once per result cell. The typing error SHALL NOT pre-empt an error an existing measure rule raises for the same measure (partition keys, transform inputs, re-aggregation).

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
