## MODIFIED Requirements

### Requirement: Unknown and custom aggregation names defer to binding
A function call whose first argument is aggregatable and whose name is not a
scalar function or transform SHALL be treated as an aggregation candidate and
validated at binding: model-defined custom aggregations resolve, granularity
names resolve to time buckets, and any other name SHALL fail with the
unknown-function error — "Unknown function '<name>'", naming the categories of
callable names (aggregations, scalar functions, transforms, time granularities)
and a close match when one exists, compared ignoring letter case — regardless of
source shape (column, star, or expression).

#### Scenario: Custom aggregation functional call
- **WHEN** a model defines a custom aggregation `my_agg` and a measure is written `my_agg(price)`
- **THEN** it renders the model's `my_agg` definition over `price`

#### Scenario: Unknown name over a column
- **WHEN** a measure is written `bogus(price)`
- **THEN** binding fails with the unknown-function error naming `bogus`

#### Scenario: Unknown name over star
- **WHEN** a measure is written `bogus(*)`
- **THEN** it fails with the unknown-function error (not a downstream SQL-generation failure)

#### Scenario: Construction-time filter with custom functional aggregation
- **WHEN** a query containing the filter `my_agg(price) > 0` is constructed before any model context exists
- **THEN** construction succeeds and the name is validated later at binding

#### Scenario: The close match ignores letter case
- **WHEN** measures are written `SUMM(price)` and `DATEPART('month', ordered_at)`
- **THEN** the unknown-function errors suggest `sum` and `date_part`
