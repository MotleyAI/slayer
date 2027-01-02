## ADDED Requirements

### Requirement: A statement's refusal of an ungrained aggregate behind a name is in statement terms
When the native query a statement converts to is refused because a grouping key or a listed value reads an ungrained
aggregate through a name (`queries/computed-dimensions` › An ungrained aggregate behind a name is refused by that
name), the statement's error SHALL keep the native refusal's error type, SHALL be placed at the statement's own part
("A refusal of a statement names its place and its fix in SQL"), and SHALL name the reference as the statement wrote
it. Its summary and its fix SHALL be in statement terms: neither SHALL name `dimensions`, `time_dimensions`, `metrics`
or `distinct_dimension_values`. The fix of a grouped statement SHALL be to select the name outside `GROUP BY`, or to
write its aggregate out with `partition_by=`; the fix of a statement that lists rows SHALL be to remove the reference
or aggregate the statement with `GROUP BY`. This SHALL hold where the refused entry sits in the outer query and in a
CTE alike.

Which statements convert to such a query is decided by the converter (`lang/conformance`), not here: these scenarios
restate the native refusal for a conversion and assert no statement is refused.

#### Scenario: A whole select item
- **WHEN** the refusal of a native query whose dimension is the model-scoped metric `revenue_per_customer` is restated for the conversion of a statement whose select item is `revenue_per_customer`
- **THEN** the error is a `ComputedDimensionError` placed at that select item, names `revenue_per_customer`, says to select it outside `GROUP BY` or write its aggregate out with `partition_by=`, and names none of `dimensions`, `metrics`, `time_dimensions`

#### Scenario: A name inside an item, and under a transform
- **WHEN** the refusals of native queries whose dimension `b` is `CASE WHEN revenue > 50 THEN 1 ELSE 0 END`, and whose dimension `r` is `rank(orders.revenue, direction='desc')`, are restated for the conversions of statements holding those items
- **THEN** each error is placed at its item, names the reference as the statement wrote it, and says to write its aggregate out with `partition_by=`

#### Scenario: A statement that lists rows
- **WHEN** the raw-row refusal of a native query whose dimension is `revenue_per_customer` is restated for the conversion of a statement with no aggregate and no `GROUP BY`
- **THEN** the error is a `DistinctDimensionValuesError` naming `revenue_per_customer`, says to remove the reference or aggregate the statement with `GROUP BY`, and does not contain `distinct_dimension_values`

#### Scenario: An item of a CTE
- **WHEN** the refused entry sits in the stage a CTE converts to
- **THEN** the error is placed at the CTE's item, with the same fix as in the outer query
