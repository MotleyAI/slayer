## MODIFIED Requirements

### Requirement: Raw-formula references resolve to the derived column

A `filters` or `order` entry referencing an unnamed formula measure by its raw
formula text SHALL resolve to that measure's result column.

#### Scenario: Order by raw formula text

- **WHEN** a query has the unnamed measure `sum(logo_churn) / sum(logo_bop)` and orders by `sum(logo_churn) / sum(logo_bop)`
- **THEN** the query succeeds and orders by that measure's values
