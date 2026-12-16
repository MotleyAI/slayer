## ADDED Requirements

### Requirement: A repeated order key orders once
When a query's order — declared, or the default order by its dimensions — holds an order key whose value is the value of an earlier key of the same order (the same projected column or expression, written bare or under an alias), the repeat SHALL NOT be ordered again, whatever its direction or NULLs placement; the first occurrence keeps its direction and NULLs placement. The result SHALL hold the same rows in the same order on every database.

#### Scenario: A field selected bare and aliased answers on SQL Server
- **WHEN** a query projects `customers.region` and `{"field": "customers.region", "alias": "area"}` with metrics and declares no `order`, on SQL Server and on DuckDB
- **THEN** each returns its rows ordered by region, with no column ordered twice in the statement

#### Scenario: A repeated key with another direction
- **WHEN** a query declares `order: [{"field": "status", "direction": "asc"}, {"field": "status", "direction": "desc"}]`
- **THEN** rows are ordered by `status` ascending, the same as with the first entry alone

#### Scenario: Distinct expressions are both ordered
- **WHEN** a query declares `order` on `status` and then on `lower(status)`
- **THEN** both keys are ordered
