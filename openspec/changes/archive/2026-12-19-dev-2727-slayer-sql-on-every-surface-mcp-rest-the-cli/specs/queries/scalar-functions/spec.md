## MODIFIED Requirements

### Requirement: The strict binding admits exactly the Ossie functions that run

Under `conformance="ossie"`, a scalar function call SHALL be admitted exactly when Ossie Layer 1 defines that spelling at that argument count and SLayer evaluates it with Ossie's meaning. Among the functions this capability adds, that is `IF`, `IFF`, `NVL`, `NVL2`, `ZEROIFNULL`, `NULLIFZERO`, `STARTSWITH`, `ENDSWITH`, `CHARINDEX` (2), `TRUNC` and `TRUNCATE` (2), `TO_DATE` and `TO_TIMESTAMP` (1), `RADIANS`, `DEGREES`, `REGEXP_COUNT` (2), `EXTRACT` / `DATE_PART` with `DAYOFWEEK` and `MILLISECOND`, and `TIMESTAMP_NTZ` literals. Every other call SHALL raise `E_INVALID_QUERY` and answer under `slayer` where it is SLayer syntax.

#### Scenario: New Ossie functions are admitted

- **WHEN** strict queries' filters use each of `IF(orders.amount > 20, 1, 0) = 1`, `NVL(orders.note, 'x') = 'x'`, `TRUNC(orders.amount, 1) > 0`, `TO_DATE('2024-01-15') < orders.order_date`, `EXTRACT(MILLISECOND FROM orders.created_at) = 0` and `orders.created_at > TIMESTAMP_NTZ '2024-01-01 00:00:00'`
- **THEN** each answers with the rows Ossie defines

#### Scenario: Non-Ossie arities and spellings are refused

- **WHEN** strict queries' filters use `TRUNC(orders.amount) = 0`, `TRUNCATE(orders.amount) = 0`, `TRUNCATE(orders.amount, 1, 2) = 0`, `CHARINDEX('d', orders.status, 2) = 0`, `REGEXP_COUNT(orders.status, 'n', 'i') = 2`, `starts_with(orders.status, 'p')` and `DAYOFWEEK(orders.created_at) = 1`
- **THEN** each fails with `E_INVALID_QUERY`
