## MODIFIED Requirements

### Requirement: Exactness holds within the database's decimal precision

A `Decimal` result SHALL be exact as long as it fits the database's decimal type. An overflow the database reports SHALL reach the caller as its error. On ClickHouse, a `Decimal` product SHALL be computed with its operands widened to the widest decimal, and a `Decimal` `%` SHALL be computed with a divisor of the dividend's scale, so that neither returns a wrong number silently. The documentation SHALL state that Trino, SQL Server and Oracle cut fractional digits from a result whose precision would pass 38 digits.

#### Scenario: A ClickHouse product does not wrap
- **WHEN** `big.amount * big.amount` runs on ClickHouse for row `A`
- **THEN** the value is `152415787532388345526596758146624.78024691340000000001`

#### Scenario: A ClickHouse modulo across scales
- **WHEN** `sum(big.small) % 3` and `big.small % 3` run on ClickHouse
- **THEN** the values are `2.34` and, for row `A`, `1.00`

#### Scenario: An overflow is an error
- **WHEN** `big.amount * big.amount` runs on DuckDB for row `A`
- **THEN** the query fails with the database's overflow error, and no value is returned
