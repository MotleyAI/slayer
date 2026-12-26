## ADDED Requirements

### Requirement: Decimals are exact on Spark and Databricks

On Spark, a value typed `Decimal` SHALL be typed, computed and returned as this capability requires of every Tier-1 dialect, on Spark 3.5 and on Spark 4, with no session option. A rounded quotient of exact numbers SHALL be carried to at least `n + 10` fractional digits before the one rounding whenever the operands' integer digits and those `n + 10` digits fit 38 digits, although Spark's own decimal division keeps as few as 6 fractional digits when the result's precision would pass 38; beyond 38 digits Spark SHALL cut fractional digits as Trino and SQL Server do, and the documentation SHALL state it. An overflow SHALL keep the database's behaviour: NULL where ANSI mode is off (Spark 3.5's default), the database's error where it is on. Databricks SHALL render the same SQL.

#### Scenario: The decimal scenarios on Spark
- **WHEN** the exact-decimal scenarios every Tier-1 suite runs run on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every check returns its oracle value, each `Decimal` cell as an exact decimal

#### Scenario: A quotient over a fractional divisor
- **WHEN** `round(CAST(big.small AS DECIMAL(12,2)) / CAST(big.qty AS DECIMAL(7,2)), 2)` is rendered for Spark
- **THEN** the quotient is carried to at least 12 fractional digits before it is rounded once, half away from zero

#### Scenario: A quotient past 38 digits
- **WHEN** `round(sum(big.amount) / sum(big.small), 2)` runs on Spark, `amount` a `DECIMAL(38,10)` and `small` a `DECIMAL(7,2)` column
- **THEN** it returns the oracle's value as an exact decimal, the quotient's fractional digits cut as Spark's decimal division cuts them

#### Scenario: Databricks renders the Spark SQL
- **WHEN** `round(sum(big.small) / sum(big.qty), 2)` is rendered for Databricks
- **THEN** it renders the SQL Spark runs
