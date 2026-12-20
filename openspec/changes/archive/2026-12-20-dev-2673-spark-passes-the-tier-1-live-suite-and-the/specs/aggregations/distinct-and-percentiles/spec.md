## ADDED Requirements

### Requirement: Percentiles are exact on Spark and Databricks

On Spark, `median` and `percentile` SHALL be exact on groups of any size, and `percentile_disc` SHALL return an observed value of any ordered type — a number, a date, a timestamp or text — exactly, on Spark 3.5 and on Spark 4. `percentile_approx` SHALL use the database's own approximate percentile and SHALL be a float. `count_distinct_approx`, the variance and standard-deviation family, `corr` and the covariances, `first` and `last` SHALL return the values every Tier-1 database returns. Databricks SHALL render the same SQL.

#### Scenario: The matrix on Spark
- **WHEN** the distinct-and-percentile matrix runs on a live Spark 3.5 server and a live Spark 4 server
- **THEN** every check returns its oracle value

#### Scenario: Exact median
- **WHEN** `median(amount)` and `percentile(amount, p=0.25)` run over the amounts 1, 2, 3 and 10 on Spark
- **THEN** they return 2.5 and 1.75, and the SQL names no approximate percentile function

#### Scenario: A discrete percentile of a date and of text
- **WHEN** `percentile_disc(order_day, p=0.5)` and `percentile_disc(status, p=0.5)` run on Spark 3.5 and on Spark 4
- **THEN** each returns the observed value ranked at the median, never NULL for a non-empty group, and neither query fails

#### Scenario: Databricks median
- **WHEN** `median(amount)` is rendered for Databricks
- **THEN** the SQL names no approximate percentile function
