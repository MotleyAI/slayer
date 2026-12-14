## MODIFIED Requirements

### Requirement: Functions outside the library are rejected

`initcap`, `random`, format-string parsers (`to_date(x, fmt)`, `to_timestamp(x, fmt)`, `strftime`), JSON builders and JSON table functions SHALL NOT be Mode-B functions; a call SHALL fail with the existing unknown-function error. A `TO_DATE` or `TO_TIMESTAMP` of a string literal with an ISO format is read as a literal (`queries/date-functions` › TO_DATE and TO_TIMESTAMP parse ISO strings) and is no format-string parser.

#### Scenario: initcap

- **WHEN** a dimension is `initcap(name)`
- **THEN** the query fails as an unknown function

#### Scenario: A format string over a column

- **WHEN** a dimension is `to_date(code, 'YYYY')`
- **THEN** the query fails as an unknown function
