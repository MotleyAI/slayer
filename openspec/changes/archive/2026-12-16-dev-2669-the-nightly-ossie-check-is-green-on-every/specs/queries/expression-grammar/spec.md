## ADDED Requirements

### Requirement: Comparisons do not chain

A comparison (`=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`), an `IS` test, an `IN` test, a `BETWEEN` test or a `LIKE` / `ILIKE` test SHALL NOT take another of these as an unparenthesised operand, in every Mode-B position and under every conformance: such an expression SHALL fail at parse time with an error stating that chained comparisons are not supported and how to write them. A parenthesised comparison SHALL be an ordinary boolean operand, and comparisons joined by `AND` / `OR` or passed as separate arguments SHALL NOT count as chained.

#### Scenario: A chained comparison is refused

- **WHEN** a filter is `a = b = c`, `x IS NOT NULL = TRUE`, `x NOT IN (1, 2) = TRUE`, `x NOT BETWEEN 1 AND 2 = TRUE`, `FALSE = NULL IS NULL` or `x = y NOT IN (1, 2)`
- **THEN** each fails at parse time with an error stating that chained comparisons are not supported

#### Scenario: Parenthesised comparisons parse

- **WHEN** a filter is `(a = b) = c`, `(x IS NOT NULL) = TRUE` or `a = b AND b = c`, and a dimension is `coalesce(x > 0, y > 0)`
- **THEN** each parses, the first meaning a comparison of the boolean `a = b` with `c`
