## ADDED Requirements

### Requirement: Reading does not depend on the pyparsing release

On every pyparsing release the package's dependency constraint allows, Mode-B text SHALL read to the same tree or fail with the same error. The work of reading SHALL grow at most linearly with the text's nesting depth and with its number of operators. At Python's default recursion limit (1000), text SHALL read with parentheses nested up to the nesting limit (32), with at least 29 nested calls, 26 nested `CASE` expressions or 25 nested `coalesce` calls, and with operator chains of at least 800 `NOT`s, 800 `OR`-joined comparisons, 800 unary minuses, 400 `**` and 400 `||`. An operator missing its right operand SHALL fail the expression it belongs to, so the error names the construct that needed that expression.

#### Scenario: The same reading at the floor and at the newest release

- **WHEN** the grammar's tests run with pyparsing at the lowest release the constraint allows, and again at the newest release
- **THEN** they pass on both, with the same trees and the same error messages

#### Scenario: Work grows linearly with nesting and chain length

- **WHEN** an expression is read at size n and at size 2n, for nested parentheses, nested calls, a chain of each arithmetic operator, `AND` / `OR` / `NOT` chains, and mixed expressions combining `::` casts with comparisons, `IN`, `BETWEEN` and `LIKE` inside boolean chains
- **THEN** the operands attempted at size 2n are at most twice those at size n, plus a constant

#### Scenario: Deep nesting at the default recursion limit

- **WHEN** the recursion limit is 1000 and an expression nests 32 parentheses, 29 calls, 26 `CASE` expressions or 25 `coalesce` calls
- **THEN** it reads
- **AND** an expression nesting 33 parentheses is refused with "parentheses nest more than 32 deep"

#### Scenario: Long operator chains at the default recursion limit

- **WHEN** the recursion limit is 1000 and an expression chains 800 `NOT`s, 800 `OR`-joined comparisons, 800 unary minuses, 400 `**` or 400 `||`
- **THEN** it reads

#### Scenario: A dangling operator

- **WHEN** a measure is `sum(a) FILTER (WHERE a > 1 AND )`
- **THEN** it is refused with "FILTER (WHERE …) needs a condition."
- **WHEN** a filter is `a and`
- **THEN** it is refused with "unexpected end of expression at column 6."
- **WHEN** a measure is `abs(a +)`
- **THEN** it is refused with "syntax error at column 8, near ')'."
