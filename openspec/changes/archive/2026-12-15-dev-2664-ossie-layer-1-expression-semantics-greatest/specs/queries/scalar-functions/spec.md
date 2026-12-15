## RENAMED Requirements

- FROM: `### Requirement: greatest and least ignore NULLs`
- TO: `### Requirement: greatest and least are NULL when any argument is NULL`

## MODIFIED Requirements

### Requirement: greatest and least are NULL when any argument is NULL

`greatest(a, b, …)` and `least(a, b, …)` SHALL return NULL when any argument is NULL, and otherwise the greatest / least argument, as Ossie defines them (SQL:2023 feature T054), on every dialect that translates them and in every position: a dimension, a metric's argument, a filter, a field definition and a SLayer SQL statement. A stored expression SHALL take this meaning without being rewritten. The result's logical type SHALL be the one its arguments derive, unchanged by the NULL rule.

#### Scenario: NULL in any position

- **WHEN** dimensions are `greatest(a, b, c)` and `least(a, b, c)` over rows `(NULL, 2, 1)`, `(3, NULL, 1)`, `(1, 2, NULL)`, `(NULL, NULL, NULL)` and `(1, 2, 3)`
- **THEN** they yield NULL for the first four rows and `3` and `1` for the last, on every Tier-1 dialect

#### Scenario: A NULL result is not counted

- **WHEN** a metric is `count(greatest(a, b))` over four rows of which two have `b` NULL
- **THEN** it yields `2` on every Tier-1 dialect

#### Scenario: Every dialect propagates NULL

- **WHEN** `greatest(a, b)` and `least(a, b)` with `b` NULL are rendered for each dialect SLayer registers
- **THEN** each executes to NULL where the database runs in-process or in the gate, and each emitted SQL returns NULL for a NULL argument on its database

#### Scenario: The NULL rule keeps the result type

- **WHEN** `greatest` and `least` take two DECIMAL, two DOUBLE, two DATE, a DATE and a TIMESTAMP, two times of day, and a TEXT and an INT argument
- **THEN** each result has the logical type and non-NULL value it had before this rule, and a NULL argument makes it NULL

### Requirement: Division and rounding follow Ossie's numeric semantics

On every Tier-1 dialect, `/` SHALL be true division: the quotient keeps its fractional part whatever the operand types, two INT operands included. Two-argument `round(x, d)` over an exact-numeric (DECIMAL) `x` SHALL break an exact tie away from zero. For a floating-point `x`, a value exactly halfway as stored SHALL round away from zero too; a value that is not exactly halfway in binary (such as `2.675`) SHALL round to the nearer result as the database computes it, which is best effort near a tie, and this is documented. A negative `d` SHALL round to the left of the decimal point on every Tier-1 dialect: `round(x, -k)` is the multiple of 10 to the power `k` nearest `x`, with the same tie rule. One-argument `round(x)` SHALL mean `round(x, 0)`, with the result type `round(x)` has. The digits argument `d` of `round(x, d)` and `trunc(x, d)` SHALL be an integer: a literal that is not a whole number SHALL be rejected at plan time with a typed error naming the function and the argument, and a non-literal `d` SHALL be of an integer type, else rejected the same way.

#### Scenario: Integer operands divide exactly

- **WHEN** a dimension is `i / 2` over INT rows holding `5`, `-5` and `4`
- **THEN** it yields `2.5`, `-2.5` and `2` on every Tier-1 dialect

#### Scenario: Decimal ties round away from zero

- **WHEN** dimensions are `round(d, 0)` and `round(e, 2)` over DECIMAL columns, `d` holding `2.5` and `-2.5` and `e` holding `0.125` and `-0.125`
- **THEN** they yield `3`, `-3`, `0.13` and `-0.13` on every Tier-1 dialect

#### Scenario: Floating-point ties round away from zero

- **WHEN** dimensions are `round(f, 0)` and `round(g, 2)` over DOUBLE columns, `f` holding `2.5` and `-2.5` and `g` holding `0.125` and `-0.125`
- **THEN** they yield `3`, `-3`, `0.13` and `-0.13` on every Tier-1 dialect, MySQL and ClickHouse included

#### Scenario: A tie of a true quotient rounds away from zero

- **WHEN** a dimension is `round(sal / 100, 0)` and another `round(-sal / 100, 0)` over a DECIMAL `sal` holding `1250.00`
- **THEN** they yield `13` and `-13` on every Tier-1 dialect

#### Scenario: A value just below a tie rounds toward it

- **WHEN** a dimension is `round(f, 0)` over DOUBLE rows holding `0.49999999999999994` and `2.4999999999999996`
- **THEN** it yields `0` and `2` on every Tier-1 dialect

#### Scenario: One-argument round is round to zero digits

- **WHEN** a dimension is `round(f)` over DOUBLE rows holding `2.5` and `-2.5`, and `round(i)` over an INT row holding `7`
- **THEN** they yield `3`, `-3` and `7` on every Tier-1 dialect, each with the result type `round` gave it before this rule

#### Scenario: Negative digits round left of the decimal point

- **WHEN** dimensions are `round(i, -2)` over INT rows holding `1250`, `-1250` and `1249`, and `round(d, -1)` over a DECIMAL row holding `1234.5678`
- **THEN** they yield `1300`, `-1300`, `1200` and `1230` on every Tier-1 dialect, SQLite included

#### Scenario: Digits must be whole

- **WHEN** a dimension is `round(x, 1.5)`, `trunc(x, 1.5)`, `round(x, ratio)` or `trunc(x, ratio)` with `ratio` a DOUBLE column
- **THEN** each query fails at plan time with a typed error naming the function and its digits argument

#### Scenario: Integer column digits

- **WHEN** a dimension is `trunc(x, n)` with `n` an INT column, over a row holding `x` = `2.789` and `n` = `2`
- **THEN** it yields `2.78` on every Tier-1 dialect
