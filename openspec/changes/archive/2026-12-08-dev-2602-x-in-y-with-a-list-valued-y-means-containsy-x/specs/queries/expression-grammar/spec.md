## MODIFIED Requirements

### Requirement: SQL operators and predicates

The grammar SHALL accept, with keywords matched case-insensitively:

- comparison `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`;
- `IS [NOT] NULL`, `IS [NOT] DISTINCT FROM`, `IS [NOT] TRUE`, `IS [NOT] FALSE`;
- `[NOT] IN (<literal>, …)`, a value list;
- `[NOT] IN <list expression>`, list membership per › An unparenthesised IN right-hand side tests list membership;
- `[NOT] BETWEEN a AND b`, meaning `x >= a AND x <= b` (negated: `NOT (x >= a AND x <= b)`);
- `AND`, `OR`, `NOT`;
- `||` string concatenation;
- arithmetic `+`, `-`, `*`, `/`, `%` (the result's sign is the dividend's on every dialect), `**` (power) and unary `-`.

`IS [NOT] DISTINCT FROM` SHALL be a null-safe comparison on every dialect. The deprecated spellings `==` and `IN […]` are accepted per › Legacy spellings keep their meaning.

#### Scenario: BETWEEN and NOT BETWEEN

- **WHEN** a query on `orders` filters `amount BETWEEN 10 AND 20`, and another filters `amount NOT BETWEEN 10 AND 20`
- **THEN** the first keeps exactly the rows with `10 <= amount <= 20` and the second exactly the rows with a non-NULL amount outside that range

#### Scenario: Null-safe comparison

- **WHEN** a query filters `region IS NOT DISTINCT FROM NULL`
- **THEN** it keeps exactly the rows whose region is NULL, on every Tier-1 dialect

#### Scenario: Boolean tests

- **WHEN** a query filters `(amount > 100) IS TRUE` and another `(amount > 100) IS NOT TRUE`
- **THEN** the second keeps the rows the first drops, including rows whose amount is NULL

#### Scenario: Concatenation operator

- **WHEN** a dimension is `{"field": "status || '-' || region", "alias": "tag"}`
- **THEN** each row's `tag` is the two values joined by `-`, and NULL when either is NULL

#### Scenario: Modulo sign

- **WHEN** a measure is `min(-7 % 3)`
- **THEN** it returns `-1` on every Tier-1 dialect

## ADDED Requirements

### Requirement: An unparenthesised IN right-hand side tests list membership

When the right-hand side of `IN` / `NOT IN` is not a parenthesised list, a bracketed list, a `{variable}` placeholder or a single string literal, it SHALL be read as one expression at comparison-operand precedence, and `x IN y` SHALL mean `contains(y, x)` and `x NOT IN y` SHALL mean `NOT contains(y, x)`, list-only per `queries/list-functions` › List-membership spellings take only lists. Every parenthesised, bracketed, placeholder and single-string right-hand side SHALL keep its meaning. `x IN (y)` with a parenthesised item that is not a literal, an array literal or a placeholder SHALL fail at parse time; when the parentheses hold exactly one item, the error SHALL name `x IN y` as the spelling of list membership. The spelling SHALL be SLayer syntax, not Ossie: under `ossie-l3` and in a strict Ossie check it SHALL be refused as `x = ANY(y)` is. Canonical expression text and SLayer SQL text SHALL write a list membership written `x IN y`, `x NOT IN y` or `x = ANY(y)` as `x in y` (negated `not x in y`), or as `x = ANY(y)` when `y`'s text opens with a parenthesis, a bracket, a placeholder or a string, which `in` would read as a value list; either SHALL read back with the same meaning; its result key SHALL be the one `contains(y, x)` gets.

#### Scenario: A list column on the right

- **WHEN** a query on `contractors` filters `'go' IN skills`, and another filters `'go' NOT IN skills`
- **THEN** they keep the rows `contains(skills, 'go')` and `NOT contains(skills, 'go')` keep

#### Scenario: Precedence

- **WHEN** a filter is `'go' IN skills AND team = 'A'`
- **THEN** it means `contains(skills, 'go') AND team = 'A'`

#### Scenario: Parenthesised forms keep their meaning

- **WHEN** filters are `team IN ('A', 'B')`, `skills IN (['go'], ['sql', 'go'])` and `team IN ({teams})`
- **THEN** each keeps its value-list meaning, unchanged

#### Scenario: One parenthesised expression is refused with a hint

- **WHEN** a filter is `'go' IN (skills)`
- **THEN** it fails at parse time naming `'go' IN skills` for list membership

#### Scenario: Parenthesised non-literals stay refused

- **WHEN** a filter is `'go' IN (team || name)` or `'go' IN (team, name)`
- **THEN** it fails at parse time

#### Scenario: Not an Ossie spelling

- **WHEN** a query under `conformance: "ossie-l3"` filters `'go' IN skills`
- **THEN** it fails with `E_INVALID_QUERY`

#### Scenario: Written back as in

- **WHEN** a derived field defined as `'go' IN skills` or as `'go' = ANY(skills)` is canonicalised, and a SLayer SQL statement with `WHERE 'go' IN contractors.skills` is printed
- **THEN** each is written with `in`, reads back with the same meaning, and the statement returns the rows it returned before printing
