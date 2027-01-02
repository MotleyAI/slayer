## ADDED Requirements

### Requirement: as_of(n) reads one value of the instant

Inside a relationship's condition, `as_of(n)` SHALL be the n-th value of the instant that `as_of()` reads, counting
from 1: `as_of(1)` the first value, `as_of(2)` the second. `as_of()` SHALL be `as_of(1)`. `as_of(n)` SHALL be valid
wherever `as_of()` is and refused wherever `as_of()` is. `n` SHALL be a positive integer literal: saving SHALL refuse
`as_of(0)`, a negative or fractional `n`, and any `n` that is not a literal, with a typed error saying that the index
counts from 1. A reference crossing a relationship whose condition reads `as_of(n)` with `n` greater than the number
of values of the instant its path carries SHALL be refused with a typed error naming the relationship, the index and
that number, and saying that the index counts from 1. A hop whose own instant is built from `as_of(…)` values SHALL
bind that instant for later hops. The help topics and the documentation of conditions SHALL state that the index
counts from 1.

#### Scenario: A date-ranged table after a hop on date and sequence

- **WHEN** a stage `k(account, line, day, seq)` reaches `levels` by the interval hop `cur` on the instant
  `(day, seq)`, `levels.at` joins `price` on `[product, tier]` with condition
  `as_of() >= at.valid_from and (at.valid_to is null or as_of() < at.valid_to)`, and a query reads `price.fee` across
  `cur` and `at`
- **THEN** each step reads the `price` version in effect on its `day`

#### Scenario: The second value

- **WHEN** `levels.other` joins `other_log`, whose range key is on `[date, seq]`, with condition
  `(as_of(1) > other.date or (as_of(1) = other.date and as_of(2) >= other.seq)) and (other.next_date is null or as_of(1) < other.next_date or (as_of(1) = other.next_date and as_of(2) < other.next_seq))`
- **THEN** the hop is an interval hop, each step reads the `other_log` row in effect at its `(day, seq)`, and a hop
  after it reading `as_of(2)` reads the step's `seq`

#### Scenario: as_of() and as_of(1) are one value

- **WHEN** two relationships differ only in writing `as_of()` and `as_of(1)`
- **THEN** a query across either returns the same rows

#### Scenario: An index beyond the instant

- **WHEN** a path's nearest earlier interval hop has the instant `order_date`, and a later relationship `r` on it
  reads `as_of(2)`
- **THEN** the reference is refused with a typed error naming `r`, the index 2 and the instant's one value, and
  saying that the index counts from 1

#### Scenario: A zero index

- **WHEN** a relationship's condition reads `as_of(0)`
- **THEN** the save is refused with a typed error naming the relationship and saying that the index counts from 1

#### Scenario: An index that is not a literal

- **WHEN** a relationship's condition reads `as_of(n_versions)`, `n_versions` a field
- **THEN** the save is refused with a typed error naming the relationship

#### Scenario: A shorter instant carries fewer values

- **WHEN** a path reaches `levels` by a hop testing the one value `last_day` against the range key on `[date, seq]`,
  and a later relationship reads `as_of(2)`
- **THEN** the reference is refused as an index beyond the instant
