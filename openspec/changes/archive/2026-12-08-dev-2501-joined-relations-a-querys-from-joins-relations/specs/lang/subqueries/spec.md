## REMOVED Requirements

### Requirement: A correlation that is not an equality is refused
**Reason**: every correlated subquery is evaluated: a correlation that is not an equality to an outer column is
decorrelated onto a joined relation (`lang/query-results` › A correlated subquery of any correlation is evaluated), and
an operand of `IN`, `NOT IN` or a quantified comparison is read as any other expression.
**Migration**: none; each form this requirement refused now returns SQL's rows.
