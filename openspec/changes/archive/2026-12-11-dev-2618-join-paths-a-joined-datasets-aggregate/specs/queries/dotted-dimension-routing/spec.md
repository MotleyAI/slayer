## MODIFIED Requirements

### Requirement: Fan-out-free tie-break among ambiguous routes
When an anchor is reachable from the population by two or more routes, the reference SHALL resolve if and
only if exactly one of those routes is fan-out-free — every hop provably many-to-one or one-to-one on its
traversal orientation (declared or inverted cardinality, or the hop's traversal-target join columns
cover a unique key on the target). A hop whose oriented cardinality is undetermined and not proven
by a covering unique key is not fan-out-free; a reverse hop over a to-one declaration fans out. A route
consisting of one relationship incident to the population is judged like every other route. Routes SHALL be counted up to
path identity (`queries/references` › Paths that select the same rows are one path): routes that are one path
count once, taken by their shortest member.

#### Scenario: Exactly one fan-out-free route resolves
- WHEN two routes reach the anchor and only one has all-to-one hops
- THEN the reference resolves to the fan-out-free route

#### Scenario: Two fan-out-free routes stay ambiguous
- WHEN two or more routes reach the anchor and two of them are fan-out-free
- THEN the reference is rejected as ambiguous

#### Scenario: Named parallel edges tie-break by oriented safety
- WHEN the only route crosses a pair joined by two named edges, one fan-out-free and one fanning out
- THEN the reference resolves through the fan-out-free edge

#### Scenario: Two fan-out-free routes to the same row are one route
- WHEN two fan-out-free routes reach the anchor and their key equalities select the same anchor row
- THEN the reference resolves to the shorter of them
