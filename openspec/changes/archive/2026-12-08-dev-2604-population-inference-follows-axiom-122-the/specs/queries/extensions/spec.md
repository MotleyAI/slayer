## MODIFIED Requirements

### Requirement: An extension relationship takes part in population inference
For a query omitting `population`, the dimension anchor and row supply (`queries/population`) SHALL be inferred over
the same relationships the query binds with: the stored relationships plus the query object's own extension
relationships, with the same stage shadowing, aliasing and conflict rules. An extension relationship SHALL be able to
make a candidate viable, change which candidate is closest, or create a tie, and a tie it creates SHALL be
refused like any other. An INNER extension relationship SHALL keep restricting the population it declares on, and SHALL
stay invisible to every other query object.

#### Scenario: A tie created by an extension relationship is refused
- **WHEN** an extension relationship gives a second dataset a to-one path to every queried dimension, the second
  dataset and the only stored candidate determining neither each other, and the query omits `population` and has no
  metrics
- **THEN** the query fails with a population inference error of reason tie naming both datasets, and naming either one
  as `population` runs the query

#### Scenario: An extension relationship makes a candidate the dimension anchor
- **WHEN** an extension relationship gives a dataset a to-one path to a queried dimension it could not otherwise
  reach, making it the only closest candidate
- **THEN** the rows of the query without `population` are that dataset's, the same as with it named as `population`

#### Scenario: Another stage's extension does not change inference
- **WHEN** one stage of a query list declares an extension relationship and a later stage omits `population`
- **THEN** the later stage's population is inferred as if the extension did not exist

#### Scenario: An extension targeting a sibling stage
- **WHEN** a stage omitting `population` declares an extension relationship to a sibling stage of its query list
- **THEN** inference neither fails on that target nor sees a relationship the binder does not

#### Scenario: An INNER extension keeps restricting the inferred population
- **WHEN** a query omitting `population` declares an INNER extension relationship
- **THEN** the inferred population keeps only the rows reached along it, as before, and a sibling query object is
  unaffected
