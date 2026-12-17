## MODIFIED Requirements

### Requirement: Identifiers are checked against dataset keys
For each dataset's own concept whose identifying expressions in that dataset are all plain fields of it, the identifying fields SHALL be unique by the dataset's declared keys: its primary key, its unique keys and its enforced key sets, a key set that is a subset of the identifying fields making them unique. A mismatch SHALL be reported naming the mapping, the concept, the dataset and the fields, with a suggestion: declaring the fields the primary key when the dataset has none; and otherwise declaring the fields a unique key.

#### Scenario: No key declared
- **WHEN** `validate_datasets` runs for `flights`, whose datasets declare no keys
- **THEN** it reports an identifier mismatch for `AIRCRAFT` and `Aircraft` suggesting `tail_nr` as the primary key, and none for `Model` or `Manufacturer`

#### Scenario: A composite key agrees
- **WHEN** `RUNWAY` declares `designator` and `airport_code` its primary key
- **THEN** no identifier mismatch is reported for `Runway`

#### Scenario: A composite unique key agrees
- **WHEN** `RUNWAY` declares `id` its primary key and `[designator, airport_code]` a unique key
- **THEN** no identifier mismatch is reported for `Runway`
