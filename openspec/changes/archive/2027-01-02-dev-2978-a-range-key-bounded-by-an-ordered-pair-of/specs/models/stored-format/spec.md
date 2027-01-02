## MODIFIED Requirements

### Requirement: Conditions and range keys are stored in the SLAYER entry

A relationship with a condition SHALL be held, whole, in the `SLAYER` entry of its declaring dataset (of the document,
when it crosses models), and SHALL NOT be written to a document's top-level `relationships`, where Ossie would read it
as an equality join. A dataset's `range_keys` SHALL be held in the dataset's `SLAYER` entry, each `start` and `end` as
written: a field name, or a list of field names. A payload holding a
condition or a range key SHALL be version 5, and a payload holding a range key one of whose bounds is a list SHALL be
version 7, the first version that reads one; every other payload SHALL be written as before this change, so that an
entity with neither is saved byte for byte as stored. A version-4 payload SHALL read as version 5 with no condition
and no range key. A relationship's fingerprint SHALL cover its condition. The stored document SHALL stay Ossie-valid.

#### Scenario: A conditioned relationship round-trips

- **WHEN** `orders` with `tier_at_sale` (a condition) and `tier_history` with a range key are saved and loaded
- **THEN** the document's top-level `relationships` holds no entry for `tier_at_sale`, the `SLAYER` entry of `orders`
  holds it with its condition, the `SLAYER` entry of `tier_history` holds the range key, both payloads are version 5,
  the document passes the native validity check, and the loaded datasets equal the saved ones

#### Scenario: A dataset with neither is unchanged

- **WHEN** a dataset with no range key and no conditioned relationship, stored before this change, is loaded and
  saved without edits
- **THEN** its stored text is unchanged and its payloads keep version 4

#### Scenario: A condition is added to a stored relationship

- **WHEN** a relationship stored in the document's `relationships` gains a condition and its dataset is saved
- **THEN** its entry leaves `relationships` and the relationship is held in the `SLAYER` entry; removing the condition
  and saving restores the core entry

#### Scenario: A list bound round-trips

- **WHEN** `levels` with the range key `{key: [account, line], start: [date, seq], end: [next_date, next_seq]}` is
  saved and loaded
- **THEN** its `SLAYER` entry holds both bounds as lists, the payload is version 7, the document passes the native
  validity check, and the loaded dataset equals the saved one

#### Scenario: A range key of single fields keeps its version

- **WHEN** `tier_history`, stored before this change with a version-5 payload, is loaded and saved without edits
- **THEN** its stored text is unchanged, and its bounds stay field names
