## RENAMED Requirements

- FROM: `### Requirement: Parameterized source SQL is not trial-executed`
- TO: `### Requirement: Parameterized source SQL is trial-executed as a query without variables binds it`

## MODIFIED Requirements

### Requirement: Parameterized source SQL is trial-executed as a query without variables binds it

When a raw-`sql` model's `sql` itself contains `{var}` or `{? ?}` placeholders,
the system SHALL trial-execute it bound as a query passing no variables binds it
(`models/schema-drift` › A parameterized sql source is checked as a query without
variables binds it), with the outcomes of a source holding no placeholder: a
reachable rejection refuses the save, an inconclusive verdict warns and saves. A
source that cannot be bound because a `{var}` outside a block has no default, or a
default is no literal in its position, SHALL skip the trial-execute (logging at
informational level) and be persisted, because a placeholder's value is not known at
save time. A source holding a placeholder outside a literal position SHALL be refused
at save before any binding (`queries/variables` › Mode-A surfaces bind variables as
literals). A placeholder that appears only in a column expression or
filter, and not in the model's `sql`, SHALL NOT cause the model `sql` check to be
skipped.

#### Scenario: Parameterized model SQL is skipped and saved

- **WHEN** a raw-`sql` model whose `sql` contains a `{var}` placeholder outside a
  `{? ?}` block, with no default in `query_variables`, is saved
- **THEN** the trial-execute is skipped and the model is persisted

#### Scenario: A placeholder only in a column expression does not skip the model-SQL check

- **WHEN** a raw-`sql` model whose `sql` is static but a `DatasetField.sql` contains a
  `{var}` placeholder is saved, and the static `sql` is invalid for the backend
- **THEN** the model `sql` is still trial-executed and the invalid SQL is
  rejected

#### Scenario: A valid block-bearing source saves

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}` is saved against a
  reachable datasource holding `fx`
- **THEN** the source is trial-executed with the block collapsed and the model is
  persisted

#### Scenario: A broken block-bearing source is refused

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM missing_table WHERE {? recorded_at <= '{as_of}' ?}` is saved
  against a reachable datasource
- **THEN** the save fails with the error a source holding no placeholder gets, and
  the model is not persisted

#### Scenario: A valid source with a defaulted variable saves

- **WHEN** a raw-`sql` model with `sql` `SELECT * FROM fx WHERE currency = '{currency}'`
  and `query_variables: {currency: EUR}` is saved against a reachable datasource
  holding `fx`
- **THEN** the source is trial-executed with `currency` bound to `'EUR'` and the
  model is persisted

#### Scenario: A source broken under its defaults is refused

- **WHEN** a raw-`sql` model with `sql`
  `SELECT * FROM missing_table WHERE currency = '{currency}'` and
  `query_variables: {currency: EUR}` is saved against a reachable datasource
- **THEN** the save fails and the model is not persisted
