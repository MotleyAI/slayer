## Why

Re-ingest silently drops a new live column whenever a stored field's logical name equals the column's exact name, or
the new column's field name equals a column a stored field reads exactly. On Snowflake and Oracle a stored base field
`foo` (reading `FOO`) never gains the quoted twin `"foo"`; the same drop hits a renamed base field (`amount_col`
reading `amount`) when the table gains `amount_col`. The coverage check compares logical names with exact live column
names, which system principle 15 forbids.

## What Changes

- Re-ingest decides whether a live column is new by exact column only: it is covered iff it is a stored field's live
  column (the column a base field reads, or the column a derived field's name denotes). A field's name alone never
  covers a column; a name clash is renamed `<name>_<n>`, keeping the exact expression.
- The additive merge and the primary-key gap-fill share that one rule.
- The Snowflake `column_names` integration fixture commits its seed rows.
- A live check on Snowflake and Oracle pins re-ingest adding a quoted twin.

## Capabilities

### New Capabilities

### Modified Capabilities
- `models/schema-drift`: "Drift compares a field's column by its name and exactness" gains the rule that re-ingest
  adds a live column no stored field's column is, and scenarios for an added quoted twin, a renamed base field and a
  derived field.

## Impact

- `slayer/live_schema/ingestion.py`: `_additive_merge_existing`, `_live_key_lands_whole`.
- Tests: `tests/test_column_names.py`, `tests/integration/_column_names.py`,
  `tests/integration/test_integration_snowflake.py`, `tests/integration/test_integration_oracle.py`.
- Stored datasets: a re-ingest may add fields it previously dropped (e.g. `foo_2`, `amount_col_2`).
