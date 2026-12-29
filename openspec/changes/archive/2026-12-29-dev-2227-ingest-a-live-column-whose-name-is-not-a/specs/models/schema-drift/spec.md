## ADDED Requirements

### Requirement: Drift compares a field's column by its name and exactness

Schema-drift checks (`validate_datasets`, ingest validation, query-time attribution) and re-ingest SHALL compare each
field with the live column it reads by that column's name and by whether the name is exact or folded, compared by the
database's own name equality. A quoted column and its folded twin SHALL stay two columns, each matched to the field
that reads it. A column whose name is not a plain identifier SHALL match the field that reads it, and SHALL be
reported dropped under that field's name once the live table no longer holds it.

#### Scenario: Dropping a quoted twin
- **WHEN** a Snowflake table holding `FOO` and `"foo"` is ingested as fields `foo` and `foo_2`, and the column `"foo"` is then dropped
- **THEN** `validate_datasets` reports field `foo_2` dropped and not field `foo`, and re-ingesting keeps field `foo` reading `FOO`

#### Scenario: Non-plain names are matched and dropped by name
- **WHEN** a DuckDB table holding `"First Name"` and `"tax.rate"` is ingested, then `"First Name"` is dropped
- **THEN** before the drop `validate_datasets` reports no drift, and after it reports field `First Name` dropped and not field `tax.rate`
