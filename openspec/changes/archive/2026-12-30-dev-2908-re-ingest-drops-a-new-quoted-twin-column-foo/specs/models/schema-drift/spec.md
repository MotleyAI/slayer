## MODIFIED Requirements

### Requirement: Drift compares a field's column by its name and exactness

Schema-drift checks (`validate_datasets`, ingest validation, query-time attribution) and re-ingest SHALL compare each
field with the live column it reads by that column's name and by whether the name is exact or folded, compared by the
database's own name equality. A quoted column and its folded twin SHALL stay two columns, each matched to the field
that reads it. A column whose name is not a plain identifier SHALL match the field that reads it, and SHALL be
reported dropped under that field's name once the live table no longer holds it. Re-ingest SHALL add a live column
unless a stored field's column is that exact column: the column a base field reads, or the column a derived field's
name denotes; a field's name alone SHALL NOT cover a column.

#### Scenario: Dropping a quoted twin
- **WHEN** a Snowflake table holding `FOO` and `"foo"` is ingested as fields `foo` and `foo_2`, and the column `"foo"` is then dropped
- **THEN** `validate_datasets` reports field `foo_2` dropped and not field `foo`, and re-ingesting keeps field `foo` reading `FOO`

#### Scenario: Non-plain names are matched and dropped by name
- **WHEN** a DuckDB table holding `"First Name"` and `"tax.rate"` is ingested, then `"First Name"` is dropped
- **THEN** before the drop `validate_datasets` reports no drift, and after it reports field `First Name` dropped and not field `tax.rate`

#### Scenario: Adding a quoted twin
- **WHEN** a Snowflake or Oracle dataset with base field `foo` reading `FOO` is re-ingested after the table gains `"foo"`
- **THEN** field `foo_2` reading `"foo"` is added, `foo` keeps reading `FOO`, and a second re-ingest changes nothing

#### Scenario: A renamed base field does not cover its name's column
- **WHEN** a stored field `amount_col` reads `amount` and the table gains a column `amount_col`
- **THEN** re-ingest adds field `amount_col_2` reading `amount_col`, and a second re-ingest changes nothing

#### Scenario: A derived field covers the column its name denotes
- **WHEN** a Snowflake dataset holds a derived field `FOO` and the table has `FOO`, or holds a derived field `foo` and the table has `FOO` and `"foo"`
- **THEN** re-ingest adds no field for `FOO`, and in the second case adds field `foo_2` reading `"foo"`
