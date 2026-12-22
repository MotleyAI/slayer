## ADDED Requirements

### Requirement: Drift clears an enforced non-null that no longer holds
Schema drift SHALL report, as `enforced_not_null:<field>`, and its apply SHALL remove (`remove.enforced_not_null`), each `enforced_not_null` entry whose live column is reported nullable or is gone. A live column whose nullability is unknown SHALL be no evidence: its entry is neither reported nor removed. Drift SHALL never set or clear a field's `not_null`.

#### Scenario: A dropped NOT NULL clears the entry
- **WHEN** `people.enforced_not_null` lists `email` and the live DuckDB column `email` is altered to allow NULL
- **THEN** drift reports `enforced_not_null:email`, applying it removes the entry, and a grain covering `[email]` no longer determines `people` unless `email` declares `not_null`

#### Scenario: Unknown nullability keeps the entry
- **WHEN** `people.enforced_not_null` lists `email` and column reflection cannot state the live column's nullability
- **THEN** drift reports nothing about it and the entry survives an apply

#### Scenario: An author's declaration is never cleared
- **WHEN** a field declares `not_null: true` and its live column is nullable
- **THEN** drift reports nothing about the declaration and it survives an apply
