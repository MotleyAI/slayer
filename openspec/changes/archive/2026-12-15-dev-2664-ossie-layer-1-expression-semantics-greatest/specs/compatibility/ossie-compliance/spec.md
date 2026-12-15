## ADDED Requirements

### Requirement: Layer 1 rows pin the re-vendored expression semantics
The Layer 1 construct table SHALL hold rows whose expected values tell Ossie's meaning apart from the engines' common alternatives, each declared pass on every Tier-1 database:
- `GREATEST` and `LEAST` with a NULL argument, in the first and in a middle position, with two and with three arguments, yielding NULL;
- `ROUND` of an exact floating-point tie, at zero and at two digits, positive and negative, including a tie produced by true division of an exact value;
- `DAYOFWEEK` of a Sunday yielding `7`, through each spelling the table has for it;
- `DATEDIFF` on the spec's examples: `month` and `year` from `2015-12-31` to `2016-01-01` yielding `1`, `month` within one month yielding `0`, `day` between `TIMESTAMP_NTZ '2026-01-01 23:59:59'` and `TIMESTAMP_NTZ '2026-01-02 00:00:01'` yielding `1`, a reversed range yielding `-1`, and `week` across a `DATE_TRUNC('week', …)` boundary yielding `1`.

No gap SHALL name the issue that brings these constructs to the frozen spec.

#### Scenario: A NULL argument row passes everywhere
- **WHEN** the Layer 1 table runs on each Tier-1 database
- **THEN** its `GREATEST` and `LEAST` rows with a NULL argument yield NULL on every one

#### Scenario: A floating-point tie row passes everywhere
- **WHEN** the Layer 1 table runs on MySQL and on ClickHouse
- **THEN** its `ROUND` rows of exact floating-point ties yield the value away from zero

#### Scenario: The re-vendored query cases pass
- **WHEN** query cases `greatest_least_null` and `numeric_semantics` run on each Tier-1 database under both conformances
- **THEN** every query of each returns its expected table, and no declaration marks one a gap
