## RENAMED Requirements

- FROM: `### Requirement: Query table output applies number formats`
- TO: `### Requirement: Query output applies number formats only with --formatted`

## MODIFIED Requirements

### Requirement: Query output applies number formats only with --formatted
`slayer query`, in its query and `--sql` forms, SHALL write each cell in its text form in table output and in its
JSON form under `--format json` (`results/value-encoding`). With `--formatted`, each numeric cell whose column or
measure has a number format SHALL be rendered through that format: table output SHALL show its display text, and
`--format json` SHALL carry that text as a JSON string, in both the object shape and the positional shape of
`--result-binding sql`. Every other cell SHALL keep its usual form.

#### Scenario: Currency measure in table and JSON output
- **WHEN** a query returns a measure whose format is currency with precision 2 and value `193647.33`
- **THEN** the table cell shows `193647.33` and the JSON output carries the number `193647.33`

#### Scenario: --formatted table output
- **WHEN** that query runs with `--formatted`, grouped by a text dimension
- **THEN** the measure's table cell shows `$193.65K` and the text cell shows its plain value

#### Scenario: --formatted JSON output
- **WHEN** that query runs with `--formatted --format json`, once in the object shape and once with
  `--conformance ossie --result-binding sql`
- **THEN** the measure's value is the JSON string `"$193.65K"` in both shapes, and every other cell keeps its JSON
  form

#### Scenario: A SQL statement takes --formatted
- **WHEN** `slayer query --sql` runs a statement returning that measure, once without and once with `--formatted`
- **THEN** the table cell shows `193647.33` and then `$193.65K`
