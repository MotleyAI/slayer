## RENAMED Requirements

- FROM: `### Requirement: The CLI prints each deprecation once`
- TO: `### Requirement: The CLI prints each warning once`

## MODIFIED Requirements

### Requirement: The CLI prints each warning once
Within one `slayer` command, each warning SLayer emits as a Python warning SHALL reach the operator as exactly one line, whether or not the command prints a response: a deprecation as its `Deprecated: …` line, any other warning as one `warning: <text>` line, never in Python's warning form. A warning SLayer emits both as a Python warning and on a query's response SHALL print once, with its response warning's text, even when its Python warning's text differs. A warning shown as its line SHALL NOT be printed again from the command's response warnings, and identical lines from the response warnings SHALL print once. A warning carried only on the response — because it emits no Python warning, or because the Python warning was filtered out or already shown earlier in the process — SHALL still print once. A deprecation's Python warning and its structured response warning SHALL carry the same text. This SHALL hold for the response warnings `slayer query`, `slayer compile`, `slayer memory save` and `slayer search` (text output) print, each in its own line form; a warning from a library SLayer uses SHALL print in Python's form, the warnings other commands print from their own results SHALL print as before, and structured JSON output and `slayer inspect`'s rendered document SHALL keep every warning they carry.

#### Scenario: A query with several deprecated forms prints each once
- **WHEN** `slayer query` runs a query using `source_model`, `measures`, `filters`, `to_many_handling: "broadcast"` and the `==` comparison
- **THEN** stderr carries exactly one line per deprecation

#### Scenario: A deprecation carried only on the response prints once
- **WHEN** `slayer query` runs by name a saved query stored with `to_many_handling: "broadcast"` on two stages
- **THEN** stderr carries the broadcast deprecation exactly once

#### Scenario: memory save prints each deprecation once
- **WHEN** `slayer memory save --query` is given a query using `source_model` and `measures`
- **THEN** the output carries each deprecation exactly once

#### Scenario: search prints a renamed label once
- **WHEN** `slayer search` runs with a `--cypher-filter` using the pre-2.0 label `:Model`
- **THEN** the text output carries the label's deprecation exactly once

#### Scenario: search JSON keeps its warnings
- **WHEN** `slayer search --format json` runs with a `--cypher-filter` using `:Model`
- **THEN** the JSON response's `warnings` carries the label's deprecation

#### Scenario: Filtered Python warnings still leave one line
- **WHEN** a deprecated query runs with Python's warnings filtered out, or runs a second time in the same process
- **THEN** each deprecation still prints exactly once

#### Scenario: A warning that is not a deprecation still prints
- **WHEN** `slayer query --dry-run` runs a query reading a DateTime field with no source time zone under a query `time_zone`
- **THEN** stderr carries the time-zone warning exactly once, as one line starting `warning: `, and no line in Python's warning form

#### Scenario: A warning whose two channels word it differently prints once
- **WHEN** `slayer query` runs a query whose response carries a broadcast-grain warning
- **THEN** stderr carries exactly one line for it, starting `warning: ` and holding the response warning's text

#### Scenario: A warning on no response prints as one line
- **WHEN** a command that prints no query response, such as `slayer import-osi`, meets a warning SLayer emits only as a Python warning
- **THEN** stderr carries it exactly once, as one line starting `warning: `

#### Scenario: A library's warning keeps Python's form
- **WHEN** a library SLayer uses emits a warning during a command, a `FutureWarning` among them
- **THEN** it prints in Python's warning form, as before, and never as a `Deprecated: …` line

#### Scenario: Identical response warnings print once
- **WHEN** a query's response carries the same non-deprecation warning text twice
- **THEN** stderr carries that `warning: ` line once

#### Scenario: A spelling deprecation has one wording
- **WHEN** a query uses a deprecated Mode-B spelling
- **THEN** its Python warning's text equals its structured response warning's text
