# cli/commands Specification

## Purpose
Defines the `slayer` command line's user-facing contract: how errors are reported, the version and
debug flags, the search and sample-refresh command shapes, and how query results print as a table.

## Requirements

### Requirement: CLI errors are one line on stderr
When any `slayer` command fails with an exception, the CLI SHALL print exactly one line to stderr
and exit with status 1, printing no traceback. A SLayer error SHALL print as `Error: <message>`. A
validation error SHALL print as `Error: <count> validation error(s) for <model>: <location>: <reason>`,
listing every failing field as `<location>: <reason>` separated by `; ` — the location's parts joined by
dots, list positions included — up to ten fields followed by `…and <n> more` when there are more; an entry
with no location (a refusal of the whole object, such as an unknown key) SHALL print as its reason alone; it
SHALL NOT echo the rejected input values. Any other exception SHALL print as `Error: <exception class>:
<message> (rerun with --debug for the traceback)`. Every error message a command prints SHALL go to
stderr, never stdout. An interrupt or an explicit exit SHALL keep its own behaviour.

#### Scenario: A failing query prints one line
- **WHEN** `slayer query` runs a query whose dimension no join path reaches
- **THEN** stderr holds one line starting `Error: ` with the SLayer error's message, stdout is empty
  of error text, and the exit status is 1

#### Scenario: An unexpected error names its class and the debug flag
- **WHEN** a command fails with a database driver error
- **THEN** stderr holds one line naming the exception class, its message and `--debug`, and the exit
  status is 1

#### Scenario: A validation error names its fields
- **WHEN** `slayer query '{"population": "orders", "metrics": ["count(orders.*)"], "limit": "ten", "offset": "two"}'` runs
- **THEN** stderr holds one line naming `limit` and `offset`, each with the reason it failed, and the exit
  status is 1

#### Scenario: An unknown key names the key
- **WHEN** `slayer query '{"populaton": "orders", "metrics": ["count(orders.*)"]}'` runs
- **THEN** stderr holds one line naming `populaton` and the keys a query takes, with no empty location, and
  the exit status is 1

#### Scenario: A nested validation error names its path
- **WHEN** a query fails validation inside its second metric
- **THEN** the error line names the failing field by its dotted path including the list position

#### Scenario: Rejected values are not echoed
- **WHEN** a query fails validation on a field whose value is a secret-looking string
- **THEN** the error line names the field and the reason but not the value

### Requirement: --debug shows the traceback
Every `slayer` command SHALL accept `--debug`, written before or after the command and its
subcommand; with it, a failing command SHALL print the full traceback.

#### Scenario: --debug in any position
- **WHEN** a failing command runs as `slayer --debug query …`, as `slayer query … --debug`, or as
  `slayer datasources refresh-samples --debug`
- **THEN** each prints the full traceback

### Requirement: slayer --version
`slayer --version` SHALL print `slayer <installed package version>` and exit with status 0.

#### Scenario: Version is printed
- **WHEN** `slayer --version` runs
- **THEN** stdout is `slayer <version>`, where `<version>` is the installed `motley-slayer` version

### Requirement: search takes its question positionally
`slayer search` SHALL accept the free-text question as an optional positional argument and SHALL keep
accepting it as `--question`; giving both SHALL fail as a CLI error. A positional question equal to
`refresh-samples` SHALL fail with an error telling the user to run `slayer datasources
refresh-samples`.

#### Scenario: Positional question
- **WHEN** `slayer search revenue` runs
- **THEN** it returns the same results as `slayer search --question revenue`

#### Scenario: The moved command's old spelling fails loudly
- **WHEN** `slayer search refresh-samples` runs
- **THEN** it exits with status 1 and its error names `slayer datasources refresh-samples`

### Requirement: Sample refresh is a datasources command
`slayer datasources refresh-samples` SHALL re-profile and persist sample values for table-backed
models, optionally limited to one datasource (`--data-source`) and to named models (`--dataset`,
repeatable), printing text or, with `--format json`, a JSON result envelope. A named model that does
not resolve in scope SHALL make the command exit with status 1. It SHALL NOT write anything other
than the refreshed sample values.

#### Scenario: Refresh one model
- **WHEN** `slayer datasources refresh-samples --data-source jaffle_shop --dataset orders` runs
- **THEN** `orders`' sample values are refreshed and persisted and the command exits 0

#### Scenario: Unknown model
- **WHEN** `slayer datasources refresh-samples --data-source jaffle_shop --dataset nope --format json`
  runs
- **THEN** the JSON envelope lists `jaffle_shop.nope` as unresolved and the exit status is 1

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

### Requirement: export-osi writes an Ossie document
`slayer export-osi --datasource X --out <file>` SHALL write the datasource's semantic model as one Ossie document to `<file>` (`importers/osi-export`), as JSON when the file name ends in `.json` and as YAML otherwise, and SHALL print the export report. `--datasets` SHALL limit the export to the named datasets, and `--no-extensions` SHALL omit the `SLAYER` extensions. An unknown datasource or an unknown dataset name SHALL fail as a CLI error and write no file.

#### Scenario: Export to YAML
- **WHEN** `slayer export-osi --datasource jaffle_shop --out shop.osi.yaml` runs
- **THEN** `shop.osi.yaml` holds a YAML Ossie document of the datasource's semantic model, the report is printed, and the exit status is 0

#### Scenario: Unknown model
- **WHEN** `slayer export-osi --datasource jaffle_shop --datasets nope --out shop.osi.yaml` runs
- **THEN** stderr holds one `Error: ` line naming `nope`, no file is written, and the exit status is 1

### Requirement: datasources create --ingest runs the idempotent ingest
`slayer datasources create <url> --ingest` SHALL ingest the new datasource exactly as `slayer ingest` would with the same scope flags (`--schema`, `--all-schemas`, `--include`, `--exclude`, `--no-views`, `--surface-internals`): it SHALL create missing datasets and additively merge existing ones, never overwriting a stored dataset's user metadata, and SHALL NOT ask before touching stored datasets. It SHALL print the result as `slayer ingest` does (`Created:` / `Updated:` lines, then the description, drift, skipped, skipped-schema, key-read-failure, hidden, broken-dependent and error sections). Once the datasource is saved, it SHALL exit 0 whatever the ingest reports — skipped objects, per-dataset errors, or nothing ingested. An exception raised by the ingest SHALL print one `Ingestion failed: <message>` error and exit 1, the datasource staying created. `slayer datasources create demo --ingest` SHALL print its ingest result the same way and follow the same exit rules.

#### Scenario: Fresh create
- **WHEN** `slayer datasources create sqlite:///app.db --ingest` runs against a database with tables `a` and `b`
- **THEN** datasets `a` and `b` are stored, the output has `Created: a` and `Created: b` lines, and the exit status is 0

#### Scenario: Re-create keeps dataset edits
- **WHEN** dataset `a` of datasource `app` is stored with a user-written description, and `slayer datasources create sqlite:///app.db --name app --ingest --yes` runs again
- **THEN** dataset `a` keeps its user-written description, no prompt mentions overwriting datasets, and the exit status is 0

#### Scenario: Skipped object
- **WHEN** `slayer datasources create <url> --ingest` runs and one object cannot be modelled
- **THEN** the output lists it under `Skipped`, and the exit status is 0

#### Scenario: Ingest raises
- **WHEN** the ingest raises after the datasource is saved
- **THEN** stderr has one `Ingestion failed:` error line, the exit status is 1, and the datasource is stored

#### Scenario: Demo create prints like any ingest
- **WHEN** `slayer datasources create demo --ingest` runs on empty storage
- **THEN** the output has a `Created: <dataset>` line for each demo dataset, no `Ingested:` line, and the exit status is 0

#### Scenario: Demo ingest output matches slayer ingest
- **WHEN** the same ingest result is printed by `slayer datasources create demo --ingest`, `slayer datasources create <url> --ingest`, `slayer ingest` and the MCP startup ingest
- **THEN** all four print the same `Created:` / `Updated:` lines and report sections

### Requirement: The empty-ingest message needs an empty result
`slayer ingest` and `slayer datasources create --ingest` SHALL print the "No tables or views found" message only when the ingest reports nothing at all: no live objects, no dataset changes, no drift, no skipped objects or schemas, no failed key reads, no hidden internals, no broken dependents, no errors and no imported description. Otherwise they SHALL print the result's sections. `slayer ingest` SHALL keep exiting 1 on an empty result or on any skip or error.

#### Scenario: Every requested schema skipped
- **WHEN** `slayer ingest --datasource ds --schema missing` runs and the requested schema is skipped with a reason
- **THEN** the output lists `missing` under `Skipped schemas` with its reason, and does not say "No tables or views found"

#### Scenario: Truly empty
- **WHEN** `slayer ingest` runs against a schema with no tables or views
- **THEN** the output says "No tables or views found" and the exit status is 1

### Requirement: semantic-models lists, shows and deletes documents
`slayer semantic-models list [--datasource X]` SHALL print each stored document's datasource, name and datasets; `slayer semantic-models show <name> --datasource X` SHALL print the document's stored text; `slayer semantic-models delete <name> --datasource X` SHALL delete the document and its datasets after a confirmation prompt that `--yes` skips. An unknown document SHALL fail as a CLI error.

#### Scenario: Show prints the stored text
- **WHEN** `slayer semantic-models show sales --datasource shop` runs
- **THEN** stdout holds the stored text of document `sales` and the exit status is 0

#### Scenario: Unknown document
- **WHEN** `slayer semantic-models delete nope --datasource shop --yes` runs
- **THEN** stderr holds one `Error: ` line naming `nope` and the exit status is 1

### Requirement: ossie-roundtrip imports and exports one document
`slayer ossie-roundtrip <in> <out>` SHALL import the Ossie document `<in>` natively into scratch storage under a scratch datasource, export that datasource to `<out>` (JSON when `<out>` ends in `.json`, YAML otherwise), leave the user's storage untouched, and exit non-zero with the import's reasons when `<in>` is refused.

#### Scenario: A valid document round-trips unchanged
- **WHEN** `slayer ossie-roundtrip m4_cross_dataset.ossie.yaml out.yaml` runs
- **THEN** `out.yaml` equals the input text, the configured storage is unchanged, and the exit status is 0

### Requirement: slayer query takes a conformance
`slayer query` SHALL accept `--conformance` with the values `slayer` (the default) and `ossie`, and `--result-binding`
with the values `json` (the default) and `sql`, and SHALL run the query or statement under that conformance and result
binding exactly as the engine does (`queries/ossie-l3-binding`, `lang/conformance`); in every output format the columns
SHALL be printed in order, each row's values in column order. The value `ossie-l3` with a native query, and `ossie-l2`
with `--sql`, SHALL be read as `ossie` and print one deprecation line naming `ossie` (Requirement: The CLI prints each
deprecation once); `ossie-l2` with a native query and `ossie-l3` with `--sql` SHALL be refused naming `slayer` and
`ossie`. A strict refusal SHALL print as the command's one error line, starting with `OssieQueryError: <code>`; any
other value SHALL be refused by the argument parser.

#### Scenario: A strict refusal through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]}' --conformance ossie` runs on the Appendix B retail model
- **THEN** it exits non-zero with one stderr line starting `OssieQueryError: E_PARTIAL_DIMENSION_REACHABILITY`, naming `customers.region` and `tickets.ticket_count`

#### Scenario: Output names through the CLI
- **WHEN** `slayer query '{"dimensions": ["customers.region"], "metrics": ["orders.total_amount", "returns.total_amount"]}' --conformance ossie` runs on the same model, alone and with `--result-binding sql`
- **THEN** the first output's columns are `customers.region`, `orders.total_amount`, `returns.total_amount`, and the second's `region`, `total_amount`, `total_amount`

#### Scenario: The deprecated spellings
- **WHEN** the first query runs with `--conformance ossie-l3`, `slayer query --sql "SELECT deptno, sum_sal FROM scott_model.emp"` runs with `--conformance ossie-l2`, and the first query runs with `--conformance ossie-l2`
- **THEN** the first two are refused as under `ossie`, each printing one deprecation line naming `ossie`, and the third is refused naming `slayer` and `ossie`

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

### Requirement: storage upgrade is a storage command

`slayer storage upgrade` SHALL run the store upgrade of `models/stored-upgrade` › slayer storage upgrade persists the current format on the store `--storage` names (the default store otherwise), and SHALL take:
- `--data-source NAME`, which limits the upgrade to one datasource's documents;
- `--dry-run`, which prints each document's difference and writes no document (opening the store still performs its one-time layout moves);
- `--datasource-type NAME=TYPE`, repeatable, which supplies the dialect of a datasource the store holds no config for.

It SHALL print one line per upgraded, unchanged-but-checked, refused or conflicting document. It SHALL exit 0 when every document is current or was upgraded, and 1 when any was refused or conflicted.

#### Scenario: Upgrading one datasource
- **WHEN** `slayer storage upgrade --data-source warehouse` runs on a store with two datasources holding v15 datasets
- **THEN** only `warehouse`'s documents are upgraded and the command exits 0

#### Scenario: A malformed type option
- **WHEN** `slayer storage upgrade --datasource-type warehouse` runs
- **THEN** the command fails with a one-line error naming the expected `NAME=TYPE` form, and nothing is written

#### Scenario: A dry run on a pre-v4 store
- **WHEN** `slayer storage upgrade --dry-run` runs on a YAML store in the pre-v4 flat layout
- **THEN** the store's files move into the per-datasource layout, no document's content changes beyond that move, and the command prints each document's difference

### Requirement: serve takes --graphiql
`slayer serve` SHALL accept `--graphiql`, which serves the GraphiQL page at `GET /graphql` to a request that accepts `text/html`, as `graphql/requests` "GraphiQL page on request" states. Without the flag, `GET /graphql` SHALL serve no page.

#### Scenario: Flag given
- **WHEN** `slayer serve --graphiql` runs and a browser opens `GET /graphql` with `Accept: text/html`
- **THEN** the answer is the GraphiQL page, which sends its requests to the `POST /graphql` of its own address

#### Scenario: Flag not given
- **WHEN** `slayer serve` runs without `--graphiql` and a client sends `GET /graphql`
- **THEN** the answer is HTTP 405 with `Allow: POST`, and no GraphiQL page is served

### Requirement: serve and mcp take --read-only-storage
`slayer serve` and `slayer mcp` SHALL accept `--read-only-storage`, which starts a server that serves only the read
surface and writes nothing to its store, as `cli/read-only-storage` states. Its `--help` text SHALL say that it
locks the store `--storage` names, not the datasources' databases.

#### Scenario: The flag is accepted
- **WHEN** `slayer serve --read-only-storage` or `slayer mcp --read-only-storage` runs on a current store
- **THEN** the server starts read-only

#### Scenario: The help text
- **WHEN** `slayer serve --help` runs
- **THEN** the `--read-only-storage` entry names the store and says the datasources' databases are not affected

### Requirement: slayer query runs a SLayer SQL statement
`slayer query` SHALL take a SLayer SQL statement with `--sql <statement>`, `--sql @<file>` (the file's text) or
`--sql -` (standard input, read whole as UTF-8), and run it through `execute_slayer_sql` (`lang/entry-point`). The
command SHALL take exactly one of the positional query, `--json` and `--sql`: giving two of them, or none, SHALL be
refused naming the positional query, `--json` and `--sql`. With `--sql` the command SHALL also take `--parameters` (a
JSON array, or `@<file>` holding one, in the wire form of `lang/surfaces` › Positional values cross JSON as scalars or
typed values) and `--data-source <name>`, and `--variables` / `--variables-json`, `--dry-run`, `--explain`, `--format`
and `--conformance` SHALL apply as they do to a native query. The CLI SHALL be strict: `--refine` or
`--result-binding` with `--sql`, and `--parameters` or `--data-source` without it, SHALL each be refused naming the
flag. A refusal SHALL print as the command's one error line (Requirement: CLI errors are one line on stderr), a SLayer
error by its class, such as `Error: MeasureTypeError: …`. The output SHALL be the statement's columns and rows, in the
format a native query's output takes; a dry run SHALL print the generated SQL.

#### Scenario: A statement runs from each source
- **WHEN** `slayer query --sql "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"` runs, then the same with the statement in a file passed as `--sql @stmt.sql`, then piped to `--sql -`
- **THEN** each prints the columns `deptno` and `s` and the three department rows

#### Scenario: Parameters, variables and a datasource
- **WHEN** `slayer query --sql 'SELECT AGG(emp_count) AS n FROM emp WHERE deptno = $1 AND sal > {s}' --parameters '[10]' --variables s=1500 --data-source <ds>` runs, `<ds>` the datasource of `scott_model`, in a catalog where a second datasource also has a dataset `emp`
- **THEN** it prints `n` = `2`, and without `--data-source` it fails naming both datasets

#### Scenario: A typed parameter
- **WHEN** `slayer query --sql 'SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE hiredate > $1' --parameters '[{"type": "date", "value": "1981-06-01"}]'` runs
- **THEN** it prints `n` = `9`

#### Scenario: Both or neither form is refused
- **WHEN** `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --sql "SELECT 1 AS n"` runs, then `slayer query --json '{"population": "emp", "metrics": ["emp.emp_count"]}' --sql "SELECT 1 AS n"`, then the positional query with `--json`, and `slayer query` runs with none
- **THEN** each exits 1 with one stderr line naming the positional query, `--json` and `--sql`

#### Scenario: A flag of the other form is refused
- **WHEN** `slayer query --sql "SELECT 1 AS n" --refine '{"dimensions": ["emp.job"]}'` runs, then `slayer query '{"population": "emp", "metrics": ["emp.emp_count"]}' --parameters '[1]'`, then the same with `--data-source <ds>`
- **THEN** each exits 1 with one stderr line naming `--refine`, `--parameters` and `--data-source` respectively, and no query runs

#### Scenario: A typed error through the CLI
- **WHEN** `slayer query --sql "SELECT AGG(sal) FROM scott_model.emp"` runs
- **THEN** it exits 1 with one stderr line starting `Error: MeasureTypeError: `

#### Scenario: A dry run prints the SQL
- **WHEN** `slayer query --sql "SELECT AGG(emp_count) AS n FROM scott_model.emp" --dry-run` runs
- **THEN** it prints the generated SQL and no rows

### Requirement: slayer query takes its JSON query as --json
`slayer query` SHALL take a JSON query as `--json <query>`, `--json @<file>` (the file's text) or `--json -`
(standard input, read whole as UTF-8), running it exactly as the same query given positionally. `--json` SHALL take
no saved query's name; a saved query by name SHALL stay positional. `--refine` SHALL be refused with `--json`, as with
a positional JSON query.

#### Scenario: --json runs as the positional query
- **WHEN** `slayer query --json '{"population": "orders", "metrics": ["count(orders.*)"]}'` runs, then the same query positionally, then from a file as `--json @q.json`, then piped to `--json -`
- **THEN** each prints the same columns and rows

#### Scenario: --json with a dry run and a conformance
- **WHEN** `slayer query --json '{"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}' --conformance ossie --dry-run` runs on the Appendix B retail model
- **THEN** it prints the SQL the positional form prints

### Requirement: serve and mcp take --flavor and --toolset
`slayer serve` and `slayer mcp` SHALL accept `--flavor json|sql` and `--toolset all|query`, which set the flavour and
the toolset of the MCP server as `mcp/flavours` states. Their `--help` text SHALL list the accepted values and the
environment variables `SLAYER_MCP_FLAVOR` and `SLAYER_MCP_TOOLSET`. `slayer pg-serve` and `slayer flight-serve` SHALL
NOT take the options.

#### Scenario: The flags are accepted
- **WHEN** `slayer mcp --flavor sql --toolset query` runs on a current store
- **THEN** the server starts in the `sql` flavour with the `query` toolset

#### Scenario: The help text
- **WHEN** `slayer serve --help` and `slayer mcp --help` run
- **THEN** each lists `--flavor` with `json` and `sql`, `--toolset` with `all` and `query`, and the two environment
  variables

#### Scenario: The BI protocol servers do not take the options
- **WHEN** `slayer pg-serve --flavor sql` runs
- **THEN** the command fails as an unrecognised argument

### Requirement: slayer inspect infers the kind its reference names
`slayer inspect` SHALL take `--type` as optional; an explicit `--type` SHALL behave as before. Without it, the kind
of each reference SHALL be:

- `help` for a help reference: `help:<topic>`, or the deprecated `memory:help.<topic>` spelling of a known topic;
- `memory` for any other `memory:` reference, whether or not the memory exists;
- otherwise every kind that finds the reference, each found exactly as `--type <kind>` finds it. The entity resolver's
  reading counts as one kind: `datasource`, `dataset`, or the one of `field`, `metric` and `aggregation` its leaf is,
  with the resolver's own precedence (a datasource over a same-named dataset, a dataset over a same-named field) and
  its warning. A semantic model, ontology or ontology mapping the reference names counts as one kind each; a
  reference naming a datasource does not also name that datasource's own semantic model, the one named after it.

Exactly one kind SHALL be used. A reference no kind finds, or one that two kinds find, SHALL fail. In a batch, every
reference whose kind can be told SHALL have the same kind, which the whole batch then uses; a reference whose kind
cannot be told then fails alone, as a bad batch member does. A batch in which no reference's kind can be told, or
whose references have different kinds, SHALL fail. Each failure SHALL exit 1 with one stderr line that gives the
reason (the resolver's message, the kinds found, or each reference with its kind) and names `--type`. A warning from
reading the kind SHALL appear once in the output. With no reference, the kind SHALL be `dataset`, which lists the
datasets. MCP and REST `inspect` SHALL keep requiring the kind.

#### Scenario: A dataset, a field, a metric and an aggregation without --type
- **WHEN** `slayer inspect orders`, `slayer inspect orders.amount`, `slayer inspect shop.orders.revenue` or
  `slayer inspect orders.<aggregation>` runs on a store whose dataset `orders` has field `amount`, metric `revenue`
  and that aggregation
- **THEN** each prints the same output as with `--type dataset`, `field`, `metric` or `aggregation` respectively

#### Scenario: A datasource and a relationship path
- **WHEN** `slayer inspect shop` runs, and `slayer inspect orders.customers.region` runs where `orders` joins `customers`
- **THEN** the first prints the datasource, as `--type datasource` does, and the second prints the field
  `customers.region`, as `--type field` does

#### Scenario: Help and memory prefixes
- **WHEN** `slayer inspect help:intro`, `slayer inspect memory:help.intro` or `slayer inspect memory:<id>` runs
- **THEN** the first two print the help topic, as `--type help` does, and the third prints the memory, as
  `--type memory` does

#### Scenario: A missing memory
- **WHEN** `slayer inspect memory:no_such_memory` runs
- **THEN** it reports the memory as not found, exactly as `--type memory` does

#### Scenario: A semantic model, an ontology and an ontology mapping
- **WHEN** `slayer inspect <reference>` runs for a reference that names only a semantic model, only an ontology, or
  only an ontology mapping
- **THEN** it prints that document, as `--type semantic_model`, `ontology` or `ontology_mapping` does

#### Scenario: The resolver's precedence
- **WHEN** `slayer inspect demo` runs where `demo` is both a datasource and a dataset
- **THEN** it prints the datasource with the resolver's warning that `demo` is also a dataset, and that warning
  appears once

#### Scenario: Two kinds find the reference
- **WHEN** `slayer inspect shop.sales` runs where `shop.sales` is both a dataset and a semantic model
- **THEN** it exits 1 with one stderr line that names both kinds and `--type`

#### Scenario: An ambiguous bare leaf
- **WHEN** `slayer inspect amount` runs where two datasets have a field `amount`
- **THEN** it exits 1 with one stderr line that carries the resolver's message to qualify the name and names `--type`

#### Scenario: An unknown name
- **WHEN** `slayer inspect nothing_here` runs
- **THEN** it exits 1 with one stderr line that says the kind cannot be told and names `--type`

#### Scenario: A batch of one kind
- **WHEN** `slayer inspect orders.amount orders.status` runs where both are fields
- **THEN** it prints both fields, as `--type field` does

#### Scenario: A batch with one unknown member
- **WHEN** `slayer inspect orders.amount orders.nothing_here` runs where `orders.amount` is a field
- **THEN** it prints `orders.amount` as a field and `orders.nothing_here` fails alone, as with `--type field`

#### Scenario: A batch of different kinds
- **WHEN** `slayer inspect orders orders.amount` runs
- **THEN** it exits 1 with one stderr line that names each reference with its kind and names `--type`

#### Scenario: No reference
- **WHEN** `slayer inspect` runs with no reference and no `--type`
- **THEN** it lists the datasets, as `slayer inspect --type dataset` does

#### Scenario: An explicit type wins
- **WHEN** `slayer inspect demo --type dataset` runs where `demo` is both a datasource and a dataset
- **THEN** it prints the dataset, as before this change

### Requirement: slayer serve binds loopback by default
`slayer serve` SHALL bind `127.0.0.1` when `--host` is not given. When the bound address is not a loopback address,
it SHALL print exactly one warning line on stderr before it starts serving, saying the server has no sign-in and
anyone who can reach the address can query the data. A loopback address SHALL be `localhost` in any letter case, an
IPv4 address in `127.0.0.0/8`, or `::1`, bracketed or not; a host name is never looked up. Flight SQL and the Postgres
facade SHALL read the same loopback rule for their bind checks. The Docker image SHALL keep binding `0.0.0.0`. Its
`--help` text SHALL say how to let other machines connect.

#### Scenario: The default bind
- **WHEN** `slayer serve` runs without `--host`
- **THEN** it binds `127.0.0.1` and prints no bind warning

#### Scenario: A loopback --host
- **WHEN** `slayer serve --host` runs with `127.0.0.1`, `127.0.0.2`, `localhost`, `LOCALHOST`, `::1` or `[::1]`
- **THEN** it prints no bind warning

#### Scenario: A wider --host
- **WHEN** `slayer serve --host` runs with `0.0.0.0`, `::`, `10.0.0.5` or `slayer.internal`
- **THEN** it prints exactly one warning line on stderr that names the address and says the server has no sign-in

#### Scenario: The Docker image
- **WHEN** the Docker image starts with its default command
- **THEN** `slayer serve` runs with `--host 0.0.0.0`

#### Scenario: The facades share the rule
- **WHEN** Flight SQL or the Postgres facade is bound to `LOCALHOST` or `[::1]` without a token
- **THEN** its bind check treats the address as loopback, as `slayer serve` does

### Requirement: Query output as a box table
`slayer query`, in its query and `--sql` forms, SHALL take `--format box`, which prints the rows as a table with
borders and padded columns, followed by the row count. The default SHALL stay `table`, on a terminal too. A result with
no rows SHALL print `No results.`, and an `--explain` plan SHALL print under `--format box` as it does under `table`.

#### Scenario: The box is opt-in
- **WHEN** a query runs on a terminal, once with no `--format` and once with `--format box`
- **THEN** the first prints the ` | `-separated lines and the second prints the box table

#### Scenario: A plan under --format box
- **WHEN** a query runs with `--explain --format box`
- **THEN** it prints what `--explain` prints

### Requirement: The layout of a box table
A box table SHALL align a column to the right when it has a number format or its values are all numbers or NULL, and any
other column to the left. It SHALL write NULL as a blank cell, as `table` does, and a control, bidi or line-separator
character inside a value or a column name as an escape, so each row is one line that reads left to right, and SHALL pad
by terminal cells, counting a wide character as two and a combining one as none.

#### Scenario: Numbers and text
- **WHEN** a box table holds a column of numbers with a NULL among them, and a text column
- **THEN** the numbers line up on the right, the NULL cell is blank and the text lines up on the left

### Requirement: A box table cuts long text to fit a terminal
On a terminal, a box table wider than the terminal SHALL cut long text values, marked `…`, down to the wider of the
column's name and 12 cells. A number or a column name SHALL never be cut, and off a terminal nothing SHALL be.

#### Scenario: A narrow terminal
- **WHEN** a result holds a long text value and a number, and the box table is wider than the terminal
- **THEN** the text is cut to fit and ends in `…`, and the number shows all its digits
