## ADDED Requirements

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
