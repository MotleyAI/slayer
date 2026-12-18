## MODIFIED Requirements

### Requirement: Surfaces follow the vocabulary

The MCP server SHALL register the tools `datasets_summary`, `create_dataset`, `edit_dataset`, `delete_dataset`, `validate_datasets`, `recommend_population` and `ingest_datasource`, and SHALL NOT register their pre-2.0 names. Inside every tool, a pre-2.0 argument name (`model_name`, `model`, `columns`, `measures`, `joins`, `source_model`), a pre-2.0 `inspect` kind or section, and a pre-2.0 help reference (`memory:help.models`, `memory:help.joins`) SHALL convert with a `deprecated_input` warning; the help references SHALL convert to `help:datasets` and `help:relationships`. The REST API SHALL serve its dataset routes under `/datasets`, and the CLI SHALL offer `datasets`, `validate-datasets`, `recommend-population`, `ingest` and the flags `--dataset`, `--datasets` and `--include-hidden-datasets`. Until 3.0 each pre-2.0 REST route, CLI command and CLI flag SHALL behave as its replacement and report a deprecation: the route with a `Deprecation` response header, plus a `deprecated_input` warning wherever its response carries warnings; the command or flag with one `Deprecated: …` line on stderr. Help topics, tool descriptions and messages SHALL use the new words.

#### Scenario: Only the new tools are listed
- **WHEN** the MCP tool list is read
- **THEN** it contains the seven new tool names and none of `models_summary`, `create_model`, `edit_model`, `delete_model`, `validate_models`, `recommend_root_model` or `ingest_datasource_models`

#### Scenario: An old inspect kind converts
- **WHEN** `inspect` is called with the kind `model`
- **THEN** it returns what the kind `dataset` returns, with a `deprecated_input` warning

#### Scenario: An old tool argument converts
- **WHEN** `edit_dataset` is called with `model_name` and `columns`
- **THEN** it behaves as with `dataset_name` and `fields`, and reports a `deprecated_input` warning for each

#### Scenario: An old help reference resolves
- **WHEN** `inspect` is called with the reference `memory:help.joins`
- **THEN** it returns the topic `help:relationships`, with a `deprecated_input` warning

#### Scenario: Retired help topics leave a warm store
- **WHEN** a store seeded before the rename, holding the memory rows `help.models` and `help.joins`, is opened by a server, and `slayer storage upgrade` then runs over it
- **THEN** the server lists and returns neither row and serves `help:datasets` and `help:relationships`, and after the upgrade neither row nor its embedding remains

#### Scenario: An old REST route still answers
- **WHEN** `GET /models` is requested
- **THEN** it returns what `GET /datasets` returns, with a `Deprecation` response header

#### Scenario: An old CLI command still runs
- **WHEN** `slayer models list` is run
- **THEN** it prints what `slayer datasets list` prints, and stderr carries one `Deprecated: …` line

### Requirement: Search speaks the vocabulary

Search results SHALL report the kinds `dataset`, `field` and `metric`, and the search graph SHALL label its nodes `Dataset`, `Field`, `Metric` and `DatasetField` where it labelled them `Model`, `Column`, `Measure` and `ModelColumn`. Until 3.0 a kind filter (`kinds`) or a Cypher filter that names a pre-2.0 kind or label SHALL be read as its replacement, with a `deprecated_input` warning.

#### Scenario: Results carry the new kinds
- **WHEN** a search matches a dataset, one of its fields and one of its metrics
- **THEN** the hits' kinds are `dataset`, `field` and `metric`

#### Scenario: An old kind filter converts
- **WHEN** a search is restricted to the kind `column`, with `kinds=["column"]` and with a Cypher filter naming the label `Column`
- **THEN** each returns what a search restricted to `field` returns, with a `deprecated_input` warning

#### Scenario: An old label in Cypher converts
- **WHEN** a search carries a Cypher filter naming the label `ModelColumn`
- **THEN** it is evaluated as the same filter naming `DatasetField`, with a `deprecated_input` warning
