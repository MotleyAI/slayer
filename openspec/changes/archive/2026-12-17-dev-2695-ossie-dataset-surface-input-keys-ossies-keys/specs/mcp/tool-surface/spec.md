## ADDED Requirements

### Requirement: An undeclared tool argument is refused
A call to any tool with an argument the tool does not declare SHALL be refused with a typed error naming the argument and the tool, before the tool runs, after every pre-2.0 argument name has converted (`compatibility/ossie-vocabulary` › Surfaces follow the vocabulary). No tool SHALL run with part of its arguments dropped.

#### Scenario: An unknown argument is refused
- **WHEN** a raw `tools/call` request for `create_dataset` carries `primaryKey: [id]` beside valid arguments
- **THEN** the call is refused with an error naming `primaryKey` and `create_dataset`, and no dataset is stored

#### Scenario: Every tool refuses
- **WHEN** each registered tool is called with its required arguments and the extra argument `no_such_argument`
- **THEN** each call is refused naming `no_such_argument`

#### Scenario: A converted old argument is not refused
- **WHEN** `edit_dataset` is called with `model_name` and `columns`
- **THEN** it runs as with `dataset_name` and `fields`
