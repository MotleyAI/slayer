# evals/declaration Specification

## Purpose
Defines the eval file: how agents, evals, cases and assertions are declared, which defaults and fallbacks apply, and
what is checked before any agent runs.

## Requirements

### Requirement: An eval file declares agents and evals
An eval file SHALL be a YAML mapping with the optional keys `agents` and `evals`, each a list. All text in it SHALL be
taken literally; there is no templating. A key the format does not define, at any level, SHALL be a problem naming the
key and where it is.

#### Scenario: A file with one agent and one eval loads
- **WHEN** a file declares one agent and one eval with one case and one assertion
- **THEN** the run has that agent and that eval

#### Scenario: An unknown key is a problem
- **WHEN** a case carries the key `tags`
- **THEN** the run reports a problem naming `tags`, the file, the eval and the case, and no agent starts

#### Scenario: Template syntax is literal text
- **WHEN** a question contains `{{ this }}`
- **THEN** the agent is asked that text unchanged

### Requirement: An agent declares its type, model and limits
An agent SHALL have a `name` (unique, no spaces), a `type` (`claude_code` or `acp`) and an `ai_model`. It MAY have
`reasoning_effort` (one of `none`, `minimal`, `low`, `medium`, `high`, `xhigh`, `max`), `timeout` (a duration such as
`90s`, `5m` or `1h 30m`; default `5m`), `max_tokens` (a positive integer: the trial's budget of input plus output
tokens) and `instructions` (text).

A `claude_code` agent's `ai_model` SHALL be `anthropic/<model>`, its `reasoning_effort` SHALL be one of `low` to
`max`, and it SHALL NOT carry `command` or `env`. An `acp` agent SHALL carry `command` (a non-empty list of strings)
and MAY carry `env` (a mapping of strings).

#### Scenario: Timeout defaults to five minutes
- **WHEN** an agent declares no `timeout`
- **THEN** its trials time out after five minutes

#### Scenario: A compound duration is read
- **WHEN** an agent declares `timeout: 1h 30m`
- **THEN** its trials time out after ninety minutes

#### Scenario: A claude_code model must be an Anthropic model
- **WHEN** a `claude_code` agent declares `ai_model: openai/gpt-5`
- **THEN** the run reports a problem naming the agent and the required `anthropic/<model>` form

#### Scenario: A claude_code agent refuses an effort below low
- **WHEN** a `claude_code` agent declares `reasoning_effort: minimal`
- **THEN** the run reports a problem naming the agent and the accepted values

#### Scenario: A claude_code agent refuses a command
- **WHEN** a `claude_code` agent declares `command`
- **THEN** the run reports a problem naming the agent and `command`

#### Scenario: An acp agent needs a command
- **WHEN** an `acp` agent declares no `command`
- **THEN** the run reports a problem naming the agent and `command`

#### Scenario: An agent name with a space is a problem
- **WHEN** an agent is named `my agent`
- **THEN** the run reports a problem naming it

### Requirement: An eval declares cases, and options with fallbacks
An eval SHALL have a `name` (unique, no spaces or dots) and a non-empty list of `cases`, and MAY have a `description` and a
`config` with `agents` (a non-empty list of declared agent names; default: every declared agent), `trials` (a positive
integer; default 1) and `min_pass_count` (a positive integer; default: the trials).

A case SHALL have a `name` (unique within its eval, no spaces or dots), a non-empty `question` and at least one
assertion, and MAY have `columns` and a `config` with `trials` and `min_pass_count`. A case's `trials` is its own, else
its eval's, else 1. Its `min_pass_count` is its own, else its eval's, else its trials. A `min_pass_count` above the
trials it applies to SHALL be a problem.

A column SHALL have a `name` and MAY have a `description`; a case's column names SHALL be unique ignoring case.

#### Scenario: An eval runs every declared agent by default
- **WHEN** a file declares two agents and an eval with no `config.agents`
- **THEN** each case of the eval is run by both agents

#### Scenario: An empty agents list is a problem
- **WHEN** an eval declares `config: {agents: []}`
- **THEN** the run reports a problem naming the eval

#### Scenario: An unknown agent name is a problem
- **WHEN** an eval names an agent no file declares
- **THEN** the run reports a problem naming the eval and the agent

#### Scenario: A case's trials override its eval's
- **WHEN** an eval declares `trials: 3` and one of its cases declares `trials: 1`
- **THEN** that case runs one trial per agent and the eval's other cases run three

#### Scenario: The minimum pass count defaults to the trials
- **WHEN** an eval declares `trials: 3` and no `min_pass_count`
- **THEN** each case passes for an agent only when all three trials pass

#### Scenario: A case inherits its eval's minimum pass count
- **WHEN** an eval declares `trials: 3, min_pass_count: 2` and a case declares nothing
- **THEN** the case passes for an agent when two of its three trials pass

#### Scenario: A minimum pass count above the trials is a problem
- **WHEN** an eval declares `min_pass_count: 2` and a case declares `trials: 1`
- **THEN** the run reports a problem naming the eval and the case

#### Scenario: A case without assertions is a problem
- **WHEN** a case declares a question and no assertions
- **THEN** the run reports a problem naming the eval and the case

#### Scenario: Column names differing only in case are a problem
- **WHEN** a case declares the columns `Revenue` and `revenue`
- **THEN** the run reports a problem naming the case and the columns

### Requirement: An assertion is a data test or an LLM judge
An assertion SHALL have a `name` (unique within its case) and a `type`. A `data_test` SHALL carry `sql`: exactly one
DuckDB SQL statement. An `llm_judge` SHALL carry `model`, written `provider/model`, and a non-empty `rubric`.

#### Scenario: A data test whose SQL does not parse is a problem
- **WHEN** a data test's `sql` is `select from where`
- **THEN** the run reports a problem naming the eval, the case and the assertion

#### Scenario: A data test with two statements is a problem
- **WHEN** a data test's `sql` holds two statements separated by a semicolon
- **THEN** the run reports a problem naming the assertion

#### Scenario: A judge model without a provider is a problem
- **WHEN** an `llm_judge` declares `model: claude-sonnet-5-5`
- **THEN** the run reports a problem naming the assertion and the `provider/model` form

#### Scenario: An unknown assertion type is a problem
- **WHEN** an assertion declares `type: classifier`
- **THEN** the run reports a problem naming the assertion and the two accepted types

### Requirement: Several files form one declaration
The agents and evals of every file given SHALL be merged into one declaration. An agent name or an eval name declared
twice, in one file or across files, SHALL be a problem naming both places.

#### Scenario: Agents in one file serve evals in another
- **WHEN** one file declares an agent and another an eval naming it
- **THEN** the eval is run by that agent

#### Scenario: A duplicate eval name across files is a problem
- **WHEN** two files each declare an eval named `revenue`
- **THEN** the run reports a problem naming `revenue` and both files

### Requirement: Every problem is reported before any agent runs
The run SHALL check the whole declaration, the selection, each selected agent's launch command, each selected judge's
credentials and the store before starting any agent, and SHALL report every problem it finds together, each naming
its file and, where it applies, its eval, case and assertion. With any problem, no agent SHALL start.

#### Scenario: Two problems are reported together
- **WHEN** a file has an unknown key in one eval and an unparseable data test in another
- **THEN** both problems are reported and no agent starts

#### Scenario: A missing agent command is a problem
- **WHEN** a selected `acp` agent's command is not an executable on the machine
- **THEN** the run reports a problem naming the agent and the command, and no agent starts

#### Scenario: Missing judge credentials are a problem
- **WHEN** a selected case has an `llm_judge` whose provider has no credentials in the environment
- **THEN** the run reports a problem naming the assertion and the provider, and no agent starts

#### Scenario: An unselected judge's credentials are not checked
- **WHEN** the only `llm_judge` without credentials belongs to a case outside the selection
- **THEN** the run reports no credentials problem
