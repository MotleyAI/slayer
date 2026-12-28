# evals/command Specification

## Purpose
Defines the `slayer eval` command: the files and store it takes, how evals and agents are selected, what it prints,
its exit status, and the record it writes for each trial.

## Requirements

### Requirement: slayer eval runs the evals of the given files
`slayer eval FILE...` SHALL take one or more eval files and `--storage`, resolved as for every other command. It
SHALL run every trial of every selected case for every selected agent, up to `--concurrency` trials at once (a
positive integer; default 4). The command SHALL need the `evals` extra; without it, it SHALL fail with a one-line
error naming the install command.

#### Scenario: Every trial of every case and agent runs
- **WHEN** a file declares two agents and an eval of two cases with `trials: 2`
- **THEN** eight trials run

#### Scenario: No file is an argument error
- **WHEN** `slayer eval` runs with no file
- **THEN** the command fails as a usage error

#### Scenario: A missing file is a problem
- **WHEN** a named file does not exist
- **THEN** the command prints a one-line error naming the file and exits with status 1

#### Scenario: Concurrency bounds the trials in flight
- **WHEN** eight trials run with `--concurrency 2`
- **THEN** no more than two agent sessions are open at any moment

#### Scenario: The extra is required
- **WHEN** the command runs in an environment without the `evals` extra
- **THEN** it exits with status 1 and one stderr line naming `motley-slayer[evals]`

### Requirement: --select and --agents narrow the run
`--select` SHALL take one or more selectors, each an eval name, an `eval.case` name, or a glob over either; a case is
selected when any selector matches its eval or its `eval.case` name. Without `--select`, everything is selected.
`--agents` SHALL take a comma-separated list of agent names and restrict each selected eval to those of its agents.

A selection that matches no case SHALL be a problem. An `--agents` name that belongs to no selected eval, and a
selected eval left with no agent, SHALL each be a problem.

#### Scenario: An eval name selects all its cases
- **WHEN** `--select revenue` runs over an eval `revenue` with two cases and another eval
- **THEN** only the two cases of `revenue` run

#### Scenario: A case name selects one case
- **WHEN** `--select revenue.north` runs
- **THEN** only the case `north` of the eval `revenue` runs

#### Scenario: A glob selects by pattern
- **WHEN** `--select 'rev*'` runs over the evals `revenue`, `revisions` and `orders`
- **THEN** the cases of `revenue` and `revisions` run

#### Scenario: A selection matching nothing fails
- **WHEN** `--select nothing_like_this` matches no case
- **THEN** the command prints a one-line error naming the selector and exits with status 1, and no agent starts

#### Scenario: --agents restricts each eval
- **WHEN** an eval lists the agents `a` and `b` and the command runs with `--agents a`
- **THEN** only `a` runs the eval's cases

#### Scenario: An agent outside every selected eval is a problem
- **WHEN** `--agents c` names an agent that no selected eval lists
- **THEN** the command exits with status 1 naming `c`, and no agent starts

#### Scenario: An eval left without an agent is a problem
- **WHEN** two evals are selected, one listing only `a` and one only `b`, and the command runs with `--agents a`
- **THEN** the command exits with status 1 naming the eval left without an agent, and no agent starts

### Requirement: The exit status says whether every selected eval passed
The command SHALL exit with status 0 when every selected eval passes, and with status 1 when any selected eval fails
or could not be graded, and when the declaration, the selection or the environment has a problem.

#### Scenario: All evals passing exits zero
- **WHEN** every selected eval passes
- **THEN** the exit status is 0

#### Scenario: A failed eval exits non-zero
- **WHEN** one selected eval fails
- **THEN** the exit status is 1

#### Scenario: An eval that could not be graded exits non-zero
- **WHEN** every result of one selected eval is an error and no eval fails
- **THEN** the exit status is 1

#### Scenario: A declaration problem exits non-zero
- **WHEN** a file has an unknown key
- **THEN** the exit status is 1

### Requirement: The command prints a line per eval and a summary
The command SHALL print to stdout one line per eval as it ends: that it passed, with its number of case results, or
that it failed or could not be graded, naming up to five case results that did not pass as `eval.case.agent` with
their passed trials, total trials, minimum pass count and reason. It SHALL end with a summary line giving the number
of evals run, passed, failed and not graded, and the output file's path.

#### Scenario: A passing eval gets one line
- **WHEN** an eval with two cases and one agent passes
- **THEN** stdout has a line naming the eval as passed with 2 case results

#### Scenario: A failing eval names what did not pass
- **WHEN** the case `north` of the eval `revenue` passes 1 of 3 trials for the agent `claude` with a minimum of 2
- **THEN** stdout has a line naming `revenue.north.claude`, 1 of 3 trials and the minimum 2

#### Scenario: The summary names the output file
- **WHEN** a run of three evals ends with two passed and one failed
- **THEN** the last stdout line gives 3 run, 2 passed, 1 failed, 0 not graded and the output path

### Requirement: One JSON line is written per trial
The command SHALL write to `--output` (default `eval_trials.jsonl` in the current directory), emptied when the run
starts, one line per trial, each a complete JSON object written when its trial finishes. Lines of trials that finish
at the same time SHALL NOT interleave. A run that is interrupted SHALL leave the lines of the trials that had
finished. Nothing SHALL be written to the file when a problem stops the run before any agent starts.

Each object SHALL carry: `run_id` (one value per run), `started_at` (ISO 8601, UTC), `eval_name`, `case_name`,
`agent_name`, `agent_type`, `ai_model`, `isolation` (`fenced` for a `claude_code` agent, `unfenced` for an `acp`
agent), `trial_index` (from 0), `status` (`pass`, `fail` or `error`), `reason` (null on a pass), `min_pass_count`,
`question`, `answer`, `query` (the declared query arguments, or null), `result_row_count`, `result_sample` (the first
rows of the result, at most 100), `result_truncated` (whether the query tool cut the response), `result_error`,
`assertions` (each with `name`, `type`, `status`, `message` and its `sql` or `rubric`), `tool_calls` (each with
`name`, `arguments` and `output`, the output cut at 4000 characters), `input_tokens`, `cached_input_tokens`,
`output_tokens`, `reasoning_output_tokens` and `duration_ms`. Nested values SHALL be JSON values, never JSON text
inside a string. Result values SHALL keep the encoding the query tool gave them.

#### Scenario: A passing trial's line
- **WHEN** a trial passes
- **THEN** its line has `status` `pass`, a null `reason`, the question, the answer, the declared query, the sample
  rows, each assertion with status `pass`, the tool calls, the four token counts and `duration_ms`

#### Scenario: The file is emptied at the start
- **WHEN** a run starts with an output file left by an earlier run
- **THEN** the file holds only this run's lines

#### Scenario: Concurrent trials write whole lines
- **WHEN** eight trials finish under `--concurrency 4`
- **THEN** the file has eight lines, each parsing as one JSON object

#### Scenario: An interrupted run keeps finished trials
- **WHEN** the run is interrupted after three of eight trials have finished
- **THEN** the file has those three lines

#### Scenario: A problem before any agent leaves the file alone
- **WHEN** a declaration problem stops the run
- **THEN** an output file left by an earlier run is unchanged

#### Scenario: The sample is capped
- **WHEN** the declared query returns 150 rows
- **THEN** `result_row_count` is 150 and `result_sample` has 100 rows

#### Scenario: A tool call's output is cut
- **WHEN** a tool call returned 10000 characters
- **THEN** its `output` in the line has 4000 characters

#### Scenario: An acp agent's trial is marked unfenced
- **WHEN** an `acp` agent's trial finishes
- **THEN** its line has `isolation` `unfenced`
