# evals/agents Specification

## Purpose
Defines how a trial runs an agent: the read-only SLayer server it is given, the Agent Client Protocol session, the two
agent types, the answer the agent must end with, its limits, and how a trial ends when the agent gives no usable
answer.

## Requirements

### Requirement: An agent reaches SLayer only through a read-only MCP server
Each trial SHALL give its agent exactly one MCP server: a SLayer MCP server over the run's store, started with
read-only storage, with the environment of the `slayer eval` process. The trial SHALL NOT change the store or the
eval files.

#### Scenario: The agent's server lists only read-only tools
- **WHEN** a trial's agent lists the tools of its SLayer server
- **THEN** it sees the read-only tools and no write tool

#### Scenario: The store is unchanged by a run
- **WHEN** a run of several trials ends
- **THEN** the store's content is what it was before the run

#### Scenario: Datasource credentials reach the server
- **WHEN** the store's datasource reads its password from an environment variable set for `slayer eval`
- **THEN** the agent's queries run against that datasource

### Requirement: A trial is one Agent Client Protocol session
A trial SHALL start its agent as a process speaking the Agent Client Protocol (ACP) over stdio, in the protocol
version the agent negotiates (1 or 2), and open one session whose working directory is an empty temporary directory.
The prompt SHALL be the case's question, followed, when the case declares columns, by the sentence "Your query must
return these columns, named exactly so; it may return others:" and one line per column with its name and description.

The session's system prompt SHALL end with the agent's `instructions`, if any, followed by the answer contract of this
capability. When the session cannot carry a system prompt (the agent advertises no
`sessionCapabilities.systemPrompt`, or its protocol version has no field the harness can send), the prompt SHALL be
that text, a blank line, then the prompt described above. The trial SHALL grant a permission request for a tool of the SLayer server and refuse every other.

#### Scenario: The prompt carries the question and the columns
- **WHEN** a case asks "What is the total revenue?" and declares the column `revenue` described "The total"
- **THEN** the agent's prompt holds the question, the columns sentence and a line with `revenue` and "The total"

#### Scenario: A case without columns sends the question alone
- **WHEN** a case declares no columns and the session carries a system prompt
- **THEN** the agent's prompt is the question

#### Scenario: Instructions precede the contract
- **WHEN** an agent declares `instructions: Prefer saved metrics.`
- **THEN** the session's system prompt holds that text and, after it, the answer contract

#### Scenario: An agent without system-prompt support gets the contract in its prompt
- **WHEN** an `acp` agent that advertises no system-prompt support declares `instructions: Prefer saved metrics.`
- **THEN** the session request carries no system prompt, and the prompt is that text, the answer contract, a blank
  line and the question

#### Scenario: A SLayer tool is permitted
- **WHEN** the agent asks permission to call the SLayer server's `query` tool
- **THEN** the request is granted

#### Scenario: Another tool is refused
- **WHEN** the agent asks permission to run a shell command
- **THEN** the request is refused

#### Scenario: A version 1 agent runs
- **WHEN** the agent negotiates ACP version 1
- **THEN** the trial runs to an answer

#### Scenario: A version 2 agent runs
- **WHEN** the agent negotiates ACP version 2
- **THEN** the trial runs to an answer

### Requirement: The agent ends with a JSON answer
The answer contract SHALL tell the agent that it answers one question with nobody to ask, using the SLayer tools, and
that it must end with only a JSON object `{"answer": <its answer in words>, "query": <the arguments of the one query
tool call whose result supports the answer, or null>}`.

The trial's answer SHALL be read from the agent's final message: the last JSON object in it that has a string
`answer` and a `query` that is an object or null. Text around that object, a code fence included, SHALL be ignored.
When the message has no such object, the whole message SHALL be the answer, the trial SHALL have no query, and the
trial SHALL fail with the reason that the agent did not end with the answer object.

#### Scenario: A bare JSON object is read
- **WHEN** the final message is `{"answer": "705", "query": {"query": {"population": "orders"}}}`
- **THEN** the answer is `705` and the declared query is `{"query": {"population": "orders"}}`

#### Scenario: A fenced object with a sentence before it is read
- **WHEN** the final message is a sentence followed by the answer object in a code fence
- **THEN** the answer and the query are read from the object

#### Scenario: The last qualifying object wins
- **WHEN** the final message holds an example answer object and, after it, the real one
- **THEN** the answer and the query are read from the later object

#### Scenario: A null query is accepted
- **WHEN** the final message is `{"answer": "The data cannot say.", "query": null}`
- **THEN** the trial has that answer and no query, and is graded

#### Scenario: Prose alone fails the trial
- **WHEN** the final message is "The revenue is 705."
- **THEN** the trial's answer is that message, it has no query, and it fails with the reason that the agent did not
  end with the answer object

### Requirement: A claude_code agent is fenced to SLayer's tools
A `claude_code` agent SHALL run Claude Code through its ACP adapter over ACP version 1: the `claude-agent-acp` executable when one is on
the path, else the adapter at the version SLayer pins, run through `npx`. Its session SHALL have none of Claude
Code's built-in tools, no MCP server but SLayer's, no user or project settings, no memory, the model named after
`anthropic/` in `ai_model`, and the agent's `reasoning_effort`.

#### Scenario: The session request carries the fence
- **WHEN** a `claude_code` agent with `ai_model: anthropic/claude-haiku-5-5` and `reasoning_effort: low` starts a
  trial
- **THEN** the session request names the model `claude-haiku-5-5` and the effort `low`, allows no built-in tool,
  lists the SLayer server as its only MCP server, and loads no settings and no memory

#### Scenario: An adapter on the path is used
- **WHEN** `claude-agent-acp` is on the path
- **THEN** the agent process is that executable

#### Scenario: Without one, the pinned adapter runs through npx
- **WHEN** `claude-agent-acp` is not on the path and `npx` is
- **THEN** the agent process is `npx` running the adapter at the pinned version

### Requirement: An acp agent is the user's command, set through standard ACP
An `acp` agent SHALL run its `command` with its `env` added to the environment. Its `ai_model` SHALL be set as the
value of the session's configuration option of category `model`, and its `reasoning_effort` as the value of the
option of category `thought_level`. When the agent offers no option of that category, or not that value, the agent
SHALL be refused before its first trial is graded: each of its trials SHALL be an error whose reason names the field,
the value and the values the agent offers.

#### Scenario: The model is set through the session option
- **WHEN** an `acp` agent declares `ai_model: model-2` and its session offers a `model` option with the values
  `model-1` and `model-2`
- **THEN** the session's `model` option is set to `model-2` before the prompt is sent

#### Scenario: An unoffered model refuses the agent
- **WHEN** an `acp` agent declares `ai_model: model-9` and its session offers `model-1` and `model-2`
- **THEN** every trial of that agent is an error whose reason names `ai_model`, `model-9`, `model-1` and `model-2`

#### Scenario: A declared effort with no thought-level option refuses the agent
- **WHEN** an `acp` agent declares `reasoning_effort: high` and its session offers no `thought_level` option
- **THEN** every trial of that agent is an error whose reason names `reasoning_effort`

#### Scenario: The agent's env is set
- **WHEN** an `acp` agent declares `env: {MODE: test}`
- **THEN** the agent process has `MODE=test` in its environment

### Requirement: A tool call outside SLayer voids the trial
A trial whose session reports a call to any tool that is not a tool of the SLayer server SHALL be an error, with the
reason naming the tool. This holds for both agent types.

#### Scenario: A foreign tool call is an error
- **WHEN** an agent's session reports a call to a file-reading tool and then a correct answer
- **THEN** the trial is an error whose reason names that tool, and it is not graded

### Requirement: Timeout and token budget end a trial
A trial whose agent has not answered within the agent's `timeout` of the prompt being sent SHALL be cancelled and
SHALL fail with the reason that the agent did not answer in time. A trial whose input plus output tokens exceed the
agent's `max_tokens` SHALL fail with the reason naming both numbers. When the agent reports a context size above
`max_tokens` while it is still working, the trial SHALL cancel the session then and fail with the same reason.

#### Scenario: A slow agent times out
- **WHEN** an agent with `timeout: 2s` has not answered two seconds after the prompt
- **THEN** the session is cancelled and the trial fails with the reason that the agent did not answer in time

#### Scenario: A trial over budget fails
- **WHEN** an agent with `max_tokens: 1000` ends a trial having used 800 input and 400 output tokens
- **THEN** the trial fails with a reason naming 1200 and 1000

#### Scenario: A trial within budget is graded
- **WHEN** an agent with `max_tokens: 1000` ends a trial having used 600 input and 300 output tokens
- **THEN** the trial is graded

#### Scenario: A context above the budget cancels the session
- **WHEN** an agent with `max_tokens: 1000` reports a context of 1500 tokens while working
- **THEN** the session is cancelled and the trial fails with a reason naming the budget

### Requirement: An agent that gives no answer fails; an agent that cannot run is an error
A trial whose agent stops for an output-token limit or a refusal, or ends its turn with no text, SHALL fail with that
reason. A trial whose agent process exits before answering, or whose session cannot start, SHALL be an error with the
reason carrying the end of the process's error output. A trial SHALL NOT be run again.

#### Scenario: A refusal fails the trial
- **WHEN** the agent's turn ends with the stop reason `refusal`
- **THEN** the trial fails with the reason that the agent refused to answer

#### Scenario: An empty answer fails the trial
- **WHEN** the agent's turn ends with no text
- **THEN** the trial fails with the reason that the agent gave no answer

#### Scenario: A crashed agent is an error
- **WHEN** the agent process exits while working, having written "boom" to its error output
- **THEN** the trial is an error whose reason holds "boom"

#### Scenario: A failed start is an error
- **WHEN** the agent process exits before the session starts
- **THEN** the trial is an error and is not run again

### Requirement: A trial leaves no process behind
When a trial ends, however it ends, the agent process, the SLayer servers started for it and their child processes
SHALL have exited within a bounded wait; a process still alive after that wait SHALL be killed.

#### Scenario: A finished trial's processes are gone
- **WHEN** a trial ends with an answer
- **THEN** its agent process and its SLayer server process have exited

#### Scenario: A timed-out trial's processes are gone
- **WHEN** a trial times out with an agent that ignores cancellation
- **THEN** its agent process and its SLayer server process have been killed

#### Scenario: An interrupted run's processes are gone
- **WHEN** the run is interrupted while trials are in flight
- **THEN** no agent process and no SLayer server process of the run is left running
