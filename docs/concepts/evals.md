# Agent evals

An eval checks how well an agent answers questions over your datasets. You write the questions, and a test for each
answer. SLayer puts each question to a coding agent and grades what it returns.

You run `slayer eval` on a file of evals. Each agent gets a read-only SLayer MCP server, and a `claude_code` agent gets
no other tools. The command
prints a line per eval, writes one JSON line per answer, and exits non-zero when an eval fails.

!!! example "How it works"

    ```yaml
    agents:
      - name: claude
        type: claude_code
        ai_model: anthropic/claude-haiku-5-5
        reasoning_effort: low

    evals:
      - name: revenue
        cases:
          - name: completed_revenue
            question: What is the total revenue of completed orders?
            columns:
              - name: revenue
                description: The total order revenue.
            assertions:
              - name: one_positive_row
                type: data_test
                sql: select 1 from result having count(*) <> 1 or min(revenue) <= 0 or min(revenue) is null
    ```

    ```bash
    slayer eval evals.yaml
    ```

    ```text
    revenue: passed, 1 case results
    1 run, 1 passed, 0 failed, 0 not graded; trials written to eval_trials.jsonl
    ```

## The parts

- An **agent** is a coding agent with a model, an effort, a time limit and a token budget.
- An **eval** is a named group of cases, run by some or all of the agents.
- A **case** is one question, the columns its answer must have, and its assertions.
- An **assertion** grades the answer: a data test over the result rows, or an LLM judge with a rubric.
- A **trial** is one agent answering one case once. A case can run several trials and pass on a minimum count.

## How an agent answers

The agent gets the question and, when the case lists columns, the columns its query must return. It can use every
read-only SLayer tool, such as `search`, `inspect` and `query`. It must end with this object:

<!-- doc-check: not-a-query -->
```json
{"answer": "Completed orders brought in 2.73 million.", "query": {"query": {"population": "orders", "metrics": [{"metric": "sum(orders.order_total)", "alias": "revenue"}], "filters": ["orders.status = 'completed'"]}}}
```

- `answer` is the answer in words.
- `query` is the arguments of the `query` tool call that supports the answer, or `null`.

Your numbers depend on the day you built the demo.

SLayer runs that query again itself and grades the rows it gets back. The rows the agent says it saw are never used.

## Agent types

| `type` | What runs | Isolation |
|--------|-----------|-----------|
| `claude_code` | Claude Code through its ACP adapter, with no built-in tools, settings, memory or other MCP servers | `fenced` |
| `acp` | Your own `command`, any agent that speaks the Agent Client Protocol | `unfenced` |

An `acp` agent may have tools SLayer cannot turn off, so its trials are marked `unfenced`. A trial whose agent reports a
call to any tool outside SLayer is an error. An agent that uses a tool without reporting it is not caught.

## Examples

### Run a case several times

The case passes when two of its three trials pass.

```yaml
evals:
  - name: revenue
    config: {trials: 3, min_pass_count: 2}
    cases:
      - name: completed_revenue
        question: What is the total revenue of completed orders?
        assertions:
          - {name: one_row, type: data_test, sql: select 1 from result having count(*) <> 1}
```

### Grade with a judge

A judge reads the question, the answer, the query, the result and the tool calls, then the rubric.

```yaml
assertions:
  - name: states_the_scope
    type: llm_judge
    model: anthropic/claude-sonnet-5-5
    rubric: The answer says that only completed orders are counted.
```

### Use your own agent

`ai_model` and `reasoning_effort` are set through the agent's session options of category `model` and `thought_level`.

```yaml
agents:
  - name: my_agent
    type: acp
    ai_model: my-model
    command: [my-agent, --acp]
    env: {MY_AGENT_MODE: eval}
```

### Run part of a file

```bash
slayer eval agents.yaml evals.yaml --select 'revenue*' --agents claude --concurrency 2
```

## Reference

### Agent keys

| Key | Meaning |
|-----|---------|
| `name` | Unique name, no spaces. |
| `type` | `claude_code` or `acp`. |
| `ai_model` | The model. `claude_code` takes `anthropic/<model>`. |
| `reasoning_effort` | `none`, `minimal`, `low`, `medium`, `high`, `xhigh` or `max`. `claude_code` takes `low` to `max`. |
| `timeout` | How long the agent may take to answer, such as `90s`, `5m` or `1h 30m`. Default `5m`. |
| `max_tokens` | The trial's budget of input and output tokens, cached input included. |
| `instructions` | Text added to the agent's system prompt, before the answer rules. |
| `command` | `acp` only: the agent's command, as a list. |
| `env` | `acp` only: environment variables for the agent. |

### Eval and case keys

| Key | Meaning |
|-----|---------|
| `name` | Unique name, no spaces or dots. A case's name is unique in its eval. |
| `description` | Eval only: what the eval checks. |
| `config.agents` | Eval only: the agents that run it. Default: every agent. |
| `config.trials` | Trials per case and agent. A case's own value wins, then its eval's. Default 1. |
| `config.min_pass_count` | Passing trials a case needs. Default: all its trials. |
| `question` | Case only: the question, sent as written. |
| `columns` | Case only: `name` and `description` of each column the query must return. |
| `assertions` | Case only: one or more data tests or judges, each with a unique `name`. |

### Assertions

| `type` | Keys | Passes when |
|--------|------|-------------|
| `data_test` | `sql`: one DuckDB statement over the table `result` | the SQL returns no row |
| `llm_judge` | `model` as `provider/model`, `rubric` | the judge's verdict is `pass` |

### Statuses

| Of | `pass` | `fail` | `error` |
|----|--------|--------|---------|
| Trial | every assertion passed | an assertion failed, or the agent gave no usable answer | it could not be graded |
| Case, per agent | its passing trials reach `min_pass_count` | otherwise | its errors could have made the count |
| Eval | every case result passed | otherwise | every case result is an error |

### Command options

| Option | Meaning |
|--------|---------|
| `FILE...` | One or more eval files. Agents in one file can run evals in another. |
| `--select` | Eval names, `eval.case` names or globs. Default: all. |
| `--agents` | Comma-separated agent names to keep in each selected eval. |
| `--concurrency` | Trials at once. Default 4. |
| `--output` | The trial file, emptied when the run starts. Default `eval_trials.jsonl`. |
| `--storage` | The store the agents and the grader read. |

### The trial record

Each line of the output file is one trial. It has the question, the `answer` and the `query`, the first 100 result
rows in `result_sample`, `result_row_count` and `result_truncated`. It also has each assertion's `status` and
`message`, the `tool_calls` with outputs cut at 4000 characters, the token counts and `duration_ms`.

## Worth knowing

- The query tool returns at most 20 rows unless the query sets a `limit`. A data test sees only the rows returned.
- `result` has the types DuckDB reads from the tool's JSON, and ISO date-time text becomes a timestamp. A test that
  compares other text needs a cast.
- A data test on an answer with a `null` query fails. A judge still grades it.
- Every problem in the files, the selection, an agent's command or a judge's credentials is reported before any agent
  starts.
- `slayer eval` needs `pip install 'motley-slayer[evals]'`. A `claude_code` agent needs Node with `npx` and a signed-in
  Claude Code. A judge needs its provider's API key.
