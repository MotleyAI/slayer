## Why

MetricFlow v2's `dbtsl eval` and Malloy Publisher's `eval.py` let users check how well an agent answers questions
over their own semantic model. SLayer has no such command: slayer-evals is a separate benchmark of SLayer's own agent
surface, not something users point at their models (DEV-2726).

## What Changes

- A new command `slayer eval FILE...` runs evals declared in YAML files and exits non-zero unless every selected eval
  passes.
- Eval files declare **agents** (type, model, reasoning effort, timeout, token budget, instructions) and **evals** of
  **cases** (question, optional required columns, assertions), with trials per case and a minimum pass count.
- Agents are external coding agents driven over the Agent Client Protocol (ACP): `claude_code` (Claude Code through
  its ACP adapter, fenced to SLayer's tools) and a generic `acp` type the user declares with a command.
- Each agent reaches SLayer only through a read-only `slayer mcp` server. The harness re-runs the agent's declared
  query through the same MCP `query` tool and grades that result.
- Two assertion types: a `data_test` (SQL over the result rows in an in-memory DuckDB table `result`; any row is a
  failure) and an `llm_judge` (one direct model call with a rubric).
- One JSON line per trial is written to an output file as trials finish.
- A new optional extra `evals` carries the ACP client and the judge's model client.
- A new architecture node `evals` owns the package `slayer.evals` and the spec group `evals`.
- Docs, the generated CLI reference and the comparison matrix (row C31) are updated.

Query semantics and the MCP tool surface do not change.

## Capabilities

### New Capabilities
- `evals/declaration`: the eval file format, its defaults and inheritance, and the checks made before any agent runs.
- `evals/command`: the `slayer eval` command — files, selection, concurrency, console output, exit codes and the
  per-trial output record.
- `evals/agents`: how a trial runs an agent — the read-only MCP server, the ACP session, the two agent types, the
  answer contract, limits and how a trial ends.
- `evals/grading`: re-running the declared query, the columns check, data tests, LLM judges, and the trial, case and
  eval statuses.

### Modified Capabilities

None.

## Impact

- New package `slayer/evals/`; `slayer/cli.py` gains the `eval` subcommand; `slayer/usage_reporting/payload.py` gains
  the `cli:eval` key.
- `pyproject.toml`: new optional dependencies `litellm` (already optional) and `agent-client-protocol`, grouped in a
  new extra `evals` and added to `all`.
- `architecture/model.c4`: new node `evals` with arrows `evals -> core` and `surfaces -> evals`;
  `architecture/system.arc42.md`'s landscape diagram is regenerated.
- Docs: a new evals page, `zensical.toml` nav, `scripts/gen_cli_reference.py` groups and the generated
  `docs/reference/cli.md`.
- `examples/comparisons`: a SLayer eval file, `matrix.yaml` / `matrix.json` row C31 and the README.
- Runtime requirements for users of the command only: an ACP agent on the machine (for `claude_code`, Node with
  `claude-agent-acp`), and provider credentials for any judge.
