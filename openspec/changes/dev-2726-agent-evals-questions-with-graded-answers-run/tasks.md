## 1. Calibration (before writing tests that depend on it)

Each item checks a premise the plan could not verify. If one turns out false, STOP and bring the user the exact
change to the spec or design it needs; do not work around it.

- [ ] 1.1 Read how MetricFlow fences Claude Code: `pip download --no-deps dbt-metricflow-sql==0.9.0`, unzip, read
  `dbt_metricflow_sql/evals/claude_code.py` (session `_meta`, around lines 140-210) and `evals/acp.py`. Read the
  adapter's README and `src/` at the pinned version (`gh api repos/agentclientprotocol/claude-agent-acp/...`). Verify
  by listing, in the PR description, the exact `_meta` keys that give: no built-in tools, no settings sources, no
  memory, the model, the effort, the appended system prompt.
- [ ] 1.2 Confirm the `agent-client-protocol` Python SDK's client side can speak both ACP protocol versions 1 and 2
  (config option id field `id` vs `configId`, `session/set_config_option`). Verify with a scripted agent for each
  version in the test helpers.
- [ ] 1.3 Confirm how a session's system prompt is set for a generic `acp` agent in each protocol version (the SDK's
  `new_session(system_prompt=...)`). If a version has no system-prompt field, STOP and ask: the spec says the
  contract is in the system prompt and the prompt is the question.
- [ ] 1.4 Confirm DuckDB's JSON reader types ISO date and timestamp strings as DATE and TIMESTAMP, decimals written
  as JSON numbers as numeric, and null-only columns without error. Verify with the `evals/grading` "arrive as"
  scenarios; on a mismatch STOP and ask.
- [ ] 1.5 Confirm what the query tool's JSON looks like for a positional result (`columns` / `rows`) with repeated
  names and for an empty result, by calling the tool in a test. Verify the grader handles the bare list, the
  `{"data": ...}` and the `{"columns", "rows"}` shapes.
- [ ] 1.6 Check whether a shared YAML reader for SLayer-owned text exists by then (a `slayer.core` loader); use it
  for eval files if so, else `yaml.safe_load` as `slayer/cli.py` does. Verify by grep and note the choice in the PR.

## 2. Tests (pr-tests)

Test doubles: a scripted ACP agent (a Python script using the SDK's agent side, run as a `type: acp` command, its
script chosen per test through `env`) that calls the SLayer server it is given; the judge faked at
`litellm.acompletion`; a real `slayer mcp --read-only-storage` subprocess over a temporary SQLite store seeded by an
existing fixture. CLI tests go through `tests/_cli_inprocess.py`. None is marked `integration`.

- [ ] 2.1 `evals/declaration`: one test per scenario (loading, unknown keys, literal text, agent rules, eval and case
  fallbacks, assertion rules, merged files, problems reported together, launch-command and credential checks).
  Verify each fails before implementation.
- [ ] 2.2 `evals/command`: one test per scenario (files, concurrency bound, missing extra, `--select` forms and
  globs, empty selection, `--agents` rules, exit statuses, console lines, the output file's lifecycle, whole lines
  under concurrency, interruption, sample and tool-output caps, `isolation`). Verify each fails before implementation.
- [ ] 2.3 `evals/agents`: one test per scenario (read-only server, unchanged store, environment, prompt and system
  prompt, permissions, both protocol versions, answer parsing, the `claude_code` session request and launch command,
  `acp` model and effort options and refusals, foreign tool calls, timeout, token budget, refusal / empty / crash /
  failed start, no process left behind). Verify each fails before implementation.
- [ ] 2.4 `evals/grading`: one test per scenario (re-run through the tool, ignored and refused arguments, tool error,
  cut and uncut responses, columns check, data test outcomes and value types, repeated names, judge verdicts and
  inputs, trial / case / eval statuses). Verify each fails before implementation.
- [ ] 2.5 Usage reporting: `cli:eval` is a known usage key and `slayer eval` reports under it
  (`tests/test_usage_reporting_payload.py` pattern). Verify the test fails before implementation.
- [ ] 2.6 Status rules as pure-function tests over small tables of trial statuses, so the classification is pinned
  without running agents. Verify they fail before implementation.

## 3. Implementation (pr-implement)

- [ ] 3.1 `pyproject.toml`: add optional `agent-client-protocol`, the extra `evals = ["litellm",
  "agent-client-protocol"]`, and both to `all`; `poetry lock`. Verify `poetry install -E all` succeeds.
- [ ] 3.2 `slayer/evals/`: declaration models (Pydantic) and loader with every pre-run check. Verify 2.1 passes.
- [ ] 3.3 Selection (`--select`, `--agents`). Verify the selection tests of 2.2 pass.
- [ ] 3.4 ACP client, the `claude_code` and `acp` agent types, limits, endings and clean-up. Verify 2.3 passes.
- [ ] 3.5 Grader: re-run through the grader's own MCP client, columns check, `result` table (DDL as a sqlglot AST,
  rows bound), data tests, judge. Verify 2.4 passes and `tests/test_law_sql_built_as_ast.py` passes.
- [ ] 3.6 Statuses, the trial record, the single writer (through `encode_json`), the runner with bounded
  concurrency. Verify 2.2 and 2.6 pass.
- [ ] 3.7 `slayer/cli.py`: the `eval` subcommand (not a server command), the missing-extra message, the `cli:eval`
  token in `slayer/usage_reporting/payload.py`, assigned in the CLI. Verify 2.5 passes.
- [ ] 3.8 Docstrings and comments concise; imports at the top of every new file; keyword arguments for functions
  with more than one parameter. Verify by the conventions gate.

## 4. Architecture

`la-arch-check` is red from the moment this change's `specs/evals` exists until 4.1 lands; that is expected between
stages.

- [ ] 4.1 Apply the `architecture/model.c4` edit exactly as approved in design.md decision 9 (the `evals` node; the
  arrows `evals -> core` and `surfaces -> evals`). If the measured imports need any other arrow, STOP and bring the
  user the exact arrow. Verify `poetry run la-arch-check` passes.
- [ ] 4.2 Run `poetry run la-arch-diagrams`; commit the regenerated landscape diagram in
  `architecture/system.arc42.md`. Verify `la-arch-check`'s `diagrams-fresh` passes.
- [ ] 4.3 Verify `npx -y likec4@1.47.0 validate architecture` passes.

## 5. Docs and examples

- [ ] 5.1 A new page `docs/concepts/evals.md` (file format, both agent types and what `unfenced` means, the answer
  contract, the 20-row cap and when a test needs a cast, statuses, the output record, requirements: the `evals`
  extra, Node for `claude_code`, judge credentials), linked in `zensical.toml`. Verify the nav entry exists and the
  docs build.
- [ ] 5.2 Add `eval` to `_GROUPS` in `scripts/gen_cli_reference.py` ("Query and explore") and regenerate
  `docs/reference/cli.md`. Verify the generator runs clean and its test passes.
- [ ] 5.3 `examples/comparisons/slayer/evals.yaml` mirroring MetricFlow's `north_revenue` case; update
  `examples/comparisons/matrix.yaml` row C31 (SLayer: yes; Malloy: Publisher ships a headless `eval.py` that spawns
  an answerer and a judge per case, so drop the "no script-driven run" caveat wording that says otherwise),
  regenerate `matrix.json` with `export_matrix.py`, and update `examples/comparisons/README.md`. Verify the matrix
  export runs and its tests pass.
- [ ] 5.4 One live run by hand: `slayer eval examples/comparisons/slayer/evals.yaml` with a `claude_code` agent on the
  comparison store. If Node, the adapter or a Claude sign-in is missing on the machine, say so to the user and ask
  how to proceed. Verify the output file has one passing line, and paste it in the PR description.

## 6. Gates

- [ ] 6.1 `poetry run ruff check slayer/ tests/` is clean.
- [ ] 6.2 `poetry run basedpyright` shows no new errors against the baseline.
- [ ] 6.3 The local test scope (`la-affected-tests --base main` plus the new tests) passes.
