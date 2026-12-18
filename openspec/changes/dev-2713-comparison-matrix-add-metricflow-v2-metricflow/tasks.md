## 1. Tests (pr-tests stage)

All in `tests/test_comparison_matrix.py`; they fail until sections 2–7 land. No runner needs its engine installed:
block models load from the runner files as `run_slayer` does today, so `run_metricflow_v2.py` must import without
`metricflow-sql`, `dbt` or a running server (engine imports are deferred behind the run entry point; confirm with
the user before placing any import below the top of the file).

- [x] 1.1 Tools: `export_matrix.TOOLS` keys are `slayer, malloy, cube, metricflow, metricflow_v2` in that order;
      `matrix.json`'s `tools` entries each have exactly `key`, `label`, `version`, `prerelease`; labels
      "MetricFlow v1" and "MetricFlow v2"; `prerelease` is true only for `metricflow_v2`. Verify: test fails on
      today's four-tool file.
- [x] 1.2 Every row of `matrix.yaml` has a cell for all five tools, and `matrix.json` `cells` has five keys per
      row; a row missing one tool makes `validate` exit with the row id and tool. Verify: both tests.
- [x] 1.3 New rows exist with these ids, groups and origins: Q28–Q31 in "Query semantics" (origin SLayer), C30 in
      "Beyond query semantics" (origin SLayer); C31, if present, origin "MetricFlow v2". `ORIGINS` accepts
      "MetricFlow v2". Each of Q28–Q31 and C30 has at least one `slayer` probe. Verify: test.
- [x] 1.4 "Verified needs a probe": `validate`/`export` exits naming the row and tool when a cell's `how`, `text`
      or `caveat` contains "verified" (any case) and no probe on that row has that tool's block; passes when one
      does. Verify: tests with a temp matrix and probes file, plus the real files pass.
- [x] 1.5 v2 coverage: the set of rows with no `metricflow_v2` probe equals an explicit set in the test (start
      empty; pr-implement may fill it only with rows where no runnable check is possible, each with a terse
      reason comment). Verify: test.
- [x] 1.6 Pins: each tool's `version` in `matrix.yaml` equals the pin in `malloy/package.json`,
      `cube/package.json`, `metricflow/requirements.txt` (`metricflow`), `metricflow_v2/requirements.txt`
      (`metricflow-sql`); SLayer's is the package version in `pyproject.toml`. Verify: test.
- [x] 1.7 `metricflow_v2` block validation (`run_metricflow_v2.py`): accepts `{sql}`, `{sql, model_declared}`,
      `{sql, keys, values, note}`, `expect: match | {error} | {known_bug, buggy_rows, buggy_row_count} |
      {known_bug, buggy_error}`; rejects unknown keys, a block without `sql`, `error` with any other expectation,
      `buggy_*` without `known_bug`, `buggy_error` with `buggy_rows` or `buggy_row_count`. Verify: parametrised
      tests, same style as the SLayer block tests.
- [x] 1.8 Every `metricflow_v2` block in `probes.yaml` validates, and every probe's row is in `matrix.yaml`.
      Verify: test.
- [x] 1.9 The Q27 "probes on every engine" test covers five engines (it reads `export_matrix.ENGINES`; confirm it
      fails until Q27's probes carry `metricflow_v2` blocks). The `matrix.json` up-to-date and release-line link
      tests keep passing.

## 2. MetricFlow v2 engine

- [x] 2.1 Spike first: establish how the local MetricFlow server is started, health-checked, queried and stopped
      (`dbt_metricflow_sql/server.py`, `client.py`, `metricflow-serve`; see design "MetricFlow v2 facts"). Record
      the protocol in a comment at the top of the runner. Verify: one query round-trips through the server in a
      scratch venv without the CLI.
- [x] 2.2 `metricflow_v2/requirements.txt` with exact pins (`metricflow-sql` 0.7.0 or the newest release that
      day, `dbt-metricflow-sql[sidecar]` at the same version, `dbt-core`, `dbt-duckdb`, `duckdb`, `pyyaml`,
      `pydantic`); `.gitignore` for `.venv`, `target`, `logs`. Verify: a fresh Python 3.12 venv installs it.
- [x] 2.3 `metricflow_v2/dbt_project/`: staging views and a day calendar over `dataset.sql`, model `columns:`
      declared, baseline semantics per design decision 2, model-declared calculations in their own file. Verify:
      `dbt run` succeeds and `dbtsl query --local "SELECT AGG(revenue) FROM orders"` equals the truth.
- [x] 2.4 `metricflow_v2/run_metricflow_v2.py`: Pydantic block models (`extra="forbid"`), seed + truth as the v1
      runner, one server per run with readiness timeout, per-query timeout and guaranteed shutdown, compile and
      warehouse errors as data, `PASS`/`KNOWN-BUG`/`FIXED`/`FAIL`, split summaries, `--row`/`--id`/`--verbose`,
      exit 1 only on `FAIL`, versions printed in the header. Verify: tasks 1.7 and 1.8 pass; the runner exits 0.
- [x] 2.5 `run_all.sh` runs MetricFlow v2 as the fifth engine in its own venv. Verify: `run_all.sh --row Q1`
      prints five engine sections.

## 3. MetricFlow v2 probes and verdicts

- [x] 3.1 `probes.yaml` header documents the `metricflow_v2:` block. A v2 block on every engine-neutral probe
      (design decision 7). Verify: runner output lists them; none `FAIL`.
- [x] 3.2 A v2 counterpart for every v1 probe (design decision 21), including v1's three known issues; keep the
      list of v1 probes with no counterpart and the reason, for the PR description. Verify: every
      `metricflow:`-only probe has a v2 sibling or is on that list.
- [x] 3.3 v2-only probes: `PER`, `PARTITION BY EXCLUDING`, `WITH FILL` (on `PER` and on `ORDER BY`), constellation
      queries, entity queries, one-to-many `AGG`, and the dataset's edge cases (Frank, the NULL region, order 20,
      Oslo in two regions, the empty months, `returns` as a second fact, `customers.tags`). Each relationship, the
      constellation, the entity and the one-to-many path is exercised by at least one probe (design decision 20).
      Verify: runner exits 0.
- [x] 3.4 A `metricflow_v2` cell on all 56 existing rows of `matrix.yaml`, graded per design decisions 2 and 3;
      "verified" only with a probe. Verify: tasks 1.2, 1.4, 1.5 pass.
- [x] 3.5 For each v2 bug found: `known_bug` signature on the probe, "pre-release" and the upstream link in the
      caveat, a README known-issues entry, and a drafted upstream report with a minimal repro. Ask the user
      before posting any report. Verify: each `KNOWN-BUG` line in the runner output has a README entry.

## 4. New rows and SLayer cells

- [x] 4.1 Rows Q28 Semantic SQL as a query language, Q29 Set queries and explicit joins, Q30 Time zones and time
      of day, Q31 Queries by concept (ontologies), C30 OpenTelemetry: a cell for all five engines, probes on
      every engine that can express the row. The timezone probes under Q21 move to Q30. Verify: task 1.3 passes;
      all runners exit 0.
- [x] 4.2 C31 Agent evals: add `agents:` and `evals:` YAML to the v2 dbt project and run `dbtsl eval` with a
      `claude_code` agent on DuckDB with no dbt platform account. If it completes: add the row (origin
      "MetricFlow v2", SLayer "no" naming slayer-evals, caveat stating dbt Wizard's licence and what is
      platform-only, and how it was checked) and the README command. If it needs a dbt platform account: no row,
      remove the eval YAML, and say so in the PR description. Verify: the trial file `target/eval_trials.jsonl`
      from the run, or the error that shows the platform requirement.
- [x] 4.3 SLayer cells for 1.9–2.3, each new claim with a `slayer` probe: Q19 (GraphQL, SQL), C4 (Databricks,
      Oracle, Athena, Presto, Spark, MotherDuck), Q5 and Q12 (a row compared with an aggregate; an aggregate as a
      time dimension), Q14 and C9 (row-level windows; `sum_distinct`, `percentile_disc`, `percentile_approx`), Q26
      (dimensions from unrelated datasets), C8 and C10 (relational SLayer SQL), C23 (Ossie since 2.0). If a
      probe exposes a SLayer bug, stop and ask the user. Verify: the SLayer runner exits 0.

## 5. Review of the other engines

- [x] 5.1 Move the pins of Malloy, Cube Core, MetricFlow v1 (with dbt-metricflow, dbt-core, dbt-duckdb) and
      DuckDB to the newest releases; fix any runner the new release breaks. Verify: each runner starts and prints
      the new versions.
- [ ] 5.2 Re-run every engine block on its engine. Resolve every unexpected `FAIL`; for every `FIXED`, update
      the expectation, the cell and the known-issues entry together; a reproducible upstream bug stays
      `KNOWN-BUG` with its signature and link. Verify: `run_all.sh` exits 0 with no `FIXED` line.
- [x] 5.3 If the newest Cube Core has removed the legacy planner: remove the runner's legacy mode, the
      `planners` / `planner_expect` fields, the legacy-only probes and the known issue about it; otherwise leave
      them. Verify: the Cube runner exits 0; the README's Cube scope matches.
- [x] 5.4 Re-check every cell without a probe, in all five columns, against the engine's current docs and source;
      re-read the status of every upstream issue the matrix or README links. Verify: each changed cell cites what
      it was checked against in the commit message or PR description.
- [x] 5.5 Keep two lists while reviewing: cells changed because upstream changed, and cells that were wrong at
      the old post's versions. Post the second as a comment on DEV-2713, then ask the user about a `1.x`
      backport issue (search Linear first). Verify: the comment exists, or the PR description says the list is
      empty.

## 6. Export and docs

- [x] 6.1 `matrix.yaml` `tools:` block and `export_matrix.py`: five tools with metadata, per-row cell check, the
      "verified needs a probe" check, `ORIGINS` with "MetricFlow v2"; the docstring, the `matrix.yaml` header and
      the README no longer name the old post's slug as this table's home. Verify: tasks 1.1–1.4 pass.
- [x] 6.2 `README.md`: engines table with the new pins and Python 3.12 for v2, contents, running, "MetricFlow v1
      scope" and "MetricFlow v2 scope" sections, known issues per engine, and the existing post linked as the
      four-engine table kept on `1.x`. Verify: every path and command in it exists and runs.
- [x] 6.3 Regenerate `matrix.json`. Verify: `python examples/comparisons/export_matrix.py --check` exits 0.

## 7. Gates

- [ ] 7.1 `examples/comparisons/run_all.sh` exits 0 on all five engines; paste the five summary tables into the
      PR description.
- [x] 7.2 Local test scope (`la-affected-tests --base main`, at least `tests/test_comparison_matrix.py`),
      `poetry run ruff check slayer/ tests/`, `poetry run basedpyright`, `poetry run la-arch-check`. Verify: all
      pass.
