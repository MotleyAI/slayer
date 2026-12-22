## Context

- `examples/comparisons/` holds one dataset (`dataset.sql`), one probe file (`probes.yaml`, 392 probes, one block per
  engine), four runners, and the feature matrix (`matrix.yaml`, 56 rows) exported to `matrix.json`.
- motley-website holds one `matrix.json`, synced from SLayer's `1.x` branch. It feeds the existing four-engine post
  and nine `/compare` pages. The file on `main` is not on the site; `export_matrix.py` on `main` links probes at the
  `main` ref.
- The matrix on `main` was last updated for SLayer 1.8.x; SLayer is at 2.3.
- No `slayer.*` package changes, so no model, arc42 or import-law edit. System principle 6 (Pydantic v2, never
  dataclasses) binds the new runner, with the repo conventions (imports at the top, keyword arguments).

### MetricFlow v2 facts, probed on 2026-12-18 at 0.7.0

- Packages: `metricflow-sql` (Python >= 3.12), `dbt-metricflow-sql[sidecar]` (pulls `metricflow-sql-sidecar`),
  with `dbt-core` 1.12 and `dbt-duckdb`. They install into one venv. The plugin's console script is `dbtsl`;
  `metricflow-sql[server]` ships `metricflow-serve`.
- It runs locally with no dbt account: `dbt run`, then
  `dbtsl query --local --project-dir . --profiles-dir . "<MetricFlow SQL>"`. `dbtsl explain --local` prints the
  warehouse SQL. One CLI call takes about 4 s.
- This query returned correct rows on `dataset.sql` (staging views over `main.orders` / `main.customers`):
  `SELECT customer.city, AGG(revenue) AS rev, AVG(SUM(amount) PER (customer_id)) AS avg_per_cust,
  SUM(AGG(revenue)) OVER () AS total FROM orders GROUP BY ALL ORDER BY 1`.
- A dataset under `knowledge.datasets` resolves only columns the dbt model declares under `models: - columns:`;
  without them: `Column 'amount' could not be resolved`. A relationship's `key` names must be key names or fields of
  the target (`key: [{ name: id, expr: customer_id }]` against `primary_key: [id]`).
- `dbt_metricflow_sql/client.py` has `compile_sql(url, sql, dialect, input_dialect)` and `run_query(...)` against a
  MetricFlow server URL; `dbt_metricflow_sql/server.py` manages the local one.
- The whole v2 documentation ships in the plugin as `dbt_metricflow_sql/llms-full.txt`; the upstream docs are
  `docs/*.md` on the `v2` branch (`concepts.md`, `sql_extensions.md`, `yaml_schema.md`, `dbt.md`, `from_v1.md`,
  `common_patterns.md`).
- Evals: `dbtsl eval` runs evals declared under `evals:` / `agents:` in the dbt project. A `claude_code` agent runs
  on Claude Code through `@agentclientprotocol/claude-agent-acp` with `dbtsl ... --local`; a `base` agent runs on
  dbt Wizard, a binary downloaded from `public.cdn.getdbt.com`. LLM judges need the `evals` extra and the user's
  own API keys. `dbtsl eval-platform` and `dbt/` models are dbt platform only. The docs give a DuckDB profile that
  attaches the database read-only for trials.

## Goals / Non-Goals

**Goals:**

- A five-engine table on `main`: SLayer, Malloy, Cube Core, MetricFlow v1, MetricFlow v2, 62 rows.
- Every "verified" claim backed by a probe that passes at the pinned versions.
- Every cell of every engine reviewed against the newest release.

**Non-Goals:**

- motley-website (DEV-2716): the new post, five-column rendering, syncing a second file.
- The `1.x` backport of cells found wrong at the old post's versions: a follow-up, asked about once the list exists.
- dbt platform features, dbt v2 nightly builds, Cube Cloud.
- Running the engine runners in CI (unchanged: only the exporter and block validation are tested).
- Hash-locked Python requirements.

## Decisions

1. **Five columns, v1 beside v2** (user). Weighed: v2 replacing v1. v1 is the released `metricflow` package and what
   dbt users run; v2 is a pre-release; showing both shows what v2 changes.
2. **v2 baseline includes constellations and entities** (user). Weighed: tagging them `model_declared`. They are
   structure, like the other engines' joins. Baseline = staging views, datasets with primary keys and
   relationships (regions, customers, orders, returns, events, customer tags, a day calendar), one aggregate
   calculation per measure, one constellation over the facts (orders, returns, events) with shared roles, a
   `customer` entity. Model-declared = any calculation or metric beyond a base aggregate, in its own file, probed,
   reported separately, not counted on Q rows. A difference such as Q26 (SLayer needs no declaration, v2 needs the
   constellation) is carried by the caveat text.
3. **A bug lowers a pre-release verdict as for any engine** (user). Weighed: grading v2 on its documented design.
   The verdict is what the pinned version does; the probe is `KNOWN-BUG`; the caveat says "pre-release" and links
   the upstream report.
4. **Cells wrong at the old post's versions are fixed here and backported to `1.x` in a follow-up** (user). Weighed:
   new table only. While reviewing, keep two lists: cells changed because upstream changed, and cells that were
   wrong at the old versions (Cube Core 1.7.46, MetricFlow 0.213, Malloy 0.0.434). The second list is posted as a
   comment on DEV-2713.
5. **New rows Q28–Q31 and C30, OpenTelemetry included** (user).
6. **C31 Agent evals only if it is in the open-source, unpaid offering** (user). The row stays only if an eval run
   completes locally with no dbt platform account (plugin + a `claude_code` agent on DuckDB). The cell grades only
   that path; the caveat states dbt Wizard's licence and what is platform-only. If the run fails, the row is
   dropped and the table has 61 rows.
7. **v2 probe coverage** (user): every engine-neutral probe (has `truth_sql`, not about one engine's construct)
   gets a v2 block against the same truth; every v1 probe gets a v2 counterpart; v2-only probes for its own
   constructs and the dataset's edge cases; at least one v2 probe per row wherever a runnable check is possible.
   No v2 block on another engine's construct-specific probes.
8. **Website work is DEV-2716**, with its own worktree (user).
9. **The new table lives on `main`, the old one on `1.x`** (default: the site already syncs from `1.x`, and
   `main`'s file is not on the site).
10. **Pin: `metricflow-sql` 0.7.0 or the newest release on the day implementation starts** (default; codex). The
    exact version is written to `metricflow_v2/requirements.txt` and to the `tools:` metadata; Python 3.12 is
    stated in the README. The column is labelled "MetricFlow v2" with `prerelease: true`. The model is written
    natively, not through the automatic v1 conversion.
11. **v2 runs through open-source dbt-core and the plugin, one local server per run** (default; codex). Never one
    CLI process per probe. The runner checks readiness with a timeout, applies a per-query timeout, always stops
    the server, and captures compile errors and warehouse errors as probe data.
12. **SLayer's C31 cell is "no"** (default, stated to the user): slayer-evals is an open benchmark harness for
    SLayer's own agent surface, not a feature users point at their models; the caveat names it.
13. **`skip_specs: true`** (default): no specified behaviour changes.
14. **Tool metadata** (user; shape from codex): `matrix.yaml` gets `tools: [{key, label, version, prerelease}]` in
    column order; each `matrix.json` tools entry carries the same four fields.
15. **The C31 check is a one-off** (user): an eval run needs an LLM, so it is not in `run_all.sh`. The eval and
    agent YAML live in the v2 dbt project, the command in the README, and the cell says how it was checked.
16. **Pins of Malloy, Cube Core, MetricFlow v1 (with dbt-metricflow, dbt-core, dbt-duckdb) and DuckDB move to the
    newest releases** (user). SLayer runs at HEAD.
17. **Cube's legacy planner** (user): if the newest Cube Core has removed it, the runner's legacy mode, the
    `planners` / `planner_expect` fields, the legacy-only probes and the known issue about it are removed;
    otherwise nothing changes.
18. **Upstream bug reports are drafted with a minimal repro; posting needs the user's OK** (user).
19. **A "verified" cell needs a probe** (codex): `export_matrix.py` refuses a cell whose text says "verified"
    unless its row has a probe with that engine's block. Existing cells that fail get a probe or lose the word.
20. **Each declared v2 concept is exercised by a probe** (codex, in part): each relationship, the constellation,
    the entity and the one-to-many path. Rejected (codex): separate model-introspection fixtures, which would
    duplicate the probes.
21. **A v1 probe's v2 counterpart** (codex) is a query-only block, a `model_declared` block, or a block expecting
    v2's error. A v1 probe about a v1-only construct gets no counterpart and is listed with its reason in the PR
    description.
22. **Coverage and pin tests** (codex, in part): the rows with no v2 probe equal an explicit list in the test; the
    `tools:` versions equal the pins in each engine's `requirements.txt` / `package.json`. Not added: a separate
    known-bug audit, since the runners already `FAIL` on a result that is neither truth nor the buggy value.
23. **Wording** (codex): every engine block re-runs on its engine. An unexpected `FAIL` is resolved; a
    reproducible upstream bug stays `KNOWN-BUG` with its signature and link; a `FIXED` updates the expectation,
    the cell and the known-issues entry together.
24. **Rejected (codex): "`matrix.json` cannot serve both posts"**. The site syncs from the `1.x` branch, so
    `main`'s file is a different file; the site cannot consume it until DEV-2716.
25. **Rejected (codex): hash-locked requirements**. No other Python engine in the suite uses them.

## Risks / Trade-offs

- v2 releases several times a week → the pinned snapshot can be stale within days. Mitigation: `FIXED` status, and
  a re-pin and re-run before the post publishes (DEV-2716).
- The newest Malloy, Cube or MetricFlow v1 release may break a runner → fix the runner; the README records the pins.
- A SLayer probe for a new claim may expose an engine bug → stop and ask the user (flow rule); never narrow the
  probe or xfail it alone.
- C31 depends on an LLM run that cannot be repeated in CI → the cell says how it was checked; the row is dropped
  if the run needs a dbt platform account.
