# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What is SLayer?

SLayer (Semantic Layer) is a lightweight, open-source (MIT) semantic layer for AI agents,
built by MotleyAI. Instead of writing raw SQL, agents describe what data they want —
metrics, dimensions, filters — and SLayer generates and executes the query.

When writing SLayer query examples or answering questions about syntax, capabilities, or
feature behaviour, read `docs/` first — `docs/concepts/` (queries, models, formulas,
references), `docs/examples/`, `docs/cube/cube_import.md`, `docs/database-support.md`,
`docs/configuration/`, `docs/reference/`.

## Structure

The package map and per-node docs live in `architecture/`: package→node claims in the
node metadata of the LikeC4 model `architecture/model.c4` (enforced by `la-arch-check` from
MotleyAI/living-architecture), repo-wide settings in `architecture/index.yaml`, node descriptions in
`architecture/*.arc42.md`, cross-cutting principles in `architecture/system.arc42.md` §3,
and the enforcement-bundle commands in §4.

`architecture/**/*.arc42.md` and `architecture/**/*.c4` are normative harnesses, like
tests: NEVER create, modify, or delete one without explicit per-change user approval —
present the exact edit and wait for the OK, even when a broader plan already mentioned it.

## Common Commands

```bash
poetry install -E all                                # install with all extras
poetry run pytest -m "not integration"               # unit tests (excludes integration)
poetry run pytest tests/ -m "integration and not metabase_e2e and not superset_e2e" -n logical --dist loadscope \
  --ignore=tests/integration/test_integration_mysql.py \
  --ignore=tests/integration/test_integration_mariadb.py \
  --ignore=tests/integration/test_integration_clickhouse.py \
  --ignore=tests/integration/test_integration_sqlserver.py \
  --ignore=tests/integration/test_integration_trino.py \
  --ignore=tests/integration/test_integration_oracle.py \
  --ignore=tests/integration/test_integration_presto.py \
  --ignore=tests/integration/test_integration_spark.py \
  --ignore=tests/integration/test_integration_ossie_gate.py \
  --ignore=tests/integration/test_integration_composites.py  # integration tests (CI settings — see Testing)
poetry run pytest tests/test_sql_generator.py -v     # one file
poetry run slayer serve                              # REST API server
poetry run slayer mcp                                # MCP server
poetry run ruff check slayer/ tests/                 # lint
poetry run la-arch-check                             # architecture check (as CI runs it)
poetry run la-arch-diagrams                          # regenerate arc42 diagrams
```

## Key Conventions

- Use `poetry run` for all Python commands
- Pydantic v2 for all models; NEVER use dataclasses
- Use keyword arguments for functions with more than 1 parameter
- Imports at the top of files
- Cross-cutting code principles (AST-built SQL, async-first, one reader of Mode B, one
  typing, fail at save time, …) are `architecture/system.arc42.md` §3, each node's own in
  its `architecture/*.arc42.md` — all code MUST obey them

## Testing

Integration tests are marked `@pytest.mark.integration` and skip when their DB is
unavailable; shared fixtures in `tests/conftest.py`. The `integration` marker is
ONLY for tests that need an external DB server (MySQL, ClickHouse, SQL Server, Trino,
Oracle, Presto, Spark, Databricks, Athena, Metabase — all under `tests/integration/`). Tests that execute SQL through our
inline, in-process **SQLite and DuckDB** engines (e.g. the `make_exec_engine`
sqlite/duckdb fixture, or any `tmp`/`:memory:` engine) are **unit** tests that run
in the default `-m "not integration"` suite — do NOT mark them
`@pytest.mark.integration`. ALWAYS run the integration
suite with the CI invocation from `.github/workflows/full-tier.yml` (`-n logical
--dist loadscope` + its `--ignore`s) — plain `-n auto` races the notebook
suite's shared on-disk fixtures.

What CI runs on which push (tiers, tested-tree keys) and how to change it safely: `.github/workflows/README.md`.

Backends runnable locally: SQLite and DuckDB (in-process); Postgres via `pytest-postgresql`
(`factories.postgresql_proc(port=None)` spawns a throwaway server from the local
`/usr/lib/postgresql/<ver>/bin/pg_ctl` — no Docker); MySQL, MariaDB, ClickHouse, Trino, Oracle,
Presto and Spark via testcontainers (Docker). SQL Server also needs `ODBC Driver 18` (skips without it);
BigQuery / Snowflake / Databricks / Athena need credentials, so only emission tests run locally. MySQL /
ClickHouse / SQL Server / Trino run in CI only in their path-gated `integration-<db>.yml` workflows;
MariaDB / Oracle / Presto / Spark run there nightly on main, and by hand.

```bash
poetry run pytest -m "not integration"                        # unit only
poetry run pytest tests/ -m "integration and not metabase_e2e and not superset_e2e" -n logical --dist loadscope \
  --ignore=tests/integration/test_integration_mysql.py \
  --ignore=tests/integration/test_integration_mariadb.py \
  --ignore=tests/integration/test_integration_clickhouse.py \
  --ignore=tests/integration/test_integration_sqlserver.py \
  --ignore=tests/integration/test_integration_trino.py \
  --ignore=tests/integration/test_integration_oracle.py \
  --ignore=tests/integration/test_integration_presto.py \
  --ignore=tests/integration/test_integration_spark.py \
  --ignore=tests/integration/test_integration_ossie_gate.py \
  --ignore=tests/integration/test_integration_composites.py  # integration (CI settings)
poetry run pytest tests/ -m "integration or not integration" -n logical --dist loadscope  # everything
poetry run pytest -m metabase_e2e tests/integration/test_metabase_e2e.py  # live Metabase e2e (needs Docker)
```

## Linting

ALWAYS run the linter at the end of every task and fix any issues before finishing:

```bash
poetry run ruff check slayer/ tests/          # check
poetry run ruff check --fix slayer/ tests/    # auto-fix
poetry run basedpyright                       # type check: no new errors vs the baseline (CI gate)
```

## Documentation Requirements

ALWAYS update documentation when making API or user-facing changes:

- `docs/` — concept docs, getting-started, reference, configuration (user-facing only)
- When renaming a field or changing a response shape, grep all docs for the old name
- Behaviour is specified in `openspec/specs/` (via an OpenSpec change); cross-cutting
  principles and the query algebra live in `architecture/` (arc42 + status tags)

Every page under `docs/` must be linked from the `nav` block in `zensical.toml` (repo
root) — add or update the entry in the same commit as the page. Otherwise the page is
still published, but as an orphan users cannot reach through site navigation.
Intentional exceptions: `docs/CLAUDE.md` and `docs/api_gaps.md`.

Notebooks (`.ipynb`) are not in the nav: the site cannot render them. Link each one
from the page it belongs to, by its GitHub URL
(`https://github.com/MotleyAI/slayer/blob/main/docs/...`), where it opens rendered.
