## 1. Tests (pr-tests)

- [x] 1.1 New `tests/test_population_window_spelling.py`: offline `dry_run` emission (datasource type per dialect) over
  `tests/_dev2530_fixtures.server_datasets`, parametrised over snowflake, oracle and postgres; shapes
  `LAG(orders.amount, 1, 0) OVER (ORDER BY orders.amount)`, `RANK() OVER (PARTITION BY orders.region)`,
  `NTH_VALUE(ties.id, 2) OVER (ORDER BY ties.a)`, nested `SUM(LAG(orders.amount, 1, 0) OVER (ORDER BY orders.amount))
  OVER (ORDER BY orders.id)`; parse the SQL and assert every window column a layer defines is read by the plan with
  the same identifier (name and `quoted`). Verify: fails on the base (Snowflake/Oracle read unquoted).
- [x] 1.2 Same file, every-reader cases (design Decision 8), Snowflake: a grouped query ordering by a window
  (`_wrapped_window_orders` wrap), a window layer under a semi-join filter, a multi-stage query whose stage population
  carries a window layer — each asserting one spelling at every boundary. Verify: each fails on the base wherever a
  read is unquoted (a shape that already passes stays as a regression pin).
- [x] 1.3 Same file: the Snowflake SQL of every 1.1/1.2 shape passes `assert_scope_closed(dialect="snowflake")`.
  Verify: fails on the base only once 3.x's stricter validator exists (pins the backstop end to end).
- [x] 1.4 Field-level pin (design Decision 7): a `window_field(...)` field has `physical_quoted` true and a quoted
  `base_identifier`, and keeps both through `model_copy`, `PopulationWindows.extended` and `SourceBundle.rerooted`.
  Verify: fails on the base.
- [x] 1.5 `tests/test_scope_check.py` — the mismatch: the pre-fix Snowflake SQL (defined `"__slayer_w_0"`, read
  unquoted) is flagged `unprojected_column`; the quoted read is closed; the same unquoted read on postgres is closed;
  postgres `AS "Foo"` read as `t.foo` is flagged. Verify: the flagged ones fail on the base.
- [x] 1.6 `tests/test_scope_check.py` — star resolution (design Decision 5): a reserved name through `q.*` over a
  physical table flagged; through `q.*` over a derived table / CTE / set operation that projects it closed, and that
  does not project it flagged; an unqualified `*` over several sources (one derived projecting it) closed; `LATERAL`;
  `UNNEST` with a column list (flagged when absent from it) and without one (unverifiable → closed); an `n(k)` alias
  list; a non-reserved name through a physical star stays closed.
- [x] 1.7 `tests/test_scope_check.py` — dialect matrix (design Decision 6) over the Tier-1 dialects: quoted / unquoted
  mixed-case aliases read through an explicit projection, an `n(k)` list, `EXCEPT`, a set operation and a UDTF list.
  Each expectation is the database's actual resolution — probe it live via testcontainers (MySQL, ClickHouse, SQL
  Server, Trino, Oracle) or in-process (SQLite, DuckDB, Postgres via pytest-postgresql) BEFORE writing it; never
  guess; record the probe outcome on the tracker issue.
- [x] 1.8 Spine fallout (design Decision 12): the Snowflake time-spine SQL defines and reads `timestamp` with one
  spelling — pinned by the existing `test_dev2018_bucket_emission`, `test_dev2000_zone_emission[spine-snowflake]`,
  `test_dev2015_spine_emission`, `test_dev2189_statement_consumers` and `test_dev2189_rls_parity` Snowflake spine cases,
  which fail under 3.1–3.2; plus a field-level pin that `spine_field()` is exactly spelled. Verify: fail on the base.

## 2. Window column spelling

- [x] 2.1 `slayer/sql/naming.py`: helpers minting the window-layer column (`__slayer_w_{i}`), the nested window column
  (`__slayer_wn_{i}`) and the window producer's identity / window names (`__slayer_id_{i}` / `__slayer_w_{i}`);
  `stages._route_anchor_windows`, `stages._window_producer` and `generator._population_window_layers` use them.
  Verify: no `f"__slayer_w` / `f"__slayer_wn` / `f"__slayer_id` literal remains outside `naming.py`.
- [x] 2.2 `slayer/ir/planned.py` `window_field` returns an exactly spelled field. Verify: 1.4 passes.
- [x] 2.3 `generator._population_window_layers` aliases each window column with `base_identifier` of the field its
  plan reads (from the extended dataset) instead of `quoted=True`. Verify: 1.1 and 1.2 pass.
- [x] 2.4 `slayer/core/time_spine.py` `spine_field()` (exactly spelled) builds the spine dataset's field;
  `generator._spine_relation` aliases its column with `base_identifier(spine_field(), name=TIME_SPINE_FIELD)`.
  Verify: 1.8 passes.

## 3. Validator backstop

- [x] 3.1 `slayer/sql/scope_check.py` C2: compare projected names as the database resolves column names (exact after
  `normalize_identifiers`, with the database-rule override where sqlglot disagrees); drop `casefold` from `_projects`,
  `_udtf_alias_names`, `_selects_project`. Verify: 1.5 and 1.7 pass.
- [x] 3.2 Star source resolution for reserved names per design Decision 5. Verify: 1.6 and 1.3 pass.
- [x] 3.3 Fallout: run the local test scope with `SLAYER_VALIDATE_SCOPES` on (the test harness default); any other
  flagged SQL is STOPPED on and raised to the user (in-scope fix or separate gap) — never xfailed or narrowed.

## 4. Gates

- [x] 4.1 Local test scope (`la-affected-tests`) green; `poetry run ruff check slayer/ tests/`, `poetry run
  basedpyright` (no new errors vs baseline), `poetry run la-arch-check` clean.
- [x] 4.2 CI `snowflake-integration` passes `test_window_offset_functions[*]` and
  `test_window_frames[check_snowflake_value_functions | check_peer_groups_share_a_value | check_orderless_peers]`
  (trigger it on the PR if its path gate does not).
