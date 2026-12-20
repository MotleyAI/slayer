## 1. Tests (pr-tests)

- [x] 1.1 New `tests/test_oracle_identifier_legality.py` with a helper `unreadable_unquoted(sql)`: re-parse the emitted
  SQL with sqlglot `oracle` and return every `exp.Identifier` that is unquoted and does not fully match Oracle's plain
  rule (`[^\W\d_][\w$#]*`) — AST walk, never a token scan (design Decision 6). Verify the helper itself on a literal
  `SELECT _x FROM t _outer` (finds both) and `SELECT "_x", a FROM t o` (finds none).
- [x] 1.2 Render-level test (spec "Every name Oracle cannot read unquoted is quoted as written", design Decisions 7–8):
  build as AST, render with `tree.sql(dialect="oracle")`, names `_x`, `__X`, `$x`, `#x`, `1x` each as a column, a
  qualifier, a table alias, a derived-table alias and a CTE name; assert each renders quoted, case and characters
  as written, at every occurrence. Verify it fails on the base (unquoted `_x`).
- [x] 1.3 Render-level guards (spec "A name Oracle reads unquoted is emitted as today", "Other dialects are
  unchanged"): `a`, `Ab`, `x$y`, `x#y`, `ünï` stay unquoted and an already-quoted `"_x"` stays quoted on Oracle; a
  function name (e.g. `COUNT`, `NVL`) is not quoted; the same `_`-name statements rendered for every other sqlglot
  name in `slayer.sql.dialects.SQLGLOT_NAMES` are byte-identical to sqlglot's output with the installer's wrapper
  bypassed (call the unwrapped `can_quote`). These pass on the base and stay green.
- [x] 1.4 Installer tests (design Decision 5): installing twice wraps `can_quote` once (the wrapped method is the same
  object after a second install, output unchanged); a sqlglot dialect class without `can_quote` makes the installer
  raise. Verify both fail on the base (no installer yet).
- [x] 1.5 Query-shape unit tests (spec scenarios 1–4) over an Oracle-dialect in-memory model setup (emission only, no
  DB): (a) population `orders`, dimension `status`, measure `sum(orders.amount)`, ordered by a window over that
  measure (the issue's `_cm_orders_windows` / `_stage_inner` / `_outer` shape); (b) population `orders`, a filter on
  a related `customers` field compiled as a semi-join; (c) a two-stage query whose second stage reads the first
  (`__slayer_stage_<name>`); (d) a `first` / `last` aggregation compiled as a ranked subquery. For each, assert the
  SQL contains the minted names the scenario names (so the shape is the one intended) and `unreadable_unquoted(sql)`
  is empty. Verify each fails on the base. Match `__slayer_` names by prefix, not exact spelling: `mint` may append
  `_<n>`. Build models and queries with the current inputs (`source`, `filters`, dataset-level `primary_key`), not
  the deprecated `sql_table` / `filter` / field `primary_key`. `tests/_dev2101_fixtures.emit` emits a query's SQL
  for a dialect with no database. These tests also check that quoted names stay bound after Oracle's name folding:
  the autouse `_enable_scope_validation` fixture (`tests/conftest.py`) runs the scope validator on every emitted
  statement; never disable it here (design Decision 16).
- [x] 1.6 Non-query statement (spec "A statement run besides the query quotes its minted names"): the type probe over a
  sample (`slayer/sql/type_probe.py`, alias `_types`) rendered for Oracle has `unreadable_unquoted(sql) == []`.
  Verify it fails on the base.
- [x] 1.7 Oracle integration (`tests/integration/test_integration_oracle.py`, both images via the existing `oracle`
  fixture): extend `_SEED` with an `ordered_at DATE` and a `customer_id` on `orders` plus a `customers (id, region)`
  table with rows covering both regions; run the four 1.5 shapes live through ingestion + the engine and assert
  their exact rows (values computed by hand from the seed and written as literals in the test), order included for
  (a). Keep `test_oracle_runs_end_to_end`'s expectations valid against the extended seed. Verify locally with Docker
  (`poetry run pytest tests/integration/test_integration_oracle.py -m integration`) that the four fail on the base with
  ORA-00911.

## 2. Implementation (pr-implement)

- [x] 2.1 `slayer/sql/dialects/base.py`: add the class-level declaration of the names a database reads unquoted
  (`None` default); `slayer/sql/dialects/oracle.py`: `OracleDialect` declares `_PLAIN_IDENTIFIER`, and
  `apply_session_overrides` keeps using that one pattern. Verify `tests/test_oracle_schema_name.py` stays green.
- [x] 2.2 `slayer/sql/dialects/__init__.py`: the idempotent installer beside `install_reserved_keywords`, wrapping the
  sqlglot dialect class's `can_quote` for each declaring dialect, raising when `can_quote` is missing (design
  Decisions 2, 5). Verify 1.1–1.6 pass.
- [x] 2.3 Run every unit test that renders Oracle SQL (`grep -l '"oracle"' tests/*.py` plus `la-affected-tests
  --base main`); for any that pins unquoted Oracle text the fix changes, STOP and ask approval to align it, naming the
  file and the change. Then verify they pass.
- [x] 2.4 Verify 1.7 passes live on both Oracle images, and no golden SQL baseline changes
  (`tests/golden/*_sql_baseline.json` loaders stay green).
- [x] 2.5 `docs/database-support.md`: under Oracle, one sentence that names Oracle cannot read unquoted are emitted
  quoted as written. Verify `zensical.toml` nav needs no change (existing page).
- [x] 2.6 Lint and type-check: `poetry run ruff check slayer/ tests/`, `la-typecheck` (no new errors vs the
  baseline), and the enforcement bundle (`la-arch-check`, `npx -y likec4@1.47.0 validate architecture`).
- [x] 2.7 `SELECT` without `FROM` on Oracle (design Decision 17): new `tests/test_oracle_select_from_dual.py`, render
  level: `SELECT 1 AS x` as the statement, a CTE body, a `UNION ALL` branch and a scalar subquery each emit `FROM dual`
  for Oracle; `SELECT a FROM t` is unchanged; the same statements for every other name in `SQLGLOT_NAMES` are
  byte-identical with the wrapper bypassed; installing twice wraps once; the semi-join shape's Oracle SQL has its
  `_placeholder` select read `FROM dual`. Verify they fail before the change. Then `base.py` declares
  `select_needs_from` (`False`), Oracle `True`, and `slayer/sql/dialects/__init__.py` gains the idempotent installer
  wrapping the generator's `exp.Select` transform. Verify the live semi-join shape passes on 21 XE.
- [x] 2.8 An outer column keeps its binding (design Decision 17, found at pr-review): the from-less `SELECT` reads
  `FROM (SELECT 1 FROM dual)`, not a bare `FROM dual`. Align 2.7's expected strings and placeholder assertion; add a
  render-level test that `SELECT (SELECT dummy) AS r FROM t` keeps `dummy` unbound inside the subquery, and an Oracle
  integration test that it returns the enclosing query's `dummy` on 23 and 21 XE. Verify they fail before the change.
- [x] 2.9 The one-row column is minted (design Decision 17, system P16, found at pr-review): the source reads
  `FROM (SELECT 1 AS "__slayer_one" FROM dual)`, its column minted against every name in the statement. Align the
  expected strings; add render-level tests that a quoted outer `"1"` stays unbound inside the subquery and that a
  statement holding `__slayer_one` gets `__slayer_one_1`, and a quoted-`"1"` case in the Oracle integration test on 23
  and 21 XE. Verify they fail before the change.
