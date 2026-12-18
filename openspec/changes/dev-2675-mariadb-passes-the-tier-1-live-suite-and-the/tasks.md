## 1. Tests first (pr-tests)

- [x] 1.1 Inventory every test-module list meaning "the Tier-1 dialects" (module-local `TIER1`, server-dialect lists,
  subsets such as `[d for d in TIER1 if d not in ("mysql", "tsql")]`, incl. `tests/test_dev2120_library_matrix.py`);
  replace each with an import of `tests._ossie_gate.TIER1` or a subset derived from it (MariaDB placed where MySQL
  is); add MariaDB and, where missing, Trino expectations. Verify: no module defines its own Tier-1 list (grep), and
  any real Trino failure is raised to the user, never xfailed or fixed silently (design decision 4).
- [x] 1.2 Gate: `"mariadb"` in `SERVER` / `TIER1`, `DISPLAY` ("MariaDB") and `INT_BOOLEANS` (`tests/_ossie_gate.py`);
  `mariadb_provider` on `mariadb:11.8` in `tests/integration/_ossie_gate_servers.py`; every per-engine declaration
  gives MariaDB MySQL's state; MariaDB rows on `docs/interfaces/ossie-compliance.md`. Verify:
  `tests/test_dev2220_compliance_page.py` and the declaration-completeness checks pass.
- [x] 1.3 `flavour` fixture in `tests/integration/test_integration_mysql.py` (image, datasource type, container env
  `MYSQL_*` / `MARIADB_*`, flavour-specific expectations: the refusal naming the database, JSON-cell seeding without
  `CAST … AS JSON`), keeping the per-PR MariaDB legs (read-only, timeouts, time of day). New
  `tests/integration/test_integration_mariadb.py` re-exporting it with `flavour` over `mariadb:10.6` and
  `mariadb:11.8`. Verify: `pytest --collect-only` shows every MySQL-module test on both MariaDB versions, each
  exception named in the module.
- [x] 1.4 Unit emission tests for each translation (design decisions 8–16), each bug-fix test failing without its
  fix: PCRE flavour (both case modes, Unicode `(?i)`, `$` vs `\z`, `\N`, literal `&`); `regexp_extract` (NULL input,
  no match, absent group, zero-length match, several captures, replacement backslashes); numeric `TRY_CAST`
  (overflow, underflow, whitespace, signs, fractions, `1e3`); `json_value` booleans and `RETURNING`; `LAG` / `LEAD`
  default; aggregate-alias NULL key; variance family over `DOUBLE`; integer sequence at 1, 10, 1000, 1001 and a year
  at 15 minutes; the MariaDB semi-join spine (no outer column inside the derived table, over first-level, nested,
  list and attached hops, computed keys, several outer keys, the membership lowering); set operations at 10.4, 10.5,
  11.x and an unreadable version; reserved words.
- [x] 1.5 Live tests for the `sql/statement-assembly` ADDED scenarios and the MODIFIED scenarios on MariaDB, in the
  MySQL-suite module (run through the MariaDB module). Verify: they fail on MariaDB before implementation.

## 2. Dialect (pr-implement)

- [ ] 2.1 PCRE `RegexFlavour` and MariaDB regex lowerings; `library_functions = PORTABLE_LIBRARY - {"regexp_count"}`.
  Verify: 1.4 regex tests and the live portable-library check pass on MariaDB.
- [ ] 2.2 Numeric `TRY_CAST` guard via `REGEXP_INSTR`, MySQL range checks kept. Verify: 1.4 `TRY_CAST` tests and the live
  cast checks pass.
- [ ] 2.3 `json_value` and spellings with JSON booleans as `true` / `false`. Verify: 1.4 JSON tests and the live
  `json_value` and native-JSON checks pass.
- [ ] 2.4 `LAG` / `LEAD` default rewrite, aggregate-alias NULL key, variance family over `DOUBLE`. Verify: 1.4 tests,
  the live window matrix and Ossie Appendix A.2 on MariaDB pass.
- [ ] 2.5 Non-recursive integer sequence; no `SET_VAR` hint on MariaDB. Verify: 1.4 sequence tests and the live
  >1000-bucket spine pass.
- [ ] 2.6 Semi-join capability and the MariaDB spine shape (`slayer/sql/dialects/base.py`, `slayer/sql/generator.py`).
  Verify: 1.4 spine tests, the live null-extended filter, and the scope-closure validator pass.
- [ ] 2.7 MariaDB version gates (set operations only; `profile_needed` override). Verify: 1.4 set-operation tests and
  `tests/test_set_operation_emulation.py` pass.
- [ ] 2.8 MariaDB reserved words in the `mysql` set; re-bless MySQL goldens that quote them. Verify: the live
  reserved-alias probe passes on MariaDB and MySQL.
- [ ] 2.9 Rewrite the `MariadbDialect` docstring (no refusals, no DEV-1975 reference). Verify: grep finds no
  `DEV-1975` in `slayer/`.

## 3. CI

- [ ] 3.1 New `.github/workflows/integration-mariadb.yml`: `schedule` + `workflow_dispatch` only, `SLAYER_REQUIRE_LIVE_ENV`,
  runs `tests/integration/test_integration_mariadb.py -m integration`. Verify: the workflow has no `pull_request` /
  `push` trigger.
- [ ] 3.2 `ossie-compliance.yml` server matrix and `.github/actions/engine-setup` accept `mariadb`. Verify: by-hand
  dispatch of the gate on MariaDB is green.
- [ ] 3.3 `--ignore=tests/integration/test_integration_mariadb.py` in `full-tier.yml` and both `CLAUDE.md`
  integration commands; a row in `.github/workflows/README.md`. Verify: the full tier does not collect the MariaDB
  module.

## 4. Docs

- [ ] 4.1 `docs/database-support.md`: MariaDB Tier-1 row (live test on 10.6 and 11.8, example "—"); the semi-join
  sentence adds MariaDB; the library table's MariaDB column ✓ except `regexp_count`; the MariaDB caveat paragraph
  rewritten to the real differences. Verify: the library-matrix doc check passes.
- [ ] 4.2 `docs/concepts/references.md` drops the MariaDB refusal clauses; `docs/getting-started/index.md` lists
  MariaDB on its own row. Verify: grep finds no "MariaDB … refuse" in `docs/`.

## 5. Finish

- [ ] 5.1 Run locally: the PR's local test scope, the MariaDB module on both versions, the gate with
  `SLAYER_GATE_ENGINES=mariadb`, ruff, basedpyright, `la-arch-check`. Verify: all green.
