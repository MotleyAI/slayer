## Why

MariaDB renders as MySQL but is measured by nothing: it refuses the regex functions, numeric `TRY_CAST` and
`json_value` at plan time, fails on the engine for `LAG`/`LEAD` defaults, NULL-ordered aggregates and the
null-extended semi-join, and silently returns wrong values (variances rounded to six places, time spines cut at
1000 buckets). Promoting it to Tier 1 makes it run, and pass, the same live suite and Ossie gate as every Tier-1
database.

## What Changes

- `MariadbDialect` translates the regex functions and `~` operators (PCRE), numeric `TRY_CAST` (and so text-to-number
  coercion) and `json_value` with its spellings; `regexp_count` stays refused, as on MySQL.
- MariaDB-specific SQL for what its engine rejects or computes inexactly: `LAG`/`LEAD` with a default, the NULL key
  of an ordered aggregate alias, the variance family over `DECIMAL`, a non-recursive integer sequence, and a
  null-extended semi-join correlated in its `ON`.
- MariaDB reads its own version for set operations only (`INTERSECT`/`EXCEPT ALL` native from 10.5).
- MariaDB's reserved words join the one reserved-keyword set.
- MariaDB joins the Tier-1 databases: the Ossie gate (Layer 1, Layer 2, Layer 3) gains a MariaDB provider; the MySQL
  live suite runs against MariaDB 10.6 and 11.8 nightly and by hand, never per pull request; every unit matrix over
  the Tier-1 dialects reads the gate's one list.
- Docs list MariaDB as its own Tier-1 row; the MariaDB refusals leave the docs.

## Capabilities

### New Capabilities

### Modified Capabilities
- `compatibility/ossie-compliance`: the Tier-1 databases include MariaDB (ten).
- `queries/scalar-functions`: MariaDB translates the whole library except `regexp_count`.
- `queries/regex`: case-sensitive matching under MariaDB's case-insensitive collation.
- `queries/window-functions`: the server-database scenarios run on MariaDB.
- `queries/time-spine`: the spine runs on MariaDB, large ranges included.
- `queries/custom-granularities`: the server-database scenarios run on MariaDB.
- `sql/statement-assembly`: a MariaDB server returns what a MySQL server returns.

## Impact

- `slayer/sql/dialects/mysql.py` (`MariadbDialect`), `slayer/sql/dialects/patterns.py`,
  `slayer/sql/dialects/base.py` (a semi-join capability), `slayer/sql/generator.py` (the semi-join spine),
  `slayer/sql/reserved_keywords.py`.
- Tests: `tests/integration/test_integration_mysql.py`, new `tests/integration/test_integration_mariadb.py`, the gate
  (`tests/_ossie_gate.py`, `tests/integration/_ossie_gate_servers.py`, declarations), every module with its own
  Tier-1 list.
- CI: new `.github/workflows/integration-mariadb.yml`; `ossie-compliance.yml`, `.github/actions/engine-setup`,
  `full-tier.yml`, `.github/workflows/README.md`; `CLAUDE.md` integration commands.
- Docs: `docs/database-support.md`, `docs/concepts/references.md`, `docs/getting-started/index.md`,
  `docs/interfaces/ossie-compliance.md`.
