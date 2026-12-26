## Context

`MariadbDialect(MysqlDialect)` (`slayer/sql/dialects/mysql.py`) overrides only the statement timeout and refuses
the regex functions, numeric `TRY_CAST` and `json_value`; everything else is MySQL's SQL, version gates included (read
against MariaDB's own 10.x / 11.x numbers). Its `sqlglot_name` is `mysql`, so anything keyed by sqlglot name
(reserved keywords) is shared with MySQL.

Live probes (MariaDB 10.5, 10.6, 10.11, 11.4, 11.8; identical unless noted), and the MySQL live suite plus the Ossie
gate run against MariaDB 11.4 with `type: mariadb`, found exactly these divergences:

| Construct | MariaDB behaviour |
|---|---|
| `REGEXP` | PCRE; follows the collation's case (default case-insensitive: 10.x `utf8mb4_general_ci`, 11.x `utf8mb4_uca1400_ai_ci`); `(?-i)` / `(?i)` override; `$` matches before a trailing newline, `\z` does not; `(?i)` is Unicode-aware |
| `REGEXP_INSTR` | two arguments; > 0 exactly when `REGEXP` matches (probed 10.6, 11.8); NULL on NULL input |
| `REGEXP_SUBSTR` | two arguments; `''` on no match, NULL on NULL input |
| `REGEXP_REPLACE` | three arguments, replaces every match; groups `\N` (`$N` is literal); `&` literal |
| no `REGEXP_LIKE`, no `REGEXP_COUNT` | — |
| `JSON_VALUE` | `'1'` / `'0'` for JSON booleans; NULL for objects, arrays, `null`, invalid JSON; `$.a[0]` on a scalar reads the scalar; `JSON_TYPE` names `BOOLEAN`, `INTEGER` (also for `1e3`), `DOUBLE`, no `DECIMAL`; JSON columns are `LONGTEXT`; `CAST(… AS JSON)` is a syntax error |
| `CAST(text AS DOUBLE / SIGNED)` | casts a valid prefix (`'12abc'` → 12); overflow saturates or wraps (`'99999999999999999999'` → `-1`) |
| `LAG` / `LEAD` | the three-argument (default) form is a syntax error |
| `ORDER BY CASE WHEN <aggregate alias> IS NULL …` | error 1247 (reference to group function); the aggregate expression itself is accepted, also under `ONLY_FULL_GROUP_BY`; a window alias is accepted |
| `STDDEV_*` / `VAR_*` over `DECIMAL` | rounded to six decimals, aggregate and windowed; exact over `DOUBLE` |
| recursive CTE | stops silently after 1000 iterations on 10.6+ (`max_recursive_iterations`); the `SET_VAR(cte_max_recursion_depth)` hint is ignored |
| outer reference inside a derived table | error 1109; no `LATERAL`; a correlation in a `LEFT JOIN … ON` against a constant one-row derived table is accepted and correct |
| `INTERSECT` / `EXCEPT` `ALL` | native from 10.5 |
| reserved words | 14 words reserved on MariaDB only (e.g. `delete_domain_id`) |

## Goals / Non-Goals

**Goals:** see `proposal.md` and the spec deltas.

**Non-Goals:**
- `regexp_count` on MariaDB (the engine cannot count matches; refused as on MySQL).
- MariaDB's native window-only `MEDIAN` / `PERCENTILE_CONT`: MySQL's exact ranked emulation already returns the right
  values on MariaDB.
- A Docker example under `examples/` (decision 5).
- MariaDB before 10.6 as a tested target (10.5 was probed and behaves the same, apart from the recursion cap).

## Decisions

1. **The live suite is `tests/integration/test_integration_mariadb.py`, reusing the MySQL suite through a `flavour`
   fixture** — the image, the datasource type, the container environment (`MYSQL_*` / `MARIADB_*`) and the few
   flavour-specific expectations (a refusal naming the database, JSON seeding without `CAST … AS JSON`). The MariaDB
   module re-exports the MySQL module's tests and overrides `flavour`. *Rejected:* an environment variable switching
   the MySQL file (the same test ids would mean two databases, and an unset variable would silently test MySQL).
   (user)
2. **Versions: the live suite runs on `mariadb:10.6` and `mariadb:11.8` (a parametrized `flavour`), the gate on
   `mariadb:11.8`** — the oldest line in common use and the newest LTS, covering both default collations; the gate
   checks meaning, which no probe found to vary by version. *Rejected:* one version (leaves 10.x and its collation
   untested); both versions for the gate (doubles ~720 cells for no measured difference). (user)
3. **MariaDB has its own version gates**: set operations are native from 10.5 and emulated below or when the version
   is unknown; no other construct reads the version, and no MariaDB translation calls MySQL's gates. *Rejected:*
   inheriting MySQL's gates (MariaDB's numbers compared to MySQL thresholds such as 8.0.31). (default)
4. **One Tier-1 list.** Every test module meaning "the Tier-1 dialects" imports the gate's `TIER1`
   (`tests/_ossie_gate.py`) instead of keeping its own; a deliberate subset is derived from it, MariaDB placed where
   MySQL is. This adds MariaDB everywhere and Trino where it is missing today; a real Trino failure there is raised
   to the user, never fixed or xfailed silently. *Rejected:* adding `"mariadb"` to each local list (keeps the drift
   that already left Trino out of nine lists); leaving the lists alone (MariaDB's SQL would be checked only nightly).
   (user)
5. **No Docker example.** (user)
6. **DEV-1975 is a duplicate of DEV-2675.** (user)
7. **`regexp_count` stays refused**, as on MySQL. (default)
8. **The null-extended semi-join correlates in its `ON` on MariaDB.** A dialect capability (on by default, off for
   MariaDB) selects a spine that projects only a constant: each first-level hop's `ON` reads the outer row's columns
   directly, attached joins' outer reads are not rebound to spine columns, and no outer column appears anywhere inside
   the derived table. The default shape stays as it is everywhere else (DuckDB rejects a correlated non-inner `ON`).
   This is the dialect hook the DEV-1935 design anticipated for an engine rejecting the spine. *Rejected:* leaving the
   engine error (MariaDB can run the filter correctly). (default)
9. **Regex: a PCRE flavour** in `patterns.py` — inline flags, with the case-sensitive form clearing `i` explicitly
   (`(?s-i)`, a new flavour field) so a case-insensitive collation never decides; end anchor `\z`; groups `\N`; `&`
   literal. `regexp_like` → `REGEXP_INSTR(x, p) > 0` (the compiled sqlglot cannot build the `REGEXP` operator as
   AST); `regexp_extract` → `CASE WHEN REGEXP_INSTR(x, p) > 0 THEN REGEXP_SUBSTR(x, p) END`
   (NULL on no match, `''` for a group that did not take part), a group read from the whole value by
   `REGEXP_REPLACE(x, '^.*?(?:p).*\z', '\N')`, so anchors and lookarounds see the original text (a re-read of the
   extracted match lets `^`, `$` and lookbehinds match at its edges); `regexp_replace` → `REGEXP_REPLACE(x, p, r)`.
   (default)
10. **Numeric `TRY_CAST`** keeps MySQL's lowering — validity grammar, integer range check, decimal precision check —
    with the grammar guard written `REGEXP_INSTR(…) > 0`. (default, codex)
11. **`json_value`** keeps MySQL's lowering (JSON validity and array-parent guards); a JSON boolean reads as `true` /
    `false` through `JSON_TYPE = 'BOOLEAN'`, and the `RETURNING` / fraction paths use MariaDB's `JSON_TYPE` names.
    (default)
12. **`LAG` / `LEAD` with a default** → `CASE WHEN LAG(1, n) OVER w IS NULL THEN d ELSE LAG(x, n) OVER w END` (`LEAD`
    likewise), built as AST; both calls share the window, so they align row for row. *Rejected:* a `ROW_NUMBER` /
    `COUNT` position test (two different windows; a tie order could differ). (default)
13. **NULL key of an aggregate alias**: in MariaDB's ORDER BY rewrite, an `IS NULL` key over an alias naming an
    aggregate projection repeats that projection's expression; the plain key keeps the alias. (default)
14. **Variance family over `DOUBLE`**: `STDDEV_*`, `VAR_*` and the `CORR` / `COVAR_*` decomposition cast their input
    to `DOUBLE` on MariaDB, aggregate and windowed. (default)
15. **A non-recursive integer sequence**: cross-joined digit rows, as many factors as the size needs, filtered below
    the size; the `SET_VAR` hint is not attached. *Rejected:* the recursive CTE (silently capped at 1000), the
    Sequence engine's `seq_0_to_N` (a plugin a server may lack), a session `max_recursive_iterations` (server state).
    (default)
16. **MariaDB's reserved words join the `mysql` set** of `slayer/sql/reserved_keywords.py`: keywords are keyed by
    sqlglot name, which MariaDB shares with MySQL, and quoting an identifier MySQL does not reserve is always valid
    there. MySQL goldens that use those words are re-blessed. (default, codex)
17. **The MySQL suite keeps its per-PR MariaDB legs** (read-only connections, timeouts, time of day): nothing that
    runs per pull request today is lost. (default)
18. **A MariaDB JSON column ingests as text** (`LONGTEXT`, groupable) and `json_value` reads it as text. (default)
19. **Spec placement**: MODIFIED deltas in `compatibility/ossie-compliance`, `queries/scalar-functions`,
    `queries/regex`, `queries/window-functions`, `queries/time-spine`, `queries/custom-granularities`; one ADDED
    requirement in `sql/statement-assembly`. No new capability. (default)
20. **Codex findings folded**: numeric `TRY_CAST` keeps the range checks (decision 10); the case flag is cleared
    explicitly (decision 9); `regexp_extract` edge cases are tested (NULL input, no match, absent group, zero-length
    match, several captures, replacement backslashes); the MariaDB spine carries no outer column anywhere (decision 8),
    tested over first-level, nested, list and attached hops, computed keys, several outer keys and the membership
    lowering; reserved words go through the shared sqlglot key (decision 16); the version contract is explicit and
    tested at 10.4, 10.5, 11.x and unreadable (decision 3); the sequence is tested at 1, 10, 1000, 1001 and a year at
    15 minutes; the MariaDB module is shown to collect every MySQL-module test on both versions, each exception named;
    the Tier-1 list replacement starts from a repository-wide inventory (decision 4). (codex)
21. **Rejected (codex): the gate's MariaDB provider must adapt its JSON seeding.** The `CAST … AS JSON` failure was
    the MySQL suite's own JSON-cells test; the gate probe on 11.4 seeded and read back every fixture table, with 713
    cells passing. (rejected (codex))
22. **Rebased on main's 0.3.0 gate.** The `compatibility/ossie-compliance` delta is main's text with MariaDB in the
    Tier-1 list and "all ten" in the Layer 2 and Layer 3 claim scenarios. Re-probed after the merge: the gate on
    MariaDB 11.8 passes (798 cells), and main's exact-decimals live test passes on 10.6 and 11.8. (user)

## Risks / Trade-offs

- [The `import *` reuse silently skips a test that builds its own container or hard-codes `mysql`] → a task proves
  the MariaDB module collects every MySQL-module test on both versions, each exception named.
- [Re-blessed MySQL goldens for the 14 newly quoted words] → only identifiers equal to those words change; reviewed
  in the diff.
- [A Trino gap surfaces in a matrix that never ran Trino] → raised to the user (decision 4).
- [A MariaDB-only regression lands between nightly runs] → the unit emission matrices run MariaDB on every PR
  (decision 4); the live suite and gate catch the rest nightly.
