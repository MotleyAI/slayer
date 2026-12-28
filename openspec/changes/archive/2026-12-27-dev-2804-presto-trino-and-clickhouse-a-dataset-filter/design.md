## Context

A restriction across a to-many relationship is emitted in `slayer/sql/generator.py` by two builders:
`_association_exists` (a dataset filter's joined reads, from `_filtered_dataset`) and `_build_semi_join_exists` (a
query filter the planner pushed as a `SemiJoinFilter`). Three shapes exist today:

- **flat**: `EXISTS (SELECT 1 FROM hop … WHERE hop.key = outer.key AND P)` — every first-level hop inner, the
  correlation in `WHERE`;
- **spine**: `EXISTS (SELECT 1 FROM (SELECT outer.key AS key) AS spine LEFT JOIN hop ON spine.key = hop.key WHERE P)`
  — used when a first-level hop is null-extended, or an attached value's join reads the outer row. A dataset filter
  always takes it (`null_extended = declared_left`, no null-rejection analysis on its SQL-text predicate);
- **constant spine, correlated `ON`** (`spine_carries_outer_keys = False`, MariaDB): `FROM (SELECT 1) AS spine LEFT
  JOIN hop ON outer.key = hop.key`.

ClickHouse adds `joined_membership` (an `IN` rewrite) and the correlated-subquery gate
(`correlated_subqueries_gated`, `_require_correlated_subqueries`, the profile probe, the setting attach, the
association stamp that feeds them).

Live probes (2026-12-25/26; filter `tier = 'gold' or orders.status = 'ok'`, NULL-key rows included):

| Shape | Runs | Fails / wrong |
|---|---|---|
| spine | Postgres 16, MySQL 8.0, SQL Server 2022, SQLite, DuckDB, Spark 4.3 | Trino 483, Presto 0.300, ClickHouse 25.4/25.8/26.12, Spark 3.5.10, MariaDB 10.6/11.8, Snowflake, Redshift (errors); BigQuery (errors when the filter holds on a row with no related row); Oracle 18 and 23 return 1 row of 3 |
| correlated `ON` | Postgres, MySQL, MariaDB, SQL Server, Oracle 18/23, SQLite, Spark 4.3 | DuckDB, Trino, Presto, ClickHouse, Spark 3.5.10, Snowflake, Redshift, BigQuery |
| flat (`WHERE`-only correlation) | every engine above | ClickHouse without the setting or below 25.4 |
| keyed join | every engine above, and ClickHouse 24.8 | — |
| copy of the source, null-safe correlation in `WHERE` | most | ClickHouse 25.4/25.8 (`isNotDistinctFrom` only in `ON`; the `OR … IS NULL` spelling returns a wrong count on 25.8) |
| split `EXISTS` / `NOT EXISTS` | most | ClickHouse 25.4 |
| tuple `IN` | — | SQL Server, Presto (syntax); loses NULL keys elsewhere |

Oracle 21 and the Oracle result through SLayer end to end were not probed; the live suite covers both.

BigQuery, re-probed live 2026-12-27 on this change's shared scenarios: the spine and correlated `ON` fail the
null-extended, absence and NULL-key scenarios ("Correlated subqueries that reference other tables are not supported
unless they can be de-correlated"); the `WHERE`-only selection runs all five.

Principles that apply: `python.sql` 2 (dialect quirks only in `dialects/`), 7 (null-safe join-backs through the one
builder), 9 (fail closed), 10–11 (relations rooted where their rows live; each distinct relation emitted once), 13
(one relation door); semantics Axiom 3.3 (filtered datasets) and Law 6 (lowering soundness). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**

- Every Tier-1 engine runs a dataset filter and a query filter across a to-many hop, null-extended or not.
- One builder for both; the form chosen by one declared dialect fact; a dialect that declares nothing gets a form
  that runs everywhere.
- ClickHouse needs no correlated subquery at all.
- Emitted SQL on Postgres, MySQL, SQL Server, SQLite and DuckDB does not change.

**Non-Goals:**

- Null-rejection analysis for dataset-filter predicates: they stay always null-extended.
- A version-dependent form on Spark (4.x runs the correlated shapes; both versions take the keyed join).
- Removing `ServerProfile.correlated_subqueries`: it stays, accepted and ignored.
- Changing DEV-1993's state; its case is a scenario here.

## Decisions

1. **The keyed join is the universal form; correlated forms stay where the engine runs them soundly.** Weighed: the
   keyed join on every engine (one shape, but a restriction over the whole related table where a correlated `EXISTS`
   probes an index); split `EXISTS`/`NOT EXISTS` (fails on ClickHouse 25.4, 2ⁿ branches, no form for an attached
   value read against the outer row). `(user)`
2. **ClickHouse takes the keyed join for every to-many restriction and loses the gate.** Weighed: keep the gated
   flat `EXISTS` and use the keyed join only for null-extended filters. The keyed join runs on any server and for
   `readonly = 1`; ClickHouse decorrelates a correlated `EXISTS` into a join anyway. `(user)`
3. **Today's spine stays on Postgres, MySQL, SQL Server, SQLite, DuckDB and MotherDuck; correlated `ON` on MariaDB
   and Oracle.** Weighed: one correlated shape (correlated `ON`) with DuckDB on the keyed join. Postgres is the case
   whose SQL must not move. `(user)`
4. **Query-filter semi-joins are in scope with dataset filters**: they emit the same shape and share the builder.
   `(default)`
5. **Spark takes the keyed join on 3.5 and 4.x alike**: one form per dialect, no version read. `(default)`
6. **Snowflake, Redshift and BigQuery are `WHERE`-only**: each rejected both spine shapes live (BigQuery on a
   restriction that holds on a row with no related row, 2026-12-27). `(user)`
7. **Oracle moves to correlated `ON`**: today's spine returned 1 row of 3 on 18 and 23. `(default)`
8. **A dialect that declares nothing is `WHERE`-only**: the keyed join runs everywhere, the spine does not.
   `(default)`
9. **The keyed join's keys are the source columns the restriction reads**, not the primary key: always available,
   needs no trust in declared keys. `(default)`
10. **`ServerProfile.correlated_subqueries` stays accepted, ignored and deprecated**: custom SQL clients construct
    `ServerProfile`. The dialect flags and hooks are internal and are removed. `(default)`
11. **Dataset-filter predicates stay always null-extended**, as today. `(default)`
12. **DEV-1993 is fixed as a consequence of decision 2.** `(default)`
13. **The association-metadata chain goes as one unit**: `_stamp_association`, `association_datasets`,
    `PlannedStatement.associated`, the `associated` argument threaded through `query_engine`, and the setting
    attach. Their only consumers are the gate and the attach. `(codex)`
14. **The builder takes the hops and a predicate renderer bound to a row-source alias**, never a rendered predicate:
    a dataset filter (SQL text entered through `ScopeFrame.enter_predicate`) and a pushed query filter (`ValueKey`
    conjuncts through `render_value_key`) each supply one. The keyed form renders the predicate against its own
    second read, so it cannot keep the outer alias. `(codex)`
15. **The keyed relation projects every source column the restriction reads** — join keys, columns the predicate
    reads (through computed fields too), and columns an attached value's join reads — and the join-back covers all
    of them. Regression case: rows `(5, gold)` and `(5, silver)` with one `bad` entry keep only the gold row.
    `(codex)`
16. **`DISTINCT` and the null-safe join-back are required**, on every projected column, through
    `build_grain_joinback_condition`. `(codex)`
17. **Row-level security's non-correlated `IN` is selected by the new fact** (nowhere), and the keyed join is
    spelled `GLOBAL` on ClickHouse `Distributed` tables wherever `IN` is today. `(codex)`
18. **Spec requirements stating the gate are revised in this change**: `database/client-contract`,
    `queries/cross-model-aggregates`, `sql/statement-assembly` (list refusal), `sql/forced-filters`,
    `queries/semantics`. `(codex)`
19. **Unchanged SQL is pinned per shape** on the six derived-table dialects: spine, flat, attached value, list hop,
    multi-hop, two first-level hops. `(codex)`
20. **Each body a semi-join can restrict has a form-parity case** (the seven `_semi_join_exists_conditions` sites:
    base, windowed, ranked, association producer, gated one-row base, and the two producer paths). `(codex)`
21. **One shared live scenario module**, with exact expected rows, is consumed by every Tier-1 server suite, beside
    emission assertions per form. `(codex)`
22. **sqlglot is raised to `>=30.20,<30.21`, and every join inside a ClickHouse keyed relation is `GLOBAL`**: under
    `distributed_product_mode = 'deny'` each of them must be (probed live: Code 288 without), and `sqlglot[c]` before
    30.20 cannot parse a second `GLOBAL` join after an `ON`. Weighed: `GLOBAL` on the first inner join only, leaving a
    restriction joining several relations on Distributed tables to DEV-1991. `(user)`

### Shape of the keyed join

For the issue's repro on a `WHERE`-only or ClickHouse dialect:

```sql
FROM (SELECT rows.* FROM customers AS rows
      JOIN (SELECT DISTINCT r.id FROM customers AS r LEFT JOIN orders AS o ON r.id = o.customer_id
            WHERE o.amount > 0) AS m ON <null-safe m.id = rows.id>) AS buying_customers
```

- The inner relation is rooted at a second read of the row source: the dataset's backing relation for a dataset
  filter, the producer's root relation for a pushed filter. Hops below it are plain `LEFT`/`INNER` joins by
  `null_extended`; a to-one path from the root to a first-level hop's parent is joined inside it too, as is every
  attached value the restriction reads (all of them, joined against the second read's members).
- It is a restriction of the root's rows, applied where the body's root relation is emitted, not a `WHERE`
  conjunct: on a keyed-join dialect the seven condition sites receive nothing for that group.
- A second read of the same relation is shared by the one-relation-per-statement rule where it applies.

### The dialect fact

One field on `SqlDialect` replaces `spine_carries_outer_keys`, `joined_membership` and
`correlated_subqueries_gated`, with four values: nowhere / `WHERE` only (default) / join `ON` / derived table. The
builder reads it; `session_policy` reads "nowhere" to choose `IN`. A test can set it on a SQLite or DuckDB dialect
copy to run any form that engine accepts (SQLite: all four; DuckDB: all but join `ON`).

## Risks / Trade-offs

- **A restriction that reads many source columns makes a wide `DISTINCT`** → the columns are only those read; the
  common case is the join key alone.
- **A non-deterministic row source read twice** (a SQL-backed dataset calling a random function, a per-query row
  number) can disagree between the reads → the shared-relation rule emits one relation where the bodies are equal;
  a keyless root's row number is not a column the restriction reads.
- **A selective outer filter no longer narrows the related scan on `WHERE`-only engines** → those engines
  decorrelate into joins and push filters themselves; the row stores keep their correlated forms.
- **`GLOBAL` join on `Distributed` tables is asserted, not yet probed** → scenario "ClickHouse Distributed tables"
  runs it live under `distributed_product_mode = 'deny'`; the task says to stop and ask if it does not hold.
- **Existing tests pin `EXISTS` or the gate on dialects whose SQL changes** → each is an approval request in the
  tests stage, per file.
