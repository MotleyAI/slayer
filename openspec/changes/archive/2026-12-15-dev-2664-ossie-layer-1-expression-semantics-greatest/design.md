## Context

See proposal.md for the motivation. Current state (probed 2026-12-15, after merging DEV-2662 at `72a35d40d`):

- Gaps naming DEV-2664: query cases `greatest_least_null` (.1–.3, every Tier-1 engine) and `numeric_semantics` (MySQL only) in `tests/_ossie_gate_suite.py`, and fixture line `SELECT a FROM t` in `tests/test_dev2394_validity.py` `LINE_GAPS`. The Layer 1 manifest (`tests/_dev2446_required_manifest.py`) declares none.
- `greatest` / `least` skip NULLs today: `SqlDialect.build_extremum` emits the native function where the engine skips NULLs and coalesced terms (`coalesced_extremum`) where it propagates; Snowflake emits `*_IGNORE_NULLS`, SQLite coalesced scalar `MAX` / `MIN`, ClickHouse coalesced lower-case calls, SQL Server gates on 2022.
- `invalid.txt`'s ten new lines: the native validity check refuses all ten; `ossie-l3` filters (`read_filter`) and `ossie-l2` statement expressions (`read_expression`) refuse all of them; Mode B under the default refuses all but `x::int`, which SLayer writes as `CAST(x AS type)` (`core/portable_sql.py`). Only `SELECT a FROM t` slips through, in the validity check, under a spec carve-out written when upstream still accepted it. Upstream now refuses it (validator rule 7, `query_shape_error`).
- `ROUND`: MySQL's true division casts the dividend to `DOUBLE` (`mysql.py` `true_division`), and MySQL's `ROUND` breaks an exact binary tie to even. ClickHouse's `build_round` handles only number literals; its `round` breaks a Float64 tie to even. Postgres casts to `numeric` (`_cast_round_arg_to_numeric`, and `round_half_away` at 0 digits). One-argument `round(x)` reaches no hook (`render/row_expr.py`): native `ROUND(x)`, half-to-even on doubles on Postgres and MySQL.
- `DAYOFWEEK`, `DATEDIFF`, true division: the gate passes, but row 3 is a Monday, and no row tells a `DATEDIFF` that counts elapsed units from one that counts boundaries at a year, week, timestamp or reversed range.
- `AT TIME ZONE`: apache/ossie PR 718 is open and unmerged; no 0.3.0 RC tag exists.

Architecture: touches `python.sql` (dialects, render) and `python.core` (`ossie_validity`). No import, model or arc42 change. Binding principles: system P4 (AST-built SQL), P8 (one reader and writer of Mode B: the parser is untouched, the refusal lives in the one validity check), P10 (one typing: `round(x)` keeps its type; the NULL rule changes no type), P11 (fail at save time: rule 7 runs at save); `python.sql` P1 (AST end to end), P2 (dialect quirks only in `dialects/`), P9 (fail closed), P14 (emitted types are logical types); semantics P4 (position parity: one meaning in every position).

## Goals / Non-Goals

**Goals:**
- Ossie's meaning for `GREATEST` / `LEAST` and `ROUND` on every dialect that translates them, through one builder each.
- Parity with upstream's validator on queries in portable expressions.
- Layer 1 rows that would catch a regression of any of these on any Tier-1 engine.

**Non-Goals:**
- `AT TIME ZONE` while apache/ossie PR 718 is unmerged (the issue makes it conditional on a merge before RC1).
- `CAST` of a fraction to an integer: Ossie does not specify its rounding; SLayer's documented rule stays.
- Migrating stored `greatest` / `least` expressions to keep the old meaning.
- Per-engine checks of the grammar's refusals (decision 7).

## Decisions

1. **`GREATEST` / `LEAST` follow Ossie on every dialect, with no stored migration (default).** expression_language.md, "Comparison Functions" (SQL:2023 T054) decides the meaning, and the issue rules out a stored-file change and asks for a release note.
   - **Mechanism (structural):** one dialect capability — whether the native function skips NULL arguments — and one shared builder. A dialect whose native function propagates NULL emits it as is; one that skips NULLs emits upstream's own expansion `CASE WHEN a IS NULL OR b IS NULL … THEN NULL ELSE GREATEST(a, b, …) END` (the expansion in `compliance/query/greatest_least_null.ost`). This replaces the three coalescing variants (upper, lower, `MIN` / `MAX`). Snowflake emits plain `GREATEST`; SQLite plain scalar `MAX` / `MIN`; ClickHouse, whose behaviour changed at 24.12, the expansion. SQL Server's version gate stays.
   - The CASE takes its type from its `ELSE` branch; argument coercion stays in `GREATEST`'s arguments, so no logical type changes.
   - **Release note:** stated in the PR description and the commit message (release notes are drafted at release time, never staged).
2. **`::` stays a SLayer spelling under the default conformance (default).** It is refused wherever text is declared as Ossie's portable SQL: a document's `sql` or unsuperseded `OSSIE_SQL_2026` entry (native validity check, at load and save) and every expression under `ossie-l3` / `ossie-l2`. SLayer writes it as `CAST`. **Rejected:** refusing it in SLayer's own language — it breaks input that works today and gains no Ossie validity, since the stored text is already `CAST`.
3. **Upstream's whole rule 7 is ported, not only a root `SELECT` (default).** The existing requirement already demands agreement with upstream's validator; a list of root shapes would miss subqueries. One tree check, with upstream's message texts; `FILTER (WHERE …)` and window frames are part of the expression.
4. **An exact floating-point tie rounds away from zero on every Tier-1 dialect (default).** expression_language.md, "Numeric Semantics": the rule applies to the value as stored, best effort only for values that are not exact binary ties. SLayer's "the database's own" for floats is modified accordingly.
   - **Mechanism:** the dialect's round hook dispatches on the argument's derived logical type, not on literal-ness. On MySQL and ClickHouse a DOUBLE / FLOAT argument (a column, arithmetic such as `orders.amount / 4`, a literal) gets an exact-tie rendering — the spec's `SIGN(x) * (FLOOR(y) + CASE WHEN y - FLOOR(y) >= 0.5 THEN 1 ELSE 0 END) / f` with `y = ABS(x) * f`, or an equivalent the implementation proves on that engine. An exact (DECIMAL / INT) argument keeps the native `ROUND`. (codex)
5. **`round(x)` is `round(x, 0)` (user, approved extension).** The one-argument call is normalised before dialect dispatch, keeping the result type `round(x)` derives today. (codex: it reached no hook)
6. **`AT TIME ZONE` is out while PR 718 is unmerged (default).** pr-implement re-checks the PR first; if it merged before RC1, it stops and asks to extend the plan.
7. **The grammar's refusals are checked once, independent of the engine (user).** The gate spec already runs `valid.txt` / `invalid.txt` "once each", and every Layer 1 row must name a construct the spec lists. A refusal never reaches a database. The checks are the validity parity tests against upstream's validator, plus the strict-conformance tests of `queries/expression-grammar`. Per-engine refusal rows were rejected: they would change two gate requirements to add runs that cannot fail differently on any database. The issue's "an executed check on every Tier-1 database" reads as the constructs with a value: `GREATEST` / `LEAST`, `ROUND`, `DAYOFWEEK`, `DATEDIFF`.
8. **`docs/upgrading/2.0.md`'s bullet is amended, not left stale (default).** Its remedy states the opposite meaning; a reader upgrading from 1.x straight to the current release would follow it.
9. **A stored document a tightened validity rule invalidates is unloadable, not rewritten (default).** The existing requirement rules this; SLayer's Mode B cannot read a query in a portable expression either, so no working dataset is lost.
10. **Value checks on every type (codex).** The NULL rule is tested for DECIMAL, DOUBLE, DATE / TIMESTAMP, time of day, and TEXT beside a number, keeping each type and value.
11. **Rule 7 tested in both directions (codex).** Refused: a written `SELECT`, a clause, a projection list, a set operation, a subquery in a comparison, `EXISTS` and `IN`. Accepted: `FILTER (WHERE …)`, a window's `PARTITION BY` / `ORDER BY` / frame. Each verdict is checked against upstream's validator as well.
12. **Every registered dialect is covered (codex).** One test walks every dialect SLayer registers: `greatest` / `least` with a NULL argument execute to NULL in-process and in the gate, and every other dialect's emitted SQL is the NULL-propagating form, so no override bypasses the shared builder.
13. **Rejected (codex): evaluating each argument once.** The expansion reads every argument twice. It is upstream's own expansion, the library refuses volatile functions, and today's coalesced form already repeats every argument; aggregates and windows inside the `CASE` are valid SQL. The cost is longer SQL only.
14. **Existing tests that pin the old meaning are aligned (default).** Ossie decides the meaning, so tests asserting NULL skipping, the coalesced or `*_IGNORE_NULLS` SQL, the `SELECT` carve-out, or a float tie to even are aligned in place.
15. **Server cells are calibrated by a dispatched gate run (default; as DEV-2662 decision 12).** A new row that fails on a server engine is fixed here; declaring it a gap needs the user's call.

## Risks / Trade-offs

- [Users relying on NULL-skipping `greatest` / `least`] → the docs, the 2.0 upgrade note and the release note give the remedy: `greatest(coalesce(a, b), coalesce(b, a))`.
- [The exact-tie rendering on MySQL / ClickHouse loses precision for very large doubles, `ABS(x) * f` in DOUBLE] → it is the spec's formula, which adds the fraction test rather than 0.5; the "just below a tie" scenario guards the common failure.
- [ClickHouse's `greatest` changed meaning at 24.12] → the expansion is correct on both sides of that version.
- [A stored Ossie document holding a query in a portable expression stops loading] → the error names the field; other documents and datasets load (`models/document-isolation`).
- [A Tier-2 dialect's native NULL behaviour is misjudged] → the per-dialect test pins the emitted form; no live Tier-2 environment exists to execute it.
