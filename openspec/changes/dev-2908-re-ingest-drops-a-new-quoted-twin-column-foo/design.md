## Context

`_additive_merge_existing` and `_live_key_lands_whole` (`slayer/live_schema/ingestion.py`) each hand-build
`matched = {stored field names} | set(live_name.values())` and treat a fresh field as covered when its name *or* its
exact column is in it. Mixing logical names with exact column names drops a genuinely new column in four probed cases:

| Stored | Table gains | Today |
|---|---|---|
| base `foo` reads `FOO` (Snowflake, Oracle) | `"foo"` | dropped |
| base `x` reads `"foo"` (Snowflake, Oracle) | `FOO` | dropped |
| derived `foo` (`id + 1`, denotes `FOO`) | `"foo"` beside `FOO` | dropped |
| base `amount_col` reads `amount` (Postgres) | `amount_col` | dropped |

`_persisted_live_names` already gives each stored field exactly one live column (a base field's read column; a
derived field's denoted column, DEV-2227 decision 13; the "yields" rule for swapped names). A probe with coverage by
that set alone passed every re-ingest unit test and added the new field in all four cases.

Principles: system §3.15 (live names compared only by the database's own name equality) — the fix restores it;
live_schema P1 (additive-only) — unchanged, the fix only stops a wrongful drop. No import or model change.

## Goals / Non-Goals

**Goals:**
- One coverage rule, by exact column only, shared by the additive merge and the primary-key gap-fill.
- Unit tests failing before the fix for every probed case; decision 13's derived case pinned.
- A live Snowflake and Oracle check for an added quoted twin.
- The Snowflake `column_names` fixture commits its seed rows.

**Non-Goals:**
- Any change to drift reporting, to `_persisted_live_names`, or to how a fresh ingest names twins.
- Docs: `docs/concepts/ingestion.md` already says a re-run adds new columns.

## Decisions

1. **(default)** Structural fix over the instance: `_additive_merge_existing` computes
   `covered = set(live_name.values())` once and passes it to `_live_key_lands_whole(..., covered=...)` in place of
   `live_name`; one predicate `_covered(field, *, covered, dialect)` (`_spelling(field, dialect=dialect) in covered`)
   is the only "is this live column already a stored field's" check at both sites. `persisted_names` is removed.
   (Refined per Codex finding 3.)
2. **(user)** A renamed base field covers only the column it reads, not its name's column: `amount_col` reading
   `amount` does not cover a new `amount_col`, which re-ingest adds as `amount_col_2` reading `amount_col`. Weighed
   against every field also covering its name's column (literal reading of the issue's "logical-name coverage");
   rejected because it keeps double coverage and silently drops a real column, never reported as drift.
3. **(user)** Approved extension beyond the issue's unit-test-only scope: a live check `check_added_quoted_twin` on
   Snowflake and Oracle, mirroring `check_dropped_quoted_twin`.
4. **(default)** Decision 13's derived-field coverage stays as `_persisted_live_names` encodes it.
5. **(default)** The Snowflake `column_names` fixture calls `conn.commit()` after seeding.
6. **(default)** No docs change.
7. **(default)** The CodeRabbit replies on PR #873 are posted once this change's PR exists.
8. **(codex)** The `_live_key_lands_whole` unit test covers both directions on Snowflake and Oracle: stored
   `[id, foo→FOO]` with a live key on `"foo"` keys `[foo_2]`; stored `[id, x→"foo"]` with a live key on `FOO` keys
   `[foo]`.
9. **(codex)** Both live statement runners commit after each statement: Snowflake's `run` commits; Oracle's
   `column_names` fixture becomes a `(ds, run)` pair whose `run` executes through `_run_all` (which commits) and then,
   when `not session_read_only`, waits with `_await_read_only_reads` for the altered table (ORA-01466 after DDL before
   23ai). Existing Oracle `column_names` tests use `column_names[0]`.
10. **(default)** Correction: the Oracle file has no existing drop-check wiring to copy; the runner of decision 9 is
    new.
11. **(codex)** A name clash is renamed keeping the fresh field's exact expression — asserted by the `foo_2='"foo"'`
    and `amount_col_2='amount_col'` tests; no separate test.

## Risks / Trade-offs

- Stored datasets of the renamed-base shape gain an `amount_col_2`-style field on their next re-ingest → intended
  (decision 2); a second re-ingest is a no-op.
- The live check adds one Snowflake round trip per CI run and an Oracle DDL wait before 23ai.
