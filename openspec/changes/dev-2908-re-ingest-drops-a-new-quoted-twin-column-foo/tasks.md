## 1. Unit tests (`tests/test_column_names.py`, each failing before the fix)

- [x] 1.1 Issue repro, parametrized Snowflake + Oracle: stored `_fields_to_dataset` `[id, foo]`, fresh `[id, foo, "foo"]` → merged ends with `foo_2` reading `'"foo"'`, `foo` expression `None`; merging the result again changes nothing (`has_changes` false)
- [x] 1.2 Reverse direction, Snowflake + Oracle: stored `[id, x expression '"foo"']`, fresh twins table → merged adds `foo` reading `FOO` (expression `None`)
- [x] 1.3 Derived lowercase `foo` (`id + 1`) on Snowflake, fresh twins table → adds `foo_2` reading `'"foo"'`, no field for `FOO`
- [x] 1.4 Decision-13 guard (passes today): derived `FOO` on Snowflake, live `FOO` → no new field
- [x] 1.5 Renamed base on Postgres: stored `amount_col` reading `amount`, live `[id, amount, amount_col]` → adds `amount_col_2` reading `amount_col`; a second merge changes nothing
- [x] 1.6 `_live_key_lands_whole` both directions, Snowflake + Oracle: keyless stored `[id, foo→FOO]` + live primary key on `"foo"` → primary key `[foo_2]`; keyless stored `[id, x→"foo"]` + live primary key on `FOO` → primary key `[foo]`

## 2. Live check (Snowflake + Oracle)

- [x] 2.1 `tests/integration/_column_names.py`: table `cn_add (id INTEGER PRIMARY KEY, FOO INTEGER)` with rows in `DDL`; statements `ADD_QUOTED_TWIN` (`ALTER TABLE cn_add ADD "foo" INTEGER`) and an `UPDATE cn_add SET "foo" = FOO * 10`
- [x] 2.2 `check_added_quoted_twin(ds, *, path, run)`: ingest `cn_add`; run both statements; re-ingest; assert `foo` expression `None`, `foo_2` is `'"foo"'`, `foo` and `foo_2` return different values; `_unchanged_by_reingest`
- [x] 2.3 Snowflake: `column_names` fixture commits after the seed loop and its `run` commits after each statement; wire `test_*` calling `check_added_quoted_twin` with a `Spec:` docstring
- [x] 2.4 Oracle: `column_names` fixture yields `(ds, run)`; `run` executes via `_run_all` (commits) and, when `not session_read_only`, `_await_read_only_reads` on the altered table; existing tests use `column_names[0]`; wire `check_added_quoted_twin`

## 3. Implementation (`slayer/live_schema/ingestion.py`)

- [x] 3.1 `_covered(field, *, covered, dialect)` predicate; `_additive_merge_existing` computes `covered = set(live_name.values())` once and filters `fresh_new` by `not _covered(...)` only; remove `persisted_names`
- [x] 3.2 `_live_key_lands_whole(..., covered=...)` replaces `live_name`; a key member lands when its spelling is in `readers` or it is not `_covered`

## 4. Gates and follow-through

- [x] 4.1 Local test scope green; ruff; basedpyright no new errors; `la-arch-check`
- [x] 4.2 Run the new live check on Snowflake and Oracle locally
- [ ] 4.3 After this change's PR opens: reply via `la-reply-to-pr-thread` to PR #873 threads `discussion_r5086544984` (fix) and `discussion_r5086545046` (fixture commit), pointing at this PR
