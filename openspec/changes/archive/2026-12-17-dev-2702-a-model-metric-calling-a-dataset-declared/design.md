## Context

See proposal.md (Why). Probed on main at `e7d0a50bd`, shop seed, SQLite and DuckDB:

- The model-metric analyses read Ossie SQL with sqlglot and decide "aggregate call" by sqlglot's built-in class (`exp.AggFunc`) in five places:
  - `_aggregated` and `aggregate_call` (with `_components` / `_enclosed` over it) in `slayer/storage/semantic_models.py` / `model_metric_rules.py`;
  - `_aggregated` and `_plain_aggregate` in `model_metric_rules.py`;
  - the `exp.AggFunc` loop over `_beyond_ossie` in `check_model_metric`.

  sqlglot parses `doubled_total(...)` as `exp.Anonymous` and `round(...)` as `exp.Round`, so a declared aggregation is no aggregate to them.
- Query binding (`slayer/engine/binding.py`) accepts a built-in or an aggregation declared by a bundle dataset, and resolves its definition on the dataset owning the aggregated value (`aggregation_definition`). With the load check bypassed, every form in the spec's evaluation scenario returns the inline query's value. An aggregation declared only on another dataset raises `UnknownFunctionError`; under `OVER` it raises `WindowFunctionError`.
- `expression_digest` → `_normalized` (`slayer/sql/ossie_dialects.py`) prints through sqlglot 30.17's Snowflake generator, which raises `AttributeError` on `FILTER` over an `exp.Anonymous` call. The exception escapes decomposition and the whole document drops out (`DatasetNotFoundError` on every query). sqlglot's default generator prints the same tree.
- Dataset metrics are not checked against their owner's declarations at load, in `validate_for_save` (which `storage.save_dataset` runs), or in the engine's `save_dataset`.

Principles that bind:
- system §3 P8: dataset-metric text is read only through `core.syntax`;
- system §3 P11: fail at save time, with query time as the backstop;
- storage P3.1: a load never writes;
- storage P3.2: a model's own definition wins over a library name, as DEV-2571 rules for SLayer SQL;
- sql P2: no dialect logic outside `dialects/`; the digest fallback is dialect-neutral.

## Goals / Non-Goals

**Goals:** one notion of "aggregate call" for every model-metric analysis, at load and at authoring; one ownership check for both metric kinds, at load and at every dataset save door.

**Non-Goals:**
- A metric calling a function no dataset declares and SLayer does not know (`foo(amount)`): DEV-2704, built on PR #789's reader. Such a dataset metric keeps loading silently, and such a model metric keeps its current "outside an aggregate" warning.
- An aggregation's arguments reading several datasets: such a call keeps the existing several-datasets judgement and gets no ownership warning; the query is the backstop.
- No change to `ossie-l3` code.

## Decisions

1. **One aggregate-call predicate, parameterised by the document's declared aggregation names** (`model_metric_rules.py`; `semantic_models.py` imports it). A node is an aggregate call when it is:
   - a built-in aggregate or `AGG(...)`;
   - or a function call whose written name, case-folded, is in the set of non-built-in aggregation names any dataset of the document declares; a library function's name counts only where the dataset owning the call's value declares it, as query binding reads it.

   The name is the call's spelling as written (`exp.Anonymous.name`; for a known function class, the written token as Ossie's validator `_function_name` reads it), never the class name. The function a window applies is not an aggregate call. Every one of the five sites uses it. `_inside_agg` stays `AGG`-only: its argument is a dataset-metric reference, while a declared call's arguments are fields. *Alternatives:* the home dataset's declarations only, which would keep the misleading "outside an aggregate" reason for a call its owner does not declare; or patching only the load site, which leaves authoring refusing the same metric. Both rejected. (default; scope of the fix (user))
2. **One ownership check** for a call recognised by decision 1 (not a built-in):
   - It resolves through `aggregation_definition(owner=..., agg=<written name>)`, the binder's own lookup.
   - **Owner of a model-scoped metric's call:** the single dataset its value argument reads.
   - **Owner of a dataset metric's call:** read through `core.syntax`, it is the dataset itself for its own field, or the terminal dataset of a path operand the document's relationships resolve.
   - An unresolved owner gets no warning.
   - `None` gives the problem "calls `<agg>`, which `<owner>` does not declare". `AmbiguousAggregationError` gives that error's reason.

   At load it is a non-evaluable problem, so the metric gets a load warning. A save SLayer authors raises `UnevaluableEntityError`, the error a query reading the warned metric raises. (user, codex)
3. **Load:**
   - `_decomposed_data` passes the declared names to `analyse_model_scoped` and runs the dataset-metric ownership pass once all datasets are built.
   - Both judge the expression the load runs (after `restore_metrics` / `metric_entry` selection), with the declarations of the datasets as loaded. A dataset entry the load ignores therefore contributes no declarations; a stale one still contributes its aggregations, as it does to queries.
   - A declared call under `OVER` adds the binder's window reason (`unwindowable_function`) as a non-evaluable problem.

   (codex)
4. **Save doors:**
   - Model-scoped metrics: `edit_semantic_model` builds `DocumentScope` with the members' declarations by dataset, and `check_model_metric` uses decisions 1–2.
   - Dataset metrics: the check runs in `validate_for_save`, which `storage.save_dataset` and every engine and tool save reach.

   (codex)
5. **An authored model-scoped metric calling a declared aggregation is SLAYER-only** (`check_model_metric` returns `True`). That is the existing rule for metrics Ossie does not define. `ossie-l3` already runs SLAYER-only metrics. *Alternatives:*
   - portable text verbatim, which Ossie reads as an un-aggregated field;
   - a portable expansion beside the held original, which goes stale when the aggregation is edited and would be a new stored shape.

   Both rejected. (default)
6. **`ossie-l3` needs no change:** once the analysis recognises the call, `mdt` runs there as `orders.dt` does. (default)
7. **Digest:** `_normalized` parses and generates separately; when the reader's generator fails on a parsed tree, it prints that tree with sqlglot's default generator. Only texts that crash today change their digest, so no stored fingerprint changes. Unlike raw text, formatting still normalises. *Alternative:* raw-text fallback, rejected because a reformatted text would make its entry stale. (user, codex)
8. **Rejected:** widening `_inside_agg` to declared calls, as Codex suggested. A declared call's arguments are fields, not `AGG(d.m)` metric references. (rejected (codex))
9. **Reconciliation with PR #789 (DEV-2464)** is a task for whichever PR merges second. (default)

### Decisions log
- Fix the FILTER digest crash here (options: in scope / narrow + new issue / xfail; no issue existed). (user)
- Dataset metrics get the ownership check at load and save (options: in scope / new issue / xfail). (user)
- Fully unknown functions go to a new issue built on #789's reader, filed as DEV-2704, with worktree `slayer.worktrees/egor__dev-2704-a-metric-whose-sql-calls-a-function-slayer` stacked on #789 (options: only the approved case / every unknown function here / approved case + new issue). (user)
- Fix load and authoring through one predicate. (default)
- The vocabulary is every document dataset, with a separate ownership check. (default)
- Recognition is by written name, not sqlglot class. (default)
- Authored metrics are SLAYER-only. (default)
- `ossie-l3` runs them with no L3 change. (default)
- The save refusal is `UnevaluableEntityError`. (default)
- Reconcile with #789 in tasks. (default)
- The digest prints the parsed tree with the default generator when the reader's generator fails. (codex)
- Ownership resolves through `aggregation_definition`, so ambiguity is reported. (codex)
- Name as written; owner from the value argument; params and scalar-named scenarios. (codex)
- The dataset-metric save check lives in `validate_for_save`. (codex)
- Judge the effective expression after SLAYER restore. (codex)
- A declared call under `OVER` loads not evaluable. (codex)
- Added scenarios: params, scalar-named, nested, windowed, ambiguous, direct storage save. (codex)
- Widening `_inside_agg`: rejected, because its argument is a metric reference while declared calls read fields. (rejected (codex))
- A library-named call is the declared aggregation only where its value's owner declares it, as query binding reads it (CodeRabbit). (user)

## Risks / Trade-offs

- [A declared aggregation named like a library scalar (`round`) turns a same-named call over its declaring dataset's values into the aggregation; over another dataset's values the call stays the library function] → This matches query binding and storage P3.2. Two scenarios pin it.
- [PR #789 changes `runnable_metric` and `_dataset` on the same load path] → A task reconciles whichever merges second.
- [The default generator's print differs from the reader's for the texts that fall back] → Those texts crash today, so no stored fingerprint depends on them.
