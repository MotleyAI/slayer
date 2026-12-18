## Context

See proposal.md (Why). Probed on main at `549bb1af6`:

- `core.syntax.parse_expr` reads `foo(amount)`, `foo(1)`, `FOO(amount)`, `SUM(foo(amount))` and `foo(orders.amount) FILTER (…)` as an `AggCall`, a custom-aggregation candidate. Only `foo()` raises `UnknownFunctionError` at parse time.
- Whether a call is a function SLayer knows is decided in two places:
  - the load translation: `_unknown_aggregations` in `slayer/sql/ossie_dialects.py`, which runs only for a metric without a portable form;
  - the query binder: `_bind_agg_call_in` / `_validate_agg_eligibility`.
- Dataset metrics:
  - At load, `_metric` (`slayer/storage/semantic_models.py`) checks only that the reader parses the text.
  - The DEV-2702 ownership pass `undeclared_dataset_metric_call` (`slayer/storage/declared_aggregations.py`) looks only at names some document dataset declares, and returns early when none is declared.
  - At save, `refuse_undeclared_aggregations` (via `validate_for_save`) has the same blind spot.
- Model-scoped metrics:
  - The load warning comes from `_analyse` → `analyse_model_scoped`. It reads with sqlglot and reports "reads orders.amount outside an aggregate".
  - `check_model_metric` → `_check_column` (`slayer/storage/model_metric_rules.py`) refuses at save with "a field is read only inside an aggregate".
  - Restored and `SLAYER`-held metrics skip `_unparseable` and reach only `declared_call_problem`.

Principles that bind:
- system §3 P8: metric text is judged only through `core.syntax`;
- system §3 P11: fail at save time, with the query binder as the fail-closed backstop;
- core P5: typed errors;
- storage P3.1: a load never writes;
- semantics R4: Ossie superset. A valid Ossie document always loads; an unknown function only warns.

No arc42 or LikeC4 edit. The delta specs attach to the existing `models/semantic-model-documents` and `queries/model-scoped-metrics` (cross-cutting `models` / `queries`).

## Goals / Non-Goals

**Goals:** one "unknown calls" predicate, read through `core.syntax`, shared by the load translation, the load checks and the save checks of both metric kinds, with one reason text.

**Non-Goals:**
- Fields calling unknown functions. The brief covers metrics.
- The query binder's own `UnknownFunctionError` for a definition that bypassed the checks. It stays the backstop, unchanged.
- Reserved, granularity-named and `library_error` calls keep their own typed errors. The predicate keeps `_unknown_aggregations`' exclusions (`library_error`, built-in granularity names) as they are.

## Decisions

1. **One predicate in `core`.** `_unknown_aggregations` moves out of `slayer/sql/ossie_dialects.py` and sits next to the reader in `core`, with its reason text `calls <names>, which SLayer does not know` (names as written, comma-joined, deduplicated in order).
   - It takes the text, or the parsed tree, and the declared aggregation names (case-folded).
   - It returns the unknown names, folding in the reader's parse-time `UnknownFunctionError` (`foo()`) as the name it carries.
   - `metric_translation` uses it, so its skips and wording are unchanged. *Alternative:* a second, storage-side copy of the check, rejected under P8. (default)
2. **The unknown verdict is independent of ownership.** A call is unknown when its name is not built in, not a library function (the reader already makes those `ScalarCall` / `TransformCall`), and not declared by any dataset in scope. No owner resolution is needed, so a value reading several document datasets still gets the verdict.
   - The one exception: a call whose aggregated value reads a dataset outside the scope, through a path the scope cannot resolve (a `SLAYER` relationship into another model). It gets no verdict, because that dataset's declarations may make the query valid. The query is the backstop.
   - A name some dataset declares keeps DEV-2702's ownership verdict. (default, codex)
3. **Dataset metrics: one per-call classifier.** `undeclared_dataset_metric_call` is generalised in `slayer/storage/declared_aggregations.py`. Per call, it returns:
   - the ownership problem, for a declared name;
   - else the unknown reason, from the decision-1 predicate;
   - else nothing.

   The early "nothing declared" return goes.
   - At load it runs in `_dataset_metrics_owned`, after the datasets are built, so paths resolve. It judges the text the load runs (after translation and `restore_metrics`).
   - At save it runs in `refuse_undeclared_aggregations` (`validate_for_save`, reached by `storage.save_dataset` and every engine and tool save). It raises `UnevaluableEntityError(entity="Metric '<name>'", reason=…)`.
   - Unchanged metrics are skipped, as today. (default, codex)
4. **Model-scoped metrics.**
   - **Load:** the unknown check runs on every metric's final expression (core text, restored text and `SLAYER`-held text) against the document datasets' declared names. It runs before `_analyse` sets its warning, so the unknown reason wins over "outside an aggregate". `_unparseable` maps the reader's parse-time `UnknownFunctionError` to the same reason.
   - **Save:** `check_model_metric` runs the predicate against `DocumentScope`'s declared names right after reading the text, before the aggregate, ownership and column checks, and raises `UnevaluableEntityError`. (default, codex)
5. **The save refusal is `UnevaluableEntityError`.** It is the DEV-2702 precedent and the error a query reading a warned metric raises. Its reason is the load warning's. *Alternative:* `UnknownFunctionError` with a did-you-mean hint, rejected because the brief asks for one reason everywhere. (default)
6. **Whole-document text saves keep accepting the document** (`save_semantic_model_text`), which then loads with the warning (R4). `edit_semantic_model` refuses and leaves the stored document unchanged. (default, codex)

### Decisions log
- Fix structurally: one predicate through `core.syntax`, shared by translation, load and save, for both metric kinds. (default)
- The reason is the translation's `calls foo, which SLayer does not know`; parse-time unknowns (`foo()`) get it too. (default)
- The save refusal is `UnevaluableEntityError`. (default)
- For model-scoped metrics, the unknown reason takes precedence over "outside an aggregate" at load, and over every reference and aggregate check at save. (default; precedence made explicit (codex))
- A value reading a dataset outside the document gets no unknown verdict, because that dataset may declare the function. (default)
- The unknown verdict needs no owner resolution; only the ownership verdict does. (codex)
- Restored and `SLAYER`-held model-scoped metrics are checked on their final text. (codex)
- The text judged is the one the load runs (portable `sql`, target-native entry, translation or restoration), never an ignored entry. (codex)
- `edit_semantic_model` refuses; `save_semantic_model_text` accepts and the document loads with warnings. Both are tested. (codex)
- Every test asserts the exact reason string across the load warning, the query error and the translation skip. (codex)
- Codex's suggestion to give a value reading an outside dataset the unknown verdict: rejected, because that dataset may declare the function, which would make a working metric fail. (rejected (codex))
- An unchanged warned metric survives saves of other parts of its document. (default)
- `library_error` and granularity-named calls keep their own errors. (default)

## Risks / Trade-offs

- [Corpus documents whose metrics call functions SLayer does not know now load not evaluable] → `tests/test_dev2243_corpus.py`'s `REASON_CATEGORIES` / `NOT_EVALUABLE` gain an "unknown function" category and those entries. That is the behaviour the brief asks for; aligning that test needs the user's approval at pr-tests.
- [A load reason changes from "is not an expression SLayer can parse: Unknown function …" (`foo()`) or "outside an aggregate" (model-scoped unknowns) to the unknown-function reason] → Intended. Tests pinning the old text are aligned with approval.
