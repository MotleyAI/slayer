## Context

Every dataset a statement reads binds its `{var}` before anything parses it (`bind_read_datasets` in `slayer/engine/plan.py`, over `substitute_dataset_sql_surfaces` in `slayer/ir/variables.py`). That binding is one pass over all of the dataset's surfaces: its Mode-A SQL, filters and field SQL, filter and native expression, and every saved metric. It raises `VariableError` on the first missing value.
- **Population:** binding is strict, so one missing value refuses every query on the dataset.
- **Joined dataset:** binding catches the error and keeps the whole unbound definition. Every placeholder then reaches the binder raw: a bare one raises `UnresolvedPlaceholderError`, and a quoted one is compared as text.
- **Query-backed dataset:** `bind_dataset` skips it, so its own saved metrics never bind.
- **Splice footprint:** `_prepare` and `_read_placeholders` use `dataset_placeholder_names` over every saved metric, so an unread metric's variable can make a splice "conflict".

Measured on main, with `orders` holding `big_orders` (`{floor}`, defaulted) and `tagged` (`'{st}'`, undefaulted):

| Query | Result |
| -- | -- |
| `count(orders.*)` on `orders` | refused for `st` |
| `customers.orders.big_orders` | `UnresolvedPlaceholderError` |
| `customers.orders.tagged` | 200 with `0` |
| query-backed `qb.scaled` (`{k}`) | `UnresolvedPlaceholderError`, defaulted or given |

DEV-2680 runs concurrently on the Mode-A surfaces with the same mechanism (below). This change owns saved and extension metrics and GraphQL's variable demand; DEV-2680 owns the Mode-A surfaces. The second of the two to land merges the other's branch and reconciles the overlapping `graphql/*` deltas.

Applicable principles:
- **Engine P3** (resolution eager into the bundle; the binder is a deterministic function of parsed, scope and bundle). The binding outcome, failure included, is fixed into the bound metric before parsing, and the binder only reads it.
- **Engine P1** (typed pipeline). Binding still happens before parsing; nothing rewrites strings after it.
- **System P8** (one Mode-B reader). Substitution stays in `core.syntax.bind_variables`.
- **IR P1** (representation only). `ir/variables.py` stays pure.

No arc42 or LikeC4 edit is needed. The specs stay where they attach: `queries/variables` in cross-cutting `queries`, and `graphql/*` under `python.surfaces`.

## Goals / Non-Goals

**Goals:**
- One rule for every saved metric on every dataset a statement reads: it binds on its own, and a missing value is refused only when the metric is read.
- A query-backed dataset's own saved metrics bind.
- A splice's variable footprint counts a metric only when the splice reads it.
- GraphQL's `variables` input and skips follow the engine's demand.

**Non-Goals:**
- The Mode-A surfaces (dataset SQL, filters, field SQL, filter and native expression) refusing a missing value instead of comparing it as text. That is DEV-2680. Here they keep today's behaviour, except that their failure no longer stops the dataset's metrics from binding.
- Changing which defaults a query extension's metric sees: it keeps the query's variable layers.
- Changing the undefined-variable error's text, which matches the filters' error per `queries/variables`.

## Decisions

1. **The population follows the read-time rule** (user). An unread metric never refuses a query.
   - Option weighed: eager refusal at the population, read-time refusal at joined datasets.
   - Why: one rule and one code path, and the same metric gives the same answer through any path. It matches the existing rule that an unread joined dataset never fails a query on a missing variable, and DEV-2680's "refused only when read".
2. **GraphQL gets full parity with the engine** (user). Reached datasets' metric variables become nullable fields; a root variable that only saved metrics read becomes nullable; a metric whose undefaulted variable GraphQL cannot name is skipped as a `kind="metric"` member instead of skipping the dataset.
   - Option weighed: only the issue's note (add the reached metric variables).
   - Why: a root field passes the engine's answer through, so GraphQL refuses exactly what `POST /query` refuses. A dataset stays queryable apart from the one metric that cannot be fed. Nothing is removed from the schema.
3. **The split with DEV-2680** (user and DEV-2680 session). This change takes saved and extension metrics and owns GraphQL's per-kind variable demand (`catalog.dataset_variables`, `extract_dataset_variables`, `DatasetEntry.variables`, `names._variable_problem`). DEV-2680 takes the Mode-A surfaces. After DEV-2680 lands, field-only variables become nullable and field-level unnameable variables become `kind="field"` skips. Until then a field's variable keeps its root non-null demand and its dataset skip.
4. **Each metric is its own failure unit, with the failure carried on the bound object** (default; agreed with DEV-2680). A metric missing a value keeps its template text untouched and carries the undefined-variable error as the private attr `_binding_error: Optional[VariableError]` on `MetricBase`. DEV-2680 uses the same attr on `SlayerDataset` and `DatasetField`. `_resolve_saved_metric` raises it beside `_check_evaluable`, so a metric read through another metric is covered too.
   - Option weighed: a failure record on the bundle, keyed by dataset name.
   - Why the bound object: a stage or splice that rebinds a dataset under its own layers carries its own failures, with no lookup that has to follow every rebind.
5. **Dataset binding never raises for a metric** (default), including with no variables in play: the variable-free early return of `substitute_dataset_sql_surfaces` already runs the pass whenever a saved metric has a placeholder, and DEV-2680 keeps that gating for metrics. Metrics bind independently of the Mode-A surfaces, so the joined-dataset fallback still returns its metrics bound.
6. **A query-backed dataset's own metrics bind** (default): same bug class. They bind on the dataset object `_resolve_saved_metric` receives for the query-backed dataset, under that dataset's `query_variables` overridden by the query's layers (codex). Tasks calibrate which object that is (the stored, virtual or spliced dataset).
7. **The splice footprint counts read metrics only** (codex). A splice is compared on a saved metric's variables only when the splice reads that metric; binding already records the metrics it reaches. The Mode-A part of the footprint is unchanged here.
8. **The carried failure survives every copy** (codex). `model_copy` keeps private attributes; a `model_validate` rebuild drops them. Every path a bound metric takes keeps the failure: stage rebinding, splices, rebound resolution, extension rebuilding and localization. Tests cover each through behaviour.
9. **Query-extension metrics follow the same per-metric failure rule** (default), through the same per-metric binder. They keep binding under the query's variable layers.
   - Rejected (codex): binding extension metrics under the extended dataset's defaults. Extensions are query text and bind like the query's other formula surfaces; changing their defaults layer is outside this issue.
10. **Pre-binding readers need no change** (default, after checking a codex finding). `dataset_reads` visits only the metrics a query reaches by name. Population inference only checks a name's membership. `_check_view_metrics` is a static dependency check that already accepts undefaulted placeholders. Tests cover population inference, a query-backed save, and column-type inspection with an unread undefaulted metric (codex). Normalization tolerates placeholders; tests read the related metric in filter and order positions (codex).
11. **The unresolved-placeholder suggestion drops "(a saved metric reached through a relationship is not substituted)"** (default, from the issue), keeping the pointer to `variables` and `{{` / `}}`.
12. **The stale join clause of `queries/variables` is rewritten** (default). Its "Saved measure through a join" scenario keeps its title (a MODIFIED delta cannot rename a scenario) and now expects the bound value, as `tests/test_mode_b_variables_exec.py` already pins. The `graphql/schema` scenario "A reached dataset's metric variables are not fields" also keeps its published title for the same reason, with a body that now expects the fields.
13. **The undefined-variable error keeps its current text** (default), the same as in filters.

## Risks / Trade-offs

- [GraphQL clients lose the schema-level guarantee that they pass every value a root metric could need] → a read without the value gets the engine's undefined-variable error as `BAD_QUERY`. The descriptions name the metrics that need the value.
- [A copy path drops `_binding_error`] → the metric would reach the binder with a raw placeholder and raise the unresolved-placeholder error instead of the undefined-variable one. Tests over stage, splice, rebound and extension paths catch it.
- [Overlap with DEV-2680 in `substitute_dataset_sql_surfaces`, `bind_read_datasets` and the `graphql/*` deltas] → agreed attr name and ownership; the second to land merges the other and reconciles the full MODIFIED text.
