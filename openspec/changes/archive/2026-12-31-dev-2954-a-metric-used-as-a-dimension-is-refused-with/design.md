## Context

See proposal.md for motivation. The facts below were probed on the shop catalog (`tests/_slayer_sql_shop.py`, DuckDB)
at `1154d0c5b`.

- `check_computed_dimension` (`slayer/engine/elaborate_env.py`) reads only the bound key. Binding has already replaced
  a metric's name by its aggregate, so a name and a written aggregate are the same key there. It has three arms that
  can refuse an aggregate: under a transform, in a raw-row query, and the grain arm, in that order.
- Two steps rewrite an entry's text before binding: `convert_query` qualifies a root-relative name (`revenue` becomes
  `orders.revenue`), and `expand_model_scoped` replaces a model-scoped metric's name by its expression. The binder
  sees neither spelling.
- It is called from `_declared_computed_dimension` and `_check_time_dimension` (`slayer/engine/bind_inputs.py`), each
  right after the entry is bound.
- `_declared_dimension` routes a reference to the computed-dimension path only when `_names_saved_metric` finds a
  saved metric. A bare dimension `total`, where `total` is the alias of a query metric, takes the plain-field path
  and skips the check: `RecursionError` in `constituent_grain` (`slayer/core/keys.py`, from
  `slayer/engine/population/home.py`) when the aggregate is ungrained, "received no routing disposition" when it is
  partitioned.
- `_declared_computed_dimension` checks the name collision with a query metric before it binds.
- A raw-row query refuses any metric entry at validation, so "list it under metrics" is no fix there.
- SQL: `GROUP BY <metric>` is refused by the converter (`MeasureTypeError`). Only the root-less
  `SELECT revenue_per_customer` reaches the engine's check today, in the raw-row arm. DEV-2841 makes that statement
  run, and this change merges after it.
- `slayer/lang/remedies.py` renders a refusal's remedies for a statement (`in_sql`), with a summary override per
  remedy kind (`_SQL_SUMMARIES`); `tests/test_law_errors_speak_query_language.py` requires every `RemedyKind` to have
  a statement rendering.

Principles that bind: system 17 (errors speak the query's language, each field as written), system 10 (one typing),
engine 3 (the binder is the one resolver), engine 9 (every algebra type error raises in the checker, as a
`QueryTypeError`), core 5 (typed errors with a stable format). No arc42 or model edit.

## Goals / Non-Goals

**Goals:**
- One record of "this key came from that name", written where the name is resolved, read by the checker and by the
  dimension router.
- No behaviour change for any query that runs today, and no text change for a written aggregate's refusal.

**Non-Goals:**
- How the statement converter decides a name is aggregate-valued (DEV-2841). No statement is made to run or to be
  refused here.
- A metric's name in other positions (`partition_by=` members, filters, order keys).
- The place line (`at dimension 'revenue'` for a written `orders.revenue`): it stays as it is.

## Decisions

1. **Scope: any ungrained aggregate that came from a name**, as the whole entry, inside a larger expression or under a
   transform, in dimensions and time dimensions. Alternative: only an entry that is exactly a metric reference; it
   would leave `CASE WHEN revenue > 50 …` with advice that cannot be followed. `(user)`
2. **SQL: restate the refusal, leave the root-less reading to DEV-2841; this change merges after it.** Alternative:
   also make the converter read a root-less bare model-scoped metric as a metric; it would add a second way to learn
   metric names that DEV-2841 replaces. `(user)`
3. **The bare-alias crash is in scope**, with a stop condition: if its cause reaches beyond the dimension router,
   stop and report. Alternative: a new issue. `(user)`
4. **The alias of a query metric gets the refusal with its own fix** (add `partition_by=` to that entry's aggregate,
   or write the aggregate out). Follows from 1. `(default)`
5. **Error types are unchanged and no error class is added.** `queries/saved-measures` › Position parity requires the
   same typed error as the formula written out, and `tests/test_dev2420_metric_name_parity.py` compares types by
   identity. `(default)`
6. **The wording says the metric aggregates with no `partition_by=`; it does not say a dimension takes a field.** The
   issue asks for the latter, but position parity forbids an error stating a saved measure may be referenced only in
   some positions, and a partitioned metric is a legal dimension. `(user)`
7. **The raw-row arm keeps its type and its place in the order**; it names the reference and keeps the fix "remove
   the reference, or group". `(default)`
8. **The statement wording is tested by restating the engine's refusal for a conversion, never by a statement that
   must be refused.** Follows from 2. `(default)`
9. **One record feeds the checker and the router, written by each step that resolves a name**: the binder for a
   dataset metric and a metric entry's alias, the model-scoped expansion for a model-scoped metric. The qualification
   of a root-relative name notes the spelling it replaced. `(user)`
10. **The spec delta adds requirements to `queries/computed-dimensions` rather than modifying "Grain self-containment
    error surface"**, whose text stays true. `(default)`
11. **The record is per occurrence and outside equality.** Each entry holds the reference's spelling as written, what
    it resolved to (dataset metric, model-scoped metric, metric-entry alias) and the key it bound to. It takes no part
    in the equality, hashing or interning of a bound expression, and has to live only from binding to the two checks
    that follow it. Its carrier (a field excluded from comparison, or a value returned beside the bound expression) is
    chosen by the probe in tasks 2.1. The two steps before binding carry theirs on the entry, outside its equality
    and serialization; a model-scoped record's key is its expansion bound in the entry's scope. `(codex)`
12. **The record is written at the point of resolution, never by resolving again**, so the order alias, then field,
    then saved metric holds: an alias that shadows a metric is recorded as an alias. `(codex)`
13. **The router's condition is narrow**: the reference resolved to a saved or model-scoped metric, as today, or to
    the alias of a query *metric* entry. Aliases of dimensions and time dimensions, and columns of an earlier stage,
    keep the plain reading. `(codex)`
14. **Only the router's call of `_names_saved_metric` changes.** Its other callers (routed names of time dimensions,
    metric naming, raw-row validation) are untouched. `(codex)`
15. **Raw-row fix: `RAW_ROWS_NO_REFERENCE` stays.** Codex asked for the issue's fix there. Rejected: a raw-row query
    takes no metric entry, so "list it under metrics" would be wrong advice. `rejected (codex)`
16. **Statement-level refusal cases (whole item, nested, transform, CTE, root-less) are not added.** Rejected for the
    reason of 2 and 8. Folded instead: each new remedy's references are laid out so `in_sql` spells them as the
    statement wrote them, and the restating is tested for a whole item, a nested name, a transform and a CTE stage.
    `rejected (codex)`, in part `(codex)`
17. **Parity scenarios go in `queries/computed-dimensions`**, where the error surface is specified;
    `queries/saved-measures` describes no changed behaviour and is not touched. `(codex)`
18. **Coverage added**: transform arm before grain arm, raw-row arm before grain arm, partitioned and row-level saved
    metrics stay legal, two references in different spellings, a quoted reference, a routed dotted reference,
    byte-for-byte text for written aggregates. `(codex)`
19. **A bare dimension naming an ungrained metric's alias gets the refusal of the name, not the name collision.** The
    collision's fix ("choose a different name") would lead the writer to the aliased form and a second refusal.
    `(default)`

### Wording

Tests pin the error type, the reference as written, the remedy kind and its references; not these sentences.

- Native summary: `The metric 'orders.revenue' aggregates with no partition_by=, so in a dimension it would aggregate
  over the query's own dimensions and add no grouping.`
- Native fix, whole entry: `List it under metrics instead; or, to group by its value, write its aggregate out with
  partition_by=, e.g. sum(orders.amount, partition_by=orders.city).`
- Native fix, nested or under a transform: `Write its aggregate out with partition_by=, e.g. sum(orders.amount,
  partition_by=orders.city).`
- Native fix, alias: `Add partition_by= to its aggregate under metrics, or write the aggregate out in the dimension
  with partition_by=.`
- Statement summary: `The metric revenue_per_customer aggregates with no partition_by=, so as a grouping key it would
  aggregate over the statement's own grouping keys and add no grouping.`
- Statement fix: `Select it outside GROUP BY; or, to group by its value, write its aggregate out with partition_by=.`
- Raw rows: the summary names the reference; the fix is the existing `RAW_ROWS_NO_REFERENCE` text in each language.

## Risks / Trade-offs

- [The record is lost where a bound expression is rebuilt] → It is read only by the two checks that run right after
  binding; task 2.1 proves this before anything is built on it.
- [The router change alters a query that runs today] → Scenario "Other aliases keep their reading", and the existing
  parity and namespace suites, in the local test scope.
- [DEV-2841 changes which statements reach the refusal] → No test depends on a statement being refused.
- [The same key written out and named in one entry] → The record is per occurrence; no scenario pins which of the two
  such an entry names.
