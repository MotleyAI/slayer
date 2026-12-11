## Context

See proposal.md › Why. Today the query's declared names live in five places that must agree by hand:
`core.query.declared_aliases` (the legacy converter's membership) and, in `bind_inputs.bind_query_inputs` /
`_declared_metrics_from_query`, `declared_alias_to_bound` (order), `filter_alias_map` (filters and order expressions;
no time dimensions), `dim_alias_map` (`partition_by=`; computed dimensions and time-dimension names) and nothing for
metric or dimension entries. Each was added by a separate fix as one position caught up with another (e.g. "Order
expressions resolve query measure aliases, as filters do"); `queries/references` then fossilised the outcome as "where
such a name is referenceable today". Metrics bind in declaration order, so no metric can see a sibling. The DEV-2434
design records that metrics never read a sibling alias in any release: a gap never designed, not a regression.

`partition_by=` has no rule for a dataset: a key must be a value, and the algebra's row identity (Axioms 8, 16) is never
reachable from a key position.

Applicable principles: system P8 (read sets come from `core.syntax` parse trees, never re-tokenised text); engine P1
(names map to bound keys, no textual substitution), P3 (the namespace is a pure function of the bound entries), P4 (one
declared name, many aliases), P7 (one slack pass), P9 (user-facing type errors raise in the checker); semantics §4
Principle 1 (edited, below), Axioms 5, 8, 9, 13 and Law 4.

## Goals / Non-Goals

**Goals:**
- One membership function and one namespace object; every position and the legacy converter read them; the per-position
  tables are deleted, not wrapped.
- A law test making a position that bypasses the namespace fail.

**Non-Goals:**
- SLayer SQL's clause rules for select aliases are unchanged (a lowered query reads the namespace like any other).
- No per-query row-number fallback for a keyless dataset as a `partition_by=` key.
- No change to which spellings the legacy conversion reads from the population, or its positional precedence.

## Decisions

1. **Structural diagnosis and fix (default — design bias).** One query namespace replaces the four per-position tables;
   part 3 is a row-identity rule in the one `partition_by=` binder that aggregations and rank-family transforms share.
2. **The namespace is uniform across positions (user).** Every declared name is readable in metric, dimension and
   time-dimension entries, `main_time_dimension`, filters, order keys and `partition_by=`, except in its own entry and
   never through a cycle. Rejected: only the issue's asks (metrics read metric aliases; filters read time-dimension
   names) — it keeps per-position membership, the cause of this bug, and contradicts Axiom 13.
3. **arc42 clause (user, approved wording).** `architecture/semantics.arc42.md` §4 Principle 1, the sentence
   "A bare name is a metric." becomes: "A bare name is a metric: a name some entry of the same query declares, read
   alike in every position but that entry's own and never in a cycle, else a model-scoped metric of the query's
   datasource." and the principle gains `[enforced: test:tests/test_law_one_query_namespace.py]`. A first draft
   omitted model-scoped metrics; corrected on the user's question before approval.
4. **A dataset key is spelled `D.*` / `A.<route>.*`; `D` and `A.<route>` are a slack spelling (user).** `X.*` already
   means "the rows of X" (`count(X.*)`). Rejected: star only (the spelling agents try first fails once); bare `D`
   first-class in key positions (a per-position meaning for bare names, and `a.part` ambiguous between a field and an
   edge).
5. **Membership (default — the only no-regression option).** An entry declares its explicit name and its derived result
   key when that key is not itself a reference; a key spelled as a reference (plain dimension, saved-metric reference,
   unaliased time dimension over a field) reads the reference — otherwise a filter on `orders.ordered_at` beside a
   monthly `orders.ordered_at` time dimension would silently compare the bucket. An order key is the exception: it
   sorts the result, so a key spelled as a reference, or its flattened column name, reads the entry's column (a time
   dimension's bucket), as before; reading the field there sorts by an implicit aggregate of it.
6. **An unaliased entry's derived name is a current name; `count` converts (user).** With `queries/measure-naming`
   (DEV-2598), an unaliased entry's derived result key read from the root (`amount_sum` for `sum(P.amount)`) is its
   name, read silently in every position. Only `count` (and `P.count`) for `_count` is a pre-2.0 spelling: the one
   legacy converter rewrites it to `P._count` with `deprecated_input`, and refuses it (`NameCollisionError`) when P has
   a metric `_count`, which it would read instead. Superseded: converting every root-relative short form with a warning
   — it contradicted the merged namer's current names.
7. **A name reads its entry's projected value (default).** Including a declared `datatype` coercion, as filters read
   metric aliases today (`_column_read`); a field-filter position reads a dimension name at its home, as today.
8. **Legacy-conversion precedence unchanged (default).** Pinned by `queries/references` (DEV-2434 ruling): inside
   entries P's field and metric still read before a declared name, so `{"metric": "lineitem.revenue", "alias":
   "revenue"}` with `change_pct(revenue)` under `population: lineitem` converts `revenue` with a warning, same value.
9. **One static membership function shared by converter and binder (codex).** Built beside DEV-2434's
   `stage_output_names` (`slayer/engine/extensions.py`), which already derives these names statically from the
   entries (it yields `amount_sum` for `sum(P.amount)` rooted at `P`). The converter reads it to recognise declared
   names and short forms; the binder reads it to build the dependency graph and the namespace. `declared_aliases`
   becomes a view of it or is replaced; `la-arch-check` confirms the import arrows.
10. **Dependency-ordered binding (codex).** Parse every entry first; compute each entry's read set (bare and dotted
    names its parse tree reads that the static membership lists, its own excluded); detect cycles on that graph before
    binding and raise `MetricCycleError` with the entry-name chain; bind in topological order, each name resolving to
    its entry's already-bound key. This check is separate from the saved-metric expansion check in
    `_resolve_saved_metric`. Projection order stays declaration order.
11. **Precedence across collision kinds (codex).** Bare name: legacy conversion (population named) → declared name →
    model-scoped metric → unknown-metric error. Dotted name: field or dataset-metric reference → derived result key.
    A spelling two entries with different values declare → `NameCollisionError` where read; identical entries merge.
12. **Ambiguity refused where read, not at declaration (default).** Refusing at declaration would break two unaliased
    time dimensions over one expression at different granularities, which share an automatic name and work today.
13. **Cycles reuse `MetricCycleError` (default).** Its message ("cyclic reference … chain") fits a name chain.
14. **The dataset-key slack rule runs in the binder (codex).** `normalize_query` has no source bundle, and telling
    `lineitem.part` (an edge) from a field needs path resolution. Following the `STALE_PATH_SPELLING` precedent
    (recorded at binding, surfaced as a `NormalizationWarning`), the `partition_by=` binder tries the dataset reading
    after a declared name, a model-scoped metric and a field fail, and records `DATASET_PARTITION_KEY` through the same
    channel.
15. **Keyless refusal (default; codex on its contract).** `PartitionKeyWithoutPrimaryKeyError(QueryTypeError)`, raised
    in the checker, only for a dataset used as a key; keyless association's per-query row identity is untouched.
16. **No main-time-dimension special case (codex).** `main_time_dimension` reads the namespace like every other
    position and is a reading position in the law test, own-name and cycle cases included.

## Risks / Trade-offs

- [A dotted derived key and a field of the same spelling] → fields read first (Decision 11), pinned by a scenario.
- [Short forms that filters/order accept silently today start warning] → accepted (Decision 6); values unchanged,
  removal in 3.0 like every other root-relative spelling.
- [Uniform visibility adds readings nobody asked for (a metric reading a dimension's name)] → each binds to the entry's
  value; typing rules (Axiom 9 residue) apply unchanged; the law test pins every pair.
- [Binding order change exposes order-dependent state in `bind_query_inputs`] → the namespace is a pure function of the
  bound entries (P3); the existing suite plus the law test cover it.
