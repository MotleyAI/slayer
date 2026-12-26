## Context

See proposal.md › Why. Today a rank-family call binds to a `TransformKey` with one `input` and a scalar `direction`
kwarg (`rank` / `dense_rank` only; `core/direction.py` rejects it on `ntile` / `percent_rank`). The generator's
`_rank_family_window` wraps one ordered value in a NULL guard and a NULL-flag partition, using the dialect's native
NULL placement; `ntile` appends the cell's grain columns as ties. `core.syntax` already parses
`order_by=[desc(…), asc(…)]` (as aggregation-shaped calls named `desc` / `asc`); the binder refuses `order_by` as an
unknown parameter. The SQL `OVER` form (`WindowKey`) already takes several keys with Ossie's NULL placement.

Principles that apply: system §3 P4 (SQL as AST), P8 (one Mode-B reader), P11 (fail at save time); semantics Axiom 5
and Axiom 11.1 / 11.2 / 11.4 / 11.5 / 11.6; core P3 (total traversal), P4 (one key kind per meaning); sql P2 (dialect
quirks in `dialects/`), P3 (one naming authority), P5 (one renderer). No arc42 or `.c4` edit is needed; the spec deltas
sit in the `queries` cross-cutting group.

## Goals / Non-Goals

**Goals:**
- One canonical value per rank: every spelling of the same keys and directions binds to the identical key.
- Every reader of a transform's operands reads all sort keys.

**Non-Goals:**
- No change to the `OVER` form, to `first` / `last` ranking keys, or to `ARRAY_AGG`'s `ORDER BY`.
- No per-item NULL placement (`NULLS FIRST|LAST`) in `order_by=` items.
- No normalisation of repeated keys in `order_by=`: they keep SQL's meaning.

## Decisions

1. **The function form gets `order_by=`; the `OVER` form is not the answer** `(user)`. Alternative: document `OVER` as
   the multi-key spelling — rejected: it fails the brief's acceptance criteria and silently switches the author to
   Ossie's NULL placement (a NULL total ranks first descending) and plan-dependent `NTILE` ties.
2. **Only the first key's NULL nulls the result; later keys sort with Ossie's default placement (NULL largest)**
   `(user)`. Alternative: any key's NULL nulls the result — rejected: a NULL tie-break value would drop a row whose
   ranking value is real.
3. **A call gives a positional value or `order_by=`, never both** `(user)`. Alternative: the positional value as first
   key with `order_by=` appending tie-breaks — rejected: keys split across two arguments and a third spelling.
4. **Every `order_by=` item must be `asc(…)` / `desc(…)` on all four transforms** `(user)`. Alternatives: bare items
   ascending (reopens the ascending-by-accident mistake the required `direction=` closed); per-transform defaults
   inside the list (the same keyword reads differently per transform).
5. **`direction=` is the one-key shorthand of `order_by=` on all four**: required on `rank` / `dense_rank` (unless
   `order_by=` is given), optional on `ntile` / `percent_rank` with `asc` the default `(user)`. Alternative: keep
   refusing it on `ntile` / `percent_rank` — rejected: the natural spelling stays an error for no semantic reason.
6. **The GitHub #577 reply is posted when the PR opens, describing both forms as landed; its exact wording is approved
   then** `(user)`. Alternative: post the `OVER` workaround now — rejected by the user.
7. **One canonical sort-key representation on the rank-family `TransformKey`** `(default; codex)`. The key keeps
   `input` as the first sort key and gains `order: Tuple[ValueKey, …]` (the later keys) and
   `descending: Tuple[bool, …]` (one flag per key, the first included); both are empty for every other op, and no
   `direction` kwarg survives on the key. `rank(x, direction='desc')`, `rank(order_by=[desc(x)])` and
   `rank(order_by=desc(x))` build the identical key; `ntile(x, n=k)`, its `direction='asc'` and its
   `order_by=[asc(x)]` spellings likewise. `__hash__` / `__eq__`, `children()` / `map_children()`, `map_child_edges`,
   rerooting and path mapping include the new fields. It stays a `TransformKey`, never a `WindowKey`: the meaning
   differs (NULL rule, `ntile` determinism), and core P4 forbids bending `WindowKey`'s contract. Alternative: a
   parallel representation per spelling — rejected: two shapes every walker must agree on by hand.
8. **Every reader of a rank-family key's operands reads all sort keys** `(codex)`: `transform_operands`,
   `cell_read_keys`, `transform_operand_grain` / `_operand_grain` (the union over every key, Axiom 11.1), the
   grain-refining-leaf check, `refs._transform_display`, `spine._reads_spine`, `elaborate_env._time_search_children` /
   `_first_row_leaf`, the transform substitution paths in `engine/compile/stages.py`, binder provenance, row supply,
   and a sweep for any other `.input` reader of a rank-family key.
9. **Rendering** `(codex)`: the NULL guard and NULL-flag partition come from the first sort key only (whatever it is: a
   field, a formula, a nested transform); every later key renders through `SqlDialect.window_order_item` with
   Ossie's default placement (NULL largest), its possibly multi-expression result spliced into the `ORDER BY`, so
   placement is explicit and dialect-independent. `ntile` appends the cell's grain columns after the written keys.
10. **Binding** `(codex)`: `order_by` joins the rank family's parameters; the no-positional form is allowed only with
    `order_by=`; a single unbracketed item normalises to a one-item list; the conflict checks (positional with
    `order_by=`, `direction=` with `order_by=`, empty list, bare item) run before either side binds. `core/direction.py`
    advertises `direction` for all four and owns the defaults and messages. The importer validator
    (`core/formula.py`) routes through the same rank-family argument normaliser, so its errors are the binder's.
11. **`asc` / `desc` outside `order_by=` fail closed in one shared check** in expression binding `(codex)`, so every
    position, saved metrics and the importer validator raise the same `TransformArgumentError`. Inside `order_by=`
    they are always the sort-item wrappers, even where a dataset declares an aggregation of that name.
12. **Naming** `(default; codex)`: both namers (the bound-key tree in `_transform_tree` and the parse-tree path) carry
    the ordered items, so a name is the same before and after binding. The first key is named as the positional value
    with today's direction placement (`asc` left out on `ntile` / `percent_rank`); each later key follows with its
    direction, always spelled. Every existing name is unchanged.
13. **`ntile` keeps appending the cell's grain columns after the written keys** `(default)`: keeps today's determinism.
14. **A single unbracketed `order_by=` item is accepted** `(default)`: consistent with `partition_by=`.
15. **Repeated keys in `order_by=` are kept as written** `(default)`: SQL's meaning; a repeated item is a distinct
    value from the list without it.
16. **The stored-document `direction='desc'` fill-in skips a call carrying a top-level `order_by=`** `(default)`.
17. **Ossie export is unchanged** `(codex)`: `ossie_render._classify` already refuses every transform as an Ossie
    metric and carries it verbatim as SLayer-only; one scenario pins a multi-key rank metric's round trip.
18. **Fixture expectations are derived from the fixture rows** `(codex)`; Codex's proposed Delta quantity of 4 was
    rejected (codex): `_SALES_EXTRA[8]` is `(3.0, 8.0)`, so Delta's `sum(quantity)` is 3.

## Risks / Trade-offs

- [A reader of `key.input` is missed, silently ignoring a tie key's grain or dependency] → the task sweep over every
  `.input` reader, plus scenarios that make a tie key's grain and dependency observable (grain-refining tie key, tie key
  as the only reader of a column, nested transform first key).
- [Parse-tree and bound-key names diverge] → the naming scenario asserts both paths agree.
- [The legacy fill-in rewrites an `order_by=` call into an invalid one] → the byte-identical scenarios across every
  persisted field.
- [Two spellings of a multi-key rank (function and `OVER`) behave differently on NULL] → the docs state which is which.
