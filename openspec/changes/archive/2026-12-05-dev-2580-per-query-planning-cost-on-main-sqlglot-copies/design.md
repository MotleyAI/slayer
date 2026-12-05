## Context

See proposal.md for why. Profile of `tests/test_law_filter_non_expansion.py` on `main` @ 09a0c5a33 (66 s planning,
1,860 statements):

- `relationship_walker.neighbors`: 22.3 s cumulative, 152k calls — 11.7 s via `relationship_search._Graph.incident`
  (a fresh graph per route search: `count_routes`, `shortest_route`, `routes` ×2 per `resolve_route`), 9.9 s via
  `resolve_hop`. The universe dict is rebuilt constantly (`{**datasets_by_name, reader.name: reader}`,
  `ResolvedSourceBundle.datasets_by_name` is a property, `_declared_graph` model-copies).
- `time_spine.axis_relationship`: 6.4 s, 135k fresh `DatasetRelationship`s, each running the `_old_spellings` wrap
  validator (vocabulary conversion).
- `_spellings`: 5.6 s, 4.1M calls — `matching_edges` recomputes every edge's spellings in each of 8 passes.
- sqlglot `deepcopy`: 11.2 s, of which 4.4 s is pydantic `__deepcopy__` of `ReadSite` / `ReadTag` in column `meta`
  (a `ReadSite` holds a whole `SlayerDataset` and `DatasetField`).
- `ReadSite(dataset=…, field=…)` costs 21–38 µs: pydantic re-runs the `SlayerDataset` / `DatasetField` wrap validators
  on valid instances. `InstanceOf[...]` brings it to 0.6 µs, still type-checked; `model_construct` is 2.8 µs, unchecked.
- Identifier fitting: `overlimit_tokens` masks its text once plus once per quote style; emission masks the statement
  in `quoted_identifiers`, again in `substitute_quoted`, again in the backstop; `identifier_masking_lexis` does a
  `model_copy` per call.

Applicable principles: system §3.4 / sql P1 (AST end to end: no text round-trips added), system §3.6 (pydantic models,
never dataclasses), system §3.12 (zoned reads: `apply_reads` semantics unchanged), core P9 (dataset and query objects
still validate on construction and assignment — only carriers of already-valid objects change), engine P3 (the
join-graph memo is an output-only cache like `observe_traversals`, not resolution state: the binder stays a
deterministic function of parsed, scope and bundle), new system §3.14 (below).

## Goals / Non-Goals

**Goals:**

- Planning output (SQL text, warnings, recorded traversals, errors) byte-identical before and after.
- Each hotspot fixed at its structural cause, with a test that fails if the cost class returns.

**Non-Goals:**

- Storage read path (DEV-2236), per-save cost (DEV-2543), test-side cost (DEV-2576), plan fingerprints and plan key
  walks (DEV-2582).
- sqlglot builder `copy=` flags and `apply_ast_rewrites`' `transform(copy=True)` stay as they are: once meta is shared
  a copy is back to its nominal cost.
- Wall-clock budgets in tests.

## Decisions

**D1 — sqlglot meta payloads are shared on copy.** Every non-primitive object SLayer stores in a sqlglot node's
`meta` is a frozen model whose `__deepcopy__` returns itself: `ReadSite` and `ReadTag`. A frozen model's identity is
its value, so sharing is exact. Other meta values in use are booleans, strings, a dataset name and a dict of closures
(`_UNSAFE_WINDOWS`), which `deepcopy` already treats as atomic or cheap. Alternative rejected: a handle into a
side table — it needs a lifetime owner and buys nothing over sharing an immutable value. **(default)**

**D2 — The join-graph memo is query-scoped.** A `ContextVar` memo in `core/relationship_walker.py`, opened by
`QueryEngine._plan_and_render_statement` around its whole pipeline (localize → infer → bundle → normalize → plan →
render).

- Key: the dataset's identity plus the universe's ordered `(name, id(dataset))` tuple (order is part of the key:
  `neighbors` output follows it). Entries hold strong references to every key object, so no id is reused while the
  scope is open.
- Contents: a dataset's incident edges, the universe's `_detached_names`, and `relationship_search._Graph`'s
  per-node `_Hop` list.
- Outside a scope nothing is memoised (inspect, catalog, recommend, type probe behave as today).
- `neighbors` returns a fresh list over shared frozen `OrientedRelationship`s, so a caller editing the list cannot
  corrupt the memo.
- A hit replays the non-strict traversal record (`_observe(targets, strict=False)`) into whichever
  `observe_traversals` sink is current; strict records stay with `resolve_hop`, which makes them outside `neighbors`.

Alternatives rejected: a memo on the `SlayerDataset` instance (goes stale after in-place edits such as the MCP
server's, and its lifetime grows unbounded once datasets are cached across queries); a first-class universe object
threaded through `datasets_by_name`'s 983 uses (its own refactor, colliding with the DEV-2463 stack). **(user)**

Engine P3's wording "no context variables" is left as is: the memo is an output-only cache. **(user)**

Per statement rather than per execution: safer against anything mutated between statements, and
`_plan_and_render_statement` holds all the hot work. **(default)**

**D3 — The spine axis edge is a template per axis name.** `axis_relationship` keeps a bounded `lru_cache` of one
validated `DatasetRelationship` per axis field name and returns
`template.model_copy(update={"from_columns": [...], "to_columns": [...]})`: fresh containers, no re-validation.
**(default; containers per (codex))**

**D4 — Spellings once per edge.** `_spellings` is a cached property of the frozen `OrientedRelationship`;
`matching_edges` reads each edge's tiers once per call. Precedence unchanged. **(default)**

**D5 — Identifier fitting reads one mask per text.**

- `SqlDialect.identifier_masking_lexis` returns a lexis cached per (sqlglot name, identifier quote pair).
- `overlimit_tokens` masks its text once and its quoted-span scan reads that mask. It is a pure function of (text,
  limit, quote styles, lexis), memoised by a bounded LRU keyed on quote styles normalised to tuples; the memo stores a
  tuple and the public function returns a fresh list. The exemption inventory's user-authored surfaces repeat across
  statements and hit the memo.
- A masked-text value (text and its mask) flows through `_emission_fit_map` → `substitute_quoted` →
  `assert_no_overlimit_identifiers`; substitution rewrites text and mask in lockstep (a quoted identifier is copied
  verbatim into the mask), so each emitted statement is masked once.

**(default; tuple keys, fresh results and the masked-text value per (codex))**

**D6 — Carriers hold, never re-check.** Every pydantic model in `slayer.sql`, `slayer.engine` and `slayer.ir` that
holds a `SlayerDataset`, `DatasetField`, `DatasetRelationship` or `SlayerQuery` — directly or inside `list`, `dict`,
`Optional` or a union — holds it as `InstanceOf[...]` (about 40 fields today). Input models elsewhere (`core.models`,
`core.query`, memories, search, storage, importers) keep validating. Mechanism: `InstanceOf`, never `model_construct`
(faster and still type-checked). Scope: every carrier in those packages, enforced by a law test, not only the hot-path
sites. **(user)**

The rule becomes `system.arc42.md` §3 principle 14 **(user, approved wording)**:

> 14. **Carriers hold, never re-check**: a model that carries an already-valid dataset or query object holds it as
> is; only input is validated. [enforced: test:tests/test_law_carriers_hold_domain_objects.py]

The law test introspects `model_fields` annotations at runtime, recursing through containers, unions and inherited
models — never a source-text scan. **(codex)**

**D7 — Plan fingerprints and key walks go to DEV-2582** (filed; its own worktree). Memoising them needs plan models
frozen or proven unmutated after the walk — a design question of its own. **(user)**

**D8 — Tests assert structural invariants** (call counts, identity), never wall-clock budgets. **(default)**

**D9 — `skip_specs: true`**: no requirement changes. **(default)**

**D10 — Measurement** (done-when 5): see tasks.md §6. The issue comment also carries pydantic validations per
statement before and after, and the table of remaining validation sites above 1% of planning, each with why it cannot
change. **(default; validation counts per (codex))**

Codex findings rejected:

- *An identity-keyed memo goes stale if a dataset's lists are mutated in place; use snapshots or a version token* —
  rejected (codex): the cost accepted with D2. The scope is one statement; planning derives datasets by `model_copy`;
  the in-place edits that exist (MCP server, `lang/subqueries`) run outside planning. A version token needs every list
  mutation hooked, and snapshots bring back the copying this change removes.

## Risks / Trade-offs

- [In-place mutation of a dataset during one statement's planning would serve a stale memo] → planning derives
  datasets by `model_copy`; the full suite pins planning output; a test shows a `model_copy`'d dataset misses.
- [A carrier relied on dict-to-model coercion] → the law test finds every carrier; fixtures building carriers from raw
  dicts build real models (mechanical test changes, approved per change in pr-tests).
- [A sqlglot upgrade changes how `meta` is copied] → the identity tests go through raw `copy.deepcopy`,
  `transform(copy=True)`, `apply_ast_rewrites` and `apply_reads`.
- [Unbounded LRUs] → every module-level cache is bounded.
