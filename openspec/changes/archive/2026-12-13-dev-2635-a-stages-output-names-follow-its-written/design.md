## Context

See proposal.md › Why. Reproduced on DuckDB (`tests/_dev2187_fixtures.py`):

| stage entry | static name today | compiled name |
|---|---|---|
| `orders.STATUS` | `STATUS` | `status` |
| `orders.CUSTOMERS.NAME` | `CUSTOMERS__NAME` | `customers__name` |
| `orders.CREATED_AT` month + `orders.created_at` year | `CREATED_AT`, `created_at` | `created_at__month`, `created_at__year` |
| `s1.STATUS` over stage `s1` | `STATUS` | `status` |
| `orders.REVENUE` (saved metric) | `REVENUE` | `REVENUE` (binder bug; result key `orders.REVENUE`) |

The SLayer SQL catalog lists `STATUS` for a stored query-backed dataset whose stage writes `orders.STATUS`. SQL
lowering itself already writes declared spellings (`SELECT STATUS FROM orders` lowers to `orders.status`), so only
stored stages and native entries expose the static gap.

Static readers today:

- `extensions.stage_output_names` / `stage_grain_names` / `stage_entry_names` take an optional `respell` hook
  (DEV-2623) and a lone stage; only population inference (`population/stage_reading.py::_names`) passes one.
- `slayer_sql.StorageCatalog.stage_columns` and `_fields`, `qualified_references._population_names` and
  `legacy_references` (`_stage_fields`, `_output_names`, `entry_renames`, `stage_renames`) call them without it, and
  with the last stage alone — the stages it is written among are not part of their input, so even a `respell` could
  not read a stage over a stage.
- `stage_reading._reading` already reads a stage among its siblings: the producer built by the one builder
  (`dataset_from_stage_schema`), the stage's extensions applied, `_Respeller` resolving references against the
  declared relationships and fields.

Binder: `bind_inputs._reference_key` (`leaf = parsed.parts[-1]` for a saved metric) and the resolvers
`_resolve_saved_metric_ref`, `_resolve_anchored_saved_metric_ref` (`_reader_spelling`), `_locate_dotted_saved_metric`
keep a saved metric's written leaf in its result key and stage column name, though the declared one is at hand
(`anchored_spelling` → `_declared_leaf` covers saved metrics).

**Structural cause.** The static namer's correctness depends on each caller assembling its context (a resolver, the
stages it is written among); four of five readers do not. The fix makes the context part of the one reader's input,
so no reader can name a stage's outputs without it.

**Principles applied:** engine P5 (a later stage reads a stage only as the dataset its schema defines — the readers
now agree with that schema; the static/compiled names law joins its enforcement); engine P3 (the reader is a pure
function of stage, siblings and datasets); engine P8 (readers never write); system P13 (SQL still converts through
`lang`); model-truth (new edges are storage → engine and engine-level modules → `engine.population`, both already
declared/measured — no model edit).

## Goals / Non-Goals

**Goals:**
- One static reader of a stage's output names, taking the stage with the stages it is written among; every static
  reader calls it.
- Saved-metric references named by their declared spelling in result keys and stage columns.

**Non-Goals:**
- The stored-document migration (`storage/derived_names_migration.py`): it reads raw documents with no datasets, so
  names stay as written ("wherever the stage's datasets are known").
- Concept-query result keys (`written_root` path, DEV-2476): named as written by design, unchanged.
- Moving the reader to another node (a structural move is its own arch-cleanup change).

## Decisions

1. **Saved-metric spelling bug in scope.** Options: A — fix the binder here; B — a separate issue, the reader
   mirroring the bug meanwhile. Taken: A — the same requirement is violated, and with B the reader would encode a bug
   the spec forbids. (user)
2. **arc42 engine P5 enforcement tag**, wording: "`[enforced: test:tests/test_law_stage_output_names.py]`" — added
   under P5's existing tags, text unchanged. (user, approved wording)
3. **One reader, its context in its input.** Options: each caller passes a `respell`; or one reader whose input is the
   stage, the stages it is written among and the datasets, the low-level namer's resolver required. Taken: the one
   reader — misuse-proof; a caller cannot forget the context. `stage_reading` exposes `stage_names(stage, *, among,
   datasets, data_source)` → `StageNames(entries, outputs, grain)` (entries positional, outputs deduplicated) and
   `final_stage_names(queries, …)` for a query list's last stage; both built on `_reading`. `extensions` keeps the
   per-entry namer (`stage_entry_names`) with `respell` required; `stage_output_names` / `stage_grain_names` leave
   `extensions`. (default)
4. **The reader lives in `engine.population.stage_reading`.** `extensions` cannot import it (`stage_reading` imports
   `extensions`: a cycle); moving the reading machinery to another node is an arch-cleanup change. (default)
5. **The resolver matches fields and saved metrics.** `_declared_path`'s leaf matches the dataset's fields and saved
   metrics, by the identifier rule (unquoted case-insensitive; quoted exact, else by Ossie's normalized form); the
   save-time case-collision refusal keeps them from clashing. (default)
6. **Stored-document migration keeps written names** — no datasets there. (default)
7. **Concept-query keys stay as written** (DEV-2476). (default)
8. **Unreadable entries raise `ValueError` as before**; population inference keeps reading that as unreadable.
   (default)
9. **Seven test files switch their `stage_output_names` import to the reader mechanically**, assertions unchanged:
   `test_dev1740_expr_dim_surface`, `test_dev2598_old_names`, `test_dev2598_result_keys`,
   `test_law_stage_output_names`, `test_mode_b_variables_construction`, `test_slayer_sql_lowering`,
   `test_variables_planner`. (default)
10. **Every saved-metric resolution path canonicalizes the leaf** — result key and stage column name alike, for direct,
    routed, anchored and short-form references; tests cover each. (codex)
11. **Set queries read recursively through the existing stand-in reading** (`set_stand_ins`, as `with_query_backed`
    does): a first input that is itself a set query is followed; case-differing, missing or ambiguous input names
    behave as compilation does, today's unreadable cases staying unreadable; a nested-set test. (codex)
12. **`stages` threads through both `stage_columns` call sites** in `lang/lower.py` (`settle_alias`'s `stage_names`
    before emission, `staged` after), the `CatalogResolver` protocol, the facade pass-through and the stub resolver in
    `tests/test_slayer_sql_lowering.py`; both call sites tested. (codex)
13. **Resolver tests** cover an unquoted mixed-case saved-metric leaf, a routed metric, and a quoted case-sensitive
    leaf. (codex) A test of the field/metric case-collision refusal: rejected (codex) — that save-time check is
    `queries/identifier-case` › "Saves never introduce a case collision", already tested and untouched here.
14. **Law parity cases** add a mixed-case population head (`ORDERS`), a mixed-case intermediate route hop, and two
    references differing only by case (one output column). (codex)

## Risks / Trade-offs

- [A query writing a saved metric in another case gets a new result key] → spec-mandated; called out as **BREAKING**
  in the proposal for the release notes.
- [The reader raises where an old caller silently named an unreadable stage] → decision 8 keeps the old raise/catch
  shape per caller; law and per-reader tests pin it.
- [`stage_columns` protocol change ripples to external `CatalogResolver` implementations] → the protocol is internal
  to `lang`/`facade`; every implementation in the repo changes with it.
