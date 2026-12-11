## 1. Tests (pr-tests; each must fail on today's code unless noted)

- [x] 1.1 `tests/test_dev2219_stage_inheritance.py`: one-to-one variant of `test_an_inherited_edge_repeated_in_an_extension_applies_once` (stage grouped by `orders.customer_id` only): both forms are refused with the same tie error naming `s` and `customers`; verify it fails today (`found` is `ok`)
- [x] 1.2 `tests/test_dev2219_stage_inheritance.py`: one-to-one variant of `test_a_stage_over_a_stage_inherits_its_producers_edges` with `A` / `B` (grouped by `customer_id`): inferred → tie naming `b` and `customers`; `population: "b"` runs (passes today: the inherited form already ties; guards the fix)
- [x] 1.3 `tests/test_dev2476_rootless_stages.py`: one-to-one variant of `test_a_stage_reached_by_the_edge_it_inherits_anchors_the_rows` (grouped by `orders.customer_id` only) → tie naming `s1` and `customers`; `population: "s1"` runs (passes today: the inherited form already ties; guards the fix)
- [x] 1.4 Scenario "An extension edge without cardinality on a stage's grain steps both ways": Ossie steps of the extension edge over the dataset inference reads and over the one binding reads both include `s → customers` and `customers → s`
- [x] 1.5 Scenario "A stored query-backed model's inherited edges are read by inference": stored `pc` grouped by `customer_id`, root-less raw-row `{pc.customer_id, customers.region}` → tie naming `pc` and `customers` (today: no join path); `population: "pc"` runs
- [x] 1.6 `tests/test_law_stage_dataset_parity.py` (the engine P5 tag's test): for every shape in design decision 9, the dataset inference reads for the stage and the one binding reads agree on `unique_key_sets`, `constructed_keys`, `singleton`, and relationships after the query's extensions merge (target, columns, cardinality, name, inherited origin); shapes that already agree today (raw-row stage, set query) are included as guards, the rest fail today
- [x] 1.7 Codex review of the tests against this plan; fold or reject each finding with the user

## 2. Implementation (pr-implement)

- [ ] 2.1 Static grain follows the compiled rule (design decision 3) in `query_engine._sibling_stage` — dimension and time-dimension columns of a distinct stage, also for a plain sibling; `None` for raw rows and set queries; verify parity cases with time dimensions pass
- [ ] 2.2 Inference builds each sibling stand-in as `dataset_from_stage_schema` over a statically read `StageSchema` (fields: columns plus extension-named columns, `OPAQUE`, each with its pass-through; grain; `inherited_edges`), `saved=None`; `stage_view` takes these prebuilt hosts and merges the query's extensions after (design decision 6); retire `inference._with_inherited` and the `columns` path of `sibling_host`; verify 1.1–1.4 pass
- [ ] 2.3 Inference reads each stored query-backed dataset in scope as its final stage's static schema through the builder with `saved=` the stored dataset, stored fields and types kept (design decision 7); verify 1.5 passes
- [ ] 2.4 Keep the lender's lending, failure fallback and cycle termination unchanged (design decision 8); verify the existing lender tests in `tests/test_dev2219_stage_inheritance.py` and `tests/test_dev2476_rootless_stages.py` pass
- [ ] 2.5 Any existing test that flips from the one-way outcome: STOP and ask for approval to align it, naming each file and change
- [ ] 2.6 Verify `tests/test_law_stage_dataset_parity.py` passes in full

## 3. Architecture and docs

- [ ] 3.1 Append `[enforced: test:tests/test_law_stage_dataset_parity.py]` to engine P5 in `architecture/python.engine.arc42.md`, text unchanged (user, approved wording in design decision 2); verify `poetry run la-arch-check` passes
- [ ] 3.2 Grep `docs/` for how sibling stages, stored query-backed models and inherited edges behave under population inference; update any page describing the one-way outcome or a missing edge (single sentences); verify the pages are in `zensical.toml` nav
- [ ] 3.3 Run the local test scope (`la-affected-tests --base main` plus the files above), `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline) and `poetry run la-arch-check`; all green
