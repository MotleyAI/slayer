## 1. Tests (pr-tests)

- [ ] 1.1 Align `tests/gql/test_live_schema.py::test_a_document_that_fails_to_load` exactly as design decision 3 says; verify it fails today only on the `_meta` entry (shop then keeps `orders`/`customers` once `returns` is in `refunds`)
- [ ] 1.2 Align `tests/test_aggregation_eligibility.py::test_the_lookup_is_built_once_per_bind` exactly as design decision 4 says; verify it passes on the current code (it pins the per-bind invariant, which already holds)
- [ ] 1.3 GraphQL `_meta` tests, one per new `graphql/schema` scenario: the datasource model fails to load (no `shop` namespace; `customers`, `orders`, `returns` listed with `detail` naming `shop`); a semantic model document whose text does not read (one `semantic_model` entry, `member: refunds`); a semantic model declared by two files (union of listed datasets); a relationship that fails to load (relationship entry on `orders`, `customers` listed as a dataset); a model-scoped metric that fails to load (`dataset: null`, `kind: metric`); a dataset skipped with its semantic model names the model in `detail`; identical entries listed once; `_MetaSkipped` introspection unchanged in shape. Verify each fails before the implementation
- [ ] 1.4 The same `_meta` mapping over an `AccessFilteredStorage` (non-bypass) keeps a failed model's listed datasets and a relationship's holder (design risk 2); verify it fails before the implementation
- [ ] 1.5 `models/semantic-model-documents` tests: a field allowing an aggregation its dataset's `SLAYER` entry declares loads, offers exactly `sum`/`geomean` on `capped`, and `geomean(orders.capped)` dry-runs; a field allowing an aggregation nothing declares fails to load naming `capped` and `geomean` while the other datasets load. Verify the first fails today
- [ ] 1.6 Run the five issue tests plus 1.1–1.5 and confirm each failing test fails for the planned reason

## 2. Implementation (pr-implement)

- [ ] 2.1 `StoredDocumentLoadError` carries a `semantic_model` error's listed dataset names and a `relationship` error's holding dataset, set at every raise site (design decision 8) and preserved by `AccessFilteredStorage`; verify 1.4
- [ ] 2.2 `load_stored` maps load errors by kind with dedup (decisions 1, 2, 7, 10); `SkipKind` and `_MetaSkipped` docs gain `semantic_model` (decision 9); verify 1.1 and 1.3
- [ ] 2.3 The document reader validates each dataset once in its loaded form, carrying load-time state (decision 5); verify 1.5, `test_allowed_aggregations_choose_the_functions_of_a_field`, `test_custom_aggregations_follow_the_gates`
- [ ] 2.4 `StoredSnapshot` overrides per decision 6; verify `test_the_snapshot_answers_no_read_with_an_empty_default`
- [ ] 2.5 Update `docs/` wherever `_meta.skipped` kinds or load-failure listing are described; verify by grepping docs for `failed to load` and `_MetaSkipped`
- [ ] 2.6 Local test scope (`la-affected-tests --base origin/egor/dev-2635-a-stages-output-names-follow-its-written` plus the GraphQL and stored-format suites), ruff, basedpyright, `la-arch-check` all green

## 3. Landing (pr-review, then the user)

- [ ] 3.1 PR into `egor/dev-2635-a-stages-output-names-follow-its-written` with a green full tier
- [ ] 3.2 After this PR merges (user): PR 762 merges into the DEV-2463 branch; PR 681 merges `origin/main`, leaves draft, runs the full tier and merges into `main`; `main` then vendors corpus `044de3f`
