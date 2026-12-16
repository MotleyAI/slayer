## 1. Tests (pr-tests; each must fail on main `20ce45f76`)

- [x] 1.1 `tests/gql/test_member_types.py`: drive `returned_types` directly on `build_parameter_shop` data (`variable_orders`, `region_customers`) with `caplog`, one test per scenario: "Saved metrics that read a variable with no default", "A variable of the dataset's filter", "A variable that only a connected dataset uses"; verify each fails on main (members `Value`, warnings logged)
- [x] 1.2 Same file: "The typed dataset's default is the stand-in", "A connected dataset's own default gets no stand-in", "A variable only inside a block gets no stand-in", "A reserved variable gets no stand-in", by spying on `SlayerQueryEngine.returned_column_types` and asserting the `variables` of each typing query; verify the default-is-stand-in test fails on main
- [x] 1.3 Same file: "Every Tier-1 database", parametrized over the nine Tier-1 datasource types; typing reads no database, so save a `DatasourceConfig` of each type with placeholder connection fields over the same datasets (as the plan's probe did); keep it fast; verify it fails on main
- [x] 1.4 `tests/gql/test_variables.py`: introspected types of "Saved metrics that read a variable with no default" through the served schema, and "Stand-ins never reach a request" (`orders { status_revenue }` with no `variables` → `null` + `BAD_QUERY` naming `wanted`, and `POST /query` refuses the same body); verify the introspection test fails on main

## 2. Implementation (pr-implement)

- [ ] 2.1 `slayer/graphql/members.py`: a helper giving each dataset's stand-in mapping from its connected component (reuse `_component`): per dataset, the bare names (only the `bare` half of `extract_variable_refs`) of every `mode_a_texts` surface plus `variable_names` of each saved metric, minus that dataset's own `query_variables`; drop `__slayer_` names; value = the typed dataset's default when it has one, else `0`; verify 1.1–1.3 pass
- [ ] 2.2 Thread the mapping from `returned_types` (computed next to `_component_digests`) through `_dataset_types` → `_types_of` → `_planned`; `_planned` sets `query["variables"]` only when the mapping is non-empty; verify 1.1–1.4 and the existing `tests/gql/` suite pass
- [ ] 2.3 `docs/reference/graphql.md` "Query variables": one sentence that a member's type is planned with each variable at the dataset's default, else `0`; correct lines 417–418 and 425–426 — `POST /query` refuses a missing SQL or filter variable (it no longer compares it as text), and a dataset field reading a reached dataset without the value fails with `BAD_QUERY`; verify `poetry run pytest tests/test_doc_examples.py` passes

## 3. Gates

- [ ] 3.1 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline), `poetry run la-arch-check`, `openspec validate dev-2690-graphql-a-saved-metric-or-function-is-typed --strict` all pass
