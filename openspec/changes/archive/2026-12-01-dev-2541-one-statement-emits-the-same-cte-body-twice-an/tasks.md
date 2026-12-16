## 1. Tests (pr-tests stage; every one fails before the fix)

- [x] 1.1 Harness law: `tests/_one_relation_law.py` (D1's shareability rule: equal body, column list and quoting after rebinding; recursive exempt) hooked on the final statement of `build_planned_statement`, installed by the `tests/conftest.py` autouse fixture beside `_statement_render_law`; `tests/test_law_one_relation_per_statement.py` proves it trips on a hand-built duplicate and passes a recursive twin and a column-list twin — verify the law tests fail only because the 86 census tests (`main` 9eb4d791f) now fail under the law.
- [x] 1.2 Grain-spelling tests (SQLite + DuckDB): `count(customers.id)` beside `first(count(customers.id))` and `last(...)` by region × order month (test_dev2218_transform_domain shape); a cross-dataset aggregate bare and with `partition_by=` the query dimensions; each asserts ONE `regroup_producer_identity` for the value across the planned query (fails even with sharing), one CTE with that body, and unchanged values — verify they fail on `main`.
- [x] 1.3 Kernel-aggregate guard tests: `first`/`last`, `rank`-family, windowed aggregates and an aggregate nested in an aggregate, bare and as operand — executed values unchanged and one CTE per distinct body; plan identity unchanged for kernel twins.
- [x] 1.4 Unread-frame tests: the `test_inferred_spine_windowed_and_shifted` shape asserts one producer identity for `avg(orders.amount, partition_by=orders.customer_id)` and one CTE with its body; negative tests where the moved frame restricts a producer through its domain, a filter, a window and spine buckets keep two producers with correct values.
- [x] 1.5 Shared-relation case tests, each counting the CTEs with that body and asserting values: first/last producers' `_base` (test_dev2006 `test_avg_count_and_sum_of_first` shape); nested producers' row supply (test_dev2212 nested); spine stage branch vs host (test_dev1997 `test_downstream_filter_over_a_spine_stage`); unit row (test_unrelated_datasets `test_nested_producer`); frameless self-join shift (test_dev1832 `test_family_by_month`); query-backed embedded CTE (test_dev1966 `test_embedded_with_is_renamed_scope_correctly`); equal user stages (test_dev2102 static-reads shape).
- [x] 1.6 Sharing-pass unit tests: bottom-up chain (A≡B, then C(A)≡D(B)); final select reading a dropped twin; stage relation survives over a non-stage twin and keeps its reported name; spliced stage shared with a non-stage CTE; shared stage with a splice conflict; transitive stage reads; `depends_on` re-keyed; ordinary alias, derived-table alias and nested-WITH shadowing untouched; quoted identifiers under dialect case folding; no dropped name bound anywhere; type-probe, untrusted-hop projection, dimension-values, correlated semi-join and query-backed paths; renders on every Tier-1 dialect, executes on SQLite and DuckDB.
- [x] 1.7 List every existing golden and suffixed-name pin the change alters (dev1800, dev1840, dev1958 goldens, any other) and get the user's approval per file before aligning them.

## 2. Relation sharing (D1)

- [x] 2.1 Implement sharing in `slayer/sql/render/cte_assembly.py` over a statement's entries: dependency order, scope-resolved rebinding of references and their qualifiers, whole-definition comparison, recursive never shared, stage-preferred survivor, `depends_on` re-keyed, original→survivor map — verify 1.6 passes.
- [x] 2.2 Apply it at the outermost assembly of every statement in `slayer/sql/generator.py` (single- and multi-stage), before reachability, kept-stage and splice-conflict bookkeeping, and rebind the final select — verify 1.5, 1.6 and 1.1 pass.

## 3. Plan-level causes (D4, D5)

- [x] 3.1 D4: in `_regroup_producer_prebound`, synthesise a non-kernel aggregate whose defaulted grain equals the producer's grain ungrained, at the top level or as a transform operand, carrying the original→canonical key map through slot creation, answer-slot lookup and substitutions — verify 1.2 and 1.3 pass.
- [x] 3.2 D5: stamp a plan's `SpineFactor` only when a slot key, mask, grain key, order key, row supply or domain reads a spine field — verify 1.4 passes.

## 4. Harnesses, docs, tracker

- [x] 4.1 Apply the approved P11 wording to `architecture/python.sql.arc42.md` verbatim — verify `poetry run la-arch-check` passes.
- [x] 4.2 Re-bless the approved goldens and align the approved name pins — verify the local test scope passes.
- [x] 4.3 Post the DEV-2539 comment (D3): after DEV-2541 its CTE-count test passes without its fix, so it must assert one producer identity at the plan level.
- [x] 4.4 Run `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs baseline) and `poetry run la-arch-check` — verify all pass.
