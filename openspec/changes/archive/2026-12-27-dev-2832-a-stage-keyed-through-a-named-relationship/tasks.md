## 1. Tests (failing first)

All in the new `tests/test_inherited_edge_names.py`, on the shop of `tests/_dev2219_fixtures.py`, SQLite and DuckDB
(unit tests, no `integration` marker). The oracle for a named relationship is the same stages run with the
relationship unnamed (`orders(customer_edge_name=None)`), plus the fixture's hand-computed constants
(`REVENUE_BY_REGION`). Each test must fail on the base branch for the reason its scenario names.

- [x] 1.1 Scenario "A stage keyed through a named relationship reaches its target" (name `customers`; `customers.region` and `s1.customers.region`); verify it fails today with `AmbiguousRelationshipPathError`
- [x] 1.2 Scenario "The name spells the declared direction, the dataset the other" (name `buyer`; `s1.buyer.region`, `s1.customers.region`, `s1.orders.status`); verify each fails today
- [x] 1.3 Scenario "A hop from the population into a stage keyed through a named relationship" (population `orders`, `s1.spend`); verify against the unnamed run
- [x] 1.4 Scenario "A reverse-inherited named edge keeps its name when alone" (`sum(orders.amount)`, `sum(c.buyer.amount)`); passes today, pins acceptance 2
- [x] 1.5 Scenario "Two relationships sharing a name": save `orders(customer_edge_name="owner", ship_region=True)`, `customers(to_regions=False)` and `regions` with `rel("calendar", [("id", "day")], name="owner")` through `engine.save_dataset`; `s.customers.name` and `s.calendar.is_holiday` resolve; `s.owner.name` raises `AmbiguousRelationshipPathError` whose message names both edges and `s`, never `__slayer_stage`, and whose `source_dataset` is still the stage's identity
- [x] 1.6 Scenario "Names survive a chain of stages" (`s2.buyer.region`, `s2.orders.status`); verify the third stage's rows against the unnamed run
- [x] 1.7 Scenario "A declared edge taking the name leaves the unnamed copy reachable" (extension on `s` declaring `zone` to `regions` on `n` = `id`, `zone` itself declared by `s`'s extension of `orders`)
- [x] 1.8 Scenario "A named conditioned relationship is inherited in both directions" (condition reading `orders.status`; build the relationship as `tests/_conditioned_fixtures.py` does); verify against the unnamed run
- [x] 1.9 `queries/extensions` scenario "A named extension relationship inherited in both directions" (`s.zone.name`, `s.orders.status`)
- [x] 1.10 A unit test of `inherited_edges` (or the stage's dataset relationships) for 1.2's stage: exactly one edge named `buyer`, to `customers`; the edge to `orders` unnamed and carrying `buyer` as its lost name
- [x] 1.11 Run `la-affected-tests --base origin/egor/dev-2723-datasets-composed-from-several-sources` scope: the new file fails as listed, `tests/test_dev2219_stage_inheritance.py`, `tests/test_inherited_edge_into_stage.py` and `tests/test_dev2074_save_ambiguity.py` still pass

## 2. Names of inherited edges

- [x] 2.1 `slayer/engine/stage_edges.py`: `_inherit` takes the candidate name from the origin (`RelationshipOrigin.name`), not from the upstream copy's `name`; verify 1.6
- [x] 2.2 `inherited_edges`: after collecting, apply the rule — a name several edges carry is kept by the only one whose origin is `forward`, else by none; the rest get `name=None` and record the lost name; verify 1.10
- [x] 2.3 Respell a conditioned edge's stage condition with the name it keeps (`_stage_condition`'s target qualifier), after 2.2; verify 1.8
- [x] 2.4 `slayer/core/scope.py` `InheritedEdge` and `slayer/core/models.py` `DatasetRelationship`: carry the lost name as runtime-only data beside `inherited_from`; never serialized; verify a stage dataset round-trips through `as_relationship()` with it
- [x] 2.5 Confirm `slayer/ir/source_bundle.py` `absorb_inherited` needs no change (it reads the kept name); verify 1.7

## 3. The walker's refusal and the error's spelling

- [x] 3.1 `slayer/core/relationship_walker.py`: `OrientedRelationship` carries the lost name (copied in `_orient`, kept by `reversed_edge`); `resolve_hop` raises `AmbiguousRelationshipPathError` over the incident edges that lost the token's name only after every other match and the unrelated hops found nothing; `_spellings`, `canonical_token`, `reverse_token` untouched; verify 1.5 and `tests/test_inherited_edge_into_stage.py`
- [x] 3.2 `slayer/core/errors.py` `AmbiguousRelationshipPathError`: keep `source_dataset` / `target_dataset` as identities; add spellings used only in the message (hop header, each "declared on" line); verify `tests/test_dev2074_save_ambiguity.py` still passes
- [x] 3.3 Pass spellings at the five raise sites (`relationship_walker.py` ×2, `engine/bind_inputs.py`, `engine/population/home_reading.py`, `engine/field_dependency.py`) and through any wrapper that rebuilds the error; verify 1.5's message assertions and `tests/test_law_errors_speak_query_language.py`

## 4. Docs and gates

- [x] 4.1 `docs/concepts/saved-and-multistage-queries.md`: one sentence after "A stage that returns a key as a plain dimension keeps that key's relationships" — a relationship's name reaches its target from the stage, and the dataset it comes from is reached by that dataset's name; verify `tests/test_docs_guards.py`
- [x] 4.2 Merge `origin/egor/dev-2723-datasets-composed-from-several-sources` (or `origin/main` once PR #857 is merged) and run `openspec validate dev-2832-a-stage-keyed-through-a-named-relationship --strict`; on drift in the MODIFIED block of `queries/multi-stage`, stop and ask
- [x] 4.3 `poetry run ruff check slayer/ tests/`, `poetry run basedpyright` (no new errors vs the baseline), `poetry run la-arch-check`; verify all clean
- [x] 4.4 Run the local test scope (`la-affected-tests`) and verify every test of section 1 passes
