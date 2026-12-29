"""The one selection walker: the operation that runs, directives applied, fragments expanded once, and the field
counts that refuse an operation before graphql-core validates it, on graphql-core 3.2 and 3.3 alike."""

from __future__ import annotations

import threading
from typing import Any

import pytest
from graphql import parse
from graphql.validation.rules import overlapping_fields_can_be_merged
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql import route, selection
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql, serving


def _refused(response: Any, *, says: str | None = None) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]
    if says is not None:
        assert says in body["errors"][0]["message"]


def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    """Records every engine call, so a test can assert none ran."""
    calls: list[object] = []

    async def record(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


def _doubling_chain(levels: int) -> str:
    """A document whose fragments each select the one before twice, nested: 2**levels fields when expanded."""
    fragments = ["fragment F0 on shop_orders { status }"]
    fragments += [f"fragment F{k} on shop_orders {{ a: customers {{ ...F{k - 1} }} b: customers {{ ...F{k - 1} }} }}"
                  for k in range(1, levels + 1)]
    return f"{{ shop {{ orders {{ ...F{levels} }} }} }} " + " ".join(fragments)


def test_a_doubling_fragment_chain_is_refused_quickly_while_health_answers(
    client: TestClient, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refused by the field walker before graphql-core validates it, after a walk whose work is bounded by the field
    limit rather than by the 2**30 fields the chain expands to; ``/health`` answers while the walk is held."""
    assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    document = _doubling_chain(30)
    work = [0]
    charge = selection.Fragments.charge

    def counted(self: selection.Fragments, cost: int) -> None:
        work[0] += cost
        charge(self, cost)

    validated: list[object] = []

    def validate(*args: Any, **kwargs: Any) -> Any:
        validated.append(args)
        raise AssertionError("the document reached graphql-core validation")

    walking, release = threading.Event(), threading.Event()
    refusal = route.field_count_refusal

    def held(*args: Any, **kwargs: Any) -> str | None:
        walking.set()
        assert release.wait(timeout=60), "the walk was never released"
        return refusal(*args, **kwargs)

    engine_calls = no_engine(monkeypatch)
    monkeypatch.setattr(selection.Fragments, "charge", counted)
    monkeypatch.setattr(route, "validate", validate)
    monkeypatch.setattr(route, "field_count_refusal", held)
    answer: dict[str, Any] = {}
    worker = threading.Thread(target=lambda: answer.update(response=gql(client, document)))
    worker.start()
    try:
        assert walking.wait(timeout=60), "the request never reached the field walker"
        assert client.get("/health").status_code == 200
    finally:
        release.set()
        worker.join(timeout=60)
    assert not worker.is_alive()
    _refused(answer["response"], says="more than 1000 fields")
    assert validated == []
    assert engine_calls == []
    assert 0 < work[0] <= 4 * 1000  # a few times the field limit, never the 2**30 fields of the expansion


def test_an_operation_that_does_not_run_does_not_count(client: TestClient) -> None:
    other = " ".join(f"o{i}: orders {{ id }}" for i in range(11))
    response = client.post("/graphql", json={
        "query": f"query A {{ shop {{ orders(orderBy: [{{id: ASC}}], limit: 2) {{ id }} }} }} "
                 f"query B {{ shop {{ {other} }} }}",
        "operationName": "A"})
    assert response.status_code == 200, response.text
    assert response.json() == {"data": {"shop": {"orders": [{"id": 1}, {"id": 2}]}}}


def test_skipped_root_fields_are_not_counted(client: TestClient) -> None:
    roots = " ".join(f"o{i}: orders {{ aggregate {{ count }} }}" for i in range(10))
    query = "query($s: Boolean!) { shop { " + roots + " o10: orders @skip(if: $s) { aggregate { count } } } }"
    response = gql(client, query, {"s": True})
    assert response.status_code == 200, response.text
    assert "errors" not in response.json()
    _refused(gql(client, query, {"s": False}), says="11 dataset fields")


def test_skipped_aliases_are_not_counted(client: TestClient) -> None:
    aliases = " ".join(f"a{i}: id" for i in range(50))
    query = "query($i: Boolean!) { shop { orders(limit: 1) { " + aliases + " a50: id @include(if: $i) } } }"
    response = gql(client, query, {"i": False})
    assert response.status_code == 200, response.text
    assert "errors" not in response.json()
    _refused(gql(client, query, {"i": True}), says="51 aliases")


def test_a_limit_under_skip_is_not_counted(client: TestClient, no_engine: list[object]) -> None:
    query = "query($s: Boolean!) { shop { orders(limit: 100001) @skip(if: $s) { id } } }"
    response = gql(client, query, {"s": True})
    assert response.status_code == 200, response.text
    assert response.json() == {"data": {"shop": {}}}
    _refused(gql(client, query, {"s": False}), says="100000")
    assert no_engine == []


def test_fragments_count_expanded(client: TestClient, no_engine: list[object]) -> None:
    fragment = "fragment F on shop_orders { " + "status " * 300 + "}"
    roots = " ".join(f"r{i}: orders {{ ...F }}" for i in range(4))
    _refused(gql(client, f"{{ shop {{ {roots} }} }} {fragment}"), says="more than 1000 fields")
    assert no_engine == []


def test_fields_graphql_validation_cannot_finish(client: TestClient, no_engine: list[object]) -> None:
    response = gql(client, "{ shop { orders { " + "status " * 900 + "} } }")
    _refused(response, says="too many fields to validate")
    assert len(response.json()["errors"]) == 1
    assert no_engine == []


def test_repeated_fields_under_the_validation_threshold(client: TestClient) -> None:
    response = gql(client, "{ shop { orders { " + "status " * 700 + "} } }")
    assert response.status_code == 200, response.text
    assert sorted(o["status"] for o in response.json()["data"]["shop"]["orders"]) == ["open", "paid", "refund"]


@pytest.mark.parametrize("document", [
    "query Safe { __typename } query Other { " + "__typename " * 1000 + "}",
    "query Safe { __typename } fragment F on Query { " + "__typename " * 1000 + "}",
    "query Safe { " + "__typename @skip(if: true) " * 900 + "__typename }",
    "query Safe { ...F } fragment F on Query { " + "__typename " * 1000 + "} fragment F on Query { __typename }",
], ids=["another-operation", "an-unspread-fragment", "skipped-selections", "a-shadowed-fragment"])
def test_repeated_fields_anywhere_in_the_document_are_refused(client: TestClient, document: str) -> None:
    parsed = parse(document)
    with pytest.raises(selection.WalkRefused):  # before validation, whose own budget graphql-core 3.2 lacks
        selection.check_overlap(parsed)
    _refused(gql(client, document, operationName="Safe"), says="too many fields to validate")


def test_the_walker_uses_the_budget_of_graphql_core_3_3() -> None:
    budget = getattr(overlapping_fields_can_be_merged, "MAX_COMPLEXITY_BUDGET", None)
    if budget is None:
        pytest.skip("graphql-core 3.2 has no overlapping-fields budget")
    assert selection.OVERLAP_BUDGET == budget


def test_an_abort_of_graphql_core_validation_is_the_same_refusal(
    shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch,
) -> None:
    if not hasattr(overlapping_fields_can_be_merged, "MAX_COMPLEXITY_BUDGET"):
        pytest.skip("only graphql-core 3.3 aborts its validation on the budget")
    monkeypatch.setattr(selection, "OVERLAP_BUDGET", 10**9)
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_FIELDS", "2000")
    client = serving(create_app(storage=shop))
    # Repeated composite fields: graphql-core 3.3.3 no longer compares repeated simple leaves.
    response = gql(client, "{ shop { " + "orders { status } " * 900 + "} }")
    _refused(response, says="too many fields to validate")
    assert len(response.json()["errors"]) == 1


@pytest.mark.parametrize("accept", ["application/graphql-response+json", "application/json"])
def test_an_empty_selection_set_is_refused(client: TestClient, accept: str) -> None:
    response = gql(client, "{ }", accept=accept)
    body = response.json()
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]
