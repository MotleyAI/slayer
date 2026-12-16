"""GraphQL on the demo models: the same results as POST /query."""

from __future__ import annotations

import json
import math
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql

_REFERENCE = Path(__file__).parents[2] / "docs" / "reference" / "graphql.md"
_BLOCKS = re.findall(r"```graphql\n(.*?)```", _REFERENCE.read_text(), flags=re.DOTALL)


@pytest.fixture
def demo_client(doc_demo_storage: YAMLStorage) -> Iterator[TestClient]:
    with TestClient(create_app(storage=doc_demo_storage)) as client:
        yield client


def _flat(value: Any) -> list[Any]:
    """The leaf values of a response object, in selection order."""
    if isinstance(value, dict):
        return [leaf for inner in value.values() for leaf in _flat(inner)]
    return [value]


def test_the_reference_example_equals_its_post_query_body(demo_client: TestClient) -> None:
    """The first ``graphql`` block of the Queries section and the ``json`` body after it give the same rows."""
    queries = _REFERENCE.read_text().split("## Queries", 1)[1]
    document = re.search(r"```graphql\n(.*?)```", queries, flags=re.DOTALL)
    body = re.search(r"```json\n(.*?)```", queries, flags=re.DOTALL)
    assert document is not None
    assert body is not None
    graphql = gql(demo_client, document.group(1))
    assert graphql.status_code == 200, graphql.text
    assert "errors" not in graphql.json(), graphql.text
    rest = demo_client.post("/query", json=json.loads(body.group(1)))
    assert rest.status_code == 200, rest.text
    rows = graphql.json()["data"]["jaffle_shop"]["orders"]
    assert rows
    expected = [list(r.values()) for r in rest.json()["data"]]
    assert len(rows) == len(expected)
    for got, want in zip(rows, expected, strict=True):
        assert all(_same(a, b) for a, b in zip(_flat(got), want, strict=True)), (got, want)


def _key(value: Any) -> Any:
    try:
        return (0, float(value), "")
    except (TypeError, ValueError):
        return (1, 0.0, str(value))


def _same_lists(a: Any, b: Any) -> bool:
    """collect: the same values, in any order."""
    if not (isinstance(a, list) and isinstance(b, list)) or len(a) != len(b):
        return False
    return all(_same(x, y) for x, y in zip(sorted(a, key=_key), sorted(b, key=_key)))


def _same(a: Any, b: Any) -> bool:
    if isinstance(a, list) or isinstance(b, list):
        return _same_lists(a, b)
    return _same_scalars(a, b)


def _same_scalars(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is b
    try:
        return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-9)
    except (TypeError, ValueError):
        return str(a) == str(b)


_TYPES = ("{ __schema { types { name enumValues { name } fields { name type { ofType { name } } "
          "args { name type { kind ofType { name } } } } } } }")


def _required_arguments(fn: dict[str, Any], *, enums: dict[str, list[str]]) -> dict[str, Any]:
    """A value for each non-null argument of a function field: ``0.5`` for a number, the first value of an enum."""
    return {a["name"]: 0.5 if a["type"]["ofType"]["name"] == "Float" else enums[a["type"]["ofType"]["name"]][0]
            for a in fn["args"] if a["type"]["kind"] == "NON_NULL"}


def _sampled_pairs(client: TestClient) -> dict[str, list[tuple[str, str, dict[str, Any]]]]:
    """Every function the demo offers, once: on the first field of the dataset with the fewest rows that offers it,
    with a value for each argument it requires."""
    listed = gql(client, _TYPES).json()["data"]["__schema"]["types"]
    types = {t["name"]: t["fields"] or [] for t in listed}
    enums = {t["name"]: [v["name"] for v in t["enumValues"]] for t in listed if t["enumValues"]}
    datasets = [f["name"] for f in types["Namespace_jaffle_shop"]]
    counts = gql(client, "{ jaffle_shop { %s } }" % " ".join(f"{d} {{ aggregate {{ count }} }}" for d in datasets))
    rows = {d: r[0]["aggregate"]["count"] for d, r in counts.json()["data"]["jaffle_shop"].items()}
    pairs: dict[str, list[tuple[str, str, dict[str, Any]]]] = {}
    covered: set[str] = set()
    for dataset in sorted(datasets, key=lambda d: (rows[d], d)):
        for fn in types[f"jaffle_shop_{dataset}_AggregateFunctions"]:
            if fn["name"] != "count" and fn["name"] not in covered:
                covered.add(fn["name"])
                pairs.setdefault(dataset, []).append((fn["name"], types[fn["type"]["ofType"]["name"]][0]["name"],
                                                      _required_arguments(fn, enums=enums)))
    return pairs


def test_every_offered_aggregation_runs_as_rest_runs_it(demo_client: TestClient) -> None:
    for dataset, pairs in _sampled_pairs(demo_client).items():
        selection = " ".join(
            f"{fn}{'(' + ', '.join(f'{k}: {v}' for k, v in given.items()) + ')' if given else ''} {{ {field} }}"
            for fn, field, given in pairs)
        graphql = gql(demo_client, f"{{ jaffle_shop {{ {dataset} {{ aggregate {{ {selection} }} }} }} }}")
        assert "errors" not in graphql.json(), graphql.text
        got = graphql.json()["data"]["jaffle_shop"][dataset][0]["aggregate"]
        rest = demo_client.post("/query", json={
            "population": dataset,
            "metrics": [
                {"formula": f"{fn}({dataset}.{field}" + "".join(
                    f", {k}={v if isinstance(v, float) else f'{dataset}.{v}'}" for k, v in given.items()) + ")",
                 "alias": f"m{i}"} for i, (fn, field, given) in enumerate(pairs)
            ],
        })
        assert rest.status_code == 200, rest.text
        row = rest.json()["data"][0]
        for i, (fn, field, _given) in enumerate(pairs):
            want = next(v for k, v in row.items() if k.split(".")[-1] == f"m{i}")
            if fn in ("first", "last"):  # the demo's default time dimension is a date, so many rows tie
                continue
            assert _same(got[fn][field], want), (dataset, fn, field, got[fn][field], want)


@pytest.mark.parametrize("document", _BLOCKS, ids=[f"block{i}" for i in range(len(_BLOCKS))])
def test_every_graphql_block_in_the_reference_returns_rows_on_the_demo(demo_client: TestClient, document: str) -> None:
    response = gql(demo_client, document)
    assert response.status_code == 200, response.text
    assert "errors" not in response.json(), response.text
    data = response.json()["data"]
    lists = [rows for name, namespace in data.items() if not name.startswith("_")
             for rows in namespace.values() if isinstance(rows, list)]
    assert data
    assert all(lists), data
