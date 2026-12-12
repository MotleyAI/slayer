"""GraphQL on the demo models: a snapshot of every named type, and the same results as POST /query."""

from __future__ import annotations

import json
import math
import re
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from graphql import print_schema

from slayer.api.server import create_app
from slayer.async_utils import run_sync
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.schema import built_schema
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql

_GOLDEN = Path(__file__).parent / "golden" / "demo_schema.graphql"
_REFERENCE = Path(__file__).parents[2] / "docs" / "reference" / "graphql.md"
_BLOCKS = re.findall(r"```graphql\n(.*?)```", _REFERENCE.read_text(), flags=re.DOTALL)


@pytest.fixture
def demo_client(doc_demo_storage: YAMLStorage) -> Iterator[TestClient]:
    with TestClient(create_app(storage=doc_demo_storage)) as client:
        yield client


async def _unused(*_args, **_kwargs):
    raise AssertionError("the snapshot runs no query")


def test_demo_schema_snapshot(doc_demo_storage: YAMLStorage) -> None:
    """Every named type of the demo schema, as ``print_schema`` writes it."""
    built = run_sync(built_schema(SlayerQueryEngine(storage=doc_demo_storage), resolve=_unused))
    printed = print_schema(built.graphql_schema) + "\n"
    if os.environ.get("SLAYER_UPDATE_GOLDEN"):
        _GOLDEN.parent.mkdir(parents=True, exist_ok=True)
        _GOLDEN.write_text(printed)
    if not _GOLDEN.exists():
        pytest.fail(f"golden schema missing at {_GOLDEN}; generate it with SLAYER_UPDATE_GOLDEN=1")
    assert printed == _GOLDEN.read_text()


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


def test_every_offered_aggregation_runs_as_rest_runs_it(demo_client: TestClient) -> None:
    namespace = gql(demo_client, '{ __type(name: "Namespace_jaffle_shop") { fields { name } } }').json()
    for dataset in [f["name"] for f in namespace["data"]["__type"]["fields"]]:
        query = '{ __type(name: "jaffle_shop_%s_AggregateFunctions") { fields { name type { ofType { name } } } } }' % dataset
        container = gql(demo_client, query).json()["data"]["__type"]
        pairs: list[tuple[str, str]] = []
        for fn in container["fields"]:
            if fn["name"] == "count":
                continue
            fields = gql(demo_client, '{ __type(name: "%s") { fields { name } } }' % fn["type"]["ofType"]["name"]).json()
            pairs += [(fn["name"], f["name"]) for f in fields["data"]["__type"]["fields"]]
        if not pairs:
            continue
        selection = " ".join(f"{fn} {{ {field} }}" for fn, field in pairs)
        graphql = gql(demo_client, f"{{ jaffle_shop {{ {dataset} {{ aggregate {{ {selection} }} }} }} }}")
        assert "errors" not in graphql.json(), graphql.text
        got = graphql.json()["data"]["jaffle_shop"][dataset][0]["aggregate"]
        rest = demo_client.post("/query", json={
            "population": dataset,
            "metrics": [
                {"formula": f"{fn}({dataset}.{field})", "alias": f"m{i}"} for i, (fn, field) in enumerate(pairs)
            ],
        })
        assert rest.status_code == 200, rest.text
        row = rest.json()["data"][0]
        for i, (fn, field) in enumerate(pairs):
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
