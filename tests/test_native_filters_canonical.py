"""Native SLayer spells a query's and a refinement's row filters ``filters``; fresh ``filter`` converts with one
deprecation per document, both spellings in one object are refused, and the Python ``filter`` delegates.

The singular ``filter`` below is deliberate: keep this file out of the vocabulary respelling pass.

Spec: compatibility/ossie-vocabulary › The singular filter converts with a deprecation; Queries are written in Ossie's
vocabulary; A query filter is a string or a list.
"""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import SlayerDataset
from slayer.core.query import QueryRefinement, SlayerQuery
from slayer.core.vocabulary import SpellingConflictError
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import deprecated_in, deprecations, errors_in, payload_of, recorded
from tests._ossie_vocabulary_fixtures import (
    BACKENDS, fresh, normal, shop_customers, shop_orders, shop_store, vocab_engine,
)

QUERY: dict[str, Any] = {"population": "orders", "dimensions": ["orders.status"], "metrics": ["count(orders.*)"]}
PAID = ["orders.status = 'paid'"]


def _assert_one_conversion(caught: list[Any], obj: Any) -> None:
    """One ``FutureWarning`` and one payload, each naming ``filter``, ``filters`` and SLayer 3.0."""
    [w] = deprecations(caught)
    [payload] = list(obj.deprecated_inputs)
    for p in (payload_of(w), payload):
        assert p.old == "filter", p
        assert p.new == "filters", p
        assert p.removal == "3.0"
    assert "SLayer 3.0" in str(w.message)


# --------------------------------------------------------------------------- #
# The canonical spelling
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("value", [PAID, "orders.status = 'paid'"], ids=["list", "string"])
def test_filters_is_canonical(value: Any) -> None:
    with recorded() as caught:
        query = SlayerQuery.model_validate({**QUERY, "filters": value})
        refinement = QueryRefinement.model_validate({"filters": value})
    assert deprecations(caught) == []
    assert query.deprecated_inputs == ()
    assert refinement.deprecated_inputs == ()
    assert query.filters == refinement.filters == value
    assert query.filter_conditions == refinement.filter_conditions == PAID


def test_a_query_dumps_filters() -> None:
    """A query is dumped with ``filters`` and no ``filter``, in every stage."""
    stages = [{"name": "s", **QUERY, "filters": PAID}, {"population": "s", "metrics": ["count(s.*)"],
                                                         "filters": "s.status <> 'x'"}]
    for stage in stages:
        dumped = SlayerQuery.model_validate(stage).model_dump(mode="json", exclude_none=True)
        assert "filter" not in dumped
        assert dumped["filters"] == stage["filters"]


@pytest.mark.parametrize("empty", [None, []], ids=["null", "empty"])
def test_an_empty_filter_is_not_dumped(empty: Any) -> None:
    dumped = SlayerQuery.model_validate({**QUERY, "filters": empty}).model_dump(mode="json")
    assert "filters" not in dumped
    assert "filter" not in dumped


def test_a_refinement_dumps_filters() -> None:
    dumped = QueryRefinement.model_validate({"filters": PAID}).model_dump(mode="json", exclude_none=True)
    assert dumped == {"filters": PAID}


# --------------------------------------------------------------------------- #
# The singular spelling converts
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("value", [PAID, "orders.status = 'paid'"], ids=["list", "string"])
def test_a_singular_filter_converts(value: Any) -> None:
    with recorded() as caught:
        query = SlayerQuery.model_validate(fresh({**QUERY, "filter": value}))
    _assert_one_conversion(caught, query)
    assert query.filters == value
    assert "filter" not in query.model_dump(mode="json")


def test_a_singular_refinement_filter_converts() -> None:
    with recorded() as caught:
        refinement = QueryRefinement.model_validate({"filter": PAID})
    _assert_one_conversion(caught, refinement)
    assert refinement.filters == PAID


@pytest.mark.parametrize("query", [
    pytest.param({**QUERY, "filters": PAID, "filter": PAID}, id="query"),
    pytest.param([{"name": "s", **QUERY, "filters": PAID, "filter": PAID}, {"population": "s", "metrics": ["count(*)"]}],
                 id="stage"),
])
def test_both_spellings_are_refused(query: Any) -> None:
    """Both spellings are refused, naming ``filters`` and ``filter``."""
    conflicting = fresh(query[0] if isinstance(query, list) else query)
    with recorded(), pytest.raises(Exception) as raised:  # noqa: PT011 — the conflict may arrive wrapped
        SlayerQuery.model_validate(conflicting)
    [conflict] = [e for e in errors_in(raised.value) if isinstance(e, SpellingConflictError)]
    assert "`filters`" in str(conflict)
    assert "`filter`" in str(conflict)


def test_both_spellings_in_a_refinement_are_refused() -> None:
    with recorded(), pytest.raises(Exception) as raised:  # noqa: PT011
        QueryRefinement.model_validate({"filters": PAID, "filter": PAID})
    assert [e for e in errors_in(raised.value) if isinstance(e, SpellingConflictError)]


# --------------------------------------------------------------------------- #
# Execution: one deprecation per document
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_singular_filter_runs_as_filters(backend: str) -> None:
    """A singular filter converts: the same rows, one FutureWarning and one ``deprecated_input`` warning."""
    async with vocab_engine(backend) as engine:
        with recorded() as caught:
            old = await engine.execute(fresh({**QUERY, "filter": PAID}))
        with recorded() as clean:
            new = await engine.execute(fresh({**QUERY, "filters": PAID}))
    assert normal(old) == normal(new)
    [w] = deprecations(caught)
    assert (payload_of(w).old, payload_of(w).new) == ("filter", "filters")
    assert [(e.old, e.new) for e in deprecated_in(old.warnings)] == [("filter", "filters")]
    assert deprecations(clean) == []
    assert deprecated_in(new.warnings) == []


@pytest.mark.parametrize("backend", BACKENDS)
async def test_every_stage_counts_once(backend: str) -> None:
    """Every stage counts once: two stages and a refinement spelling ``filter`` warn once."""
    stages = [{"name": "paid", "population": "orders", "dimensions": ["orders.status"],
               "metrics": [{"metric": "count(orders.*)", "alias": "n"}], "filter": PAID},
              {"population": "paid", "metrics": [{"metric": "sum(paid.n)", "alias": "total"}],
               "filter": ["paid.n > 0"]}]
    async with vocab_engine(backend) as engine:
        await engine.create_dataset_from_query(query=[_respelled(s) for s in stages], name="paid_total")
        with recorded() as caught:
            inline = await engine.execute(fresh(stages))
        with recorded() as caught_by_name:
            by_name = await engine.execute("paid_total", refine={"filter": ["paid.n > 1"]})
    assert len(deprecations(caught)) == 1
    assert [(e.old, e.new) for e in deprecated_in(inline.warnings)] == [("filter", "filters")]
    assert len(deprecations(caught_by_name)) == 1
    assert [(e.old, e.new) for e in deprecated_in(by_name.warnings)] == [("filter", "filters")]


def _respelled(stage: dict[str, Any]) -> dict[str, Any]:
    out = {k: v for k, v in stage.items() if k != "filter"}
    return {**out, "filters": stage["filter"]}


async def test_rest_and_mcp_convert_a_singular_filter(tmp_path: Path) -> None:
    storage = await shop_store(backend="yaml", base=str(tmp_path))
    for doc in (shop_customers(), shop_orders()):
        await storage.save_dataset(SlayerDataset.model_validate(doc))
    with TestClient(create_app(storage=storage)) as rest, recorded():
        old = rest.post("/query", json=fresh({**QUERY, "filter": PAID}))
        new = rest.post("/query", json=fresh({**QUERY, "filters": PAID}))
        both = rest.post("/query", json=fresh({**QUERY, "filters": PAID, "filter": PAID}))
    assert old.status_code == new.status_code == 200, old.text
    assert old.json()["data"] == new.json()["data"]
    assert [(w["old"], w["new"]) for w in deprecated_in(old.json()["warnings"])] == [("filter", "filters")]
    assert deprecated_in(new.json()["warnings"]) == []
    assert 400 <= both.status_code < 500
    assert "filters" in both.text
    assert "filter" in both.text
    with recorded():
        text = await mcp_text(storage, "query", query=fresh({**QUERY, "filter": PAID}), format="json")
    assert "filters" in text
    assert "3.0" in text


# --------------------------------------------------------------------------- #
# The Python keyword and attribute
# --------------------------------------------------------------------------- #
def test_the_python_attribute_delegates() -> None:
    """The Python attribute delegates: ``filter`` reads and writes ``filters``, each use warning once."""
    with pytest.warns(FutureWarning, match="filters") as built:
        query = SlayerQuery(population="orders", metrics=["count(*)"], filter="a > 1")  # pyright: ignore[reportCallIssue, reportArgumentType] — the deprecated keyword, deliberately
    assert [w for w in built if issubclass(w.category, FutureWarning)]
    assert query.filters == "a > 1"
    with pytest.warns(FutureWarning, match="SLayer 3.0") as read:
        assert query.filter == "a > 1"  # pyright: ignore[reportDeprecated] — the deprecated attribute, deliberately
    assert len([w for w in read if issubclass(w.category, FutureWarning)]) == 1
    with pytest.warns(FutureWarning, match="filters") as written:
        query.filter = ["b < 2"]  # pyright: ignore[reportDeprecated] — the deprecated attribute, deliberately
    assert len([w for w in written if issubclass(w.category, FutureWarning)]) == 1
    assert query.filters == ["b < 2"]
    dumped = query.model_dump(mode="json")
    assert dumped["filters"] == ["b < 2"]
    assert "filter" not in dumped


def test_the_refinement_attribute_delegates() -> None:
    refinement = QueryRefinement(filters=["a > 1"])
    with pytest.warns(FutureWarning, match="filters"):
        assert refinement.filter == ["a > 1"]  # pyright: ignore[reportDeprecated] — the deprecated attribute, deliberately
    with pytest.warns(FutureWarning, match="filters"):
        refinement.filter = "b < 2"  # pyright: ignore[reportDeprecated] — the deprecated attribute, deliberately
    assert refinement.filters == "b < 2"


def test_filters_reads_without_a_warning() -> None:
    query = SlayerQuery.model_validate({"population": "orders", "metrics": ["count(*)"], "filters": ["a > 1"]})
    with warnings.catch_warnings():
        warnings.simplefilter("error", FutureWarning)
        assert query.filters == ["a > 1"]
        query.filters = "b < 2"
        assert query.filter_conditions == ["b < 2"]
