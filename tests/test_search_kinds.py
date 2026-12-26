"""``search`` filters by kind, searches the help topics only on request, and deprecates ``cypher_filter``.

Spec: search/kinds › search filters by kind; › Help topics are searched on request; › The no-input fallback follows the
kinds; › cypher_filter is deprecated in favour of kinds. compatibility/ossie-vocabulary › Search speaks the vocabulary
(An old kind filter converts).
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from slayer.core.markdown import markdown_sections
from slayer.help import builtin_catalog
from slayer.search import graph as search_graph
from slayer.search.service import SearchResponse, SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import KINDS, SURFACES, search_on, topic, warehouse

CATALOG = builtin_catalog()
FIELD_QUESTION = "orders amount paid status"
FIELD_CYPHER = "MATCH (n:DatasetField) RETURN n.id AS id"


async def _store(base: Path) -> YAMLStorage:
    storage = await warehouse(base)
    await storage.save_memory(id="kb.paid", learning="Orders amount paid is net of refunds; status paid only.",
                              entities=["warehouse.orders.amount_paid"])
    await storage.save_memory(id="kb.time", learning="Use date_range for look-backs.", entities=["help:time"])
    return storage


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    return await _store(tmp_path / "store")


@pytest.fixture(params=["graph", "naive"])
def graph(request, monkeypatch: pytest.MonkeyPatch) -> str:
    if request.param == "graph":
        if not search_graph.is_available():
            pytest.skip("the graph extra is not installed")
    else:
        monkeypatch.setattr(search_graph, "is_available", lambda: False)
    return request.param


async def _search(storage: YAMLStorage, **kwargs) -> SearchResponse:
    return await SearchService(storage=storage).search(**kwargs)


def _kinds(response: SearchResponse) -> set[str]:
    return {h.kind for h in response.results}


def _warned(response: SearchResponse, *needles: str) -> bool:
    return any(all(n.lower() in w.lower() for n in needles) for w in response.warnings)


# --------------------------------------------------------------------------- #
# kinds
# --------------------------------------------------------------------------- #
class TestKinds:
    async def test_only_fields_are_returned(self, storage: YAMLStorage) -> None:
        unfiltered = await _search(storage, question=FIELD_QUESTION, max_results=10)
        assert {"dataset", "memory"} <= _kinds(unfiltered)
        response = await _search(storage, question=FIELD_QUESTION, kinds=["field"], max_results=3)
        assert len(response.results) == 3
        assert _kinds(response) == {"field"}

    async def test_several_kinds(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question=FIELD_QUESTION, kinds=["dataset", "memory"], max_results=20)
        assert _kinds(response) == {"dataset", "memory"}

    async def test_the_default_leaves_help_out(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total period over period change time shift",
                                 max_results=50)
        assert "help" not in _kinds(response)
        assert not [h for h in response.results if h.id.startswith(("help:", "help."))]

    async def test_a_named_help_topic_needs_the_kind(self, storage: YAMLStorage) -> None:
        response = await _search(storage, entities=["help:time"])
        assert [h.id for h in response.results if h.kind == "memory"] == ["kb.time"]
        assert "help" not in _kinds(response)
        assert _warned(response, "help:time", "kinds"), response.warnings

    async def test_a_named_help_topic_with_the_kind(self, storage: YAMLStorage) -> None:
        response = await _search(storage, entities=["help:time"], kinds=["help", "memory"])
        assert "help:time" in [h.id for h in response.results if h.kind == "help"]
        assert "kb.time" in [h.id for h in response.results]

    async def test_a_named_entity_outside_the_kinds(self, storage: YAMLStorage) -> None:
        response = await _search(storage, entities=["warehouse.orders.amount_paid"], kinds=["memory"])
        assert "warehouse.orders.amount_paid" not in [h.id for h in response.results]
        assert _kinds(response) <= {"memory"}
        assert _warned(response, "warehouse.orders.amount_paid", "kinds"), response.warnings

    @pytest.mark.parametrize("kinds", [["table"], []], ids=["unknown", "empty"])
    async def test_an_unknown_kind_is_refused(self, storage: YAMLStorage, kinds: list[str]) -> None:
        with pytest.raises(ValueError) as caught:
            await _search(storage, question=FIELD_QUESTION, kinds=kinds)
        for kind in KINDS:
            assert kind in str(caught.value), kind

    async def test_the_filter_applies_before_the_cap(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question=FIELD_QUESTION, kinds=["memory"], max_results=1)
        assert [h.id for h in response.results] == ["kb.paid"]

    async def test_an_old_kind_name_converts(self, storage: YAMLStorage) -> None:
        expected = await _search(storage, question=FIELD_QUESTION, kinds=["field"])
        with recorded():
            converted = await _search(storage, question=FIELD_QUESTION, kinds=["column"])
        assert [h.id for h in converted.results] == [h.id for h in expected.results]
        assert _warned(converted, "column", "field", "3.0"), converted.warnings

    async def test_an_old_label_in_cypher_converts(self, storage: YAMLStorage, graph: str) -> None:
        expected = await _search(storage, question=FIELD_QUESTION, kinds=["field"])
        with recorded():
            converted = await _search(storage, question=FIELD_QUESTION, cypher_filter="MATCH (n:Column) RETURN n.id AS id")
        assert [h.id for h in converted.results] == [h.id for h in expected.results]
        assert _warned(converted, "Column", "3.0"), converted.warnings


def test_every_surface_takes_the_filter(tmp_path: Path) -> None:
    storage = asyncio.run(_store(tmp_path / "store"))
    answers = {s: search_on(s, storage, question=FIELD_QUESTION, kinds=["field"], max_results=5) for s in SURFACES}
    for surface, answer in answers.items():
        assert "error" not in answer, (surface, answer)
        assert {h["kind"] for h in answer["results"]} == {"field"}, surface
    ids = {s: [h["id"] for h in a["results"]] for s, a in answers.items()}
    assert len({tuple(v) for v in ids.values()}) == 1, ids


@pytest.mark.parametrize("surface", ["mcp", "rest", "cli", "client"])
def test_every_surface_refuses_an_unknown_kind(tmp_path: Path, surface: str) -> None:
    storage = asyncio.run(_store(tmp_path / "store"))
    answer = search_on(surface, storage, question=FIELD_QUESTION, kinds=["table"])
    assert "error" in answer, answer
    assert "semantic_model" in answer["error"]


# --------------------------------------------------------------------------- #
# Help in search
# --------------------------------------------------------------------------- #
class TestHelpSearch:
    async def test_a_help_search_finds_the_topic(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total from the start", kinds=["help"])
        assert response.results
        assert _kinds(response) == {"help"}
        assert all(h.id.startswith("help:") and CATALOG.get(h.id.removeprefix("help:")) for h in response.results)
        assert response.results[0].id in ("help:time", "help:transforms")

    async def test_a_compact_help_hit(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total from the start", kinds=["help"])
        for hit in response.results:
            assert hit.description == topic(CATALOG, hit.id.removeprefix("help:")).description
            assert hit.text == ""

    async def test_a_full_help_hit(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total from the start", kinds=["help"], compact=False)
        assert response.results
        for hit in response.results:
            found = topic(CATALOG, hit.id.removeprefix("help:"))
            anchor = hit.section.partition("#")[2] if hit.section else None
            [best] = [s for s in markdown_sections(found.body) if s.anchor == anchor]
            assert hit.text == best.text
            assert hit.description == found.description

    async def test_help_and_other_kinds_together(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total orders amount paid", kinds=["help", "field"],
                                 max_results=30)
        assert _kinds(response) == {"help", "field"}

    async def test_help_under_a_datasource_filter(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="running total orders amount paid", kinds=["help", "field"],
                                 datasource="warehouse", max_results=30)
        assert "help" not in _kinds(response)
        assert "field" in _kinds(response)
        assert _warned(response, "help", "datasource"), response.warnings

    async def test_the_description_is_searched(self, storage: YAMLStorage) -> None:
        response = await _search(storage, question="dotted paths broadcast associate anti-joins", kinds=["help"])
        assert response.results[0].id == "help:relationships"


# --------------------------------------------------------------------------- #
# No input
# --------------------------------------------------------------------------- #
class TestNoInput:
    async def test_no_input_default_kinds(self, storage: YAMLStorage) -> None:
        response = await _search(storage)
        assert {h.id for h in response.results} == {"kb.paid", "kb.time"}
        assert _warned(response, "newest memories"), response.warnings

    async def test_no_input_help_only(self, storage: YAMLStorage) -> None:
        response = await _search(storage, kinds=["help"])
        assert response.results == []
        assert _warned(response, "inspect", "entity_type", "help"), response.warnings

    async def test_no_input_without_memory_or_help(self, storage: YAMLStorage) -> None:
        response = await _search(storage, kinds=["field"])
        assert response.results == []
        assert response.warnings


# --------------------------------------------------------------------------- #
# cypher_filter is deprecated
# --------------------------------------------------------------------------- #
class TestCypherFilter:
    async def test_a_cypher_filter_still_works_and_warns(self, storage: YAMLStorage, graph: str) -> None:
        with recorded():
            response = await _search(storage, question=FIELD_QUESTION, cypher_filter=FIELD_CYPHER, max_results=20)
        assert response.results
        assert _kinds(response) == {"field"}
        assert _warned(response, "cypher_filter", "deprecated", "kinds"), response.warnings

    async def test_the_field_label_selects_fields(self, storage: YAMLStorage, graph: str) -> None:
        with recorded():
            response = await _search(storage, question=FIELD_QUESTION, max_results=20,
                                     cypher_filter="MATCH (n:Field) RETURN n.id AS id")
        assert response.results
        assert _kinds(response) == {"field"}

    async def test_both_filters_intersect(self, storage: YAMLStorage, graph: str) -> None:
        with recorded():
            response = await _search(storage, question=FIELD_QUESTION, cypher_filter=FIELD_CYPHER,
                                     kinds=["field", "memory"], max_results=20)
        assert response.results
        assert _kinds(response) == {"field"}

    async def test_help_under_a_cypher_filter(self, storage: YAMLStorage, graph: str) -> None:
        with recorded():
            response = await _search(storage, question="running total from the start", kinds=["help"],
                                     cypher_filter="MATCH (n:Memory) RETURN n.id AS id")
        assert response.results == []
        assert _warned(response, "cypher", "help"), response.warnings

    async def test_a_named_help_topic_under_a_cypher_filter(self, storage: YAMLStorage, graph: str) -> None:
        with recorded():
            response = await _search(storage, entities=["help:time"], kinds=["help", "memory"],
                                     cypher_filter="MATCH (n:Memory) RETURN n.id AS id")
        assert "help" not in _kinds(response)
        assert _warned(response, "cypher", "help"), response.warnings

    @pytest.mark.parametrize("surface", ["mcp", "rest", "client"])
    def test_every_surface_reports_the_deprecation(self, tmp_path: Path, surface: str) -> None:
        storage = asyncio.run(_store(tmp_path / "store"))
        with recorded():
            answer = search_on(surface, storage, question=FIELD_QUESTION, cypher_filter=FIELD_CYPHER)
        assert "error" not in answer, answer
        warned = [w for w in answer["warnings"] if "cypher_filter" in w and "deprecated" in w and "kinds" in w]
        assert warned, answer["warnings"]

    def test_the_cli_reports_the_deprecation_once(self, tmp_path: Path) -> None:
        storage = asyncio.run(_store(tmp_path / "store"))
        result = run_cli_in_process(["search", "revenue", "--cypher-filter", "MATCH (n:Dataset) RETURN n.id AS id",
                                     "--storage", storage.base_dir])
        assert result.returncode == 0, result.stderr
        lines = [line for line in result.stderr.splitlines() if line.startswith("Deprecated: ")]
        assert len(lines) == 1, result.stderr
        assert "--kind" in lines[0]
        assert "deprecated" not in result.stdout.lower()
