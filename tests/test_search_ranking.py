"""Search ranks memories and entities in one list per retriever, keeps the per-kind interleave selectable, and drops
English stop words.

Spec: search/ranking › Each retriever ranks all kinds in one list; › The fusion method is selectable; › The result cap
never reorders hits; › The full-text channel ignores stop words.
"""

from __future__ import annotations

import asyncio
import importlib.util
import inspect
import json
import shutil
from pathlib import Path
from types import ModuleType

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.ossie_content import AIContextObject
from slayer.mcp.server import create_mcp_server
from slayer.search.index import build_in_memory_corpus, search_index
from slayer.search.retrievers.tantivy import TantivyRetriever
from slayer.search.service import SearchHit, SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import mcp_text as mcp_call

RUNNER = Path(__file__).resolve().parents[1] / "examples" / "comparisons" / "slayer" / "run_slayer.py"
CITY_QUESTION = "which city does a customer live in"
METHODS = ("unified", "per_kind")


def _runner() -> ModuleType:
    spec = importlib.util.spec_from_file_location("comparison_run_slayer", RUNNER)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def comparison_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The comparison suite's database and datasets, built once per module."""
    runner = _runner()
    root = tmp_path_factory.mktemp("comparison")
    runner.seed(root / runner.DB_FILE)

    async def fill() -> None:
        engine = await runner.fill_store(YAMLStorage(base_dir=str(root / "store")), root / runner.DB_FILE, "datasets")
        await engine.aclose()
        engine.close()

    asyncio.run(fill())
    return root


@pytest.fixture
def comparison(comparison_template: Path, tmp_path: Path) -> YAMLStorage:
    shutil.copytree(comparison_template / "store", tmp_path / "store")
    return YAMLStorage(base_dir=str(tmp_path / "store"))


def _ids(hits: list[SearchHit] | list[dict]) -> list[str]:
    return [h.id if isinstance(h, SearchHit) else h["id"] for h in hits]


# --------------------------------------------------------------------------- #
# One ranking per retriever
# --------------------------------------------------------------------------- #
class TestOneRanking:
    async def test_the_field_a_question_names_comes_first(self, comparison: YAMLStorage) -> None:
        hits = json.loads(await mcp_call(comparison, "search", question=CITY_QUESTION, max_results=3))["results"]
        ids = _ids(hits)
        assert ids[0] == "probe.customers.city", ids
        assert "probe.time_spine" not in ids
        assert not [h for h in hits if h["kind"] == "help" or h["id"].startswith(("help:", "help."))]

    async def test_a_weakly_matching_memory_does_not_outrank_the_field(self, comparison: YAMLStorage) -> None:
        await comparison.save_memory(id="kb.audit", learning="Every customer record is reviewed quarterly by audit.",
                                     entities=[])
        hits = json.loads(await mcp_call(comparison, "search", question=CITY_QUESTION, max_results=3))["results"]
        assert _ids(hits)[0] == "probe.customers.city", _ids(hits)

    async def test_a_field_and_the_note_about_it_are_found_together(self, comparison: YAMLStorage) -> None:
        saved = json.loads(await mcp_call(comparison, "save_memory",
                                          learning="tier is the loyalty tier, from gold (best) to bronze",
                                          linked_entities=["customers.tier"]))
        hits = json.loads(await mcp_call(comparison, "search", question="loyalty tier", max_results=3))["results"]
        assert "probe.customers.tier" in _ids(hits)
        assert saved["memory_id"] in _ids(hits)

    @pytest.mark.parametrize("method", METHODS)
    async def test_equal_scores_order_the_same_way_every_time(self, tmp_path: Path, method: str) -> None:
        storage = await _fusion_store(tmp_path)
        await storage.save_memory(id="kb.zebra", learning="zebra crossing note", entities=[])

        async def order() -> list[tuple[str, float]]:
            response = await SearchService(storage=YAMLStorage(base_dir=storage.base_dir), fusion=method).search(
                entities=["shop.customers.email"], question="zebra")
            return [(h.id, h.score) for h in response.results]

        first = await order()
        scores = dict(first)
        assert scores["kb.zebra"] == scores["shop.customers.email"]
        for _ in range(4):
            assert await order() == first


# --------------------------------------------------------------------------- #
# The fusion method
# --------------------------------------------------------------------------- #
async def _fusion_store(base: Path) -> YAMLStorage:
    """Three fields that match ``shipping`` strongly, and a long note that mentions it once."""
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop", description="Placed orders.", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="shipping_cost", datatype=DataType.FLOAT, description="Shipping cost of the shipping."),
            DatasetField(name="shipping_date", datatype=DataType.DATE, description="Shipping date of the shipping."),
            DatasetField(name="shipping_mode", datatype=DataType.STRING, description="Shipping mode of the shipping."),
        ],
    ))
    await storage.save_dataset(SlayerDataset(
        name="customers", source="customers", data_source="shop", description="Customer master data.",
        primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="email", datatype=DataType.STRING)],
    ))
    await storage.save_memory(id="kb.long", entities=[], learning=(
        "Quarterly reviews cover revenue targets, regional staffing, vendor contracts, warehouse leases, holiday "
        "calendars, marketing budgets, onboarding plans, audit findings, tooling upgrades, hiring pipelines, "
        "office moves, travel policy, training schedules and, once, shipping."))
    return storage


async def _fused(storage: YAMLStorage, method: str, *, max_results: int = 10) -> list[str]:
    response = await SearchService(storage=storage, fusion=method).search(question="shipping", max_results=max_results)
    return _ids(response.results)


class TestFusionMethod:
    async def test_the_per_kind_method_interleaves(self, tmp_path: Path) -> None:
        ids = await _fused(await _fusion_store(tmp_path), "per_kind")
        assert "kb.long" in ids[:2], ids

    async def test_the_unified_method_ranks_it_by_score(self, tmp_path: Path) -> None:
        ids = await _fused(await _fusion_store(tmp_path), "unified")
        assert "kb.long" in ids, ids
        assert ids.index("kb.long") >= 3, ids

    async def test_unified_is_the_default(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        storage = await _fusion_store(tmp_path)
        monkeypatch.delenv("SLAYER_SEARCH_FUSION", raising=False)
        default = _ids((await SearchService(storage=storage).search(question="shipping")).results)
        monkeypatch.setenv("SLAYER_SEARCH_FUSION", "")
        empty = _ids((await SearchService(storage=storage).search(question="shipping")).results)
        assert default == empty == await _fused(storage, "unified")

    async def test_the_variable_selects_the_method(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        storage = await _fusion_store(tmp_path)
        monkeypatch.setenv("SLAYER_SEARCH_FUSION", "per_kind")
        assert _ids((await SearchService(storage=storage).search(question="shipping")).results) == await _fused(
            storage, "per_kind")

    async def test_both_methods_in_one_process(self, tmp_path: Path) -> None:
        storage = await _fusion_store(tmp_path)
        unified, per_kind = SearchService(storage=storage, fusion="unified"), SearchService(storage=storage,
                                                                                              fusion="per_kind")
        per_kind_ids = _ids((await per_kind.search(question="shipping")).results)
        unified_ids = _ids((await unified.search(question="shipping")).results)
        assert "kb.long" in per_kind_ids[:2]
        assert unified_ids.index("kb.long") >= 3

    def test_an_unknown_value_is_refused(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("SLAYER_SEARCH_FUSION", "best")
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.raises(ValueError, match=r"SLAYER_SEARCH_FUSION.*best|best.*SLAYER_SEARCH_FUSION"):
            SearchService(storage=storage)

    def test_an_unknown_explicit_method_is_refused(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.raises(ValueError, match="best"):
            SearchService(storage=storage, fusion="best")

    async def test_the_method_is_not_a_search_parameter(self, tmp_path: Path) -> None:
        assert "fusion" not in inspect.signature(SearchService.search).parameters
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)))
        try:
            tools = {t.name: t for t in await server.list_tools()}
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert "fusion" not in tools["search"].input_schema["properties"]


@pytest.mark.parametrize("method", METHODS)
async def test_entity_overlap_scores_memories_only(tmp_path: Path, method: str) -> None:
    storage = await _fusion_store(tmp_path)
    await storage.save_memory(id="kb.mode", learning="Mode codes.", entities=["shop.orders.shipping_mode"])
    await storage.save_memory(id="kb.email", learning="Emails.", entities=["shop.customers.email"])
    response = await SearchService(storage=storage, fusion=method).search(entities=["shop.orders.shipping_mode"])
    assert sorted(_ids(response.results)) == ["kb.mode", "shop.orders.shipping_mode"]


# --------------------------------------------------------------------------- #
# The cap
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("method", METHODS)
async def test_a_smaller_cap_is_a_prefix(tmp_path: Path, method: str) -> None:
    storage = await _fusion_store(tmp_path)
    await storage.save_memory(id="kb.ship", learning="Shipping mode codes: ground, air.",
                              entities=["shop.orders.shipping_mode"])
    for question in ("shipping", "shipping customers email"):
        three = await _fused_question(storage, method, question, 3)
        ten = await _fused_question(storage, method, question, 10)
        assert len(ten) > 3, ten
        assert three == ten[:3], (question, three, ten)


async def _fused_question(storage: YAMLStorage, method: str, question: str, max_results: int) -> list[str]:
    response = await SearchService(storage=storage, fusion=method).search(
        question=question, entities=["shop.orders.shipping_mode"], max_results=max_results)
    return _ids(response.results)


# --------------------------------------------------------------------------- #
# Stop words
# --------------------------------------------------------------------------- #
async def _stop_word_store(base: Path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="ledger", source="ledger", data_source="shop", description="a journal in order", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
    ))
    await storage.save_dataset(SlayerDataset(
        name="people", source="people", data_source="shop", description="Registered people.", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="dob", datatype=DataType.DATE, ai_context=AIContextObject(synonyms=["date of birth"])),
            DatasetField(name="notes", datatype=DataType.STRING, description="Free notes; may mention a birth."),
            DatasetField(name="shipping_note", datatype=DataType.STRING, description="Notes about shipping."),
            DatasetField(name="switch", datatype=DataType.STRING, sampled_values=["on", "off"]),
        ],
    ))
    await storage.save_memory(id="kb.filler", learning="It is the end of the line, as it was.", entities=[])
    return storage


def _lexical(storage: YAMLStorage) -> SearchService:
    return SearchService(storage=storage, retrievers=[TantivyRetriever()])


class TestStopWords:
    async def test_a_stop_word_does_not_match(self, tmp_path: Path) -> None:
        storage = await _stop_word_store(tmp_path)
        response = await _lexical(storage).search(question=CITY_QUESTION, max_results=50)
        assert "shop.ledger" not in _ids(response.results)

    async def test_a_question_of_stop_words(self, tmp_path: Path) -> None:
        response = await SearchService(storage=await _stop_word_store(tmp_path)).search(question="what is it of the")
        assert response.results == []

    async def test_stemming_still_applies(self, tmp_path: Path) -> None:
        response = await _lexical(await _stop_word_store(tmp_path)).search(question="shipped", max_results=50)
        assert "shop.people.shipping_note" in _ids(response.results)

    async def test_a_synonym_holding_a_stop_word(self, tmp_path: Path) -> None:
        response = await _lexical(await _stop_word_store(tmp_path)).search(question="birth", max_results=50)
        ids = _ids(response.results)
        assert ids[0] == "shop.people.dob", ids
        assert "shop.people.notes" in ids

    async def test_a_sampled_value_that_is_a_stop_word(self, tmp_path: Path) -> None:
        response = await SearchService(storage=await _stop_word_store(tmp_path)).search(question="off")
        assert isinstance(response.results, list)

    async def test_a_canonical_id_is_still_found(self, tmp_path: Path) -> None:
        storage = await _stop_word_store(tmp_path)
        datasets, _ = await storage.load_datasets(data_source="shop")
        corpus = build_in_memory_corpus(memories=[], datasets=datasets, datasources=["shop"])
        hits = search_index(index=corpus.index, question='"shop.people.dob"', fields=["canonical"])
        assert "shop.people.dob" in [h.id for h in hits]
