"""Help topic embeddings live in the per-user cache directory, never in the store.

Spec: search/kinds › Help embeddings are cached outside the store.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterator
from pathlib import Path

import pytest

from slayer.core.markdown import markdown_sections
from slayer.help import HelpCatalog, HelpTopic, builtin_catalog
from slayer.search import help_embeddings
from slayer.search.service import SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import EmbedCalls, mcp_call, stub_embeddings, topic
from tests._read_only_storage_fixtures import read_only, seed_store, writable

pytest.importorskip("numpy")

CATALOG = builtin_catalog()
TIME = topic(CATALOG, "time")
OVERRIDE_MARK = "OVERRIDEMARK"
#: Matches no word of any topic, so only the embedding channel can rank.
NONSENSE = "qqzzx vvbnm"
ALIGNED, OTHER, ORTHOGONAL = [1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]
TOPIC_NEEDLES = [t.description for t in CATALOG.topics]
#: Help topics are embedded one section at a time.
HELP_SECTIONS = sum(len(markdown_sections(t.body)) for t in CATALOG.topics)


def _vector(text: str) -> list[float]:
    if OVERRIDE_MARK in text:
        return ALIGNED
    return ORTHOGONAL if TIME.description in text else OTHER


def _time_aligned(text: str) -> list[float]:
    return ALIGNED if TIME.description in text else OTHER


def _overridden() -> HelpCatalog:
    return CATALOG.compose(override={"time": HelpTopic(id="time", description=TIME.description,
                                                       body=f"{TIME.body}\n{OVERRIDE_MARK}")})


@pytest.fixture
def cache_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    home = tmp_path / "xdg"
    home.mkdir()
    monkeypatch.setenv("XDG_CACHE_HOME", str(home))
    help_embeddings.clear_memory_cache()
    yield home
    help_embeddings.clear_memory_cache()


def _new_process() -> None:
    help_embeddings.clear_memory_cache()


async def _help_ids(storage: YAMLStorage, *, catalog: HelpCatalog = CATALOG, question: str = NONSENSE) -> list[str]:
    response = await SearchService(storage=storage, help_catalog=catalog).search(question=question, kinds=["help"])
    return [h.id for h in response.results]


def _files(root: Path) -> list[str]:
    return sorted(str(p.relative_to(root)) for p in root.rglob("*"))


class TestCache:
    async def test_topics_are_embedded_once_per_machine(self, tmp_path: Path, cache_home: Path,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
        calls = stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        assert (await _help_ids(storage))[:1] == ["help:time"]
        [batch] = calls.batches_matching(TOPIC_NEEDLES)
        assert len(batch) == HELP_SECTIONS
        assert (cache_home / "slayer").is_dir()
        _new_process()
        calls.batches.clear()
        assert (await _help_ids(storage))[:1] == ["help:time"]
        assert calls.texts_matching(TOPIC_NEEDLES) == []

    async def test_a_changed_body_is_embedded_again(self, tmp_path: Path, cache_home: Path,
                                                    monkeypatch: pytest.MonkeyPatch) -> None:
        calls = stub_embeddings(monkeypatch, vector_for=_vector, query_vector=ALIGNED)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await _help_ids(storage)
        _new_process()
        calls.batches.clear()
        assert (await _help_ids(storage, catalog=_overridden()))[:1] == ["help:time"]
        embedded = calls.texts_matching(TOPIC_NEEDLES)
        assert len(embedded) == 1
        assert OVERRIDE_MARK in embedded[0]

    async def test_a_cached_vector_of_another_length_is_embedded_again(self, tmp_path: Path, cache_home: Path,
                                                                       monkeypatch: pytest.MonkeyPatch) -> None:
        stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await _help_ids(storage)
        _new_process()
        calls = stub_embeddings(monkeypatch, vector_for=lambda t: [1.0, 0.0] if TIME.description in t else [0.0, 1.0],
                                query_vector=[1.0, 0.0])
        assert (await _help_ids(storage))[:1] == ["help:time"]
        assert len(calls.texts_matching(TOPIC_NEEDLES)) == HELP_SECTIONS

    async def test_another_model_is_embedded_again(self, tmp_path: Path, cache_home: Path,
                                                   monkeypatch: pytest.MonkeyPatch) -> None:
        stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await _help_ids(storage)
        _new_process()
        other = stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED, model="other-model")
        await _help_ids(storage)
        assert len(other.texts_matching(TOPIC_NEEDLES)) == HELP_SECTIONS

    @pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root writes any directory")
    async def test_an_unwritable_cache_directory(self, tmp_path: Path, cache_home: Path,
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
        calls = stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        cache_home.chmod(0o500)
        try:
            storage = YAMLStorage(base_dir=str(tmp_path / "store"))
            assert (await _help_ids(storage))[:1] == ["help:time"]
            assert (await _help_ids(storage))[:1] == ["help:time"]
        finally:
            cache_home.chmod(0o700)
        assert len(calls.texts_matching(TOPIC_NEEDLES)) == HELP_SECTIONS
        assert _files(cache_home) == []

    async def test_a_read_only_server_leaves_the_cache_alone(self, tmp_path: Path, cache_home: Path,
                                                            monkeypatch: pytest.MonkeyPatch) -> None:
        path = await seed_store("yaml", tmp_path)
        stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        text = await mcp_call(read_only("yaml", path), "search", question=NONSENSE, kinds=["help"], read_only=True)
        assert [h["id"] for h in json.loads(text)["results"]][:1] == ["help:time"]
        assert _files(cache_home) == []

    async def test_the_store_holds_no_help_vector(self, tmp_path: Path, cache_home: Path,
                                                  monkeypatch: pytest.MonkeyPatch) -> None:
        path = await seed_store("yaml", tmp_path)
        stub_embeddings(monkeypatch, vector_for=_time_aligned, query_vector=ALIGNED)
        storage = writable("yaml", path)
        await mcp_call(storage, "search", question=NONSENSE, kinds=["help"])
        rows = await storage.list_embeddings(embedding_model_name="test-help-model")
        assert [r.canonical_id for r in rows if "help" in r.canonical_id] == []

    async def test_a_failed_embedding_contributes_nothing(self, tmp_path: Path, cache_home: Path,
                                                         monkeypatch: pytest.MonkeyPatch) -> None:
        calls: EmbedCalls = stub_embeddings(monkeypatch, vector_for=lambda _t: None, query_vector=ALIGNED)
        response = await SearchService(storage=YAMLStorage(base_dir=str(tmp_path / "store"))).search(
            question=NONSENSE, kinds=["help"])
        assert calls.batches
        assert response.results == []
        assert any("embedding" in w for w in response.warnings), response.warnings
