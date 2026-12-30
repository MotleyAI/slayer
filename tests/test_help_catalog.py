"""Help topics are a read-only kind served from a catalog, never from or into the store.

Spec: help/topics › Help topics are a read-only kind served from a catalog; › Surfaces serve the catalog they are given;
› The seeding entry points are deprecated forms.
"""

from __future__ import annotations

import subprocess
import sys
import warnings
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.help import HelpTopic, builtin_catalog
from slayer.inspect.service import InspectService
from slayer.mcp.server import create_mcp_server
from slayer.memories import help_seed
from slayer.memories.help_seed import (
    DEFAULT_HELP_CONTEXT,
    HELP_TOPICS,
    HelpTopic as SeededTopic,
    load_help_topics,
    merge_help_topics,
    seed_help_memories,
    with_bundled_help,
)
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._help_fixtures import BUILTIN_IDS, host_catalog, mcp_call, tail, topic, warehouse
from tests._read_only_storage_fixtures import changed, snapshot, writable

HOST_BODY = "Host-only body about decks and MOTLEYMARK."


@pytest.fixture(autouse=True)
async def _builtin_default(tmp_path: Path) -> AsyncIterator[None]:
    """Leave the process default catalog built-in after each test."""
    yield
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        await seed_help_memories(YAMLStorage(base_dir=str(tmp_path / "reset")), topics=HELP_TOPICS)


# --------------------------------------------------------------------------- #
# The catalog
# --------------------------------------------------------------------------- #
class TestBuiltinCatalog:
    def test_topics_in_order(self) -> None:
        assert tuple(t.id for t in builtin_catalog().topics) == BUILTIN_IDS

    def test_every_topic_is_complete_and_rendered(self) -> None:
        for t in builtin_catalog().topics:
            assert t.body.strip(), t.id
            assert t.description.strip(), t.id
            assert "{{" not in t.body + t.description, t.id

    def test_unknown_topic_is_none(self) -> None:
        assert builtin_catalog().get("nope") is None


class TestCliParser:
    def test_help_subcommand_is_gone(self) -> None:
        result = run_cli_in_process(["help"])
        assert result.returncode != 0
        assert "invalid choice" in result.stderr


class TestComposition:
    def test_a_host_composes_its_catalog(self) -> None:
        override = HelpTopic(id="time", description="Host time.", body="Host time body for {{product}}.")
        extra = HelpTopic(id="motley.x", description="Host topic.", body="Decks in {{product}}.")
        catalog = builtin_catalog(context={"product": "Motley"}).compose(override={"time": override}, extra=[extra])
        assert [t.id for t in catalog.topics] == [*BUILTIN_IDS, "motley.x"]
        assert topic(catalog, "time").body == "Host time body for Motley."
        assert topic(catalog, "motley.x").body == "Decks in Motley."
        assert any("Motley" in t.body for t in catalog.topics[: len(BUILTIN_IDS)])
        for t in catalog.topics:
            assert "{{product}}" not in t.body + t.description, t.id

    @pytest.mark.parametrize(("override", "extra", "named"), [
        ({"gone": HelpTopic(id="gone", description="d", body="b")}, [], "gone"),
        ({"time": HelpTopic(id="times", description="d", body="b")}, [], "times"),
        ({}, [HelpTopic(id="intro", description="d", body="b")], "intro"),
        ({}, [HelpTopic(id="motley.x", description="d", body="a"), HelpTopic(id="motley.x", description="d", body="b")],
         "motley.x"),
        ({}, [HelpTopic(id="motley.y", description="d", body="see {{nope}}")], "nope"),
    ], ids=["unknown-override", "id-differs-from-key", "duplicate-of-builtin", "duplicate-extra", "unknown-placeholder"])
    def test_invalid_compositions_are_refused(self, override: dict[str, HelpTopic], extra: list[HelpTopic],
                                              named: str) -> None:
        catalog = builtin_catalog()
        with pytest.raises((ValueError, KeyError), match=named):
            catalog.compose(override=override, extra=extra)


class TestNeverInTheStore:
    @pytest.mark.parametrize("flavor", ["json", "sql"])
    @pytest.mark.parametrize("kind", ["yaml", "sqlite"])
    async def test_a_fresh_store_serves_help_and_stays_untouched(self, tmp_path: Path, kind: str, flavor: str) -> None:
        path = tmp_path / "store" / ("slayer.db" if kind == "sqlite" else "")
        path.parent.mkdir(parents=True, exist_ok=True)
        storage = writable(kind, path)
        before = snapshot(tmp_path / "store")
        reference = "help:intro" if flavor == "json" else "help:sql_queries"
        text = await mcp_call(storage, "inspect", reference=reference, entity_type="help", flavor=flavor)
        await mcp_call(storage, "search", question="running total from the start", kinds=["help"], flavor=flavor)
        assert tail(topic(builtin_catalog(flavor=flavor), reference).body) in text
        assert changed(before, snapshot(tmp_path / "store")) == []
        assert await storage.list_memories() == []

    async def test_server_start_leaves_a_fresh_store_empty(self, tmp_path: Path) -> None:
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path / "mcp")))
        await getattr(server, "_slayer_engine").aclose()
        with TestClient(create_app(storage=YAMLStorage(base_dir=str(tmp_path / "rest")))):
            pass
        assert not list(tmp_path.rglob("help.*"))
        for name in ("mcp", "rest"):
            assert await YAMLStorage(base_dir=str(tmp_path / name)).list_memories() == [], name

    def test_cli_leaves_a_fresh_store_empty(self, tmp_path: Path) -> None:
        store = tmp_path / "s"
        assert run_cli_in_process(["search", "hello", "--storage", str(store), "--format", "json"]).returncode == 0
        assert run_cli_in_process(["inspect", "help:intro", "--type", "help", "--storage", str(store)]).returncode == 0
        assert not list(store.rglob("help.*"))

    async def test_help_is_visible_under_an_access_policy(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        restricted = InspectService(storage=AccessFilteredStorage(storage, tags={"fin"}, bypass=False))
        unrestricted = InspectService(storage=storage)
        for reference in ("help:intro", None):
            assert await restricted.inspect(reference=reference, entity_type="help") == await unrestricted.inspect(
                reference=reference, entity_type="help")


# --------------------------------------------------------------------------- #
# Surfaces serve the catalog they are given
# --------------------------------------------------------------------------- #
class TestGivenCatalog:
    async def test_two_servers_with_different_catalogs(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        host_listing = await mcp_call(storage, "inspect", entity_type="help", catalog=host_catalog())
        host = await mcp_call(storage, "inspect", reference="help:motley.x", entity_type="help", catalog=host_catalog())
        plain = await mcp_call(storage, "inspect", reference="help:motley.x", entity_type="help",
                               catalog=builtin_catalog())
        assert "help:motley.x" in host_listing
        assert HOST_BODY in host
        assert HOST_BODY not in plain
        assert "help:intro" in plain  # the unknown-topic error lists the known ids

    async def test_the_rest_app_serves_its_catalog(self, tmp_path: Path) -> None:
        app = create_app(storage=YAMLStorage(base_dir=str(tmp_path)), help_catalog=host_catalog())
        with TestClient(app) as client:
            response = client.post("/inspect", json={"reference": "help:motley.x", "entity_type": "help"})
        assert response.status_code == 200, response.text
        assert HOST_BODY in response.json()["result"]

    async def test_the_services_serve_their_catalog(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        text = await InspectService(storage=storage, help_catalog=host_catalog()).inspect(
            reference="help:motley.x", entity_type="help")
        hits = (await SearchService(storage=storage, help_catalog=host_catalog()).search(
            question="decks MOTLEYMARK", kinds=["help"])).results
        assert HOST_BODY in text
        assert [h.id for h in hits][:1] == ["help:motley.x"]


# --------------------------------------------------------------------------- #
# Deprecated seeding forms
# --------------------------------------------------------------------------- #
HOST_SEEDED = SeededTopic(id="help.motley.x", learning=HOST_BODY, description="Host topic.")


class TestDeprecatedSeeding:
    async def test_a_host_that_still_seeds(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        before = snapshot(tmp_path)
        with pytest.warns((DeprecationWarning, FutureWarning), match="catalog"):
            await seed_help_memories(storage, topics=[*HELP_TOPICS, HOST_SEEDED])
        assert changed(before, snapshot(tmp_path)) == []
        text = await mcp_call(storage, "inspect", reference="help:motley.x", entity_type="help")
        assert HOST_BODY in text

    async def test_an_explicit_catalog_wins_over_the_seeded_default(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            await seed_help_memories(storage, topics=[*HELP_TOPICS, HOST_SEEDED])
        text = await mcp_call(storage, "inspect", reference="help:motley.x", entity_type="help",
                              catalog=builtin_catalog())
        assert HOST_BODY not in text

    async def test_with_bundled_help_returns_the_storage(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.warns((DeprecationWarning, FutureWarning)):
            assert with_bundled_help(storage) is storage

    async def test_the_factories_accept_and_ignore_seed_help(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        before = snapshot(tmp_path)
        server = create_mcp_server(storage=storage, _seed_help=True)
        await getattr(server, "_slayer_engine").aclose()
        assert changed(before, snapshot(tmp_path)) == []

    def test_the_old_names_keep_their_behaviour(self) -> None:
        assert DEFAULT_HELP_CONTEXT["product"] == "SLayer"
        assert tuple(t.id for t in HELP_TOPICS) == tuple(f"help.{i}" for i in BUILTIN_IDS)
        motley = load_help_topics(context={"product": "Motley"})
        assert any("Motley" in t.learning for t in motley)
        merged = merge_help_topics(HELP_TOPICS, extra=[HOST_SEEDED])
        assert merged[-1].id == "help.motley.x"
        gone = {"help.gone": SeededTopic(id="help.gone", learning="x", description="y")}
        with pytest.raises(ValueError, match="no built-in help topic"):
            merge_help_topics(HELP_TOPICS, override=gone)
        assert {t.id.removeprefix("help."): t.learning for t in HELP_TOPICS} == {
            t.id: t.body for t in builtin_catalog().topics}

    def test_the_module_still_exports_the_seeding_names(self) -> None:
        for name in ("HelpTopic", "load_help_topics", "merge_help_topics", "HELP_TOPICS", "DEFAULT_HELP_CONTEXT",
                     "seed_help_memories", "with_bundled_help"):
            assert hasattr(help_seed, name), name


# Removed in 3.14; on older Pythons the import warns, so the warning stands in for the removal.
_REMOVED_IN_314 = r"error:'importlib.abc.Traversable' is deprecated:DeprecationWarning"


def test_the_help_catalog_uses_no_import_removed_in_python_3_14() -> None:
    done = subprocess.run(
        [sys.executable, "-W", _REMOVED_IN_314, "-c", "import slayer.help.catalog"],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=120, check=False,
    )
    assert done.returncode == 0, done.stderr
