"""At most one mapping of a datasource relates a given semantic model and ontology.

Spec: ontologies/ontology-documents › At most one mapping relates a semantic model and an ontology.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.models import DatasourceConfig
from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import (
    FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, SHOP_ONTOLOGY, dump, edited, empty_store, example, flights_store,
    load, offline, order_mapping, raises_refusal, refusal, refusal_text, run_import, shop_datasets, shop_store, write,
)

INVALID = "OntologyMappingInvalidError"
DELAYS = "delays_mapping"


def delays(**refs: dict[str, str]) -> str:
    """The flights mapping saved as ``delays_mapping``, with ``refs`` replacing its references."""
    return edited(example("flights.mapping.yaml"), lambda d: d.update(name=DELAYS, **refs))


SHOUTED = delays(ontology_ref={"name": "FLIGHTS"}, semantic_model_ref={"name": FLIGHTS_MODEL})


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_second_mapping_of_a_pair_is_refused(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A second mapping of a pair is refused."""
    storage = await flights_store(kind, tmp_path)
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=DELAYS, text=SHOUTED)
    assert FLIGHTS_MAPPING in refusal(info.value)
    assert await storage.get_ontology_mapping_text(DELAYS, FLIGHTS_DS) is None
    assert await storage.list_ontology_mappings() == [(FLIGHTS_DS, FLIGHTS_MAPPING)]


async def test_a_second_mapping_of_a_pair_is_refused_on_import(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    offline(monkeypatch)
    storage = await flights_store("yaml", tmp_path)
    result = await run_import(storage, write(tmp_path / "in" / "delays.mapping.yaml", SHOUTED), data_source=FLIGHTS_DS)
    assert FLIGHTS_MAPPING in refusal_text(result, "delays.mapping.yaml")
    assert await storage.list_ontology_mappings() == [(FLIGHTS_DS, FLIGHTS_MAPPING)]


async def test_an_edit_making_a_second_mapping_of_a_pair_is_refused(tmp_path: Path) -> None:
    storage = await flights_store("yaml", tmp_path)
    own = delays(semantic_model_ref={"name": FLIGHTS_DS})
    await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=DELAYS, text=own)
    with raises_refusal(INVALID) as info:
        await storage.edit_ontology_mapping(DELAYS, data_source=FLIGHTS_DS,
                                            semantic_model_ref={"name": FLIGHTS_MODEL})
    assert FLIGHTS_MAPPING in refusal(info.value)
    assert await storage.get_ontology_mapping_text(DELAYS, FLIGHTS_DS) == own


@pytest.mark.parametrize("kind", STORAGES)
async def test_replacing_a_mapping_is_not_a_second_one(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Replacing a mapping is not a second one."""
    storage = await flights_store(kind, tmp_path)
    replaced = example("flights.mapping.yaml").replace("description: Maps the Flights ontology",
                                                       "description: Replaced. Maps the Flights ontology", 1)
    assert replaced != example("flights.mapping.yaml")
    await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING, text=replaced)
    assert await storage.get_ontology_mapping_text(FLIGHTS_MAPPING, FLIGHTS_DS) == replaced
    await storage.edit_ontology_mapping(FLIGHTS_MAPPING, data_source=FLIGHTS_DS, description="Edited.")
    assert load(await storage.get_ontology_mapping_text(FLIGHTS_MAPPING, FLIGHTS_DS) or "")["description"] == "Edited."


@pytest.mark.parametrize("kind", STORAGES)
async def test_another_datasource_has_its_own_pair(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Another datasource has its own pair."""
    storage = await flights_store(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name="flights_copy", type="duckdb",
                                                   database=str(tmp_path / "absent" / "copy.duckdb")))
    await storage.save_semantic_model_text(data_source="flights_copy", name=FLIGHTS_MODEL,
                                           text=example("flights.semantic_model.yaml"))
    await storage.save_ontology_mapping_text(data_source="flights_copy", name=FLIGHTS_MAPPING,
                                             text=example("flights.mapping.yaml"))
    assert await storage.list_ontology_mappings() == [(FLIGHTS_DS, FLIGHTS_MAPPING), ("flights_copy", FLIGHTS_MAPPING)]
    assert await storage.ontology_mapping_problems(FLIGHTS_MAPPING, FLIGHTS_DS) == []


def embedded(*map_names: str) -> str:
    """Ontology ``shop`` embedding one deprecated ``ontology_mappings`` entry per name, each of semantic model
    ``orders``."""
    concept_mappings = load(order_mapping())["concept_mappings"]
    model = {"version": "0.3.0.dev0", "name": "orders", "datasets": [d for d in shop_datasets() if d["name"] == "orders"]}
    return dump({**load(SHOP_ONTOLOGY), "ontology_mappings": [
        {"name": name, "semantic_model": model, "concept_mappings": concept_mappings} for name in map_names]})


async def test_one_embedded_mapping_of_a_semantic_model_imports(tmp_path: Path,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    offline(monkeypatch)
    storage = await empty_store("yaml", tmp_path / "store", "shop")
    result = await run_import(storage, write(tmp_path / "shop.yaml", embedded("orders_mapping")), data_source="shop")
    assert result.refused == []
    assert await storage.list_ontology_mappings("shop") == [("shop", "orders_mapping")]


async def test_embedded_mappings_of_one_semantic_model(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Embedded mappings of one semantic model."""
    offline(monkeypatch)
    storage = await empty_store("yaml", tmp_path / "store", "shop")
    result = await run_import(storage, write(tmp_path / "shop.yaml", embedded("orders_mapping", "orders_mapping_2")),
                              data_source="shop")
    reason = refusal_text(result, "shop.yaml")
    assert "shop" in reason
    assert "orders" in reason
    assert await storage.list_ontologies() == []
    assert await storage.list_semantic_models("shop") == []
    assert await storage.list_ontology_mappings() == []


@pytest.mark.parametrize("kind", STORAGES)
async def test_duplicates_already_stored(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Duplicates already stored."""
    storage = await shop_store(kind, tmp_path)
    for name in ("a_mapping", "b_mapping"):
        await storage._save_ontology_mapping_text_impl(
            data_source="shop", name=name, text=order_mapping(name=name, ontology="shop", semantic_model="shop"))
    loaded, errors = await storage.load_ontology_mappings(data_source="shop")
    assert loaded == []
    assert sorted(e.name for e in errors) == ["a_mapping", "b_mapping"]
    assert "b_mapping" in "\n".join(await storage.ontology_mapping_problems("a_mapping", "shop"))
    assert "a_mapping" in "\n".join(await storage.ontology_mapping_problems("b_mapping", "shop"))


async def test_a_lone_stored_mapping_of_the_pair_resolves(tmp_path: Path) -> None:
    storage = await shop_store("yaml", tmp_path)
    await storage._save_ontology_mapping_text_impl(
        data_source="shop", name="a_mapping",
        text=order_mapping(name="a_mapping", ontology="shop", semantic_model="shop"))
    assert await storage.ontology_mapping_problems("a_mapping", "shop") == []
