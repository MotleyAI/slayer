"""Typed concept-query errors, and rule readings reported by saves, ``validate_datasets`` and ``inspect``.

Spec: ontologies/concept-queries › A concept query that cannot be read fails with a typed error; A rule that is not
evaluated has a typed reason (Mapping-level reasons); Rule readings are reported and never refuse a save.
ontologies/ontology-use › Inspect shows annotations and the concept graph; Every requires not checked is listed;
Ontology findings are report-only validation entries. ontologies/ontology-documents › Rule expressions are kept, not
interpreted.

Contract: a rule reading is reported as an ``OntologyFinding`` whose ``check`` is ``not_evaluated``, and by saves as a
warning whose dump holds ``not_evaluated``; each names the concept or ``Concept.relationship``, the entry and the
reason's value. inspect json: a concept-graph entry and each of its relationships carry ``derived_by``, a list of
``{"entry", "evaluated", "reason"}``.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.models import DatasourceConfig
from slayer.inspect.service import InspectService
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import STORAGES, make_storage
from tests._dev2474_fixtures import (
    FLIGHTS, concept, dump, example, load, mapping_text, offline, ontology_text, rel, write,
)
from tests._dev2475_fixtures import inspect_json, ontology_findings, squashed, validate
from tests._dev2476_fixtures import (
    ANCESTOR_RULES, PEOPLE, PEOPLE_DS, PEOPLE_MAPPING, PEOPLE_MODEL, SHOP, SHOP_DS, SHOP_MAPPING, TAX_10, Documents,
    ancestors, concept_error, concept_query, derived, documents_engine, flights, flights_engine, metric, not_evaluated,
    offline_engine_store, people, people_mapping, people_ontology, rows_of, run, seeded_store, shop, shop_mapping,
)
from tests._engine_helpers import owned_query_engine

UNREADABLE = "Person.earns >"
RECURSIVE = people_ontology(ancestors())
ONE = {"multiplicity": "OneToOne"}
CYCLIC_MODEL = dump({"version": "0.3.0.dev0", "name": "m", "datasets": [
    {"name": "D", "source": "d", "primary_key": ["id"],
     "fields": [{"name": "id", "expression": {"sql": "id"}, "datatype": "Integer"}]}]})
CYCLIC_MAPPING = mapping_text(
    {"concept": "A", "object_mappings": [{"referent_mappings": [{"relationship": "b", "expression": "D.id"}]}]},
    name="mp", ontology="Cyc", semantic_model="m")


def person_rule(rule: str) -> dict[str, Any]:
    return derived("derived", "Money", rules=[rule], multiplicity="ManyToOne")


def cyclic() -> Documents:
    """``A`` identified through ``B``, ``B`` through ``A``."""
    return Documents(data_source="cyc", ontology=("Cyc", ontology_text(
        concept("A", identify_by=["b"], relationships=[rel("b", "B", **ONE)]),
        concept("B", identify_by=["a"], relationships=[rel("a", "A", **ONE)]), name="Cyc")),
        model=("m", CYCLIC_MODEL), mappings=[("mp", CYCLIC_MAPPING)], tables={"d": [("id", "INTEGER")]}, rows={})


def person(name: str, *, dataset: str) -> str:
    """A mapping of ``Person`` from ``<dataset>.nr`` into ontology ``PEOPLE``."""
    return mapping_text({"concept": "Person", "object_mappings": [
        {"referent_mappings": [{"relationship": "nr", "expression": f"{dataset}.nr"}]}]},
        name=name, ontology=PEOPLE.upper(), semantic_model=PEOPLE_MODEL)


# --------------------------------------------------------------------------- #
# Typed errors
# --------------------------------------------------------------------------- #
async def test_a_query_reads_a_recursive_relationship(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A query reads a recursive relationship."""
    storage = await offline_engine_store(people(extra=(ancestors(),)), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("recursive", "Person.ancestor_of"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Person.ancestor_of.nr"]),
                      data_source=PEOPLE_DS)


async def test_the_other_members_of_that_ontology_still_read(tmp_path: Path) -> None:
    async with documents_engine(people(extra=(ancestors(),)), "duckdb", tmp_path) as engine:
        query = concept_query(ontology=PEOPLE, metrics=[metric("sum(Person.earns)", "total")])
        assert await rows_of(engine, query, data_source=PEOPLE_DS) == [(71000.0,)]


async def test_unknown_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Unknown names."""
    storage = await offline_engine_store(flights(), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("unknown_ontology", "Flghts"):
            await run(engine, concept_query(ontology="Flghts", dimensions=["Flight.id"]))
        with concept_error("unknown_concept", "Flite", "Flight", "Airport"):
            await run(engine, concept_query(dimensions=["Flite.id"]))
        with concept_error("unknown_member", "rout", "route", "operated_by"):
            await run(engine, concept_query(dimensions=["Flight.rout"]))
        with concept_error("unknown_member", "nam", "name"):
            await run(engine, concept_query(dimensions=["Flight.operated_by.nam"]))


async def test_no_mapping_in_the_datasource(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: No mapping in the datasource."""
    storage = await offline_engine_store(flights(mapping=""), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("no_mapping", FLIGHTS):
            await run(engine, concept_query(dimensions=["Flight.id"]))


@pytest.mark.parametrize(("rule", "reason"), [
    (UNREADABLE, "unparseable"), ("Person.gain(Salary)", "unknown_name"),
    ("Person.earns(Money) AND Person.ssn(Money)", "type_mismatch"), ("PERSONS.ssn > 0", "dataset_field"),
    ("Person.parent_of.earns > 0 AND Money == 1", "not_functional"),
    ("Money == SUM[Person.earns] / COUNT[Person]", "outside_subset"),
])
async def test_a_query_reading_an_unevaluated_rule_fails_with_its_reason(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rule: str, reason: str) -> None:
    """Spec scenario: Each reason."""
    storage = await offline_engine_store(people(extra=(person_rule(rule),)), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error(reason, "Person.derived"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Person.derived"]), data_source=PEOPLE_DS)


async def test_a_query_reading_a_rule_over_an_unevaluated_rule(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extra = (derived("bonus", "Money", rules=["Person.gain(Salary)"]), derived("rich", rules=["Person.bonus > 0"]))
    storage = await offline_engine_store(people(extra=extra), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("unevaluated_dependency", "Person.rich", "Person.bonus"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Person.rich"]), data_source=PEOPLE_DS)


async def test_one_unevaluated_entry_makes_the_relationship_unevaluated(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_engine_store(people(taxed_at=[TAX_10, UNREADABLE]), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("unparseable", "Person.taxed_at"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Person.taxed_at"]), data_source=PEOPLE_DS)


async def test_mapping_level_reasons(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Mapping-level reasons."""
    offline(monkeypatch)
    async with owned_query_engine(storage=await offline_engine_store(flights(), tmp_path / "flights")) as engine:
        with concept_error("not_mapped", "Flight.registers_longitude_series"):
            await run(engine, concept_query(dimensions=["Flight.registers_longitude_series.DegreesLongitude"]))
    two = await offline_engine_store(shop(store_role="STORES.nr"), tmp_path / "two")
    async with owned_query_engine(storage=two) as engine:
        with concept_error("several_datasets", "Item.sold_in_for"):
            await run(engine, concept_query(ontology=SHOP, dimensions=["Item.sold_in_for.Amount"]), data_source=SHOP_DS)
    mixed = await offline_engine_store(shop(vouchers=True), tmp_path / "mixed")
    async with owned_query_engine(storage=mixed) as engine:
        with concept_error("identifier_mismatch", "Payment"):
            await run(engine, concept_query(ontology=SHOP, metrics=[metric("count(Payment.*)", "n")]),
                      data_source=SHOP_DS)


async def test_a_binary_link_read_from_two_datasets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``several_datasets`` applies at every arity."""
    def change(text: str) -> str:
        return text.replace("PERSONS.earns", "PERSONS.earns + OTHER.bonus")

    documents = people()
    documents.model = (documents.model[0], documents.model[1].replace(
        "datasets:", "datasets:\n- name: OTHER\n  source: persons\n  fields:\n  - name: bonus\n"
                     "    expression: {sql: earns}\n    datatype: Float", 1))
    documents.mappings = [(PEOPLE_MAPPING, change(people_mapping()))]
    storage = await offline_engine_store(documents, tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("several_datasets", "Person.earns"):
            await run(engine, concept_query(ontology=PEOPLE, dimensions=["Person.earns"]), data_source=PEOPLE_DS)


async def test_a_query_reads_a_concept_identified_through_itself(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_engine_store(cyclic(), tmp_path)
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("recursive", "A"):
            await run(engine, concept_query(ontology="Cyc", metrics=["count(A.*)"]), data_source="cyc")


async def test_a_name_two_stored_ontologies_answer_to_is_refused(tmp_path: Path,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_engine_store(people(), tmp_path)
    upper = dump({**load(people_ontology()), "name": PEOPLE.upper()})
    await storage._save_ontology_text_impl(name=PEOPLE.upper(), text=upper)
    await storage._save_ontology_mapping_text_impl(data_source=PEOPLE_DS, name="upper",
                                                   text=person("upper", dataset="PERSONS"))
    offline(monkeypatch)
    async with owned_query_engine(storage=storage) as engine:
        with concept_error("ambiguous_ontology", PEOPLE, PEOPLE.upper()):
            await run(engine, concept_query(ontology=PEOPLE, metrics=["count(Person.*)"]), data_source=PEOPLE_DS)


# --------------------------------------------------------------------------- #
# Saves report and never refuse
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_ontology_with_a_recursive_rule_saves(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An ontology with a recursive rule saves."""
    storage = await offline_engine_store(people(), tmp_path, kind=kind)
    notes: list[Any] = []
    await storage.save_ontology_text(name=PEOPLE, text=RECURSIVE, warnings_out=notes)
    assert await storage.get_ontology_text(PEOPLE) == RECURSIVE
    for entry in ANCESTOR_RULES:
        assert len(not_evaluated(notes, "Person.ancestor_of", "recursive", entry)) == 1
    assert len(not_evaluated(notes)) == len(ANCESTOR_RULES)


async def test_an_ontology_edit_reports_too(tmp_path: Path) -> None:
    storage = await offline_engine_store(people(extra=(ancestors(),)), tmp_path)
    notes: list[Any] = []
    await storage.edit_ontology(PEOPLE, description="Edited.", warnings_out=notes)
    assert len(not_evaluated(notes, "Person.ancestor_of", "recursive")) == len(ANCESTOR_RULES)


async def test_the_flights_ontology_reports_nothing(tmp_path: Path) -> None:
    """Spec scenario: The flights ontology reports nothing."""
    storage = await offline_engine_store(flights(), tmp_path)
    notes: list[Any] = []
    await storage.save_ontology_text(name=FLIGHTS, text=example("flights.ontology.yaml"), warnings_out=notes)
    assert not_evaluated(notes) == []


async def test_a_rule_that_does_not_read_is_kept(tmp_path: Path) -> None:
    """Spec scenario: A rule that does not read is kept (ontology-documents)."""
    text = people_ontology(taxed_at=[UNREADABLE])
    storage = await offline_engine_store(people(), tmp_path)
    notes: list[Any] = []
    await storage.save_ontology_text(name=PEOPLE, text=text, warnings_out=notes)
    assert await storage.get_ontology_text(PEOPLE) == text
    assert UNREADABLE in text
    assert len(not_evaluated(notes, "Person.taxed_at", "unparseable", UNREADABLE)) == 1


async def test_flights_rules_are_kept(tmp_path: Path) -> None:
    """Spec scenario: Flights rules are kept (ontology-documents)."""
    storage = await offline_engine_store(flights(), tmp_path)
    exported = await storage.get_ontology_text(FLIGHTS)
    assert exported is not None
    assert exported == example("flights.ontology.yaml")
    assert "Delay == AVG[Flight.departure_delay WHERE Airport == Flight.route.departure GROUP BY Airport]" in exported
    assert "COUNT[Airport] > 0" in exported


async def test_a_mapping_save_reports_the_rules_it_leaves_unreadable(tmp_path: Path) -> None:
    storage = await offline_engine_store(people(), tmp_path)
    notes: list[Any] = []
    await storage.save_ontology_mapping_text(data_source=PEOPLE_DS, name=PEOPLE_MAPPING, warnings_out=notes,
                                             text=people_mapping(without=("earns",)))
    assert len(not_evaluated(notes, "Person.taxed_at", "not_mapped", "Person.earns")) == 1
    edited_notes: list[Any] = []
    await storage.edit_ontology_mapping(PEOPLE_MAPPING, data_source=PEOPLE_DS, description="Edited.",
                                        warnings_out=edited_notes)
    assert len(not_evaluated(edited_notes, "Person.taxed_at", "not_mapped")) == 1


async def test_a_mapping_save_reports_a_link_read_from_two_datasets(tmp_path: Path) -> None:
    storage = await offline_engine_store(shop(), tmp_path)
    notes: list[Any] = []
    await storage.save_ontology_mapping_text(data_source=SHOP_DS, name=SHOP_MAPPING, warnings_out=notes,
                                             text=shop_mapping(store_role="STORES.nr"))
    assert not_evaluated(notes, "Item.sold_in_for", "several_datasets")


async def test_a_mapping_over_an_identifier_reached_through_itself_saves(tmp_path: Path) -> None:
    storage = make_storage("yaml", tmp_path)
    await storage.save_datasource(DatasourceConfig(name="cyc", type="duckdb", database=str(tmp_path / "x.duckdb")))
    await storage.save_ontology_text(name="Cyc", text=cyclic().ontology[1])
    await storage.save_semantic_model_text(data_source="cyc", name="m", text=CYCLIC_MODEL)
    await storage.save_ontology_mapping_text(data_source="cyc", name="mp", text=CYCLIC_MAPPING)
    assert await storage.list_ontology_mappings("cyc") == [("cyc", "mp")]


async def test_without_warnings_out_a_reading_is_a_python_warning(tmp_path: Path) -> None:
    storage = await offline_engine_store(people(), tmp_path)
    with pytest.warns(UserWarning) as caught:
        await storage.save_ontology_text(name=PEOPLE, text=RECURSIVE)
    assert [w for w in caught if "Person.ancestor_of" in str(w.message) and "recursive" in str(w.message)]


# --------------------------------------------------------------------------- #
# validate_datasets
# --------------------------------------------------------------------------- #
async def test_a_rule_that_is_not_evaluated_is_listed(tmp_path: Path) -> None:
    """Spec scenario: A rule that is not evaluated is listed."""
    async with documents_engine(people(extra=(ancestors(),)), "duckdb", tmp_path) as engine:
        found = ontology_findings(await validate(engine, PEOPLE_DS))
    listed = [f for f in found if f.check == "not_evaluated"]
    assert len(listed) == len(ANCESTOR_RULES)
    assert all(f.ontology == PEOPLE and f.data_source == PEOPLE_DS for f in listed)
    for entry in ANCESTOR_RULES:
        assert len(not_evaluated(listed, "Person.ancestor_of", "recursive", entry)) == 1
    assert not [f for f in found if f.check == "not_checked" and any(e in (f.constraint or "") for e in ANCESTOR_RULES)]


async def test_validate_lists_the_mapping_level_reasons(tmp_path: Path) -> None:
    async with documents_engine(people(without=("earns",)), "duckdb", tmp_path) as engine:
        found = ontology_findings(await validate(engine, PEOPLE_DS), "not_evaluated")
    assert len(not_evaluated(found, "Person.taxed_at", "not_mapped", PEOPLE_MAPPING)) == 1


async def test_the_flights_rules_not_checked(tmp_path: Path) -> None:
    """Spec scenario: The flights rules not checked."""
    async with flights_engine("duckdb", tmp_path) as engine:
        found = ontology_findings(await validate(engine))
    unchecked = {f.constraint for f in found if f.check == "not_checked" and f.constraint}
    assert unchecked.isdisjoint({
        "COUNT[Airport] > 0", "COUNT[Carrier] > 0", "Flight.scheduled_departure < Flight.scheduled_arrival",
        "Flight.departs_at < Flight.arrives_at", "Flight.operated_by(Aircraft.carrier)",
        "NOT Route.departure(Airport)", "NOT Route.destination(Airport)"})
    assert not any("AVG[" in c for c in unchecked)
    assert [f for f in found if f.check == "not_evaluated"] == []


async def test_force_clean_ignores_rule_readings(tmp_path: Path) -> None:
    """Spec scenario: Force-clean ignores ontology findings."""
    async with documents_engine(people(extra=(ancestors(),)), "duckdb", tmp_path) as engine:
        before = (await engine.storage.get_ontology_text(PEOPLE),
                  await engine.storage.get_ontology_mapping_text(PEOPLE_MAPPING, PEOPLE_DS))
    result = run_cli_in_process(["validate-datasets", "--datasource", PEOPLE_DS, "--force-clean", "--yes",
                                 "--storage", str(tmp_path / "store")])
    assert result.returncode == 0, result.stderr
    assert "Person.ancestor_of" in result.stdout
    assert "recursive" in result.stdout
    storage = make_storage("yaml", tmp_path)
    assert before == (await storage.get_ontology_text(PEOPLE),
                      await storage.get_ontology_mapping_text(PEOPLE_MAPPING, PEOPLE_DS))


# --------------------------------------------------------------------------- #
# Surfaces
# --------------------------------------------------------------------------- #
def reports_recursion(text: str) -> bool:
    return all(s in text for s in ("Person.ancestor_of", "recursive", *ANCESTOR_RULES))


async def test_mcp_reports_rule_readings(tmp_path: Path) -> None:
    storage = await seeded_store(people(), tmp_path)
    await storage.delete_ontology_mapping(PEOPLE_MAPPING, data_source=PEOPLE_DS)
    await storage.delete_ontology(PEOPLE)
    assert reports_recursion(await mcp_text(storage, "create_ontology", content=RECURSIVE))
    assert reports_recursion(await mcp_text(storage, "edit_ontology", name=PEOPLE, description="Edited."))
    await storage.save_ontology_mapping_text(data_source=PEOPLE_DS, name=PEOPLE_MAPPING, text=people_mapping(),
                                             warnings_out=[])
    entries = json.loads(await mcp_text(storage, "validate_datasets", data_source=PEOPLE_DS))
    assert len([e for e in entries if e.get("check") == "not_evaluated"]) == len(ANCESTOR_RULES)


async def test_rest_reports_rule_readings(tmp_path: Path) -> None:
    storage = await seeded_store(people(), tmp_path)
    client = TestClient(create_app(storage=storage))
    replaced = client.put(f"/ontologies/{PEOPLE}", json={"content": RECURSIVE})
    assert replaced.status_code == 200, replaced.text
    assert reports_recursion(json.dumps(replaced.json()["warnings"]))
    assert "not_evaluated" in json.dumps(replaced.json()["warnings"])
    listed = client.post("/validate-datasets", json={"data_source": PEOPLE_DS})
    assert listed.status_code == 200, listed.text
    assert len([e for e in listed.json() if e.get("check") == "not_evaluated"]) == len(ANCESTOR_RULES)


async def test_the_cli_reports_rule_readings(tmp_path: Path) -> None:
    await seeded_store(people(), tmp_path)
    store = str(tmp_path / "store")
    replaced = run_cli_in_process(["ontologies", "replace", PEOPLE, str(write(tmp_path / "o.yaml", RECURSIVE)),
                                   "--storage", store])
    assert replaced.returncode == 0, replaced.stderr
    assert reports_recursion(replaced.stdout + replaced.stderr)
    listed = run_cli_in_process(["validate-datasets", "--datasource", PEOPLE_DS, "--format", "json",
                                 "--storage", store])
    assert listed.returncode == 0, listed.stderr
    entries = json.loads(listed.stdout)["drift"]
    assert len([e for e in entries if e.get("check") == "not_evaluated"]) == len(ANCESTOR_RULES)


async def test_the_python_client_reports_rule_readings(tmp_path: Path) -> None:
    storage = await offline_engine_store(people(), tmp_path)
    client = SlayerClient(storage=storage)
    notes: list[Any] = []
    await client.replace_ontology(PEOPLE, content=RECURSIVE, warnings_out=notes)
    assert len(not_evaluated(notes, "Person.ancestor_of", "recursive")) == len(ANCESTOR_RULES)


# --------------------------------------------------------------------------- #
# Inspect
# --------------------------------------------------------------------------- #
def graph_entry(payload: dict[str, Any], concept_name: str, relationship: str | None = None) -> dict[str, Any]:
    [entry] = [c for c in payload["concept_graph"] if c["concept"] == concept_name]
    if relationship is None:
        return entry
    [found] = [r for r in entry["relationships"] if r["name"] == relationship]
    return found


async def test_rule_readings_in_the_concept_graph(tmp_path: Path) -> None:
    """Spec scenario: Rule readings in the concept graph."""
    flights_store_ = await offline_engine_store(flights(), tmp_path / "flights")
    payload = await inspect_json(flights_store_, FLIGHTS, "ontology")
    rule = "Delay == AVG[Flight.departure_delay WHERE Airport == Flight.route.departure GROUP BY Airport]"
    assert graph_entry(payload, "Airport", "average_departure_delay")["derived_by"] == [
        {"entry": rule, "evaluated": True, "reason": None}]
    assert graph_entry(payload, "Airport", "name")["derived_by"] == []
    people_store = await offline_engine_store(people(extra=(ancestors(),)), tmp_path / "people")
    payload = await inspect_json(people_store, PEOPLE, "ontology")
    assert graph_entry(payload, "Person", "ancestor_of")["derived_by"] == [
        {"entry": entry, "evaluated": False, "reason": "recursive"} for entry in ANCESTOR_RULES]


async def test_a_derived_concept_shows_its_rule(tmp_path: Path) -> None:
    storage = await offline_engine_store(shop(), tmp_path)
    payload = await inspect_json(storage, SHOP, "ontology")
    assert graph_entry(payload, "Card")["derived_by"] == [
        {"entry": "Payment.type == 'card'", "evaluated": True, "reason": None}]


async def test_rule_readings_in_markdown(tmp_path: Path) -> None:
    storage = await offline_engine_store(people(extra=(ancestors(),)), tmp_path)
    text = squashed(await InspectService(storage=storage).inspect(reference=PEOPLE, entity_type="ontology"))
    assert all(entry in text for entry in ANCESTOR_RULES)
    assert "recursive" in text
    assert TAX_10 in text


async def test_dimension_only_readings_do_not_touch_the_database(tmp_path: Path,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_engine_store(people(extra=(ancestors(),)), tmp_path)
    offline(monkeypatch)
    assert graph_entry(await inspect_json(storage, PEOPLE, "ontology"), "Person", "taxed_at")["derived_by"] == [
        {"entry": TAX_10, "evaluated": True, "reason": None}]
