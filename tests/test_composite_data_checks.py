"""Spec: models/composite-datasets › A complete member is checked against the data, › Drift reports a composite as a
dependent."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from slayer.async_utils import run_sync
from slayer.engine.composite_checks import complete_member_queries
from slayer.live_schema.schema_drift import REPORT_ONLY_FINDINGS
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._composite_shop import (
    ACQUISITION, DELIVERY, SHOP_DS, Backend, composite, customer_def, edited, member, plain_datasets,
    plain_definitions, shop_engine, shop_fixtures, shop_provider,
)
from tests._ossie_gate_fixtures import Table

backend, shop = shop_fixtures()

#: The report-only kinds that existed before composites.
OTHER_FINDINGS = frozenset({"ontology", "retype", "untyped", "narrowed_access"})


def _complete_customer() -> dict[str, Any]:
    """``customer`` with ``profiles`` complete."""
    out = edited(customer_def())
    member(out, "profiles")["complete"] = True
    return out


def _names(entry: Any, name: str) -> bool:
    return re.search(rf"\b{re.escape(name)}\b", json.dumps(entry.model_dump(mode="json"))) is not None


def _complete_member_findings(entries: list[Any], composite: str) -> list[dict[str, Any]]:
    """The report-only findings of a kind of their own naming ``composite``, dumped."""
    return [e.model_dump(mode="json") for e in entries
            if isinstance(e, REPORT_ONLY_FINDINGS) and _names(e, composite)
            and e.model_dump(mode="json").get("finding") not in OTHER_FINDINGS]


def _key(sample: Any) -> int:
    """A one-part key sample, bare or as a one-item tuple."""
    value: Any = sample[0] if isinstance(sample, list) and len(sample) == 1 else sample
    return int(value)


def _store(base: Path) -> Path:
    """Where ``shop_engine(backend, base)`` keeps its YAML store."""
    return base / "engine" / "store"


async def _stored_dumps(storage: StorageBackend) -> dict[str, Any]:
    loaded, _ = await storage.load_datasets(data_source=SHOP_DS)
    return {d.name: d.model_dump(mode="json") for d in loaded}


# --------------------------------------------------------------------------- #
# A complete member is checked against the data
# --------------------------------------------------------------------------- #
async def test_a_member_holding_keys_the_complete_member_lacks_is_reported(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
        entries = await engine.validate_datasets(data_source=SHOP_DS)
    found = _complete_member_findings(entries, "customer")
    assert len(found) == 1, [e.model_dump(mode="json") for e in entries]
    finding = found[0]
    assert 2 in [v for v in finding.values() if isinstance(v, int) and not isinstance(v, bool)], finding
    samples = [v for v in finding.values() if isinstance(v, list) and v]
    assert [4, 5] in [sorted(_key(s) for s in v) for v in samples], finding


def test_the_complete_member_checks_names_take_no_members_name() -> None:
    definitions = plain_definitions()
    acquisition = definitions["acquisition"]
    acquisition = {**acquisition, "fields": [*acquisition["fields"], {"name": "__slayer_missing", "datatype": "Integer"},
                                             {"name": "__slayer_complete", "datatype": "Integer"}]}
    peers = {d.name: d for d in plain_datasets(acquisition=acquisition)}
    peers["customer"] = composite(_complete_customer())
    queries = complete_member_queries(peers["customer"], peers=peers)
    assert queries is not None
    generated = {q["name"] for q in queries if q.get("name")} | {
        r["name"] for q in queries for e in q.get("extensions", []) for r in e["relationships"]}
    declared = {n for m in ("profiles", "acquisition", "delivery") for n in
                [*(f.name for f in peers[m].fields), *(r.name or r.to for r in peers[m].relationships)]}
    assert not generated & declared, generated & declared


def test_the_complete_member_checks_names_take_no_name_of_a_composite_member() -> None:
    definitions = plain_definitions()
    acquisition = definitions["acquisition"]
    acquisition = {**acquisition, "fields": [*acquisition["fields"], {"name": "__slayer_missing", "datatype": "Integer"},
                                             {"name": "__slayer_complete", "datatype": "Integer"}]}
    peers = {d.name: d for d in plain_datasets(acquisition=acquisition)}
    peers["acq"] = composite({"name": "acq", "data_source": SHOP_DS, "primary_key": ["customer_id"],
                              "composite": {"base": {"dataset": "acquisition", "flatten": True}, "members": []}})
    customer = _complete_customer()
    member(customer, "acquisition").update({"dataset": "acq", "alias": "acquisition"})
    peers["customer"] = composite(customer)
    queries = complete_member_queries(peers["customer"], peers=peers)
    assert queries is not None
    generated = {q["name"] for q in queries if q.get("name")} | {
        r["name"] for q in queries for e in q.get("extensions", []) for r in e["relationships"]}
    assert not generated & {"__slayer_missing", "__slayer_complete"}, generated


async def test_the_complete_member_finding_changes_no_model(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
        before = await _stored_dumps(engine.storage)
        entries = await engine.validate_datasets(data_source=SHOP_DS)
        assert _complete_member_findings(entries, "customer")
        result = await engine.apply_drift_deletes(entries)
        assert result.applied == []
        assert await _stored_dumps(engine.storage) == before


def test_force_clean_does_not_act_on_the_complete_member_finding(backend: Backend, tmp_path: Path) -> None:
    async def build() -> dict[str, Any]:
        async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
            return await _stored_dumps(engine.storage)

    async def reread() -> dict[str, Any]:
        return await _stored_dumps(YAMLStorage(base_dir=str(_store(tmp_path))))

    before = run_sync(build())
    result = run_cli_in_process(["validate-datasets", "--datasource", SHOP_DS, "--force-clean", "--yes",
                                 "--storage", str(_store(tmp_path))])
    assert result.returncode == 0, result.stderr
    assert re.search(r"\bcustomer\b", result.stdout), result.stdout
    assert run_sync(reread()) == before


async def test_a_complete_member_that_is_complete_is_not_reported(backend: Backend, tmp_path: Path) -> None:
    tables = [Table(name=ACQUISITION.name, columns=ACQUISITION.columns, rows=((2, "ads"), (3, "seo"))),
              Table(name=DELIVERY.name, columns=DELIVERY.columns, rows=((1, "north"),))]
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()], tables=tables) as engine:
        assert await engine.storage.get_dataset("customer", data_source=SHOP_DS) is not None
        entries = await engine.validate_datasets(data_source=SHOP_DS)
    assert _complete_member_findings(entries, "customer") == [], [e.model_dump(mode="json") for e in entries]


# --------------------------------------------------------------------------- #
# Drift reports a composite as a dependent
# --------------------------------------------------------------------------- #
async def test_a_dropped_member_table_lists_the_composite_as_its_broken_dependent(
        backend: Backend, tmp_path: Path) -> None:
    provider = shop_provider(backend, tmp_path)
    async with shop_engine(backend, tmp_path, composites=[customer_def()], provider=provider):
        pass
    provider.run(["DROP TABLE delivery"])
    async with shop_engine(backend, tmp_path, composites=[], datasets=[], provider=provider) as engine:
        entries = await engine.validate_datasets(data_source=SHOP_DS)
    dumps = [e.model_dump(mode="json") for e in entries]
    assert any(d.get("tool") == "delete_dataset" and d.get("dataset_name") == "delivery" for d in dumps), dumps
    dependents = [e for e in entries if _names(e, "customer")]
    assert dependents, dumps
    assert all(_names(e, "delivery") for e in dependents), dumps
    # A composite has no live object of its own: no delete of it.
    assert not any(d.get("tool") is not None and d.get("dataset_name") == "customer" for d in dumps), dumps


async def test_a_completeness_check_that_fails_keeps_the_drift_findings(backend: Backend, tmp_path: Path) -> None:
    provider = shop_provider(backend, tmp_path)
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()], provider=provider):
        pass
    provider.run(["DROP TABLE delivery"])
    async with shop_engine(backend, tmp_path, composites=[], datasets=[], provider=provider) as engine:
        entries = await engine.validate_datasets(data_source=SHOP_DS)
    dumps = [e.model_dump(mode="json") for e in entries]
    assert any(d.get("tool") == "delete_dataset" and d.get("dataset_name") == "delivery" for d in dumps), dumps
    [finding] = _complete_member_findings(entries, "customer")
    assert finding["missing"] is None, finding
    assert re.search(r"delivery", finding["error"] or "", re.IGNORECASE), finding


async def test_a_composite_complete_member_is_checked(backend: Backend, tmp_path: Path) -> None:
    people = {"name": "people", "data_source": SHOP_DS, "composite": {"key": ["id"], "members": [
        {"dataset": "customer", "on": {"id": "id"}, "complete": True},
        {"dataset": "events", "on": {"id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[customer_def(), people]) as engine:
        entries = await engine.validate_datasets(data_source=SHOP_DS)
    [finding] = _complete_member_findings(entries, "people")
    assert finding["missing"] == 2, finding
    assert sorted(_key(s) for s in finding["samples"]) == [30, 31], finding
