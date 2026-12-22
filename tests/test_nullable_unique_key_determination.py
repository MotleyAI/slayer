"""A grain determines a dataset only through a cell key, by executed values on SQLite and DuckDB.

Spec: models/join-cardinality › A grain determines a dataset only through a cell key. Data and expectations:
``tests/_dataset_keys_fixtures.py``.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.errors import PartitionKeyError, ReaggregationError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.warnings import AssociatedWarningPayload
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.yaml_storage import YAMLStorage
from tests._dataset_access_fixtures import mcp_text
from tests._dataset_keys_fixtures import (
    BACKENDS,
    DS,
    FULL,
    awards,
    by,
    contacts,
    keyless_people_datasets,
    keys_engine,
    people_datasets,
    query,
    seed_keyless_people,
    seed_nullable_keys,
    seed_statements,
    warning_kinds,
)
from tests._engine_helpers import owned_query_engine

EMAIL = ["email"]
BY_EMAIL = ["contacts.email", "contacts.city"]
BY_NAME = ["contacts.first_name", "contacts.last_name", "contacts.city"]
EMAIL_CELLS = "sum(count(contacts.*, partition_by=[contacts.email]))"
NAME_CELLS = "sum(count(contacts.*, partition_by=[contacts.first_name, contacts.last_name]))"
PERSON = ["people.first_name", "people.last_name", "people.city"]
PERSON_CELLS = "sum(count(people.*, partition_by=[people.first_name, people.last_name]))"


@pytest.fixture(params=BACKENDS)
def dialect(request: pytest.FixtureRequest) -> str:
    return request.param


def _associated(resp: SlayerResponse) -> AssociatedWarningPayload:
    [associated] = [w for w in resp.warnings or [] if isinstance(w, AssociatedWarningPayload)]
    return associated


def _key(*, dataset: str, members: list[str], unproven: list[str]) -> dict[str, Any]:
    return {"dataset": dataset, "members": members, "unproven": unproven}


def _non_cell_keys(holder: Any) -> list[dict[str, Any]]:
    """The structured non-cell keys of a warning payload or a refusal, dumped."""
    return [k.model_dump(mode="json") for k in holder.non_cell_keys]


def _suggests_evidence(text: str) -> None:
    assert "not_null" in text, text
    assert "ingest" in text, text


def _nullable(dialect: str, *, datasets: list[SlayerDataset]
              ) -> contextlib.AbstractAsyncContextManager[SlayerQueryEngine]:
    return keys_engine(dialect, datasets=datasets, seed=seed_nullable_keys)


# --------------------------------------------------------------------------- #
# A unique key with a NULL member's cell does not determine
# --------------------------------------------------------------------------- #
async def test_a_nullable_unique_field_does_not_determine(dialect: str) -> None:
    """Scenario: A nullable unique field does not determine."""
    body = query(population="contacts", dimensions=BY_EMAIL, metrics={"n": EMAIL_CELLS})
    async with _nullable(dialect, datasets=[contacts(unique_keys=[EMAIL]), awards()]) as engine:
        resp = await engine.execute(body)
        with pytest.raises(ReaggregationError, match="city") as refused:
            await engine.execute({**body, "to_many_handling": "error"})
    assert by(resp, *BY_EMAIL, value="n") == {("ann@x", "Paris"): 1, ("bob@x", "Rome"): 1, (None, "Oslo"): 2,
                                              (None, "Bern"): 2}
    associated = _associated(resp)
    assert any("city" in d for d in associated.dimensions), associated
    expected = [_key(dataset="contacts", members=EMAIL, unproven=EMAIL)]
    assert _non_cell_keys(associated) == expected
    assert json.loads(associated.model_dump_json())["non_cell_keys"] == expected
    _suggests_evidence(associated.human_message())
    assert _non_cell_keys(refused.value) == expected
    assert "email" in str(refused.value)
    _suggests_evidence(str(refused.value))


async def test_an_explicit_outer_key_refusal_names_the_non_cell_key(dialect: str) -> None:
    """An explicit outer ``partition_by`` key the operand grain leaves undetermined is refused with the same fields."""
    metric = "sum(count(contacts.*, partition_by=[contacts.email]), partition_by=[contacts.city])"
    body = query(population="contacts", dimensions=["contacts.city"], metrics={"n": metric})
    async with _nullable(dialect, datasets=[contacts(unique_keys=[EMAIL]), awards()]) as engine:
        with pytest.raises(PartitionKeyError, match="city") as refused:
            await engine.execute({**body, "to_many_handling": "error"})
    assert _non_cell_keys(refused.value) == [_key(dataset="contacts", members=EMAIL, unproven=EMAIL)]
    _suggests_evidence(str(refused.value))


async def test_rest_serializes_the_non_cell_keys() -> None:
    """The ``associated`` warning's non-cell keys reach a REST caller."""
    body = query(population="contacts", dimensions=BY_EMAIL, metrics={"n": EMAIL_CELLS})
    async with _nullable("duckdb", datasets=[contacts(unique_keys=[EMAIL]), awards()]) as engine:
        resp = TestClient(create_app(storage=engine.storage)).post("/query", json=body)
    assert resp.status_code == 200, resp.text
    [associated] = [w for w in resp.json()["warnings"] if w.get("kind") == "associated"]
    assert associated["non_cell_keys"] == [_key(dataset="contacts", members=EMAIL, unproven=EMAIL)]


async def test_a_composite_unique_key_with_a_null_member_does_not_determine(dialect: str) -> None:
    """Scenario: A composite unique key with a NULL member does not determine."""
    body = query(population="contacts", dimensions=BY_NAME, metrics={"n": NAME_CELLS})
    async with _nullable(dialect, datasets=[contacts(unique_keys=[["first_name", "last_name"]])]) as engine:
        resp = await engine.execute(body)
        with pytest.raises(ReaggregationError, match="city") as refused:
            await engine.execute({**body, "to_many_handling": "error"})
    rows = by(resp, *BY_NAME, value="n")
    assert (rows[("Kim", None, "Oslo")], rows[("Kim", None, "Bern")]) == (2, 2)
    assert (rows[("Ann", "Lee", "Paris")], rows[("Bob", "Hart", "Rome")]) == (1, 1)
    expected = [_key(dataset="contacts", members=["first_name", "last_name"], unproven=["first_name", "last_name"])]
    assert _non_cell_keys(_associated(resp)) == expected
    assert _non_cell_keys(refused.value) == expected


async def test_only_the_members_without_evidence_are_named(dialect: str) -> None:
    """A member with evidence is a member of the key but not among its unproven members."""
    datasets = [contacts(unique_keys=[["first_name", "last_name"]], not_null=["first_name"])]
    body = query(population="contacts", dimensions=BY_NAME, metrics={"n": NAME_CELLS})
    async with _nullable(dialect, datasets=datasets) as engine:
        resp = await engine.execute(body)
    assert _non_cell_keys(_associated(resp)) == [
        _key(dataset="contacts", members=["first_name", "last_name"], unproven=["last_name"])]


# --------------------------------------------------------------------------- #
# Cell keys determine
# --------------------------------------------------------------------------- #
async def test_declared_non_null_members_determine(dialect: str) -> None:
    """Scenario: Declared non-null members determine."""
    body = query(population="people", dimensions=PERSON, metrics={"n": PERSON_CELLS}, to_many_handling="error")
    async with keys_engine(dialect, datasets=people_datasets(on=FULL, not_null=FULL)) as engine:
        resp = await engine.execute(body)
    assert set(by(resp, *PERSON, value="n").values()) == {1}
    assert len(resp.data) == 4
    assert "associated" not in warning_kinds(resp)


async def test_undeclared_members_of_the_same_key_do_not_determine(dialect: str) -> None:
    """The same data and query without evidence: the grain covers a unique key that is not a cell key."""
    body = query(population="people", dimensions=PERSON, metrics={"n": PERSON_CELLS}, to_many_handling="error")
    async with keys_engine(dialect, datasets=people_datasets(on=FULL)) as engine:
        with pytest.raises(ReaggregationError, match="city"):
            await engine.execute(body)


async def test_a_primary_key_determines_as_before(dialect: str) -> None:
    """Scenario: A primary key determines as before."""
    body = query(population="people", dimensions=["people.id", "people.city"], metrics={"p": "sum(badges.points)"},
                 to_many_handling="error")
    async with keys_engine(dialect, datasets=people_datasets(on=FULL)) as engine:
        resp = await engine.execute(body)
    assert by(resp, "people.id", value="p") == {1: 30.0, 2: 40.0, 3: 240.0, 4: None}
    assert "associated" not in warning_kinds(resp)


async def test_a_stage_grain_with_a_null_group_still_determines(dialect: str) -> None:
    """Scenario: A stage grain with a NULL group still determines."""
    by_name = SlayerDataset.model_validate({
        "name": "by_name", "data_source": DS, "source_queries": [{
            "population": "people", "dimensions": ["people.last_name"],
            "metrics": [{"metric": "count(people.*)", "alias": "n"}]}],
    })
    body = query(population="by_name", dimensions=["by_name.last_name", "by_name.n"], to_many_handling="error",
                 metrics={"m": "sum(count(by_name.*, partition_by=[by_name.last_name]))"})
    datasets = [*keyless_people_datasets(on=FULL), by_name]
    async with keys_engine(dialect, datasets=datasets, seed=seed_keyless_people) as engine:
        resp = await engine.execute(body)
    assert by(resp, "by_name.last_name", value=("by_name.n", "m")) == {
        "Lee": (1, 1), "Moss": (1, 1), "Hart": (1, 1), None: (2, 1)}
    assert "associated" not in warning_kinds(resp)


async def test_a_nullable_unique_key_still_proves_a_to_one_hop(dialect: str) -> None:
    """Scenario: A nullable unique key still proves a to-one hop."""
    body = query(population="awards", dimensions=["contacts.city"], metrics={"p": "sum(awards.points)"})
    async with _nullable(dialect, datasets=[contacts(unique_keys=[EMAIL]), awards()]) as engine:
        resp = await engine.execute(body)
        strict = await engine.execute({**body, "to_many_handling": "error"})
    expected = {"Paris": 30.0, "Rome": 40.0, None: 80.0}
    assert by(resp, "contacts.city", value="p") == expected
    assert by(strict, "contacts.city", value="p") == expected
    assert "associated" not in warning_kinds(resp)
    assert "broadcast" not in warning_kinds(resp)


async def test_an_edit_sets_the_declaration(dialect: str) -> None:
    """Spec: models/dataset-keys › An edit sets the declaration."""
    body = query(population="people", dimensions=PERSON, metrics={"n": PERSON_CELLS}, to_many_handling="error")
    async with keys_engine(dialect, datasets=people_datasets(on=FULL, not_null=["first_name"])) as engine:
        with pytest.raises(ReaggregationError):
            await engine.execute(body)
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="people", data_source=DS,
                               fields=[{"name": "last_name", "not_null": True}])
        stored = await engine.storage.get_dataset("people", data_source=DS)
        resp = await engine.execute(body)
    assert stored is not None, reply
    last_name = stored.get_field("last_name")
    assert last_name is not None
    assert getattr(last_name, "not_null", None) is True, reply
    assert set(by(resp, *PERSON, value="n").values()) == {1}


# --------------------------------------------------------------------------- #
# Enforced non-null members, from ingestion
# --------------------------------------------------------------------------- #
SHOP = "shop"


def _shop_ddl(*, email_not_null: bool) -> list[str]:
    email = "email VARCHAR NOT NULL UNIQUE" if email_not_null else "email VARCHAR UNIQUE"
    return [
        f"CREATE TABLE people (id INTEGER PRIMARY KEY, {email}, city VARCHAR)",
        "CREATE TABLE badges (id INTEGER PRIMARY KEY, email VARCHAR REFERENCES people(email), points DOUBLE)",
        "INSERT INTO people VALUES (1, 'ann@x', 'Paris'), (2, 'bob@x', 'Rome'), (3, 'cy@x', 'Paris')",
        "INSERT INTO badges VALUES (1, 'ann@x', 10), (2, 'ann@x', 20), (3, 'bob@x', 40)",
    ]


@contextlib.asynccontextmanager
async def ingested_shop(dialect: str, tmp_path: Path, *, email_not_null: bool) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over the ingested ``people`` / ``badges`` tables."""
    path = tmp_path / f"shop.{'duckdb' if dialect == 'duckdb' else 'db'}"
    seed_statements(dialect, path, _shop_ddl(email_not_null=email_not_null))
    ds = DatasourceConfig(name=SHOP, type=dialect, database=str(path))
    async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), datasources=[ds]) as eng:
        result = await eng.ingest_idempotent(ds)
        assert not result.errors, result.errors
        yield eng


SHOP_BODY = query(population="people", dimensions=["people.email", "people.city"],
                  metrics={"p": "sum(badges.points)"}, to_many_handling="error")


async def test_enforced_non_null_members_determine(dialect: str, tmp_path: Path) -> None:
    """Scenario: Enforced non-null members determine."""
    async with ingested_shop(dialect, tmp_path, email_not_null=True) as eng:
        people = await eng.storage.get_dataset("people", data_source=SHOP)
        resp = await eng.execute(SHOP_BODY, data_source=SHOP)
    assert people is not None
    assert people.unique_keys == [EMAIL]
    assert getattr(people, "enforced_not_null", None) == EMAIL
    assert by(resp, "people.email", value="p") == {"ann@x": 30.0, "bob@x": 40.0, "cy@x": None}


SHOP_CELLS = query(population="people", dimensions=["people.email", "people.city"], to_many_handling="error",
                   metrics={"n": "sum(count(people.*, partition_by=[people.email]))"})


async def test_an_ingested_nullable_unique_key_does_not_determine(dialect: str, tmp_path: Path) -> None:
    """The same tables with ``email`` nullable record no evidence: the grain does not determine ``people``."""
    async with ingested_shop(dialect, tmp_path, email_not_null=False) as eng:
        people = await eng.storage.get_dataset("people", data_source=SHOP)
        with pytest.raises(ReaggregationError, match="city") as refused:
            await eng.execute(SHOP_CELLS, data_source=SHOP)
    assert people is not None
    assert people.unique_keys == [EMAIL]
    assert getattr(people, "enforced_not_null", None) == []
    assert _non_cell_keys(refused.value) == [_key(dataset="people", members=EMAIL, unproven=EMAIL)]


# --------------------------------------------------------------------------- #
# The cell-key helper
# --------------------------------------------------------------------------- #
def _dataset(**extra: Any) -> SlayerDataset:
    not_null = extra.pop("not_null", ())
    return SlayerDataset.model_validate({
        "name": "people", "data_source": DS, "source": "people", "primary_key": ["id"],
        "fields": [DatasetField.model_validate({"name": n, "datatype": DataType.STRING,
                                                **({"not_null": True} if n in not_null else {})})
                   for n in ("id", "first_name", "last_name", "email")],
        **extra,
    })


def _sorted(keys: list[list[str]]) -> list[list[str]]:
    return sorted(sorted(k) for k in keys)


class TestCellKeys:
    @pytest.mark.parametrize(("extra", "expected"), [
        pytest.param({"unique_keys": [EMAIL]}, [["id"]], id="unique-without-evidence"),
        pytest.param({"unique_keys": [EMAIL], "not_null": ["email"]}, [["email"], ["id"]], id="declared"),
        pytest.param({"unique_keys": [EMAIL], "enforced_not_null": ["email"]}, [["email"], ["id"]], id="enforced"),
        pytest.param({"unique_keys": [["first_name", "last_name"]], "not_null": ["first_name"]}, [["id"]],
                     id="composite-partly-evidenced"),
        pytest.param({"unique_keys": [["first_name", "last_name"]], "not_null": ["first_name"],
                      "enforced_not_null": ["last_name"]},
                     [["first_name", "last_name"], ["id"]], id="composite-mixed-evidence"),
        pytest.param({"unique_keys": [["id", "email"]]}, [["email", "id"], ["id"]], id="holding-the-primary-key"),
    ])
    def test_cell_keys(self, extra: dict[str, Any], expected: list[list[str]]) -> None:
        assert _sorted(_dataset(**extra).cell_keys) == expected

    def test_key_sets_are_unchanged(self) -> None:
        dataset = _dataset(unique_keys=[EMAIL])
        assert _sorted(dataset.key_sets) == [["email"], ["id"]]

    def test_a_constructed_key_is_a_cell_key(self) -> None:
        dataset = _dataset(primary_key=[], unique_keys=[EMAIL]).with_constructed_keys([["first_name"]])
        assert _sorted(dataset.cell_keys) == [["first_name"]]

    @pytest.mark.parametrize(("extra", "field", "expected"), [
        pytest.param({"not_null": ["email"]}, "email", True, id="declared"),
        pytest.param({"unique_keys": [EMAIL], "enforced_not_null": ["email"]}, "email", True, id="enforced"),
        pytest.param({"unique_keys": [EMAIL]}, "email", False, id="none"),
        pytest.param({}, "id", False, id="primary-key-member"),
    ])
    def test_non_null_evidence(self, extra: dict[str, Any], field: str, expected: bool) -> None:
        assert _dataset(**extra).has_non_null_evidence(field) is expected


def test_not_null_defaults_to_false() -> None:
    assert DatasetField(name="email").not_null is False

