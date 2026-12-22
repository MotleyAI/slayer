"""``enforced_not_null``: ingestion records it, drift clears it, a save validates it, an edit drops it.

Specs: models/fk-ingestion › Ingestion records enforced non-null key members; models/schema-drift › Drift clears an
enforced non-null that no longer holds; models/save-validation › Enforced non-null fields name unique-key members of a
table-backed dataset; models/dataset-keys › A key is dropped whole when a member field is removed.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncGenerator, Generator
from pathlib import Path
from typing import Any

import duckdb
import pytest
from pytest_postgresql import factories

from slayer.core.errors import ReaggregationError, SlayerError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.cube.models import CubeCube, CubeDimension, CubeProject
from slayer.dbt.converter import DbtToSlayerConverter
from slayer.dbt.models import DbtDimension, DbtEntity, DbtProject, DbtSemanticModel
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.schema_drift import DriftReportEntry
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.yaml_storage import YAMLStorage
from tests._cube_helpers import convert
from tests._dataset_access_fixtures import mcp_text
from tests._dataset_keys_fixtures import FULL, keys_engine, people, query, seed_statements
from tests._deprecated_input_helpers import errors_in
from tests._dev2243_fixtures import dataset as doc_dataset
from tests._dev2243_fixtures import DS as DOC_DS
from tests._dev2243_fixtures import document_engine, document_text, field
from tests._engine_helpers import owned_query_engine, seed_tables, seeded_exec_engine
from tests._pg_helpers import pg_database

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

SHOP = "shop"
EMAIL = ["email"]
LIVE_BACKENDS = ["sqlite", "duckdb", "postgres"]
ONE_FIELD = ["CREATE TABLE people (id INTEGER PRIMARY KEY, email VARCHAR NOT NULL UNIQUE, phone VARCHAR UNIQUE)"]
COMPOSITE = [
    "CREATE TABLE people (id INTEGER PRIMARY KEY, first_name VARCHAR NOT NULL, last_name VARCHAR, city VARCHAR, "
    "UNIQUE (first_name, last_name))",
    "INSERT INTO people VALUES (1, 'Ann', 'Lee', 'Paris'), (2, 'Bob', 'Hart', 'Rome')",
]
NAME_CELLS = query(population="people", dimensions=["people.first_name", "people.last_name", "people.city"],
                   metrics={"n": "sum(count(people.*, partition_by=[people.first_name, people.last_name]))"},
                   to_many_handling="error")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
@contextlib.contextmanager
def live(backend: str, tmp_path: Path, statements: list[str], request: pytest.FixtureRequest
         ) -> Generator[DatasourceConfig]:
    """A ``backend`` database holding ``statements``' tables, as datasource ``shop``."""
    if backend == "postgres":
        with pg_database(request.getfixturevalue("pg_proc"), statements=statements, name=SHOP) as ds:
            yield ds
        return
    path = tmp_path / f"live.{'duckdb' if backend == 'duckdb' else 'db'}"
    seed_statements(backend, path, statements)
    yield DatasourceConfig(name=SHOP, type=backend, database=str(path))


@contextlib.asynccontextmanager
async def shop(tmp_path: Path, ds: DatasourceConfig) -> AsyncGenerator[SlayerQueryEngine]:
    async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), datasources=[ds]) as eng:
        yield eng


async def ingest(eng: SlayerQueryEngine, ds: DatasourceConfig) -> None:
    result = await eng.ingest_idempotent(ds)
    assert not result.errors, result.errors


async def stored(eng: SlayerQueryEngine, name: str = "people", *, data_source: str = SHOP) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=data_source)
    assert dataset is not None
    return dataset


def unknown_nullability(monkeypatch: pytest.MonkeyPatch, backend: str) -> None:
    """Make ``backend``'s column reflection state no column's nullability."""
    cls = type(dialect_for_ds_type(backend))
    original = cls.reflect_columns

    def reflect(self: Any, **kwargs: Any) -> Any:
        return [c.model_copy(update={"nullable": None}) for c in original(self, **kwargs)]

    monkeypatch.setattr(cls, "reflect_columns", reflect)


def drift_targets(entries: list[DriftReportEntry], dataset: str = "people") -> list[str]:
    """The ``target`` of every reason of the drift entries on ``dataset``."""
    text = [json.loads(json.dumps(e.model_dump(mode="json"))) for e in entries if e.dataset_name == dataset]
    return [r["target"] for e in text for r in e.get("reasons", [])]


@pytest.fixture(params=LIVE_BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


# --------------------------------------------------------------------------- #
# Ingestion
# --------------------------------------------------------------------------- #
class TestIngestion:
    async def test_a_not_null_unique_column_is_recorded(self, backend: str, tmp_path: Path,
                                                        request: pytest.FixtureRequest) -> None:
        """Scenario: A NOT NULL unique column is recorded."""
        with live(backend, tmp_path, ONE_FIELD, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                people_ds = await stored(eng)
        assert sorted(people_ds.unique_keys) == [["email"], ["phone"]]
        assert people_ds.enforced_not_null == EMAIL
        assert all(f.not_null is False for f in people_ds.fields)

    async def test_a_composite_keys_not_null_members_are_recorded(self, backend: str, tmp_path: Path,
                                                                  request: pytest.FixtureRequest) -> None:
        """Scenario: A composite key's NOT NULL members are recorded."""
        with live(backend, tmp_path, COMPOSITE, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                people_ds = await stored(eng)
                with pytest.raises(ReaggregationError, match="city"):
                    await eng.execute(NAME_CELLS, data_source=SHOP)
        assert [sorted(k) for k in people_ds.unique_keys] == [["first_name", "last_name"]]
        assert people_ds.enforced_not_null == ["first_name"]

    async def test_reingestion_fills_the_record(self, backend: str, tmp_path: Path,
                                                request: pytest.FixtureRequest) -> None:
        """Scenario: Re-ingestion fills the record."""
        with live(backend, tmp_path, ONE_FIELD, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                first = await stored(eng)
                await eng.storage.save_dataset(first.model_copy(update={"enforced_not_null": []}), _validate=False)
                assert (await stored(eng)).enforced_not_null == []
                await ingest(eng, ds)
                again = await stored(eng)
        assert again.enforced_not_null == EMAIL
        assert again.model_copy(update={"enforced_not_null": []}).model_dump() == first.model_copy(
            update={"enforced_not_null": []}).model_dump()

    async def test_unknown_nullability_records_nothing(self, backend: str, tmp_path: Path,
                                                       request: pytest.FixtureRequest,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
        """Scenario: Unknown nullability records nothing."""
        with live(backend, tmp_path, ONE_FIELD, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                assert (await stored(eng)).enforced_not_null == EMAIL
                with monkeypatch.context() as patch:
                    unknown_nullability(patch, backend)
                    await ingest(eng, ds)
                    kept = await stored(eng)
            async with shop(tmp_path / "fresh", ds) as eng:
                with monkeypatch.context() as patch:
                    unknown_nullability(patch, backend)
                    await ingest(eng, ds)
                    fresh = await stored(eng)
        assert kept.enforced_not_null == EMAIL
        assert fresh.enforced_not_null == []


async def reingested(tmp_path: Path, request: pytest.FixtureRequest, *, field_edit: dict[str, Any] | None = None,
                     extra_field: dict[str, Any] | None = None) -> SlayerDataset:
    """``people`` ingested from ``ONE_FIELD`` on DuckDB, stored with no ``enforced_not_null`` and its ``email`` field
    edited by ``field_edit`` (and ``extra_field`` appended), then re-ingested."""
    with live("duckdb", tmp_path, ONE_FIELD, request) as ds:
        async with shop(tmp_path, ds) as eng:
            await ingest(eng, ds)
            first = await stored(eng)
            fields = [f.model_copy(update=field_edit or {}) if f.name == "email" else f for f in first.fields]
            fields += [DatasetField.model_validate(extra_field)] if extra_field else []
            await eng.storage.save_dataset(first.model_copy(update={"fields": fields, "enforced_not_null": []}))
            await ingest(eng, ds)
            return await stored(eng)


async def test_reingestion_records_nothing_for_a_filtered_field(tmp_path: Path, request: pytest.FixtureRequest) -> None:
    """A filtered field reads NULL on the rows its filter excludes, so its column's NOT NULL is no evidence."""
    again = await reingested(tmp_path, request, field_edit={"filter": "phone IS NOT NULL"})
    assert again.enforced_not_null == []


async def test_reingestion_records_every_field_reading_the_column(tmp_path: Path,
                                                                   request: pytest.FixtureRequest) -> None:
    """The unique-key field gains the record when another field, listed after it, reads the same column."""
    again = await reingested(tmp_path, request, extra_field={"name": "email_copy", "expression": "email"})
    assert again.enforced_not_null == EMAIL


@pytest.mark.parametrize("importer", ["ossie", "cube", "dbt"])
async def test_an_imported_document_records_nothing(importer: str) -> None:
    """Scenario: An imported document records nothing."""
    if importer == "ossie":
        text = document_text(name="contacts_model", datasets=[doc_dataset(
            "contacts", primary_key=["id"], unique_keys=[["email"]],
            fields=[field("id", datatype="Integer"), field("email")])])
        async with document_engine(documents=(text,)) as eng:
            found = await eng.storage.get_dataset("contacts", data_source=DOC_DS)
            datasets = [found] if found is not None else []
    elif importer == "cube":
        project = CubeProject(cubes=[CubeCube(name="contacts", sql_table="public.contacts", dimensions=[
            CubeDimension(name="id", sql="{CUBE}.id", type="number", primary_key=True),
            CubeDimension(name="email", sql="{CUBE}.email", type="string")])])
        models, _ = convert(project)
        datasets = list(models.values())
    else:
        project = DbtProject(semantic_models=[DbtSemanticModel(
            name="contacts", model="contacts", entities=[DbtEntity(name="contact_id", type="primary", expr="id")],
            dimensions=[DbtDimension(name="email", type="categorical")])], metrics=[])
        datasets = DbtToSlayerConverter(project=project, data_source="test_db").convert().datasets
    assert datasets
    for dataset in datasets:
        assert dataset.enforced_not_null == [], dataset.name
        assert not [f.name for f in dataset.fields if f.not_null], dataset.name


# --------------------------------------------------------------------------- #
# Schema drift
# --------------------------------------------------------------------------- #
class TestDrift:
    async def test_a_dropped_not_null_clears_the_entry(self, tmp_path: Path, request: pytest.FixtureRequest) -> None:
        """Scenario: A dropped NOT NULL clears the entry."""
        with live("duckdb", tmp_path, [*ONE_FIELD, "INSERT INTO people VALUES (1, 'ann@x', NULL)"], request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                assert (await stored(eng)).enforced_not_null == EMAIL
                assert "enforced_not_null:email" not in drift_targets(await eng.validate_datasets(data_source=SHOP))
                engine_factory.invalidate_engine(ds)
                with contextlib.closing(duckdb.connect(str(ds.database))) as con:
                    con.execute("ALTER TABLE people ALTER COLUMN email DROP NOT NULL")
                entries = await eng.validate_datasets(data_source=SHOP)
                applied = await eng.apply_drift_deletes(entries)
                cleared = await stored(eng)
        assert "enforced_not_null:email" in drift_targets(entries), entries
        [entry] = [e for e in entries if e.dataset_name == "people"]
        assert getattr(entry, "remove").enforced_not_null == EMAIL
        assert not applied.errors, applied.errors
        assert cleared.enforced_not_null == []
        assert sorted(cleared.unique_keys) == [["email"], ["phone"]]
        assert "email" not in [k for key in cleared.cell_keys for k in key]

    async def test_a_vanished_column_clears_the_entry(self, tmp_path: Path, request: pytest.FixtureRequest) -> None:
        """An entry whose live column is gone is cleared with the field."""
        with live("duckdb", tmp_path, ONE_FIELD, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                engine_factory.invalidate_engine(ds)
                with contextlib.closing(duckdb.connect(str(ds.database))) as con:
                    con.execute("DROP TABLE people")
                    con.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, phone VARCHAR UNIQUE)")
                entries = await eng.validate_datasets(data_source=SHOP)
                applied = await eng.apply_drift_deletes(entries)
                cleared = await stored(eng)
        assert not applied.errors, applied.errors
        assert [f.name for f in cleared.fields] == ["id", "phone"]
        assert cleared.enforced_not_null == []

    async def test_unknown_nullability_keeps_the_entry(self, tmp_path: Path, request: pytest.FixtureRequest,
                                                       monkeypatch: pytest.MonkeyPatch) -> None:
        """Scenario: Unknown nullability keeps the entry."""
        with live("duckdb", tmp_path, ONE_FIELD, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                engine_factory.invalidate_engine(ds)
                with contextlib.closing(duckdb.connect(str(ds.database))) as con:
                    con.execute("ALTER TABLE people ALTER COLUMN email DROP NOT NULL")
                unknown_nullability(monkeypatch, "duckdb")
                entries = await eng.validate_datasets(data_source=SHOP)
                await eng.apply_drift_deletes(entries)
                kept = await stored(eng)
        assert not [t for t in drift_targets(entries) if "not_null" in t], entries
        assert kept.enforced_not_null == EMAIL

    async def test_an_authors_declaration_is_never_cleared(self, tmp_path: Path,
                                                           request: pytest.FixtureRequest) -> None:
        """Scenario: An author's declaration is never cleared."""
        statements = ["CREATE TABLE people (id INTEGER PRIMARY KEY, email VARCHAR UNIQUE, phone VARCHAR UNIQUE)"]
        with live("duckdb", tmp_path, statements, request) as ds:
            async with shop(tmp_path, ds) as eng:
                await ingest(eng, ds)
                ingested = await stored(eng)
                fields = [f.model_copy(update={"not_null": True}) if f.name == "email" else f for f in ingested.fields]
                await eng.storage.save_dataset(ingested.model_copy(update={"fields": fields}))
                entries = await eng.validate_datasets(data_source=SHOP)
                await eng.apply_drift_deletes(entries)
                kept = await stored(eng)
        assert not [t for t in drift_targets(entries) if "not_null" in t], entries
        email = kept.get_field("email")
        assert email is not None
        assert email.not_null is True


# --------------------------------------------------------------------------- #
# Save validation
# --------------------------------------------------------------------------- #
CONTACTS = {
    "contacts": ("id INTEGER, email VARCHAR, phone VARCHAR, city VARCHAR, contact VARCHAR",
                 [(1, "ann@x", "1", "Paris", "Ann@X")]),
    "contacts_v2": ("id INTEGER, email VARCHAR, phone VARCHAR, city VARCHAR, contact VARCHAR",
                    [(1, "ann@x", "1", "Paris", "Ann@X")]),
}
_CONTACT_FIELDS = [{"name": n} for n in ("id", "email", "phone", "city", "contact")]


def contacts(**extra: Any) -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "contacts", "source": "contacts", "data_source": "test", "primary_key": ["id"],
        "unique_keys": [["email"]], "fields": [dict(f) for f in _CONTACT_FIELDS], **extra})


@contextlib.asynccontextmanager
async def contacts_engine() -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_tables(p, CONTACTS), datasets=[]) as (eng, _):
        yield eng


def _typed(exc: BaseException) -> bool:
    """A typed refusal of the entry, not of ``enforced_not_null`` as an unknown key."""
    return "Unknown key" not in str(exc) and any(isinstance(e, SlayerError) for e in errors_in(exc))


class TestSaveValidation:
    @pytest.mark.parametrize("entry", ["city", "id"], ids=["no-key-member", "primary-key-member"])
    async def test_an_entry_naming_no_unique_key_member_is_refused(self, entry: str) -> None:
        """Scenario: An entry naming no unique-key member is refused."""
        recorded = contacts(enforced_not_null=[entry])
        async with contacts_engine() as eng:
            with pytest.raises(Exception, match=entry) as refused:  # noqa: PT011 — typed below
                await eng.storage.save_dataset(recorded)
            assert await eng.storage.get_dataset("contacts", data_source="test") is None
        assert _typed(refused.value), refused.value

    async def test_an_entry_named_twice_is_refused(self) -> None:
        twice = contacts(enforced_not_null=["email", "email"])
        async with contacts_engine() as eng:
            with pytest.raises(Exception, match="email") as refused:  # noqa: PT011 — typed below
                await eng.storage.save_dataset(twice)
        assert _typed(refused.value), refused.value

    async def test_an_entry_on_a_computed_field_is_refused(self) -> None:
        computed = contacts(enforced_not_null=["email"], fields=[
            {"name": "email", "expression": "lower(contact)"} if f["name"] == "email" else dict(f)
            for f in _CONTACT_FIELDS])
        async with contacts_engine() as eng:
            with pytest.raises(Exception, match="email") as refused:  # noqa: PT011 — typed below
                await eng.storage.save_dataset(computed)
        assert _typed(refused.value), refused.value

    async def test_a_unique_key_member_may_be_recorded(self) -> None:
        """Scenario: A unique-key member may be recorded."""
        recorded = people().model_copy(update={"enforced_not_null": FULL})
        async with keys_engine("duckdb", datasets=[]) as eng:
            await eng.storage.save_dataset(SlayerDataset.model_validate(recorded.model_dump()))
            saved = await eng.storage.get_dataset("people", data_source="test")
            resp = await eng.execute(NAME_CELLS)
        assert saved is not None
        assert saved.enforced_not_null == FULL
        assert {row["n"] for row in resp.data} == {1}

    @pytest.mark.parametrize("backing", [
        pytest.param({"source": "SELECT * FROM contacts"}, id="query"),
        pytest.param({"source": None, "source_queries": [{"population": "contacts",
                                                          "dimensions": ["contacts.id", "contacts.email"]}]},
                     id="backing-query"),
    ])
    async def test_a_query_backed_dataset_cannot_record_enforced_non_null_fields(self, backing: dict[str, Any]) -> None:
        """Scenario: A query-backed dataset cannot record enforced non-null fields."""
        async with contacts_engine() as eng:
            await eng.storage.save_dataset(contacts())
            backed = contacts(name="contacts_q", enforced_not_null=["email"], **backing)
            with pytest.raises(Exception) as refused:  # noqa: PT011 — typed below
                await eng.storage.save_dataset(backed)
            assert await eng.storage.get_dataset("contacts_q", data_source="test") is None
        assert _typed(refused.value), refused.value

    @pytest.mark.parametrize("update", [
        pytest.param({"source": "contacts_v2"}, id="table"),
        pytest.param({"source": "SELECT * FROM contacts_v2"}, id="query"),
    ])
    async def test_repointing_drops_the_record(self, update: dict[str, Any]) -> None:
        """Scenario: Repointing drops the record."""
        async with contacts_engine() as eng:
            await eng.storage.save_dataset(contacts(enforced_not_null=["email"]))
            saved = await eng.storage.get_dataset("contacts", data_source="test")
            assert saved is not None
            assert saved.enforced_not_null == ["email"]
            await eng.storage.save_dataset(SlayerDataset.model_validate({**saved.model_dump(), **update}))
            repointed = await eng.storage.get_dataset("contacts", data_source="test")
        assert repointed is not None
        assert repointed.enforced_not_null == []

    @pytest.mark.parametrize("expression", ["phone", "lower(contact)"], ids=["another-column", "computed"])
    async def test_repointing_a_recorded_field_drops_its_entry(self, expression: str) -> None:
        """Scenario: Re-pointing a recorded field drops its entry."""
        async with contacts_engine() as eng:
            await eng.storage.save_dataset(contacts(enforced_not_null=["email"]))
            saved = await eng.storage.get_dataset("contacts", data_source="test")
            assert saved is not None
            fields = [f.model_copy(update={"expression": expression}) if f.name == "email" else f
                      for f in saved.fields]
            await eng.storage.save_dataset(saved.model_copy(update={"fields": fields}))
            repointed = await eng.storage.get_dataset("contacts", data_source="test")
        assert repointed is not None
        assert repointed.enforced_not_null == []
        email = repointed.get_field("email")
        assert email is not None
        assert email.expression == expression

    async def test_a_filtered_field_holds_no_enforced_non_null_record(self) -> None:
        """Scenario: A filtered field holds no enforced non-null record."""
        async with contacts_engine() as eng:
            await eng.storage.save_dataset(contacts(enforced_not_null=["email"]))
            saved = await eng.storage.get_dataset("contacts", data_source="test")
            assert saved is not None
            fields = [f.model_copy(update={"filter": "city = 'Paris'"}) if f.name == "email" else f
                      for f in saved.fields]
            await eng.storage.save_dataset(saved.model_copy(update={"fields": fields}))
            filtered = await eng.storage.get_dataset("contacts", data_source="test")
            assert filtered is not None
            recorded = filtered.model_copy(update={"enforced_not_null": ["email"]})
            with pytest.raises(Exception, match="email") as refused:  # noqa: PT011 — typed below
                await eng.storage.save_dataset(recorded)
        assert filtered.enforced_not_null == []
        assert _typed(refused.value), refused.value

    async def test_mcp_edit_switching_the_source_drops_the_record(self) -> None:
        async with contacts_engine() as eng:
            await eng.storage.save_dataset(contacts(enforced_not_null=["email"]))
            reply = await mcp_text(eng.storage, "edit_dataset", dataset_name="contacts", data_source="test",
                                   source="contacts_v2")
            saved = await eng.storage.get_dataset("contacts", data_source="test")
        assert saved is not None, reply
        assert saved.enforced_not_null == [], reply


# --------------------------------------------------------------------------- #
# Removing a key member
# --------------------------------------------------------------------------- #
NAMES = {"people": ("id INTEGER, first_name VARCHAR, last_name VARCHAR, email VARCHAR",
                    [(1, "Ann", "Lee", "ann@x")])}


def named_people() -> SlayerDataset:
    return SlayerDataset.model_validate({
        "name": "people", "source": "people", "data_source": "test", "primary_key": ["id"],
        "unique_keys": [["first_name", "last_name"], ["email"]],
        "enforced_not_null": ["first_name", "last_name", "email"],
        "fields": [{"name": n} for n in ("id", "first_name", "last_name", "email")]})


async def test_dropping_a_key_drops_its_members_enforced_non_null_entries() -> None:
    """Scenario: Dropping a key drops its members' enforced non-null entries."""
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_tables(p, NAMES),
                                  datasets=[named_people()]) as (eng, _):
        reply = json.loads(await mcp_text(eng.storage, "edit_dataset", dataset_name="people",
                                          remove={"fields": ["last_name"]}))
        saved = await eng.storage.get_dataset("people", data_source="test")
    assert reply["success"] is True, reply
    assert saved is not None
    assert saved.unique_keys == [["email"]]
    assert saved.enforced_not_null == ["email"]
    changes = " ".join(reply["changes"])
    assert "first_name" in changes, reply
    assert "last_name" in changes, reply
    assert any("enforced_not_null" in c and "first_name" in c for c in reply["changes"]), reply


async def test_drift_dropping_a_key_drops_its_members_entries() -> None:
    """A member's column gone from the live table: drift drops the key and its members' entries."""
    live_without_last_name = {"people": ("id INTEGER, first_name VARCHAR, email VARCHAR NOT NULL",
                                         [(1, "Ann", "ann@x")])}
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_tables(p, live_without_last_name),
                                  datasets=[]) as (eng, _):
        await eng.storage.save_dataset(named_people(), _validate=False)
        entries = await eng.validate_datasets(data_source="test")
        applied = await eng.apply_drift_deletes(entries)
        saved = await eng.storage.get_dataset("people", data_source="test")
    assert not applied.errors, applied.errors
    assert saved is not None
    assert saved.unique_keys == [["email"]]
    assert saved.enforced_not_null == ["email"]
    targets = drift_targets(entries)
    assert any("first_name" in t and "enforced_not_null" in t for t in targets), targets


async def test_removing_the_last_unique_key_drops_every_entry() -> None:
    """``edit_dataset`` clearing ``unique_keys`` leaves no member to record: every entry is dropped and named."""
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_tables(p, NAMES),
                                  datasets=[named_people()]) as (eng, _):
        reply = json.loads(await mcp_text(eng.storage, "edit_dataset", dataset_name="people", unique_keys=[]))
        saved = await eng.storage.get_dataset("people", data_source="test")
    assert reply["success"] is True, reply
    assert saved is not None
    assert saved.unique_keys == []
    assert saved.enforced_not_null == []
    assert any("enforced_not_null" in c for c in reply["changes"]), reply


async def test_mcp_remove_takes_enforced_not_null() -> None:
    """``remove.enforced_not_null`` drops only the named entries, as drift applies it."""
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_tables(p, NAMES),
                                  datasets=[named_people()]) as (eng, _):
        reply = json.loads(await mcp_text(eng.storage, "edit_dataset", dataset_name="people",
                                          remove={"enforced_not_null": ["email"]}))
        saved = await eng.storage.get_dataset("people", data_source="test")
    assert reply["success"] is True, reply
    assert saved is not None
    assert saved.enforced_not_null == ["first_name", "last_name"]
    assert saved.unique_keys == [["first_name", "last_name"], ["email"]]
