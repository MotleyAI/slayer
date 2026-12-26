"""Tests for the schema migration registry and read-time converters."""

import asyncio
import json
import logging
import os
import tempfile
import warnings
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage import migrations as mig
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from slayer.storage.sqlite_conn import open_connection, transaction
from tests._stored_format_fixtures import slayer_entry


# --- Pure migrate() unit tests --------------------------------------------


def test_migrate_unknown_entity_raises() -> None:
    with pytest.raises(KeyError):
        mig.migrate("NotAnEntity", {"version": 1})


def test_migrate_passes_non_dict_through() -> None:
    sentinel = object()
    assert mig.migrate("SlayerModel", sentinel) is sentinel


def test_migrate_v1_noop_stamps_version() -> None:
    """A SlayerModel dict with no version starts at 1 and walks to the current."""
    out = mig.migrate("SlayerModel", {"name": "foo", "data_source": "ds"})
    assert out["version"] == mig.CURRENT_VERSIONS["SlayerModel"]
    assert out["name"] == "foo"


def test_migrate_does_not_mutate_input_dict() -> None:
    """migrate() must never mutate the caller's payload."""
    payload = {"name": "foo", "data_source": "ds"}  # no "version" key
    out = mig.migrate("SlayerModel", payload)
    assert "version" not in payload
    assert out["version"] == mig.CURRENT_VERSIONS["SlayerModel"]
    assert out is not payload


def test_migrate_forward_version_passes_through() -> None:
    """A dict from a newer SLayer should not be downgraded or rejected."""
    out = mig.migrate("SlayerModel", {"version": 99, "name": "foo", "data_source": "ds", "future": True})
    assert out["version"] == 99
    assert out["future"] is True


def test_migrate_missing_handler_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """If CURRENT_VERSIONS jumps ahead but no migration is registered, fail loudly."""
    # Bump past the highest registered migration to force a gap.
    target = max(mig.CURRENT_VERSIONS.values()) + 5
    monkeypatch.setitem(mig.CURRENT_VERSIONS, "SlayerModel", target)
    with pytest.raises(RuntimeError, match="No migration registered"):
        mig.migrate("SlayerModel", {"version": target - 1, "name": "foo", "data_source": "ds"})


def test_migrate_chain_runs_in_order(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two synthetic steps registered above the real ones run in order and stamp the version."""
    base = mig.CURRENT_VERSIONS["SlayerModel"]
    monkeypatch.setitem(mig.CURRENT_VERSIONS, "SlayerModel", base + 2)
    monkeypatch.setattr(mig, "_REGISTRY", dict(mig._REGISTRY))

    @mig.register_migration("SlayerModel", base)
    def _step1(data: dict) -> dict:
        data["step1"] = True
        return data

    @mig.register_migration("SlayerModel", base + 1)
    def _step2(data: dict) -> dict:
        assert data.get("step1") is True  # ordering guarantee
        data["step2"] = True
        return data

    out = mig.migrate("SlayerModel", {"version": base, "name": "foo", "data_source": "ds"})
    assert out["version"] == base + 2
    assert out["step1"] is True
    assert out["step2"] is True


def test_register_migration_rejects_duplicates(monkeypatch: pytest.MonkeyPatch) -> None:
    # A fake entity: a ("SlayerModel", N) slot breaks the moment N becomes a real step.
    monkeypatch.setattr(mig, "_REGISTRY", dict(mig._REGISTRY))

    @mig.register_migration("_DuplicateProbeEntity", 1)
    def _first(data: dict) -> dict:
        return data

    with pytest.raises(ValueError, match="Duplicate migration"):

        @mig.register_migration("_DuplicateProbeEntity", 1)
        def _second(data: dict) -> dict:
            return data


# --- Pydantic-level integration tests -------------------------------------


def test_slayer_model_validates_v1_dict() -> None:
    m = SlayerDataset.model_validate({"name": "orders", "sql_table": "orders", "data_source": "ds"})
    assert m.version == mig.CURRENT_VERSIONS["SlayerModel"]
    assert m.name == "orders"


def test_slayer_model_dump_includes_version() -> None:
    m = SlayerDataset(name="orders", source="orders", data_source="ds")
    dumped = m.model_dump(mode="json", exclude_none=True)
    assert dumped["version"] == mig.CURRENT_VERSIONS["SlayerModel"]


def test_slayer_model_synthetic_migration_runs_via_validator(monkeypatch: pytest.MonkeyPatch) -> None:
    """The before-validator walks the chain (synthetic step registered above the real ones)."""
    base = mig.CURRENT_VERSIONS["SlayerModel"]
    monkeypatch.setitem(mig.CURRENT_VERSIONS, "SlayerModel", base + 1)
    monkeypatch.setattr(mig, "_REGISTRY", dict(mig._REGISTRY))

    @mig.register_migration("SlayerModel", base)
    def _step(data: dict) -> dict:
        # Stash a marker in meta so we can verify post-validation that the
        # converter actually ran on the inbound dict.
        data.setdefault("meta", {})["migrated"] = True
        return data

    m = SlayerDataset.model_validate(
        {"version": base, "name": "orders", "sql_table": "orders", "data_source": "ds"}
    )
    assert m.version == base + 1
    assert m.meta == {"migrated": True}


def test_datasource_config_validates_v1_dict() -> None:
    """A v1 dict is migrated forward to the current version. The new
    v2 fields (connection_name, warehouse, role) default to None."""
    ds = DatasourceConfig.model_validate({"name": "pg", "type": "postgres"})
    assert ds.version == mig.CURRENT_VERSIONS["DatasourceConfig"]


def test_datasource_config_user_alias_still_works() -> None:
    """Ensure the existing user→username alias still applies post-migration."""
    ds = DatasourceConfig.model_validate(
        {"name": "pg", "type": "postgres", "user": "alice"}
    )
    assert ds.username == "alice"
    assert ds.version == mig.CURRENT_VERSIONS["DatasourceConfig"]


def test_datasource_config_current_version_is_at_least_v2() -> None:
    """v2 added the Snowflake fields (connection_name, warehouse, role)."""
    assert mig.CURRENT_VERSIONS["DatasourceConfig"] >= 2


def test_datasource_config_v1_to_v2_is_noop_forward() -> None:
    """v1→v2 is additive: a v1 dict passes through unchanged except for the version bump."""
    raw = {
        "version": 1,
        "name": "pg",
        "type": "postgres",
        "host": "localhost",
        "username": "alice",
        "password": "secret",  # NOSONAR(S2068) — test fixture; obvious placeholder value
        "database": "db",
    }
    ds = DatasourceConfig.model_validate(raw)
    assert ds.version >= 2
    # All v1 fields preserved
    assert ds.name == "pg"
    assert ds.type == "postgres"
    assert ds.host == "localhost"
    assert ds.username == "alice"
    assert ds.password == "secret"
    assert ds.database == "db"
    # New v2 fields default to None
    assert ds.connection_name is None
    assert ds.warehouse is None
    assert ds.role is None


def test_datasource_config_v1_to_v2_dump_emits_current_version() -> None:
    """After load+save round-trip, the version field is the current one."""
    ds = DatasourceConfig.model_validate({"version": 1, "name": "pg", "type": "postgres"})
    dumped = ds.model_dump(mode="json", exclude_none=True)
    assert dumped["version"] == mig.CURRENT_VERSIONS["DatasourceConfig"]


def test_datasource_config_v2_dict_preserves_snowflake_fields() -> None:
    """Loading a v2 dict with the new fields present preserves them."""
    raw = {
        "version": 2,
        "name": "sf",
        "type": "snowflake",
        "connection_name": "default",
        "warehouse": "WH",
        "role": "ROLE",
    }
    ds = DatasourceConfig.model_validate(raw)
    assert ds.connection_name == "default"
    assert ds.warehouse == "WH"
    assert ds.role == "ROLE"


def test_slayer_query_validates_v1_dict() -> None:
    q = SlayerQuery.model_validate({"population": "orders"})
    assert q.version == mig.CURRENT_VERSIONS["SlayerQuery"]


def test_slayer_query_dump_includes_version() -> None:
    q = SlayerQuery(population="orders")
    assert q.model_dump(mode="json", exclude_none=True)["version"] == mig.CURRENT_VERSIONS["SlayerQuery"]


# --- End-to-end: any backend should benefit from migrations ---------------


async def test_yaml_storage_migrates_legacy_model_on_load(monkeypatch: pytest.MonkeyPatch) -> None:
    """A hand-written YAML at a synthetic intermediate version is upgraded on load."""
    next_version = mig.CURRENT_VERSIONS["SlayerModel"] + 1
    monkeypatch.setitem(mig.CURRENT_VERSIONS, "SlayerModel", next_version)
    monkeypatch.setattr(mig, "_REGISTRY", dict(mig._REGISTRY))

    @mig.register_migration("SlayerModel", next_version - 1)
    def _synthetic(data: dict) -> dict:
        data.setdefault("meta", {})["upgraded"] = True
        return data

    with tempfile.TemporaryDirectory() as tmpdir:
        # v4 namespaced layout: only the schema migration runs (layout: test_v4_migration.py).
        models_dir = os.path.join(tmpdir, "models", "ds")
        os.makedirs(models_dir, exist_ok=True)
        legacy_path = os.path.join(models_dir, "orders.yaml")
        with open(legacy_path, "w") as f:
            yaml.dump(
                {"version": next_version - 1, "name": "orders", "sql_table": "orders", "data_source": "ds"},
                f,
            )

        storage = YAMLStorage(base_dir=tmpdir)

        loaded = await storage.get_dataset("orders")
        assert loaded is not None
        assert loaded.version == next_version
        assert loaded.meta == {"upgraded": True}


async def test_sqlite_storage_migrates_legacy_model_on_load(monkeypatch: pytest.MonkeyPatch) -> None:
    """Same end-to-end path, but via SQLiteStorage — proves the hook is at the
    Pydantic layer and not tied to YAML I/O."""
    next_version = mig.CURRENT_VERSIONS["SlayerModel"] + 1
    monkeypatch.setitem(mig.CURRENT_VERSIONS, "SlayerModel", next_version)
    monkeypatch.setattr(mig, "_REGISTRY", dict(mig._REGISTRY))

    @mig.register_migration("SlayerModel", next_version - 1)
    def _synthetic(data: dict) -> dict:
        data.setdefault("meta", {})["upgraded"] = True
        return data

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "slayer.db")
        storage = SQLiteStorage(db_path=db_path)
        legacy_blob = json.dumps(
            {"version": next_version - 1, "name": "orders", "sql_table": "orders", "data_source": "ds"}
        )
        # Insert directly into the v4 composite-PK schema; we're testing the
        # Pydantic-level migration hook, not the SQLite schema migrator.
        with transaction(db_path) as conn:
            conn.execute(
                "INSERT INTO models (data_source, name, data) VALUES (?, ?, ?)",
                ("ds", "orders", legacy_blob),
            )

        loaded = await storage.get_dataset("orders")
        assert loaded is not None
        assert loaded.version == next_version
        assert loaded.meta == {"upgraded": True}


def _dataset_document(base: Path, *, data_source: str, name: str) -> dict:
    """The YAML store's dataset document declaring dataset ``name``, found by content."""
    hits = [doc for p in sorted((base / "semantic_models" / data_source).glob("*.yaml"))
            if isinstance(doc := yaml.safe_load(p.read_text(encoding="utf-8")), dict)
            and (doc.get("dataset") or {}).get("name") == name]
    assert len(hits) == 1, f"dataset document {name!r}: {len(hits)}"
    return hits[0]


def _assert_current(document: dict) -> None:
    """An Ossie dataset document whose ``SLAYER`` entry, when present, is at the current payload version."""
    assert document["version"] == "0.3.0.dev0"
    entry = slayer_entry(document["dataset"])
    assert entry is None or entry["version"] == 4


async def test_yaml_round_trip_preserves_version() -> None:
    with tempfile.TemporaryDirectory() as tmpdir:
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_dataset(SlayerDataset(name="orders", source="orders", data_source="ds"))
        loaded = await storage.get_dataset("orders")
        assert loaded is not None
        assert loaded.version == mig.CURRENT_VERSIONS["SlayerModel"]

        # And confirm it hit the datasource folder as a current dataset document.
        on_disk = await asyncio.to_thread(_dataset_document, Path(tmpdir), data_source="ds", name="orders")
        _assert_current(on_disk)


# --- v1 → v2 migration: dim+measure → columns + fields → measures ---------


def test_model_v1_to_v2_dimensions_only() -> None:
    """A v1 model with only dimensions migrates to v2 columns; measures empty."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 1,
        "name": "orders",
        "sql_table": "orders",
        "dimensions": [
            {"name": "status", "type": "string"},
            {"name": "id", "type": "number", "primary_key": True},
        ],
    })
    assert m.version == mig.CURRENT_VERSIONS["SlayerModel"]
    assert [c.name for c in m.fields] == ["status", "id"]
    assert str(m.fields[0].datatype) == "String"
    assert m.fields[1].name in m.primary_key
    assert m.metrics == []


def test_model_v1_to_v2_measures_only() -> None:
    """A v1 model with only measures migrates to v2 columns with NUMBER default."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 1,
        "name": "orders",
        "sql_table": "orders",
        "measures": [
            {"name": "revenue", "sql": "amount"},
            {"name": "high_value", "sql": "amount", "filter": "amount > 100",
             "allowed_aggregations": ["sum"]},
        ],
    })
    assert m.version == mig.CURRENT_VERSIONS["SlayerModel"]
    assert [c.name for c in m.fields] == ["revenue", "high_value"]
    assert all(str(c.datatype) == "Float" for c in m.fields)
    assert all(c.name not in m.primary_key for c in m.fields)
    assert m.fields[1].filter == "amount > 100"
    assert m.fields[1].allowed_aggregations == ["sum"]
    assert m.metrics == []


def test_model_v1_to_v2_dim_and_measure() -> None:
    """Both lists merge into columns; order preserved (dimensions first)."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 1,
        "name": "orders",
        "sql_table": "orders",
        "dimensions": [{"name": "status"}],
        "measures": [{"name": "revenue", "sql": "amount"}],
    })
    assert [c.name for c in m.fields] == ["status", "revenue"]
    assert m.metrics == []


def test_model_v1_to_v2_collision_raises() -> None:
    """A v1 model with a name in both dimensions and measures raises a clear error."""
    with pytest.raises(ValueError, match="name collision"):
        SlayerDataset.model_validate({
            "data_source": "ds",
            "version": 1,
            "name": "orders",
            "dimensions": [{"name": "amount", "type": "number"}],
            "measures": [{"name": "amount", "sql": "amount"}],
        })


def test_model_v1_to_v2_legacy_type_alias() -> None:
    """Old `type: sum` on a Measure becomes allowed_aggregations=['sum']."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 1,
        "name": "orders",
        "sql_table": "orders",
        "measures": [{"name": "revenue", "sql": "amount", "type": "sum"}],
    })
    col = m.fields[0]
    assert col.name == "revenue"
    assert str(col.datatype) == "Float"  # default after stripping legacy `type: sum`
    assert col.allowed_aggregations == ["sum"]


def test_model_v1_to_v2_legacy_type_alias_respects_explicit_whitelist() -> None:
    """If user already set allowed_aggregations, the legacy type doesn't overwrite it."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 1,
        "name": "orders",
        "sql_table": "orders",
        "measures": [{
            "name": "revenue",
            "sql": "amount",
            "type": "sum",
            "allowed_aggregations": ["sum", "avg"],
        }],
    })
    assert m.fields[0].allowed_aggregations == ["sum", "avg"]


def test_model_v1_detector_handles_non_list_measures() -> None:
    """Malformed `measures` (e.g. a dict) must not crash the v1 detector — it
    should fall through so Pydantic raises the regular validation error."""
    with pytest.raises(Exception) as exc_info:
        SlayerDataset.model_validate({
            "data_source": "ds",
            "version": 1,
            "name": "orders",
            "measures": {"name": "revenue"},  # dict, not list
        })
    # The error should come from Pydantic validation, not a KeyError: 0
    # raised inside the v1 detector while subscripting raw_measures[0].
    assert not isinstance(exc_info.value, KeyError) or exc_info.value.args != (0,)


def test_model_v2_input_is_noop() -> None:
    """A v2 dict passes through migrate() unchanged at the version walker."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 2,
        "name": "orders",
        "sql_table": "orders",
        "columns": [{"name": "status", "type": "string"}],
        "measures": [],
    })
    assert m.version == mig.CURRENT_VERSIONS["SlayerModel"]
    assert [c.name for c in m.fields] == ["status"]


def test_model_forward_version_passes_through() -> None:
    """A v3 dict (future) passes through; Pydantic ignores extras."""
    m = SlayerDataset.model_validate({
        "data_source": "ds",
        "version": 99,
        "name": "orders",
        "sql_table": "orders",
        "columns": [{"name": "status", "type": "string"}],
        "measures": [],
        "future_field": "ignored",
    })
    assert m.version == 99


def test_query_v1_to_v2_fields_renamed() -> None:
    """v1 SlayerQuery `fields` becomes v2 `measures`."""
    q = SlayerQuery.model_validate({
        "version": 1,
        "source_model": "orders",
        "fields": [{"formula": "revenue:sum", "name": "rev"}],
    })
    assert q.version == mig.CURRENT_VERSIONS["SlayerQuery"]
    assert q.metrics is not None
    assert q.metrics[0].metric == "sum(revenue)"
    assert q.metrics[0].alias == "rev"


def test_query_v1_to_v2_both_fields_and_measures_raises() -> None:
    """A v1 query with both keys is unmigratable."""
    with pytest.raises(ValueError, match="both 'fields' and 'measures'"):
        SlayerQuery.model_validate({
            "version": 1,
            "source_model": "orders",
            "fields": [{"formula": "revenue:sum"}],
            "measures": [{"formula": "revenue:avg"}],
        })


def test_query_v1_to_v2_inline_model_extension() -> None:
    """ModelExtension nested in source_model gets its dim/measures merged."""
    q = mig.migrate("SlayerQuery", {
        "version": 1,
        "source_model": {
            "source_name": "orders",
            "dimensions": [{"name": "region", "type": "string"}],
            "measures": [{"name": "revenue", "sql": "amount"}],
        },
        "fields": [{"formula": "revenue:sum"}],
    })
    assert q["version"] == mig.CURRENT_VERSIONS["SlayerQuery"]
    assert q["population"] == "orders"
    (sm,) = q["extensions"]
    assert sm["dataset"] == "orders"
    assert [c["name"] for c in sm["columns"]] == ["region", "revenue"]
    assert sm["metrics"] == []


def test_query_v1_to_v2_inline_slayer_model_dict_migrates() -> None:
    """A v1 query holding a v1 inline SlayerModel dict: the query and the model each migrate."""
    q = mig.migrate("SlayerQuery", {
        "version": 1,
        "source_model": {
            "version": 1,
            "name": "orders",
            "data_source": "demo",
            "sql_table": "orders",
            "dimensions": [{"name": "status"}],
            "measures": [{"name": "revenue", "sql": "amount"}],
        },
        "fields": [{"formula": "revenue:sum"}],
    })
    assert q["metrics"]  # `fields` rename worked
    m = mig.migrate("SlayerModel", q["population"])
    assert m["version"] == mig.CURRENT_VERSIONS["SlayerModel"]
    assert [c["name"] for c in m["fields"]] == ["status", "revenue"]


def test_model_v1_to_v2_source_queries_nested_rename() -> None:
    """``source_queries`` entries are migrated in place at dataset-load time
    so re-saving the dataset doesn't persist the v1 ``fields`` key.
    """
    m = SlayerDataset.model_validate({
        "version": 1,
        "name": "saved",
        "data_source": "demo",
        "source_queries": [{
            "version": 1,
            "source_model": "orders",
            "fields": [{"formula": "revenue:sum", "name": "rev"}],
        }],
    })
    assert m.source_queries is not None
    assert len(m.source_queries) == 1
    # source_queries entries are parsed into SlayerQuery instances by
    # SlayerModel's before-validator after the v1→v2 rename runs.
    inner = m.source_queries[0]
    # After migration the inner query is parsed into a SlayerQuery instance
    # (per SlayerModel.source_queries' BeforeValidator); 'fields' has been
    # renamed to 'measures' and version bumped to current.
    assert isinstance(inner, SlayerQuery)
    assert inner.metrics is not None
    assert inner.metrics[0].metric == "sum(revenue)"
    assert inner.metrics[0].alias == "rev"
    assert inner.version == mig.CURRENT_VERSIONS["SlayerQuery"]


def test_model_v1_to_v2_source_queries_with_inline_extension() -> None:
    """A nested SlayerQuery whose source_model is an inline ModelExtension
    also gets recursively migrated (extension dimensions+measures merged).
    """
    m = mig.migrate("SlayerModel", {
        "version": 1,
        "name": "saved",
        "data_source": "demo",
        "source_queries": [{
            "version": 1,
            "source_model": {
                "source_name": "orders",
                "dimensions": [{"name": "status", "type": "string"}],
                "measures": [{"name": "revenue", "sql": "amount", "type": "number"}],
            },
            "fields": [{"formula": "revenue:sum"}],
        }],
    })
    (inner,) = m["source_queries"]
    assert inner["version"] == mig.CURRENT_VERSIONS["SlayerQuery"]
    assert inner["population"] == "orders"
    (src,) = inner["extensions"]
    # Merged into columns (status from dimensions + revenue from measures)
    assert sorted(c["name"] for c in src["columns"]) == ["revenue", "status"]


def test_model_v2_input_with_source_queries_preserved() -> None:
    """v2 input with already-v2 source_queries entries is left alone."""
    m = SlayerDataset.model_validate({
        "version": 2,
        "name": "saved",
        "data_source": "demo",
        "columns": [],
        "measures": [],
        "source_queries": [{
            "version": 2,
            "source_model": "orders",
            "measures": [{"formula": "revenue:sum", "name": "rev"}],
        }],
    })
    inner = m.source_queries[0]
    assert isinstance(inner, SlayerQuery)
    assert inner.metrics is not None
    assert inner.metrics[0].metric == "sum(revenue)"
    assert inner.metrics[0].alias == "rev"


async def test_v1_yaml_round_trip_to_v2() -> None:
    """Hand-write a v1 YAML, load via storage, observe v2 shape on disk after save."""
    with tempfile.TemporaryDirectory() as tmpdir:
        # First-load type refinement needs a live datasource: a minimal SQLite DB.
        live_db_path = os.path.join(tmpdir, "live.db")
        with open_connection(live_db_path) as live:
            live.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, amount REAL)"
            )
            live.commit()
        ds_dir = os.path.join(tmpdir, "datasources")
        os.makedirs(ds_dir, exist_ok=True)
        with open(os.path.join(ds_dir, "demo.yaml"), "w") as f:  # NOSONAR(S7493) — test fixture: sync I/O is fine
            yaml.dump(
                {"name": "demo", "type": "sqlite", "database": live_db_path, "version": 1},
                f,
            )

        # Legacy flat layout: the v4 layout migrator moves it under models/<data_source>/.
        models_dir = os.path.join(tmpdir, "models")
        os.makedirs(models_dir, exist_ok=True)
        legacy_path = os.path.join(models_dir, "orders.yaml")
        with open(legacy_path, "w") as f:  # NOSONAR(S7493) — test fixture: sync I/O is fine
            yaml.dump({
                "version": 1,
                "name": "orders",
                "data_source": "demo",
                "sql_table": "orders",
                "dimensions": [{"name": "status", "type": "string"}],
                "measures": [{"name": "revenue", "sql": "amount"}],
            }, f)

        engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=tmpdir))
        storage = engine.storage

        try:
            loaded = await storage.get_dataset("orders")
        finally:
            await engine.aclose()
            engine.close()
        assert loaded is not None
        assert loaded.version == mig.CURRENT_VERSIONS["SlayerModel"]
        assert [c.name for c in loaded.fields] == ["status", "revenue"]
        assert loaded.metrics == []

        # Re-save and confirm a current dataset document on disk.
        await storage.save_dataset(loaded)
        on_disk = await asyncio.to_thread(_dataset_document, Path(tmpdir), data_source="demo", name="orders")
        _assert_current(on_disk)
        assert "fields" in on_disk["dataset"]
        assert "dimensions" not in on_disk["dataset"]


async def test_v1_sqlite_round_trip_to_v2() -> None:
    """Same round-trip, but via SQLiteStorage."""
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "slayer.db")
        # First-load type refinement introspects the datasource: a real SQLite DB.
        live_db_path = os.path.join(tmpdir, "live.db")
        with open_connection(live_db_path) as live:
            live.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, amount REAL)"
            )
            live.commit()

        # Build the v3 legacy single-PK schema by hand, drop a v1 row in,
        # then open SQLiteStorage so the schema migrator upgrades to v4.
        with transaction(db_path) as conn:
            conn.execute(
                "CREATE TABLE models (name TEXT PRIMARY KEY, data TEXT NOT NULL)"
            )
            conn.execute(
                "CREATE TABLE datasources (name TEXT PRIMARY KEY, data TEXT NOT NULL)"
            )
            conn.execute(
                "INSERT INTO datasources (name, data) VALUES (?, ?)",
                (
                    "demo",
                    json.dumps({
                        "name": "demo",
                        "type": "sqlite",
                        "database": live_db_path,
                        "version": 1,
                    }),
                ),
            )
        legacy_blob = json.dumps({
            "version": 1,
            "name": "orders",
            "data_source": "demo",
            "sql_table": "orders",
            "dimensions": [{"name": "status", "type": "string"}],
            "measures": [{"name": "revenue", "sql": "amount"}],
        })
        with transaction(db_path) as conn:
            conn.execute(
                "INSERT INTO models (name, data) VALUES (?, ?)",
                ("orders", legacy_blob),
            )

        # Open SQLiteStorage *after* the legacy data is in place so the
        # schema migrator runs the v3 → v4 PK rebuild on real legacy rows.
        engine = SlayerQueryEngine(storage=SQLiteStorage(db_path=db_path))
        try:
            loaded = await engine.storage.get_dataset("orders")
        finally:
            await engine.aclose()
            engine.close()
        assert loaded is not None
        assert loaded.version == mig.CURRENT_VERSIONS["SlayerModel"]
        assert [c.name for c in loaded.fields] == ["status", "revenue"]


# --- v2 → v3 SlayerQuery migration (drops dry_run / explain) -----------------


@pytest.mark.parametrize(
    "v2_payload,expected_dropped",
    [
        ({"version": 2, "source_model": "orders", "dry_run": True}, ["dry_run"]),
        ({"version": 2, "source_model": "orders", "explain": True}, ["explain"]),
        (
            {"version": 2, "source_model": "orders", "dry_run": True, "explain": True},
            ["dry_run", "explain"],
        ),
    ],
)
def test_query_v2_to_v3_drops_legacy_execution_flags(
    v2_payload: dict, expected_dropped: list, caplog
) -> None:
    """v2 SlayerQuery dicts with dry_run/explain are migrated; flags are dropped."""
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")
    with pytest.warns(DeprecationWarning, match="v2.+v3 migration"):
        q = SlayerQuery.model_validate(v2_payload)
    assert q.version == mig.CURRENT_VERSIONS["SlayerQuery"]
    # Fields are gone from the schema entirely
    assert not hasattr(q, "dry_run")
    assert not hasattr(q, "explain")
    # Exactly one warning per migrated query, naming every dropped field
    warnings_emitted = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings_emitted) == 1
    for f in expected_dropped:
        assert f in warnings_emitted[0].message
    # The query identifier appears (here: source_model since name is unset)
    assert "orders" in warnings_emitted[0].message


def test_query_v2_to_v3_names_an_inline_model_without_its_contents(caplog) -> None:
    secret = "alice@example.com"
    inline = {"name": "inline_orders", "sql_table": "orders", "data_source": "ds",
              "fields": [{"name": "email", "datatype": "string"}],
              "metrics": [{"name": "m", "sql": f"COUNT(CASE WHEN email = '{secret}' THEN 1 END)"}]}
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")
    with pytest.warns(DeprecationWarning) as caught:
        mig.migrate("SlayerQuery", {"version": 2, "source_model": inline, "dry_run": True})
    texts = [r.getMessage() for r in caplog.records] + [str(w.message) for w in caught]
    assert any("inline_orders" in t for t in texts), texts
    assert not [t for t in texts if secret in t], texts


def test_query_v2_to_v3_logs_the_query_name_as_an_argument(caplog) -> None:
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")
    with pytest.warns(DeprecationWarning):
        mig.migrate("SlayerQuery", {"version": 2, "name": "private_query", "source_model": "orders", "dry_run": True})
    (record,) = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert ("private_query" in str(record.msg), "private_query" in record.getMessage()) == (False, True)


def test_query_v2_to_v3_no_op_when_neither_present(caplog) -> None:
    """A v2 query without dry_run/explain migrates silently."""
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        q = SlayerQuery.model_validate(
            {"version": 2, "source_model": "orders"}
        )
        deprecations = [w for w in captured if issubclass(w.category, DeprecationWarning)]
    assert q.version == mig.CURRENT_VERSIONS["SlayerQuery"]
    assert deprecations == []
    assert [r for r in caplog.records if r.levelno == logging.WARNING] == []


def test_query_v2_to_v3_uses_name_as_identifier_when_present(caplog) -> None:
    """When the query has a name, the warning identifies it by that name."""
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")
    with pytest.warns(DeprecationWarning):
        SlayerQuery.model_validate({
            "version": 2,
            "name": "stale_query",
            "source_model": "orders",
            "dry_run": True,
        })
    [record] = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert "'stale_query'" in record.message


# --- extra="forbid" regression ------------------------------------------------


def test_slayer_query_v3_extra_forbid_rejects_typo_field() -> None:
    """extra='forbid': a typo raises (``dry_run``/``explain`` are dropped by the v2→v3 migration instead)."""
    with pytest.raises(ValidationError, match="dryrun|extra"):
        SlayerQuery(population="orders", dryrun=True)  # type: ignore[call-arg]


def test_slayer_query_v3_direct_construct_with_dry_run_still_warns() -> None:
    """``SlayerQuery(dry_run=True)`` warns and drops the field rather than raising."""
    with pytest.warns(DeprecationWarning, match="v2.+v3 migration"):
        q = SlayerQuery(population="orders", dry_run=True)  # type: ignore[call-arg]
    assert not hasattr(q, "dry_run")


# --- Engine kwargs across input shapes (dry_run short-circuit) ---------------


async def _build_engine_with_orders(tmpdir: str):
    """Engine over one 'orders' dataset on a postgres datasource (dry_run never connects)."""
    storage = YAMLStorage(base_dir=tmpdir)
    await storage.save_datasource(DatasourceConfig(
        name="ds", type="postgres", host="localhost", port=5432,
        database="db", username="u", password="p",  # NOSONAR(S2068) — test datasource never actually connects (dry_run only)
    ))
    await storage.save_dataset(SlayerDataset(
        name="orders",
        source="public.orders",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    ))
    return SlayerQueryEngine(storage=storage)


async def test_engine_dry_run_kwarg_slayer_query_input() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        engine = await _build_engine_with_orders(tmp)
        q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "count(orders.*)"}]})
        result = await engine.execute(query=q, dry_run=True)
        assert result.data == []
        assert "COUNT(*)" in result.sql


async def test_engine_dry_run_kwarg_dict_input() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        engine = await _build_engine_with_orders(tmp)
        result = await engine.execute(
            query={"population": "orders", "metrics": [{"metric": "count(orders.*)"}]},
            dry_run=True,
        )
        assert result.data == []
        assert "COUNT(*)" in result.sql


async def test_engine_dry_run_kwarg_list_input() -> None:
    """For list input, dry_run applies to the single resulting SQL statement."""
    with tempfile.TemporaryDirectory() as tmp:
        engine = await _build_engine_with_orders(tmp)
        result = await engine.execute(
            query=[
                {"population": "orders", "metrics": [{"metric": "count(orders.*)"}]},
            ],
            dry_run=True,
        )
        assert result.data == []
        assert "COUNT(*)" in result.sql


# --- End-to-end: stale on-disk v2 YAML with dry_run=True still executes -----


async def test_stale_v2_yaml_with_dry_run_inside_source_queries(caplog) -> None:
    """A v2 query-backed dataset saved with a stale nested dry_run=True still executes: the
    v2→v3 migration on load drops the flag."""
    caplog.set_level(logging.WARNING, logger="slayer.storage.v3_migration")

    with tempfile.TemporaryDirectory() as tmpdir:
        engine = await _build_engine_with_orders(tmpdir)
        storage = engine.storage
        # Hand-written into the v4 namespaced layout, bypassing save_model so
        # the stale flag survives to load time.
        models_dir = os.path.join(tmpdir, "models", "ds")
        os.makedirs(models_dir, exist_ok=True)
        stale_yaml_path = os.path.join(models_dir, "stale.yaml")
        with open(stale_yaml_path, "w") as f:  # NOSONAR(S7493) — hermetic test fixture I/O; matches test_v1_yaml_round_trip_to_v2 pattern
            yaml.dump({
                "version": 2,
                "name": "stale",
                "data_source": "ds",
                "source_queries": [{
                    "version": 2,
                    "name": "stale_inner",
                    "source_model": "orders",
                    "measures": [{"formula": "*:count"}],
                    "dry_run": True,
                }],
            }, f)

        # Loading the dataset triggers nested SlayerQuery validation, which
        # fires the v2→v3 migration and drops dry_run with a warning.
        loaded = await storage.get_dataset("stale")
        assert loaded is not None
        assert loaded.source_queries is not None
        # source_queries entries are parsed into SlayerQuery instances by
        # SlayerModel.source_queries' BeforeValidator; v3 SlayerQuery has no
        # dry_run attribute.
        inner = loaded.source_queries[0]
        assert isinstance(inner, SlayerQuery)
        assert not hasattr(inner, "dry_run")
        # The migration warning identifies the inner query by name.
        assert any(
            "'stale_inner'" in r.message
            for r in caplog.records
            if r.levelno == logging.WARNING
        )

        # The engine can now execute the dataset. Pass dry_run=True as a kwarg
        # (which is the new way), which short-circuits to SQL without DB calls.
        result = await engine.execute(query="stale", dry_run=True)
        assert result.data == []
        assert "COUNT(*)" in result.sql


# --- v4 → v5 SlayerModel: legacy DataType values renamed, pseudo-types stripped ---


class TestV4ToV5DictMigration:
    """Dict-level only; DB-introspection refinement is test_storage_type_refinement.py."""

    def test_string_renames_to_text(self) -> None:
        """The v4→v5 step in isolation, so CURRENT_VERSIONS bumps don't cascade here."""
        step = mig._REGISTRY[("SlayerModel", 4)]
        d = step({
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "title", "sql": "title", "type": "string"}],
        })
        assert d["columns"][0]["type"] == "TEXT"

    def test_number_renames_to_double(self) -> None:
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "amount", "sql": "amount", "type": "number"}],
        })
        assert d["fields"][0]["datatype"] == "Float"

    def test_integer_renames_to_int(self) -> None:
        # v4 never shipped INTEGER but we accept lenient input on the path.
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "qty", "sql": "qty", "type": "integer"}],
        })
        assert d["fields"][0]["datatype"] == "Integer"

    def test_time_renames_to_timestamp(self) -> None:
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "ts", "sql": "ts", "type": "time"}],
        })
        assert d["fields"][0]["datatype"] == "DateTime"

    def test_date_renames_to_date(self) -> None:
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "d", "sql": "d", "type": "date"}],
        })
        assert d["fields"][0]["datatype"] == "Date"

    def test_boolean_renames_to_boolean(self) -> None:
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "flag", "sql": "flag", "type": "boolean"}],
        })
        assert d["fields"][0]["datatype"] == "Boolean"

    @pytest.mark.parametrize("pseudo", ["count", "count_distinct", "sum", "avg", "min", "max", "last"])
    def test_pseudo_types_stripped(self, pseudo: str) -> None:
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "weird", "sql": "weird", "type": pseudo}],
        })
        # Field is removed (not present), so Pydantic falls through to default.
        assert "datatype" not in d["fields"][0]

    def test_recurses_into_source_queries_inline_models(self) -> None:
        """Inline ``source_model`` dicts inside ``source_queries`` get the same
        rename treatment so multi-stage models migrate cleanly."""
        d = mig.migrate("SlayerModel", {
            "version": 4,
            "name": "outer",
            "data_source": "ds",
            "source_queries": [
                {
                    "source_model": {
                        "name": "inner",
                        "sql_table": "inner_t",
                        "data_source": "ds",
                        "columns": [{"name": "amount", "sql": "amount", "type": "number"}],
                    },
                    "measures": [{"formula": "amount:sum"}],
                },
            ],
        })
        inner = d["source_queries"][0]["source_model"]
        assert inner["columns"][0]["type"] == "DOUBLE"

    def test_pydantic_load_round_trips(self) -> None:
        """A v4 dict walks the whole chain; only the v4→v5 type renames are pinned here."""
        m = SlayerDataset.model_validate({
            "version": 4,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [
                {"name": "title", "sql": "title", "type": "string"},
                {"name": "amount", "sql": "amount", "type": "number"},
                {"name": "ts", "sql": "ts", "type": "time"},
            ],
        })
        assert (m.fields[0].datatype and m.fields[0].datatype.name) == "STRING"
        assert (m.fields[1].datatype and m.fields[1].datatype.name) == "FLOAT"
        assert (m.fields[2].datatype and m.fields[2].datatype.name) == "DATETIME"

    def test_v5_dict_passes_through_v4_to_v5_step_unchanged(self) -> None:
        """The v4→v5 step is a no-op for v5 input (called directly; the orchestrator never would)."""
        step = mig._REGISTRY[("SlayerModel", 4)]
        d = step({
            "version": 5,
            "name": "items", "sql_table": "items", "data_source": "ds",
            "columns": [{"name": "amount", "sql": "amount", "type": "DOUBLE"}],
        })
        assert d["columns"][0]["type"] == "DOUBLE"


# --- Aliases equal to their reference's parts joined by ``_`` ---------------


def test_current_versions_carry_the_no_op_alias_step() -> None:
    assert {e: mig.CURRENT_VERSIONS[e] for e in ("SlayerQuery", "SlayerModel", "Memory")} == {
        "SlayerQuery": 26, "SlayerModel": 37, "Memory": 20}


@pytest.mark.parametrize(("entity", "source_version"), [("SlayerQuery", 25), ("SlayerModel", 36), ("Memory", 19)])
def test_the_no_op_alias_steps_are_stored_only(entity: str, source_version: int) -> None:
    assert (entity, source_version) in mig._REGISTRY
    assert (entity, source_version) in mig._STORED_ONLY
