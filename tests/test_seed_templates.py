"""Copy-on-use templates: ``seeded_exec_engine`` and ``access_store`` build once per content key, copy per use."""

from __future__ import annotations

import functools
import re
import uuid
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.embeddings import client as embedding_client
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_conn import transaction
from tests import _dataset_access_fixtures as access
from tests._dataset_access_fixtures import DS, AccessStore, access_store, must_get
from tests._engine_helpers import seed_tables, seeded_exec_engine

DIALECTS = ("sqlite", "duckdb")
ACCESS_COMBOS = (("yaml", "sqlite"), ("sqlite", "duckdb"))
SEED_CALLS: Counter[str] = Counter()
_SEED_PATH = re.compile(rb"[^\s'\"\x00]*seed\.(?:db|duckdb)")
_ACME_PATH = re.compile(rb"[^\s'\"\x00]*acme\.(?:db|duckdb)")


def _rows(db_path: str, *, rows: int) -> None:
    seed_tables(db_path, {"t": ("id INTEGER, v DOUBLE", [(i, float(i)) for i in range(rows)])})


def seed_rows(db_path: str, rows: int = 3) -> None:
    SEED_CALLS["rows"] += 1
    _rows(db_path, rows=rows)


def seed_rows_kw(db_path: str, *, rows: int = 3) -> None:
    SEED_CALLS["rows_kw"] += 1
    _rows(db_path, rows=rows)


def seed_with_sidecar(db_path: str) -> None:
    SEED_CALLS["sidecar"] += 1
    _rows(db_path, rows=3)
    Path(db_path).with_name("sidecar.bin").write_bytes(b"side")


def tagged_seed(db_path: str, *, tag: str) -> None:
    SEED_CALLS[tag] += 1
    _rows(db_path, rows=3)


def _uniq() -> str:
    return f"tpl_{uuid.uuid4().hex[:10]}"


def _dataset(ds: str, *, name: str = "t", label: bool = False) -> SlayerDataset:
    fields = [DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
              DatasetField(name="v", datatype=DataType.FLOAT)]
    if label:
        fields.append(DatasetField(name="label", datatype=DataType.STRING, expression="'x'"))
    return SlayerDataset(name=name, sql_table="t", data_source=ds, fields=fields)


async def _row_count(engine: SlayerQueryEngine) -> int:
    return len((await engine.execute({"population": "t", "dimensions": ["t.id"]})).data)


def _insert_row(db_path: str) -> None:
    with duckdb.connect(db_path) if db_path.endswith(".duckdb") else transaction(db_path) as con:
        con.execute("INSERT INTO t VALUES (99, 99.0)")


def _paths_named(root: Path, *, pattern: re.Pattern[bytes], skip_prefix: str) -> set[str]:
    """Every path matching ``pattern`` written in any file under ``root``, the database files themselves excepted."""
    return {
        match.decode()
        for f in root.rglob("*") if f.is_file() and not f.name.startswith(skip_prefix)
        for match in pattern.findall(f.read_bytes())
    }


async def _use(**kwargs: Any) -> int:
    async with seeded_exec_engine(**kwargs) as (engine, _):
        return await _row_count(engine)


class TestSeededExecEngine:
    async def test_one_build_per_key(self) -> None:
        for dialect in DIALECTS:
            ds = _uniq()
            before = SEED_CALLS["rows"]
            for _ in range(2):
                assert await _use(dialect=dialect, seed=seed_rows, datasets=[_dataset(ds)], datasource=ds) == 3
            assert SEED_CALLS["rows"] - before == 1, dialect

    async def test_each_key_part_builds_its_own_template(self) -> None:
        ds, other = _uniq(), _uniq()
        base: dict[str, Any] = {"dialect": "sqlite", "seed": seed_rows, "datasets": [_dataset(ds)], "datasource": ds}
        variants = [
            base,
            {**base, "dialect": "duckdb"},
            {**base, "datasets": [_dataset(ds, label=True)]},
            {**base, "datasource": other, "datasets": [_dataset(other)]},
            {**base, "validate": True},
            {**base, "datasource_fields": {"description": "another"}},
        ]
        before = SEED_CALLS["rows"]
        for kwargs in [*variants, *variants]:
            assert await _use(**kwargs) == 3
        assert SEED_CALLS["rows"] - before == len(variants)

    async def test_changed_defaults_build_their_own_template(self, monkeypatch: pytest.MonkeyPatch) -> None:
        ds = _uniq()
        kwargs: dict[str, Any] = {"dialect": "sqlite", "datasets": [_dataset(ds)], "datasource": ds}
        assert await _use(seed=seed_rows, **kwargs) == 3
        assert await _use(seed=seed_rows_kw, **kwargs) == 3
        monkeypatch.setattr(seed_rows, "__defaults__", (5,))
        monkeypatch.setattr(seed_rows_kw, "__kwdefaults__", {"rows": 4})
        assert await _use(seed=seed_rows, **kwargs) == 5
        assert await _use(seed=seed_rows_kw, **kwargs) == 4

    async def test_uncacheable_seeds_are_built_every_use(self) -> None:
        ds = _uniq()
        rows = 3

        def local_seed(db_path: str) -> None:
            SEED_CALLS["local"] += 1
            _rows(db_path, rows=3)

        def closure_seed(db_path: str) -> None:
            SEED_CALLS["closure"] += 1
            _rows(db_path, rows=rows)

        seeds: dict[str, Callable[[str], None]] = {
            "local": local_seed,
            "closure": closure_seed,
            "lambda": lambda db_path: tagged_seed(db_path, tag="lambda"),
            "partial": functools.partial(tagged_seed, tag="partial"),
        }
        before = Counter(SEED_CALLS)
        for seed in seeds.values():
            for _ in range(2):
                assert await _use(dialect="sqlite", seed=seed, datasets=[_dataset(ds)], datasource=ds) == 3
        assert {tag: SEED_CALLS[tag] - before[tag] for tag in seeds} == dict.fromkeys(seeds, 2)

    async def test_uncached_use_builds_every_time(self) -> None:
        ds = _uniq()
        before = SEED_CALLS["rows"]
        for _ in range(2):
            assert await _use(dialect="sqlite", seed=seed_rows, datasets=[_dataset(ds)], datasource=ds, cache=False) == 3
        assert SEED_CALLS["rows"] - before == 2

    async def test_each_use_gets_a_private_copy(self) -> None:
        for dialect in DIALECTS:
            ds = _uniq()
            kwargs: dict[str, Any] = {"dialect": dialect, "seed": seed_rows, "datasets": [_dataset(ds)], "datasource": ds}
            async with seeded_exec_engine(**kwargs) as (first, first_db), seeded_exec_engine(**kwargs) as (second, second_db):
                assert first_db != second_db
                _insert_row(first_db)
                await first.storage.save_dataset(_dataset(ds, name="extra"), _validate=False)
                assert await _row_count(first) == 4
                assert await _row_count(second) == 3
                assert await second.storage.get_dataset("extra", data_source=ds) is None
            async with seeded_exec_engine(**kwargs) as (third, _):
                assert await _row_count(third) == 3, dialect
                assert await third.storage.get_dataset("extra", data_source=ds) is None

    async def test_the_whole_template_directory_is_copied(self) -> None:
        for dialect in DIALECTS:
            ds = _uniq()
            for _ in range(2):
                async with seeded_exec_engine(dialect=dialect, seed=seed_with_sidecar, datasets=[_dataset(ds)],
                                              datasource=ds) as (_, db_path):
                    assert Path(db_path).with_name("sidecar.bin").read_bytes() == b"side", dialect

    async def test_a_copy_names_only_its_own_database(self) -> None:
        for dialect in DIALECTS:
            ds = _uniq()
            for _ in range(2):
                async with seeded_exec_engine(dialect=dialect, seed=seed_rows, datasets=[_dataset(ds)],
                                              datasource=ds) as (engine, db_path):
                    config = await engine.storage.get_datasource(ds)
                    assert config is not None
                    assert config.database == db_path
                    found = _paths_named(Path(db_path).parent, pattern=_SEED_PATH, skip_prefix="seed.")
                    assert found <= {db_path}, dialect


async def _snapshot(storage: StorageBackend) -> dict[str, Any]:
    loaded, unloaded = await storage.load_datasets(data_source=DS)
    config = await storage.get_datasource(DS)
    assert config is not None
    return {
        "datasets": sorted(await storage.list_datasets(DS)),
        "loaded": sorted(m.model_dump_json() for m in loaded),
        "unloaded": sorted(e.name for e in unloaded),
        "memories": sorted(m.model_dump_json(exclude={"created_at"}) for m in await storage.list_memories()),
        "embeddings": sorted(e.canonical_id for e in await storage.list_embeddings(
            embedding_model_name=embedding_client.current_model())),
        "datasource": config.model_dump(exclude={"database"}),
    }


class TestAccessStore:
    @pytest.mark.parametrize("unloadable", [True, False])
    async def test_a_copy_equals_a_fresh_build(self, unloadable: bool) -> None:
        for backend, dialect in ACCESS_COMBOS:
            async with access_store(backend=backend, dialect=dialect, unloadable=unloadable) as cached, \
                    access_store(backend=backend, dialect=dialect, unloadable=unloadable, cache=False) as fresh:
                assert await _snapshot(cached.storage) == await _snapshot(fresh.storage), (backend, dialect)

    async def test_at_most_one_build_per_key(self, monkeypatch: pytest.MonkeyPatch) -> None:
        calls: list[str] = []
        original = access._seed

        def counted(db_path: str, *, dialect: str) -> None:
            calls.append(dialect)
            original(db_path, dialect=dialect)

        monkeypatch.setattr(access, "_seed", counted)
        for backend, dialect in ACCESS_COMBOS:
            calls.clear()
            for _ in range(2):
                async with access_store(backend=backend, dialect=dialect):
                    pass
            assert len(calls) <= 1, (backend, dialect)
            calls.clear()
            for _ in range(2):
                async with access_store(backend=backend, dialect=dialect, cache=False):
                    pass
            assert calls == [dialect, dialect], backend

    async def test_each_use_gets_a_private_copy(self) -> None:
        for backend, dialect in ACCESS_COMBOS:
            async with access_store(backend=backend, dialect=dialect) as first, \
                    access_store(backend=backend, dialect=dialect) as second:
                assert first.base != second.base
                await first.storage.delete_dataset("pub", data_source=DS)
                assert await first.storage.get_dataset("pub", data_source=DS) is None
                await must_get(second.storage, "pub")
            async with access_store(backend=backend, dialect=dialect) as third:
                await must_get(third.storage, "pub")

    async def test_a_copy_holds_embeddings_for_the_current_model(self, monkeypatch: pytest.MonkeyPatch) -> None:
        backend, dialect = ACCESS_COMBOS[0]
        async with access_store(backend=backend, dialect=dialect, unloadable=False):
            pass
        monkeypatch.setenv(embedding_client.SLAYER_EMBEDDING_MODEL_ENV, "test/another-model")
        async with access_store(backend=backend, dialect=dialect, unloadable=False) as s:
            assert await s.storage.list_embeddings(embedding_model_name="test/another-model")

    async def test_a_copy_names_only_its_own_database(self) -> None:
        for backend, dialect in ACCESS_COMBOS:
            for _ in range(2):
                async with access_store(backend=backend, dialect=dialect) as s:
                    await _assert_own_database(s)


async def _assert_own_database(s: AccessStore) -> None:
    config = await s.storage.get_datasource(DS)
    assert config is not None
    assert config.database == s.db_path
    assert Path(s.db_path).parent == Path(s.base)
    assert _paths_named(Path(s.base), pattern=_ACME_PATH, skip_prefix="acme.") <= {s.db_path}, (s.backend, s.dialect)
