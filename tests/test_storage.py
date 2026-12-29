"""Tests for YAML storage."""

import os
import stat
import tempfile
from pathlib import Path

import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.errors import UnresolvedEnvironmentVariableError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.storage import atomic_write as atomic_write_module
from slayer.storage import yaml_storage as yaml_storage_module
from slayer.storage.yaml_storage import YAMLStorage


@pytest.fixture
def storage() -> YAMLStorage:
    with tempfile.TemporaryDirectory() as tmpdir:
        yield YAMLStorage(base_dir=tmpdir)


@pytest.fixture
def sample_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="test_dataset",
        source="public.test_table",
        data_source="test_ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="revenue", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )


@pytest.fixture
def sample_datasource() -> DatasourceConfig:
    return DatasourceConfig(
        name="test_ds",
        type="postgres",
        host="localhost",
        port=5432,
        database="testdb",
        username="user",
        password="pass",
    )


_OTHER_DOCUMENT = """\
version: 0.3.0.dev0
name: sales
datasets:
  - name: other
    source: other
    fields:
      - name: id
        expression: {sql: id}
        datatype: String
"""


def _yaml_dump_raises(data, **kwargs):
    """Stand-in for ``yaml.dump`` that fails before any bytes are written,
    exercising the serialize-first guarantee (destination stays untouched)."""
    raise OSError("simulated disk full")


def _dataset_document_path(storage: YAMLStorage, *, data_source: str, name: str) -> str:
    """The dataset document declaring dataset ``name``, found by content."""
    root = Path(storage.base_dir) / "semantic_models" / data_source
    hits = [p for p in sorted(root.glob("*.yaml"))
            if isinstance(doc := yaml.safe_load(p.read_text(encoding="utf-8")), dict)
            and (doc.get("dataset") or {}).get("name") == name]
    assert len(hits) == 1, f"dataset document {name!r}: {hits}"
    return str(hits[0])


def _replace_fails_under(monkeypatch: pytest.MonkeyPatch, root: str) -> None:
    """Every atomic install of a file under ``root`` fails before the destination changes."""
    for op in ("replace", "rename"):
        original = getattr(os, op)

        def run(src, dst, *args, _original=original, **kwargs):
            if str(Path(dst).resolve()).startswith(str(Path(root).resolve())):
                raise OSError("simulated disk full")
            return _original(src, dst, *args, **kwargs)

        monkeypatch.setattr(os, op, run)


def test_atomic_write_preserves_permissions(tmp_path) -> None:
    existing = tmp_path / "existing.yaml"
    existing.write_text("old")
    existing.chmod(0o640)
    yaml_storage_module._atomic_write_text(path=str(existing), text="new")
    assert stat.S_IMODE(existing.stat().st_mode) == 0o640

    created = tmp_path / "created.yaml"
    old_umask = os.umask(0)
    try:
        yaml_storage_module._atomic_write_text(path=str(created), text="new")
    finally:
        os.umask(old_umask)
    assert stat.S_IMODE(created.stat().st_mode) == 0o600


def test_atomic_write_success_leaves_no_temp(tmp_path) -> None:
    path = tmp_path / "model.yaml"
    yaml_storage_module._atomic_write_text(path=str(path), text="one")
    yaml_storage_module._atomic_write_text(path=str(path), text="two")
    assert path.read_text() == "two"
    assert list(tmp_path.iterdir()) == [path]


def test_atomic_write_long_basename(tmp_path) -> None:
    # A basename near NAME_MAX must still write: the temp prefix is truncated
    # so mkstemp's random suffix can't overflow the directory's limit.
    name_max = os.pathconf(str(tmp_path), "PC_NAME_MAX")
    path = tmp_path / (("m" * (name_max - len(".yaml"))) + ".yaml")
    yaml_storage_module._atomic_write_text(path=str(path), text="new")
    assert path.read_text() == "new"
    assert list(tmp_path.iterdir()) == [path]


def test_atomic_write_long_multibyte_basename(tmp_path) -> None:
    # NAME_MAX is a BYTE limit: a valid multibyte destination whose char count
    # stays under a char-based budget can still overflow it in bytes. The temp
    # prefix must truncate on byte boundaries so mkstemp doesn't ENAMETOOLONG.
    name_max = os.pathconf(str(tmp_path), "PC_NAME_MAX")
    suffix = ".yaml"
    body = "é" * ((name_max - len(suffix)) // len("é".encode()))  # 2-byte chars
    basename = body + suffix
    assert len(basename.encode()) <= name_max  # destination itself is valid
    path = tmp_path / basename
    yaml_storage_module._atomic_write_text(path=str(path), text="new")
    assert path.read_text() == "new"
    assert list(tmp_path.iterdir()) == [path]


def test_atomic_write_dir_sync_failure_does_not_fail_write(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    # The post-replace directory sync is best-effort: a failure there (here the
    # dir-fd close) must not turn an already-installed write into a raised error.
    path = tmp_path / "model.yaml"
    path.write_text("old")
    real_close = os.close

    def _close_raises(fd):
        real_close(fd)
        raise OSError("simulated dir-fd close failure")

    monkeypatch.setattr(atomic_write_module.os, "close", _close_raises)
    atomic_write_module._atomic_write_text(path=str(path), text="new")  # must not raise
    assert path.read_text() == "new"


def test_atomic_write_cleanup_error_does_not_mask_original(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "model.yaml"
    path.write_text("old")

    def failing_fsync(_fd):
        raise OSError("simulated fsync failure")

    def failing_remove(_target):
        raise PermissionError("cleanup unlink blocked")

    monkeypatch.setattr(atomic_write_module.os, "fsync", failing_fsync)
    monkeypatch.setattr(atomic_write_module.os, "remove", failing_remove)
    # The real failure (fsync) must surface, not the cleanup unlink error.
    target = str(path)
    with pytest.raises(OSError, match="simulated fsync failure"):
        yaml_storage_module._atomic_write_text(path=target, text="new")
    assert path.read_text() == "old"


def test_atomic_write_failure_preserves_target_and_cleans_temp(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = tmp_path / "model.yaml"
    path.write_text("old")
    real_fdopen = os.fdopen

    class PartialWriter:
        def __init__(self, fd, *args, **kwargs):
            self.file = real_fdopen(fd, *args, **kwargs)

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback):
            self.file.close()

        def write(self, text):
            self.file.write(text[:1])
            self.file.flush()
            raise OSError("simulated temp-file write failure")

    monkeypatch.setattr(yaml_storage_module.os, "fdopen", PartialWriter)
    target = str(path)
    with pytest.raises(OSError, match="simulated temp-file write failure"):
        yaml_storage_module._atomic_write_text(path=target, text="new")

    assert path.read_text() == "old"
    assert list(tmp_path.iterdir()) == [path]


class TestModelStorage:
    async def test_save_and_get(self, storage: YAMLStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        loaded = await storage.get_dataset("test_dataset")
        assert loaded is not None
        assert loaded.name == "test_dataset"
        assert loaded.source_table() == "public.test_table"
        assert len(loaded.fields) == 3
        assert loaded.metrics == []

    async def test_list_models(self, storage: YAMLStorage, sample_dataset: SlayerDataset) -> None:
        assert await storage.list_datasets() == []
        await storage.save_dataset(sample_dataset)
        assert await storage.list_datasets() == ["test_dataset"]

    async def test_delete_model(self, storage: YAMLStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        assert await storage.delete_dataset("test_dataset") is True
        assert await storage.get_dataset("test_dataset") is None
        assert await storage.delete_dataset("nonexistent") is False

    async def test_get_nonexistent(self, storage: YAMLStorage) -> None:
        assert await storage.get_dataset("nonexistent") is None

    async def test_update_model(self, storage: YAMLStorage, sample_dataset: SlayerDataset) -> None:
        await storage.save_dataset(sample_dataset)
        sample_dataset.description = "Updated description"
        await storage.save_dataset(sample_dataset)
        loaded = await storage.get_dataset("test_dataset")
        assert loaded.description == "Updated description"

    async def test_failed_update_preserves_model(
        self,
        storage: YAMLStorage,
        sample_dataset: SlayerDataset,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await storage.save_dataset(sample_dataset)
        path = _dataset_document_path(storage, data_source="test_ds", name="test_dataset")
        original = open(path).read()  # NOSONAR(S7493) — sync fixture I/O is intentional

        _replace_fails_under(monkeypatch, os.path.dirname(path))
        replacement = sample_dataset.model_copy(update={"description": "lost update"})
        with pytest.raises(OSError, match="simulated disk full"):
            await storage.save_dataset(replacement)

        assert open(path).read() == original  # NOSONAR(S7493) — sync fixture I/O is intentional
        reloaded = await storage.get_dataset("test_dataset")
        assert reloaded is not None
        assert reloaded.description is None

    async def test_failed_sample_update_preserves_model(
        self,
        storage: YAMLStorage,
        sample_dataset: SlayerDataset,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await storage.save_dataset(sample_dataset)
        path = _dataset_document_path(storage, data_source="test_ds", name="test_dataset")
        original = open(path).read()  # NOSONAR(S7493) — sync fixture I/O is intentional

        _replace_fails_under(monkeypatch, os.path.dirname(path))
        with pytest.raises(OSError, match="simulated disk full"):
            await storage.update_field_sampled(
                data_source="test_ds",
                dataset_name="test_dataset",
                field_name="name",
                sampled="2026-08-21T00:00:00Z",
                sampled_values=["alice"],
                distinct_count=1,
            )

        assert open(path).read() == original  # NOSONAR(S7493) — sync fixture I/O is intentional
        reloaded = await storage.get_dataset("test_dataset")
        assert reloaded is not None
        assert reloaded.fields[1].sampled is None

    async def _corrupted_dataset_document_isolates_its_model(self, storage: YAMLStorage,
                                                             sample_dataset: SlayerDataset, text: str) -> None:
        await storage.save_dataset(sample_dataset)
        await storage.save_semantic_model_text(data_source="test_ds", name="sales", text=_OTHER_DOCUMENT)
        path = _dataset_document_path(storage, data_source="test_ds", name="test_dataset")
        with open(path, "w", encoding="utf-8") as f:  # NOSONAR(S7493) — test corrupts a local fixture file
            f.write(text)

        loaded, errs = await storage.load_datasets(data_source="test_ds")
        assert {d.name for d in loaded} == {"other"}
        failures = {e.name: e.cause_text for e in errs if e.kind == "semantic_model"}
        assert set(failures) == {"test_ds"}
        assert os.path.basename(path) in failures["test_ds"]
        assert await storage.get_dataset("other", data_source="test_ds") is not None

    async def test_an_empty_dataset_document_isolates_its_model(
        self, storage: YAMLStorage, sample_dataset: SlayerDataset
    ) -> None:
        """A zero-byte dataset document (interrupted write) is not a dataset document."""
        await self._corrupted_dataset_document_isolates_its_model(storage, sample_dataset, "")

    async def test_a_truncated_dataset_document_isolates_its_model(
        self, storage: YAMLStorage, sample_dataset: SlayerDataset
    ) -> None:
        """A dataset document cut off mid-write is invalid YAML."""
        await self._corrupted_dataset_document_isolates_its_model(
            storage, sample_dataset, 'version: 0.3.0.dev0\ndataset:\n  name: "test_dataset\n  fields:\n')


class TestDatasourceStorage:
    async def test_save_and_get(self, storage: YAMLStorage, sample_datasource: DatasourceConfig) -> None:
        await storage.save_datasource(sample_datasource)
        loaded = await storage.get_datasource("test_ds")
        assert loaded is not None
        assert loaded.name == "test_ds"
        assert loaded.type == "postgres"
        assert loaded.host == "localhost"

    async def test_list_datasources(self, storage: YAMLStorage, sample_datasource: DatasourceConfig) -> None:
        assert await storage.list_datasources() == []
        await storage.save_datasource(sample_datasource)
        assert await storage.list_datasources() == ["test_ds"]

    async def test_delete_datasource(self, storage: YAMLStorage, sample_datasource: DatasourceConfig) -> None:
        await storage.save_datasource(sample_datasource)
        assert await storage.delete_datasource("test_ds") is True
        assert await storage.get_datasource("test_ds") is None

    async def test_failed_update_preserves_datasource(
        self,
        storage: YAMLStorage,
        sample_datasource: DatasourceConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await storage.save_datasource(sample_datasource)
        path = os.path.join(storage.datasources_dir, "test_ds.yaml")
        original = open(path).read()  # NOSONAR(S7493) — sync fixture I/O is intentional

        monkeypatch.setattr("slayer.storage.atomic_write.yaml.dump", _yaml_dump_raises)
        replacement = sample_datasource.model_copy(update={"database": "lost-update"})
        with pytest.raises(OSError, match="simulated disk full"):
            await storage.save_datasource(replacement)

        assert open(path).read() == original  # NOSONAR(S7493) — sync fixture I/O is intentional
        assert (await storage.get_datasource("test_ds")).database == "testdb"

    async def test_failed_priority_update_preserves_priority(
        self,
        storage: YAMLStorage,
        sample_datasource: DatasourceConfig,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await storage.save_datasource(sample_datasource)
        await storage.set_datasource_priority(["test_ds"])
        original = open(storage._priority_path).read()  # NOSONAR(S7493) — sync fixture I/O is intentional

        monkeypatch.setattr("slayer.storage.atomic_write.yaml.dump", _yaml_dump_raises)
        with pytest.raises(OSError, match="simulated disk full"):
            await storage.set_datasource_priority([])

        assert open(storage._priority_path).read() == original  # NOSONAR(S7493) — sync fixture I/O is intentional
        assert await storage.get_datasource_priority() == ["test_ds"]

    async def test_env_var_reference_kept_on_read(self, storage: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("TEST_DB_HOST", "resolved-host")
        ds = DatasourceConfig(name="env_ds", type="postgres", host="${TEST_DB_HOST}")
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("env_ds")
        assert loaded is not None
        assert loaded.host == "${TEST_DB_HOST}"

    async def test_malformed_yaml_raises_valueerror(self, storage: YAMLStorage) -> None:
        path = os.path.join(storage.datasources_dir, "bad.yaml")
        with open(path, "w") as f:
            f.write("name: bad\ntype: [unclosed\n")
        with pytest.raises(ValueError, match="Datasource 'bad': invalid YAML"):
            await storage.get_datasource("bad")

    async def test_invalid_config_raises_valueerror(self, storage: YAMLStorage) -> None:
        path = os.path.join(storage.datasources_dir, "bad_type.yaml")
        with open(path, "w") as f:
            f.write("name: bad_type\nport: not_a_number\n")
        with pytest.raises(ValueError, match="Datasource 'bad_type': invalid config"):
            await storage.get_datasource("bad_type")

    async def test_unresolved_env_var_kept_on_read_raises_on_connect(self, storage: YAMLStorage) -> None:
        ds = DatasourceConfig(
            name="missing_env", type="postgres", host="${NONEXISTENT_VAR_12345}"
        )
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("missing_env")
        assert loaded is not None
        assert loaded.host == "${NONEXISTENT_VAR_12345}"
        with pytest.raises(UnresolvedEnvironmentVariableError, match="NONEXISTENT_VAR_12345"):
            SlayerSQLClient(datasource=loaded).connection_url()

    async def test_malformed_datasource_does_not_break_list(self, storage: YAMLStorage) -> None:
        path = os.path.join(storage.datasources_dir, "bad.yaml")
        with open(path, "w") as f:
            f.write("name: bad\ntype: [unclosed\n")
        names = await storage.list_datasources()
        assert "bad" in names
