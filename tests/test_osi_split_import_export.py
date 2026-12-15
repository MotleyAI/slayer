"""Spec: importers/osi-import (Split models import; a split document imports in its layout) and importers/osi-export
(A split export writes a model folder)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.osi.exporter import OsiExportError, export_osi
from slayer.osi.importer import OsiImportResult, import_osi
from slayer.storage.base import StorageBackend
from slayer.storage.stored_layout import DATASET_SUFFIX, MODEL_SUFFIX, Folder, file_name, iri_of, resolve
from tests._cli_inprocess import run_cli_in_process
from tests._dev2243_fixtures import DS, STORAGES, dataset, document_engine, document_text, field, make_storage, metric, \
    relationship
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import (
    PR827, dataset_documents, model_documents, reference, snapshot, table_dataset, texts, validate_dataset_document,
    validate_split_model,
)

VERSION = "0.3.0.dev0"
TPCDS_SPLIT = PR827 / "examples" / "tpcds_split"
TPCDS_FLAT = PR827 / "examples" / "tpcds_semantic_model.yaml"

ORDERS = dataset("orders", primary_key=["order_id"], metrics=[metric("total_revenue", "SUM(amount)")],
                 fields=[field("order_id"), field("customer_id"), field("amount", datatype="Float")])
CUSTOMERS = dataset("customers", primary_key=["customer_id"], fields=[field("customer_id"), field("region")])
TO_CUSTOMERS = relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                            to_columns=["customer_id"])
#: A flat ``sales`` whose datasets are in name order, as every export orders them.
SOURCE = document_text(name="sales", description="Orders and customers.", datasets=[CUSTOMERS, ORDERS],
                       relationships=[TO_CUSTOMERS],
                       metrics=[metric("revenue_per_customer",
                                       "AGG(orders.total_revenue) / COUNT(DISTINCT customers.customer_id)")])


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def dataset_doc_text(entry: dict[str, Any], *, version: str = VERSION, comment: str | None = None) -> str:
    head = f"# {comment}\n" if comment else ""
    return head + yaml.safe_dump({"version": version, "dataset": entry}, sort_keys=False)


def split_model_text(name: str, *, datasets: list[dict[str, Any]], comment: str | None = None, **extra: Any) -> str:
    head = f"# {comment}\n" if comment else ""
    return head + yaml.safe_dump({"version": VERSION, "name": name, **extra, "datasets": datasets}, sort_keys=False)


def write_files(directory: Path, files: dict[str, str]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    for name, text in files.items():
        (directory / name).write_text(text, encoding="utf-8")
    return directory


def sales_split_files() -> dict[str, str]:
    """A split ``sales`` folder: its model document and two dataset documents, each with a comment."""
    return {
        "sales.semantic_model.yaml": split_model_text(
            "sales", comment="split sales", description="Orders and customers.",
            datasets=[reference("orders"), reference("customers")], relationships=[TO_CUSTOMERS]),
        "orders.dataset.yaml": dataset_doc_text(ORDERS, comment="orders of sales"),
        "customers.dataset.yaml": dataset_doc_text(CUSTOMERS, comment="customers of sales"),
    }


async def offline_storage(kind: str, base: Path, monkeypatch: pytest.MonkeyPatch) -> StorageBackend:
    """A storage whose datasource's database is absent; any client construction fails."""
    storage = make_storage(kind, base)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(base / "absent.duckdb")))
    monkeypatch.setattr(SlayerQueryEngine, "client_for", _no_database)
    return storage


def _no_database(_self: SlayerQueryEngine, _datasource: DatasourceConfig) -> Any:
    raise AssertionError("database accessed")


def folder_texts(directory: Path) -> dict[str, str]:
    return {p.name: p.read_text(encoding="utf-8") for p in sorted(directory.iterdir()) if p.is_file()}


def model_file_of(files: dict[str, str]) -> str:
    [model] = [f for f, t in files.items() if "dataset" not in yaml.safe_load(t)]
    return model


def resolved_folder(directory: Path) -> dict[str, Any]:
    """The document the folder's one model document resolves to."""
    files = folder_texts(directory)
    return resolve(Folder(data_source=DS, texts=files), model_file_of(files)).document


def the_refusal(result: OsiImportResult) -> tuple[str, str]:
    """The one refused file's name and its reasons joined."""
    assert len(result.refused) == 1, result.refused
    return Path(result.refused[0].file).name, "\n".join(result.refused[0].reasons)


async def split_export(engine: SlayerQueryEngine, out: Path) -> Any:
    return await export_osi(engine=engine, datasource=DS, layout="split", out=out)


# --------------------------------------------------------------------------- #
# Split models import
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_split_folder_imports(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    files = sales_split_files()
    result = await import_osi(storage=storage, path=write_files(tmp_path / "in", files), data_source=DS)
    assert result.refused == []
    assert result.stored == ["sales"]
    assert texts(kind, tmp_path) == files
    for name in ("orders", "customers"):
        found = await storage.get_dataset(name, data_source=DS)
        assert found is not None
        assert found.semantic_model == "sales"


async def test_a_split_model_given_as_its_file_imports(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage("yaml", tmp_path, monkeypatch)
    files = sales_split_files()
    source = write_files(tmp_path / "in", files)
    result = await import_osi(storage=storage, path=source / "sales.semantic_model.yaml", data_source=DS)
    assert result.refused == []
    assert result.stored == ["sales"]
    assert texts("yaml", tmp_path) == files


async def test_an_unreadable_unrelated_sibling_does_not_block_a_split_import(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage("yaml", tmp_path, monkeypatch)
    source = write_files(tmp_path / "in", sales_split_files())
    (source / "notes.yml").write_bytes(b"\xff\xfe not utf-8")
    result = await import_osi(storage=storage, path=source / "sales.semantic_model.yaml", data_source=DS)
    assert result.refused == []
    assert result.stored == ["sales"]


async def test_a_folder_holding_a_non_utf8_file_refuses_only_that_file(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage("yaml", tmp_path, monkeypatch)
    source = write_files(tmp_path / "in", sales_split_files())
    (source / "notes.yml").write_bytes(b"\xff\xfe not utf-8")
    result = await import_osi(storage=storage, path=source, data_source=DS)
    assert result.stored == ["sales"]
    assert [Path(r.file).name for r in result.refused] == ["notes.yml"]


async def test_the_cli_imports_a_split_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    await offline_storage("yaml", tmp_path, monkeypatch)
    files = sales_split_files()
    source = write_files(tmp_path / "in", files)
    result = run_cli_in_process(["import-osi", str(source), "--datasource", DS, "--storage", str(tmp_path / "store")])
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Stored semantic model: sales" in result.stdout
    assert texts("yaml", tmp_path) == files


@pytest.mark.parametrize("kind", STORAGES)
async def test_upstreams_split_example_imports(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    result = await import_osi(storage=storage, path=TPCDS_SPLIT, data_source=DS)
    assert result.refused == []
    flat = yaml.safe_load(TPCDS_FLAT.read_text(encoding="utf-8"))
    assert result.stored == [flat["name"]]
    found = await storage.semantic_model_document(flat["name"], DS)
    assert found is not None
    assert found[1] == flat
    assert texts(kind, tmp_path) == folder_texts(TPCDS_SPLIT)


def _out_of_folder(directory: Path) -> dict[str, str]:
    write_files(directory.parent, {"orders.dataset.yaml": dataset_doc_text(ORDERS)})
    return {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[reference("orders", iri="../orders.dataset.yaml"), reference("customers")]),
        "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _missing(_directory: Path) -> dict[str, str]:
    return {"sales.semantic_model.yaml": split_model_text("sales", datasets=[reference("orders"), reference("customers")]),
            "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _other_case(_directory: Path) -> dict[str, str]:
    return {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[reference("orders", iri="Orders.dataset.yaml"), reference("customers")]),
        "orders.dataset.yaml": dataset_doc_text(ORDERS), "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _other_name(_directory: Path) -> dict[str, str]:
    return {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[reference("purchases", iri="orders.dataset.yaml"), reference("customers")]),
        "orders.dataset.yaml": dataset_doc_text(ORDERS), "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _not_a_dataset_document(_directory: Path) -> dict[str, str]:
    return {"sales.semantic_model.yaml": split_model_text("sales", datasets=[reference("orders"), reference("customers")]),
            "orders.dataset.yaml": yaml.safe_dump({"version": VERSION, "dataset": ORDERS, "owner": "finance"},
                                                  sort_keys=False),
            "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _reference_with_extra_key(_directory: Path) -> dict[str, str]:
    return {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[{**reference("orders"), "description": "x"}, reference("customers")]),
        "orders.dataset.yaml": dataset_doc_text(ORDERS), "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


def _resolved_invalid(_directory: Path) -> dict[str, str]:
    dangling = relationship("orders_to_stores", src="orders", to="stores", from_columns=["customer_id"],
                            to_columns=["store_id"])
    return {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[reference("orders"), reference("customers")], relationships=[dangling]),
        "orders.dataset.yaml": dataset_doc_text(ORDERS), "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}


#: case → (folder builder, a text the refusal names besides the model document).
REFUSED_MODELS = {
    "out of the folder": (_out_of_folder, "../orders.dataset.yaml"),
    "missing file": (_missing, "orders.dataset.yaml"),
    "iri in another case": (_other_case, "Orders.dataset.yaml"),
    "dataset name differs from its reference": (_other_name, "purchases"),
    "not a valid dataset document": (_not_a_dataset_document, "orders.dataset.yaml"),
    "reference with another key": (_reference_with_extra_key, "description"),
    "resolved document invalid": (_resolved_invalid, "stores"),
}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("case", sorted(REFUSED_MODELS))
async def test_a_model_that_does_not_resolve_is_refused_whole(tmp_path: Path, kind: str, case: str,
                                                              monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    build, named = REFUSED_MODELS[case]
    source = tmp_path / "in" / "sales"
    result = await import_osi(storage=storage, path=write_files(source, build(source)), data_source=DS)
    refused, reasons = the_refusal(result)
    assert refused == "sales.semantic_model.yaml"
    assert named in reasons
    assert result.stored == []
    assert texts(kind, tmp_path) == {}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_version_mismatch_is_refused_once(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    files = {**sales_split_files(), "orders.dataset.yaml": dataset_doc_text(ORDERS, version="0.2.0")}
    result = await import_osi(storage=storage, path=write_files(tmp_path / "in", files), data_source=DS)
    assert len(result.refused) == 1, result.refused
    [reason] = result.refused[0].reasons
    assert "sales.semantic_model.yaml" in reason
    assert "orders.dataset.yaml" in reason
    assert texts(kind, tmp_path) == {}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stray_dataset_document_warns(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    flat = document_text(name="sales", datasets=[ORDERS, CUSTOMERS], relationships=[TO_CUSTOMERS])
    files = {"sales.yaml": flat, "returns.dataset.yaml": dataset_doc_text(
        dataset("returns", fields=[field("return_id")]))}
    result = await import_osi(storage=storage, path=write_files(tmp_path / "in", files), data_source=DS)
    assert result.refused == []
    assert result.stored == ["sales"]
    assert [e for e in result.entries if "returns.dataset.yaml" in e.message]
    assert dataset_documents(kind, tmp_path) == {}
    assert await storage.get_dataset("returns", data_source=DS) is None


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_clashing_file_name_is_renamed(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await offline_storage(kind, tmp_path, monkeypatch)
    await storage.save_dataset(table_dataset("orders", fields=["order_id"]), _validate=False)
    before = texts(kind, tmp_path)
    assert "orders.dataset.yaml" in before
    own_orders = {**ORDERS, "name": "sales_orders"}
    files = {"sales.semantic_model.yaml": split_model_text(
        "sales", datasets=[reference("sales_orders", iri="orders.dataset.yaml"), reference("customers")]),
        "orders.dataset.yaml": dataset_doc_text(own_orders), "customers.dataset.yaml": dataset_doc_text(CUSTOMERS)}
    imported = resolve(Folder(data_source=DS, texts=files), "sales.semantic_model.yaml").document
    result = await import_osi(storage=storage, path=write_files(tmp_path / "in", files), data_source=DS)
    assert result.refused == []
    after = texts(kind, tmp_path)
    assert after["orders.dataset.yaml"] == before["orders.dataset.yaml"]
    [sales_ref] = [e for e in model_documents(kind, tmp_path)["sales"]["datasets"] if e["name"] == "sales_orders"]
    renamed = [f for f, d in dataset_documents(kind, tmp_path).items() if d["dataset"]["name"] == "sales_orders"]
    assert renamed
    assert renamed[0] != "orders.dataset.yaml"
    assert sales_ref["iri"] == iri_of(renamed[0])
    assert after[renamed[0]] == files["orders.dataset.yaml"]
    found = await storage.semantic_model_document("sales", DS)
    assert found is not None
    assert found[1] == imported
    datasource_model = await storage.semantic_model_document(DS, DS)
    assert datasource_model is not None
    assert [d["name"] for d in datasource_model[1]["datasets"]] == ["orders"]


# --------------------------------------------------------------------------- #
# A split export writes a model folder
# --------------------------------------------------------------------------- #
async def test_a_datasource_exports_split(tmp_path: Path) -> None:
    async with document_engine(base=tmp_path, documents=(SOURCE,)) as engine:
        flat = yaml.safe_load((await export_osi(engine=engine, datasource=DS)).text)
        out = tmp_path / "split"
        out.mkdir()
        await split_export(engine, out)
    files = folder_texts(out)
    model_file = model_file_of(files)
    assert model_file == file_name(flat["name"], suffix=MODEL_SUFFIX, taken=())
    model = yaml.safe_load(files[model_file])
    validate_split_model(model)
    assert model["datasets"] == [{"name": d["name"], "iri": iri_of(file_name(d["name"], suffix=DATASET_SUFFIX,
                                                                              taken=()))} for d in flat["datasets"]]
    assert {k: v for k, v in model.items() if k != "datasets"} == {k: v for k, v in flat.items() if k != "datasets"}
    assert model["relationships"] == flat["relationships"]
    for entry in model["datasets"]:
        doc = yaml.safe_load(files[entry["iri"]])
        validate_dataset_document(doc)
        assert doc["version"] == flat["version"]
    assert sorted(files) == sorted([model_file, *(e["iri"] for e in model["datasets"])])
    assert resolved_folder(out) == flat


async def test_a_split_export_is_yaml(tmp_path: Path) -> None:
    async with document_engine(base=tmp_path, documents=(SOURCE,)) as engine:
        out = tmp_path / "split"
        out.mkdir()
        await split_export(engine, out)
    files = folder_texts(out)
    assert files
    for name, text in files.items():
        assert name.endswith(".yaml"), name
        assert not text.lstrip().startswith("{"), name
        assert isinstance(yaml.safe_load(text), dict)


async def test_split_export_import_and_export_round_trip(tmp_path: Path) -> None:
    first, second = tmp_path / "first", tmp_path / "second"
    first.mkdir()
    second.mkdir()
    async with document_engine(base=tmp_path / "source", documents=(SOURCE,)) as engine:
        await split_export(engine, first)
        config = await engine.storage.get_datasource(DS)
        assert config is not None
        other = make_storage("yaml", tmp_path / "target")
        async with owned_query_engine(storage=other, datasources=[config]) as target:
            result = await import_osi(storage=other, path=first, data_source=DS)
            assert result.refused == []
            await split_export(target, second)
    assert folder_texts(second) == folder_texts(first)


async def test_an_existing_file_is_never_overwritten(tmp_path: Path) -> None:
    out = tmp_path / "split"
    write_files(out, {"orders.dataset.yaml": "# kept\n"})
    before = snapshot(out)
    async with document_engine(base=tmp_path, documents=(SOURCE,)) as engine:
        with pytest.raises(OsiExportError, match=r"orders\.dataset\.yaml"):
            await split_export(engine, out)
    assert snapshot(out) == before


async def test_flat_is_the_default_layout(tmp_path: Path) -> None:
    async with document_engine(base=tmp_path, documents=(SOURCE,)) as engine:
        default = await export_osi(engine=engine, datasource=DS)
        flat = await export_osi(engine=engine, datasource=DS, layout="flat")
    assert flat.text == default.text == SOURCE
    assert flat.document == default.document


async def test_the_cli_exports_split(tmp_path: Path) -> None:
    async with document_engine(base=tmp_path, documents=(SOURCE,)) as engine:
        flat = yaml.safe_load((await export_osi(engine=engine, datasource=DS)).text)
        out = tmp_path / "split"
        out.mkdir()
        result = run_cli_in_process(["export-osi", "--datasource", DS, "--layout", "split", "--out", str(out),
                                     "--storage", str(tmp_path / "store")])
    assert result.returncode == 0, result.stdout + result.stderr
    assert resolved_folder(out) == flat


async def test_the_cli_split_export_never_overwrites(tmp_path: Path) -> None:
    out = tmp_path / "split"
    write_files(out, {"customers.dataset.yaml": "# kept\n"})
    before = snapshot(out)
    async with document_engine(base=tmp_path, documents=(SOURCE,)):
        result = run_cli_in_process(["export-osi", "--datasource", DS, "--layout", "split", "--out", str(out),
                                     "--storage", str(tmp_path / "store")])
    assert result.returncode == 1, result.stderr  # the CLI's handled OsiExportError exit, not an argparse error
    assert "customers.dataset.yaml" in result.stderr
    assert "Traceback" not in result.stderr
    assert snapshot(out) == before


async def test_the_cli_flat_layout_is_the_default(tmp_path: Path) -> None:
    default, flat = tmp_path / "default.yaml", tmp_path / "flat.yaml"
    async with document_engine(base=tmp_path, documents=(SOURCE,)):
        store = str(tmp_path / "store")
        assert run_cli_in_process(["export-osi", "--datasource", DS, "--out", str(default), "--storage", store]
                                  ).returncode == 0
        result = run_cli_in_process(["export-osi", "--datasource", DS, "--layout", "flat", "--out", str(flat),
                                     "--storage", store])
    assert result.returncode == 0, result.stderr
    assert flat.read_bytes() == default.read_bytes()
