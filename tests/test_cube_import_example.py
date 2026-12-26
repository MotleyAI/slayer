"""Non-integration coverage for the ``docs/examples/17_cube_import`` walkthrough.

The example notebook itself only runs under ``pytest -m integration`` (the
``tests/integration/test_notebooks.py`` glob harness). This module guards the
sample Cube configs and the ``setup_cube.py`` helper in the DEFAULT unit suite:
it seeds the same deterministic DuckDB, imports the committed ``cube_project``
(both the library path and the real ``slayer import-cube`` CLI), and asserts the
variable contract, optional-block collapse, scalar→one-element-list coercion,
required-omitted and empty-list raises, and the view/join numbers — every answer
checked against gold SQL computed from the same rows.
"""
import importlib.util
import json
from pathlib import Path

import pytest

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.cube.report import CubeConversionResult
from slayer.core.query import (
    SlayerQuery,
    extract_dataset_variables,
    extract_variable_refs,
    list_valued_variable_names,
)
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.dataset_render import render_dataset_skeleton
from slayer.storage.yaml_storage import YAMLStorage
from slayer.storage.base import StorageBackend

duckdb = pytest.importorskip("duckdb")

_EXAMPLE_DIR = Path(__file__).resolve().parent.parent / "docs" / "examples" / "17_cube_import"
_spec = importlib.util.spec_from_file_location("setup_cube", _EXAMPLE_DIR / "setup_cube.py")
assert _spec is not None
assert _spec.loader is not None
setup_cube = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(setup_cube)

DS = setup_cube.DATASOURCE_NAME
EXPECTED_DATASETS = {"orders", "customers", "order_facts", "orders_overview"}
_BOTH = ["Beverages", "Bakery"]


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
async def _prepare(tmp_path):
    """Seed DuckDB, import the cube_project (library path), register the
    datasource, and return ``(engine, storage, gold, db_path)``.

    Order matches the notebook: build → gold (read-only) → import (wipes the
    model store) → save datasource → engine. The datasource is saved AFTER the
    import because the importer wipes the model directory first.
    """
    db_path = tmp_path / "shop.duckdb"
    store = tmp_path / "slayer_models"
    setup_cube.build_shop_duckdb(db_path)
    gold = setup_cube.compute_gold(db_path)  # read-only, before SLayer opens RW

    result = setup_cube.import_cube_lib(datasets_dir=store)
    assert not result.report.has_errors, [
        i.message for i in result.report.issues if i.severity == "error"
    ]

    storage = YAMLStorage(base_dir=str(store))
    await storage.save_datasource(
        DatasourceConfig(name=DS, type="duckdb", database=str(db_path.resolve()))
    )
    return SlayerQueryEngine(storage=storage), storage, gold, db_path


async def _dataset(storage: StorageBackend, name) -> SlayerDataset:
    model = await storage.get_dataset(name, data_source=DS)
    assert model is not None
    return model


def _sole(resp):
    assert resp.row_count == 1, f"expected 1 row: {resp.data}"
    assert len(resp.data[0]) == 1, f"expected 1 column: {resp.data[0]}"
    return next(iter(resp.data[0].values()))


def _unique(row, suffix):
    keys = [k for k in row if k == suffix or k.endswith("." + suffix)]
    assert len(keys) == 1, f"expected exactly one {suffix!r} key in {list(row)}"
    return row[keys[0]]


def _by_group(resp, *, group="region", value="total_amount"):
    return {_unique(r, group): _unique(r, value) for r in resp.data}


async def _count(engine, **variables):
    """Count order_facts rows with the given FILTER_PARAMS variables."""
    q = SlayerQuery.model_validate({
        "population": "order_facts",
        "metrics": [{"metric": "order_facts.count"}],
        "variables": variables,
    })
    return _sole(await engine.execute(q))


# --------------------------------------------------------------------------- #
# fixture / gold are independently correct (guards a coordinated seed+gold bug)
# --------------------------------------------------------------------------- #
def test_gold_values_are_exact(tmp_path):
    db_path = tmp_path / "shop.duckdb"
    setup_cube.build_shop_duckdb(db_path)
    gold = setup_cube.compute_gold(db_path)
    assert gold["total"] == 1400
    assert {g["region"]: g["amount"] for g in gold["by_region"]} == {
        "North": 750,
        "South": 650,
    }
    assert (gold["of_all"], gold["of_north"], gold["of_south"], gold["of_beverages"]) == (
        6,
        4,
        2,
        3,
    )


# --------------------------------------------------------------------------- #
# import boundary: both the library result and the persisted CLI report
# --------------------------------------------------------------------------- #
def test_library_import_persists_all_models(tmp_path):
    store = tmp_path / "slayer_models"
    result: CubeConversionResult = setup_cube.import_cube_lib(datasets_dir=store)
    assert not result.report.has_errors
    assert {m.name for m in result.datasets} == EXPECTED_DATASETS
    fp_members = {
        i.member
        for i in result.report.issues
        if i.category.value == "filter_params_variable"
    }
    assert {"category", "region"} <= fp_members


def test_cli_import_writes_report_and_models(tmp_path):
    store = tmp_path / "slayer_models"
    report = tmp_path / "cube_import_report.json"
    proc = setup_cube.import_cube_cli(datasets_dir=store, report_path=report)
    assert proc.returncode == 0, proc.stderr

    data = json.loads(report.read_text())
    errors = [i for i in data["issues"] if i["severity"] == "error"]
    assert not errors, errors

    storage = YAMLStorage(base_dir=str(store))
    for name in EXPECTED_DATASETS:
        model = run_sync(storage.get_dataset(name, data_source=DS))
        assert model is not None
        assert model.name == name

    fp_members = {
        i["member"] for i in data["issues"] if i["category"] == "filter_params_variable"
    }
    assert {"category", "region"} <= fp_members


# --------------------------------------------------------------------------- #
# variable contract (skeleton + meta.cube_variables + structural SQL)
# --------------------------------------------------------------------------- #
async def test_variable_contract_required_optional(tmp_path):
    _, storage, _, _ = await _prepare(tmp_path)
    model = await _dataset(storage, "order_facts")
    mv = extract_dataset_variables(model)
    assert mv.required == ["category"]
    assert mv.optional == ["region"]


async def test_both_pushdowns_are_list_valued(tmp_path):
    _, storage, _, _ = await _prepare(tmp_path)
    model = await _dataset(storage, "order_facts")
    assert list_valued_variable_names(model) == {"category", "region"}
    assert model.meta is not None
    cube_vars = model.meta["cube_variables"]
    for name in ("category", "region"):
        spec = cube_vars[name]
        assert spec["member"] == name
        assert spec["kind"] == "string"
        assert spec["list_valued"] is True
    assert cube_vars["category"]["required"] is True
    assert cube_vars["region"]["required"] is False


async def test_skeleton_variables_line_exact(tmp_path):
    _, storage, _, _ = await _prepare(tmp_path)
    model = await _dataset(storage, "order_facts")
    lines = render_dataset_skeleton(dataset=model).splitlines()
    var_line = next(ln for ln in lines if ln.startswith("Variables:"))
    assert var_line == "Variables: category (required), region"


async def test_required_bare_optional_blocked_in_sql(tmp_path):
    """Structural proof: the required var is bare (outside any ``{? ?}`` block)
    and the optional var lives inside one; all three tables are joined."""
    _, storage, _, _ = await _prepare(tmp_path)
    model = await _dataset(storage, "order_facts")
    query = model.source_query()
    assert query is not None
    bare, blocked = extract_variable_refs(query)
    assert "category" in bare
    assert "category" not in blocked
    assert "region" in blocked
    assert "region" not in bare
    low = query.lower()
    assert "orders" in low
    assert "customers" in low
    assert "products" in low


# --------------------------------------------------------------------------- #
# YAML structural contract (join + clean view)
# --------------------------------------------------------------------------- #
async def test_orders_joins_customers(tmp_path):
    _, storage, _, _ = await _prepare(tmp_path)
    orders = await _dataset(storage, "orders")
    assert "customers" in {j.to for j in orders.relationships}


async def test_view_is_clean_facade(tmp_path):
    _, storage, _, _ = await _prepare(tmp_path)
    view = await _dataset(storage, "orders_overview")
    dump = view.model_dump(mode="json", exclude_none=True, by_alias=True)
    assert "composite" in dump, sorted(dump)
    base = dump["composite"]["base"]
    assert (base if isinstance(base, str) else base["dataset"]) == "orders"
    assert "customers" in {m.get("alias", m.get("dataset")) for m in dump["composite"]["members"]}
    assert "region" in {f["name"] for f in dump.get("fields", [])}
    assert not dump.get("filters")  # no default_filters -> no always-applied WHERE


# --------------------------------------------------------------------------- #
# FILTER_PARAMS behavior (counts vs gold)
# --------------------------------------------------------------------------- #
async def test_optional_omitted_is_unfiltered(tmp_path):
    engine, _, gold, _ = await _prepare(tmp_path)
    # required category supplied (both), optional region omitted -> block collapses
    assert await _count(engine, category=_BOTH) == gold["of_all"]


async def test_optional_list_filters(tmp_path):
    engine, _, gold, _ = await _prepare(tmp_path)
    assert await _count(engine, category=_BOTH, region=["North"]) == gold["of_north"]
    assert await _count(engine, category=_BOTH, region=["South"]) == gold["of_south"]


async def test_scalar_coerced_to_one_element_list(tmp_path):
    engine, _, gold, _ = await _prepare(tmp_path)
    scalar = await _count(engine, category=_BOTH, region="North")
    listed = await _count(engine, category=_BOTH, region=["North"])
    assert scalar == listed == gold["of_north"]
    # a scalar for the *required* list-valued var coerces too
    assert await _count(engine, category="Beverages") == gold["of_beverages"]


async def test_required_omitted_raises_naming_category(tmp_path):
    engine, _, _, _ = await _prepare(tmp_path)
    q = SlayerQuery.model_validate({
        "population": "order_facts",
        "metrics": [{"metric": "order_facts.count"}],
        "variables": {"region": ["North"]},  # category (required) omitted
    })
    with pytest.raises(ValueError, match=r"Undefined variable 'category'"):
        await engine.execute(q)


async def test_empty_list_raises_not_treated_as_omission(tmp_path):
    engine, _, _, _ = await _prepare(tmp_path)
    q = SlayerQuery.model_validate({
        "population": "order_facts",
        "metrics": [{"metric": "order_facts.count"}],
        "variables": {"category": _BOTH, "region": []},
    })
    with pytest.raises(ValueError, match=r"cannot be an empty list"):
        await engine.execute(q)


# --------------------------------------------------------------------------- #
# view + join (totals vs gold)
# --------------------------------------------------------------------------- #
async def test_view_total_by_region(tmp_path):
    engine, _, gold, _ = await _prepare(tmp_path)
    q = SlayerQuery.model_validate({
        "population": "orders_overview",
        "metrics": ["orders_overview.total_amount"],
        "dimensions": ["orders_overview.region"],
    })
    got = _by_group(await engine.execute(q))
    assert got == {g["region"]: g["amount"] for g in gold["by_region"]}


async def test_join_total_by_customer_region(tmp_path):
    engine, _, gold, _ = await _prepare(tmp_path)
    q = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": ["orders.total_amount"],
        "dimensions": ["customers.region"],
    })
    got = _by_group(await engine.execute(q))
    assert got == {g["region"]: g["amount"] for g in gold["by_region"]}
