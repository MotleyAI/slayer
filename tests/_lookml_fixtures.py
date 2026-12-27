"""The looker shop of spec ``importers/lookml-import``: its DuckDB tables, the shop LookML project, and helpers that
import a project with ``slayer import-lookml`` and read what it stored.

Every test imports through the command, so the stored datasets and the report file are what it asserts on.
"""

from __future__ import annotations

import datetime
import json
import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.facade.catalog import read_store
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._engine_helpers import owned_query_engine
from tests._ossie_gate import Approx
from tests._ossie_gate_fixtures import Table, file_provider
from tests._slayer_sql_fixtures import assert_rows
from tests._time_points_fixtures import PinnedClock

SHOP_DS = "shop"
FIXTURES = Path(__file__).parent / "fixtures" / "lookml"
SHOP_PROJECT = FIXTURES / "shop"
REPORT_NAME = "lookml_import_report.json"
SEVERITIES = ("dropped", "adapted", "unconverted", "info")

__all__ = ["Approx"]


def ts(text: str) -> datetime.datetime:
    return datetime.datetime.fromisoformat(text)


def day(text: str) -> datetime.date:
    return datetime.date.fromisoformat(text)


# --------------------------------------------------------------------------- #
# Tables
# --------------------------------------------------------------------------- #
ORDERS = Table(name="orders", columns=(("id", "INT"), ("customer_id", "INT"), ("status", "TEXT"), ("amount", "INT"),
                                       ("created_at", "TIMESTAMP")),
               rows=((10, 1, "paid", 100, ts("2025-01-05 10:00")), (11, 1, "open", 50, ts("2025-02-10 09:00")),
                     (12, 2, "paid", 70, ts("2025-02-11 12:00")), (13, None, "paid", 5, ts("2025-03-01 08:00"))))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("tier", "TEXT"), ("region_id", "INT")),
                  rows=((1, "Ann", "gold", 1), (2, "Bob", "silver", 2), (3, "Cy", "gold", 1)))
REGIONS = Table(name="regions", columns=(("id", "INT"), ("name", "TEXT")), rows=((1, "North"), (2, "South")))
ORDER_ITEMS = Table(name="order_items", columns=(("id", "INT"), ("order_id", "INT"), ("sku", "TEXT"), ("qty", "INT"),
                                                 ("shipping", "INT")),
                    rows=((100, 10, "a", 1, 8), (101, 10, "b", 2, 8), (102, 11, "a", 1, 4), (103, 12, "c", 3, 6)))
SHOP_TABLES: tuple[Table, ...] = (ORDERS, CUSTOMERS, REGIONS, ORDER_ITEMS)

BANDS = Table(name="bands", columns=(("name", "TEXT"), ("lo", "INT"), ("hi", "INT")),
              rows=(("small", 0, 60), ("large", 60, 1000)))


def with_rows(table: Table, *rows: tuple[Any, ...]) -> Table:
    """``table`` with ``rows`` added."""
    return table.model_copy(update={"rows": (*table.rows, *rows)})


def with_columns(table: Table, columns: Sequence[tuple[str, str]], values: Sequence[tuple[Any, ...]]) -> Table:
    """``table`` with ``columns`` added, ``values`` holding each existing row's cells for them."""
    rows = tuple((*row, *extra) for row, extra in zip(table.rows, values, strict=True))
    return Table.model_validate({"name": table.name, "columns": (*table.columns, *columns), "rows": rows})


# --------------------------------------------------------------------------- #
# Projects
# --------------------------------------------------------------------------- #
MODEL_HEAD = 'connection: "shop"\n\ninclude: "/views/*.view"\n'
CUSTOMERS_ON = "sql_on: ${orders.customer_id} = ${customers.id} ;;"
JOIN_CUSTOMERS = f"join: customers {{ type: left_outer relationship: many_to_one {CUSTOMERS_ON} }}"
JOIN_REGIONS = "join: regions { relationship: many_to_one sql_on: ${customers.region_id} = ${regions.id} ;; }"
JOIN_ORDER_ITEMS = ("join: order_items { relationship: one_to_many "
                    "sql_on: ${orders.id} = ${order_items.order_id} ;; }")


def explore(name: str = "orders", *body: str) -> str:
    """An explore ``name`` holding ``body``; with none, the shop's two joins."""
    return f"explore: {name} {{\n  " + "\n  ".join(body or (JOIN_CUSTOMERS, JOIN_REGIONS)) + "\n}\n"


def view(name: str, *body: str, table: str | None = None) -> str:
    """A view ``name`` over ``table`` (its own name when None; no table when empty) holding ``body``."""
    source = name if table is None else table
    head = [f"sql_table_name: {source} ;;"] if source else []
    return f"view: {name} {{\n  " + "\n  ".join([*head, *body]) + "\n}\n"


def dim(name: str, kind: str = "number", sql: str | None = None, *extra: str) -> str:
    return f"dimension: {name} {{ type: {kind} sql: {sql or '${TABLE}.' + name} ;; {' '.join(extra)} }}"


def write_project(root: Path, files: Mapping[str, str]) -> Path:
    """A LookML project under ``root`` holding ``files`` by relative path."""
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return root


def shop_project(root: Path, *, views: Mapping[str, str] | None = None, model: str | None = None,
                 files: Mapping[str, str] | None = None) -> Path:
    """A copy of the shop project under ``root``: ``views`` adds lines to a shop view's body, ``model`` replaces
    everything after the model's ``connection`` and ``include``, ``files`` adds or replaces files."""
    shutil.copytree(SHOP_PROJECT, root)
    for name, extra in (views or {}).items():
        path = root / "views" / f"{name}.view.lkml"
        text = path.read_text(encoding="utf-8").rstrip()
        assert text.endswith("}"), path
        path.write_text(f"{text[:-1]}\n  {extra}\n}}\n", encoding="utf-8")
    if model is not None:
        (root / "shop.model.lkml").write_text(MODEL_HEAD + "\n" + model, encoding="utf-8")
    return write_project(root, files or {})


# --------------------------------------------------------------------------- #
# Importing
# --------------------------------------------------------------------------- #
class Imported(BaseModel):
    """One run of ``slayer import-lookml`` and the storage it wrote."""

    model_config = ConfigDict(frozen=True)

    store: Path
    datasources: tuple[DatasourceConfig, ...]
    returncode: int
    stdout: str
    stderr: str
    report: tuple[dict[str, Any], ...] = ()

    def entries(self, *names: str, severity: str | None = None) -> list[dict[str, Any]]:
        """Report entries whose text holds every one of ``names``, of ``severity`` when given."""
        return [e for e in self.report if (severity is None or e["severity"] == severity)
                and all(n in json.dumps(e, ensure_ascii=False) for n in names)]

    def marked(self, severity: str) -> list[dict[str, Any]]:
        return self.entries(severity=severity)

    def dataset(self, name: str, *, data_source: str = SHOP_DS) -> SlayerDataset | None:
        return run_sync(YAMLStorage(base_dir=str(self.store)).get_dataset(name, data_source=data_source))

    def stored(self, name: str) -> SlayerDataset:
        found = self.dataset(name)
        assert found is not None, f"dataset {name!r} was not stored; report: {list(self.report)}"
        return found

    def names(self) -> set[str]:
        return set(run_sync(YAMLStorage(base_dir=str(self.store)).list_datasets()))

    def dump(self, name: str) -> dict[str, Any]:
        """Dataset ``name`` as stored, defaults left out."""
        return self.stored(name).model_dump(mode="json", exclude_none=True, by_alias=True)

    def composite(self, name: str) -> dict[str, Any]:
        dump = self.dump(name)
        assert "composite" in dump, f"{name} is not a composite: {sorted(dump)}"
        return dump["composite"]

    def members(self, name: str) -> dict[str, dict[str, Any]]:
        """The members of composite ``name`` by alias, its base (of a ``base`` composite) included."""
        comp = self.composite(name)
        out = {m.get("alias", m.get("dataset")): m for m in comp.get("members", [])}
        base = comp.get("base")
        if isinstance(base, str):
            out[base] = {"dataset": base}
        elif base:
            out[base.get("alias", base.get("dataset"))] = base
        return out

    def own(self, name: str, kind: str) -> set[str]:
        """The names of dataset ``name``'s own ``fields`` or ``metrics``."""
        return {entry["name"] for entry in self.dump(name).get(kind, [])}

    def field(self, dataset: str, name: str) -> dict[str, Any]:
        found = [f for f in self.dump(dataset).get("fields", []) if f["name"] == name]
        assert found, f"{dataset} has no field {name!r}: {sorted(self.own(dataset, 'fields'))}"
        return found[0]

    def execute(self, payload: dict[str, Any], *, now: datetime.datetime | None = None) -> Any:
        """The response to ``payload``, read at ``now`` when given."""
        return run_sync(_execute(self, payload, now=now))

    def rows(self, want: Sequence[Sequence[Any]], *, ordered: bool = False, **payload: Any) -> None:
        """The query ``payload`` returns ``want``, as a multiset unless ``ordered``."""
        assert_rows(self.execute(payload), want, backend="duckdb", ordered=ordered)

    def value(self, metric: str, *, population: str, variables: dict[str, Any] | None = None,
              now: datetime.datetime | None = None) -> Any:
        """The single value of ``metric`` over ``population``."""
        payload: dict[str, Any] = {"population": population, "metrics": [{"metric": metric, "alias": "v"}]}
        if variables is not None:
            payload["variables"] = variables
        (row,) = self.execute(payload, now=now).data
        return row["v"]

    def by(self, dimension: str, metric: str, *, population: str) -> dict[Any, Any]:
        """``metric`` for each value of ``dimension`` over ``population``."""
        response = self.execute({"population": population, "dimensions": [{"field": dimension, "alias": "k"}],
                                 "metrics": [{"metric": metric, "alias": "v"}]})
        return {row["k"]: row["v"] for row in response.data}

    def per_order(self, field: str, *, dataset: str = "orders_view") -> dict[int, Any]:
        """``field`` of ``dataset`` for each order id."""
        response = self.execute({"population": dataset, "dimensions": [{"field": f"{dataset}.id", "alias": "id"},
                                                                       {"field": f"{dataset}.{field}", "alias": "v"}]})
        return {row["id"]: row["v"] for row in response.data}

    def columns(self, table: str) -> set[str]:
        """The columns the SQL catalog lists for ``table``."""
        return run_sync(_columns(self, table))


async def _execute(imported: Imported, payload: dict[str, Any], *, now: datetime.datetime | None) -> Any:
    storage = YAMLStorage(base_dir=str(imported.store))
    extra = {} if now is None else {"clock": PinnedClock(now)}
    async with owned_query_engine(storage=storage, datasources=imported.datasources, **extra) as engine:
        return await engine.execute(payload)


async def _columns(imported: Imported, table: str) -> set[str]:
    storage = YAMLStorage(base_dir=str(imported.store))
    async with owned_query_engine(storage=storage, datasources=imported.datasources) as engine:
        reading = await read_store(storage, engine=engine)
        [found] = [t for s in reading.catalog.schemas for t in s.tables if t.name == table]
        return {c.name for c in found.columns}


def _report_entries(path: Path) -> tuple[dict[str, Any], ...]:
    """Every entry of the report file: each object carrying a ``severity``."""
    data = json.loads(path.read_text(encoding="utf-8"))
    found = [e for value in data.values() if isinstance(value, list) for e in value
             if isinstance(e, dict) and "severity" in e]
    for entry in found:
        assert entry["severity"] in SEVERITIES, entry
    return tuple(found)


def run_import(project: Path, base: Path, *, tables: Sequence[Table] = (), args: Sequence[str] | None = None,
               datasources: Sequence[str] = (SHOP_DS,), report: Path | None = None, database: Path | None = None,
               check: bool = True) -> Imported:
    """``slayer import-lookml project`` into a new storage under ``base``, over a DuckDB database reachable as each
    of ``datasources``: ``database`` when given, else one holding the shop's tables (``tables`` replacing or adding
    by name)."""
    if database is None:
        seeded = {t.name: t for t in (*SHOP_TABLES, *tables)}
        database = file_provider("duckdb", base / "db", list(seeded.values())).path
    configs = tuple(DatasourceConfig(name=name, type="duckdb", database=str(database)) for name in datasources)
    store = base / "store"
    storage = YAMLStorage(base_dir=str(store))
    for config in configs:
        run_sync(storage.save_datasource(config))
    argv = ["import-lookml", str(project), *(["--datasource", SHOP_DS] if args is None else args),
            "--storage", str(store), *(["--report", str(report)] if report else [])]
    result = run_cli_in_process(argv, uncaught_exit=True)
    if check:
        assert result.returncode == 0, f"import-lookml failed:\n{result.stderr}\n{result.stdout}"
    return Imported(store=store, datasources=configs, returncode=result.returncode, stdout=result.stdout,
                    stderr=result.stderr, report=read_report(report or store / REPORT_NAME))


def read_report(path: Path) -> tuple[dict[str, Any], ...]:
    return _report_entries(path) if path.exists() else ()


def rerun_import(imported: Imported, project: Path, *, args: Sequence[str] | None = None) -> Imported:
    """The same command again, into the storage ``imported`` wrote."""
    argv = ["import-lookml", str(project), *(["--datasource", SHOP_DS] if args is None else args),
            "--storage", str(imported.store)]
    result = run_cli_in_process(argv, uncaught_exit=True)
    assert result.returncode == 0, f"import-lookml failed:\n{result.stderr}\n{result.stdout}"
    return imported.model_copy(update={"stdout": result.stdout, "stderr": result.stderr,
                                       "report": read_report(imported.store / REPORT_NAME)})


def import_shop(base: Path, *, views: Mapping[str, str] | None = None, model: str | None = None,
                files: Mapping[str, str] | None = None, tables: Sequence[Table] = (),
                args: Sequence[str] | None = None) -> Imported:
    """The shop project, changed as ``shop_project`` takes it, imported under ``base``."""
    return run_import(shop_project(base / "project", views=views, model=model, files=files), base, tables=tables,
                      args=args)
