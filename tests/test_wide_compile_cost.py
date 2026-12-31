"""One compile of a wide query-backed dataset does each piece of work once: one store load, linear builder copies,
derived facts built once per dataset, each binding and expansion once; and the statement memo changes no output."""

from __future__ import annotations

import contextlib
import json
import os
import sys
from collections import Counter
from collections.abc import Callable, Generator
from contextvars import ContextVar
from pathlib import Path
from typing import Any

import pytest
from sqlglot.expressions.core import Expression

from slayer.core import models
from slayer.core import relationship_walker as rw
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.warnings import SlayerUnloadableDocumentWarning
from slayer.engine import plan, query_engine, reference_closure
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.sql import naming, zoned_reads
from slayer.storage.document_loading import DocumentLoadFailures
from slayer.storage.engine_view import EngineStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _wide_query_backed as w
from tests._composite_shop import shop_engine
from tests._engine_helpers import owned_query_engine

WIDTH = 16


def _patch_everywhere(monkeypatch: pytest.MonkeyPatch, func: Callable[..., Any], wrapper: Callable[..., Any]) -> None:
    """Replace every ``slayer`` module's binding of ``func`` by ``wrapper``."""
    for name, module in list(sys.modules.items()):
        if name.startswith("slayer") and module is not None:
            for attr, value in list(vars(module).items()):
                if value is func:
                    monkeypatch.setattr(module, attr, wrapper)


def _stages() -> list[SlayerQuery]:
    return [
        SlayerQuery.model_validate({"name": "a", "population": w.QB, "dimensions": [f"{w.QB}.grp"],
                                    "metrics": [{"metric": f"sum({w.QB}.c0)", "alias": "s"}]}),
        SlayerQuery.model_validate({"name": "b", "population": w.PEER, "dimensions": [f"{w.PEER}.id"]}),
        SlayerQuery.model_validate({"population": "a", "dimensions": ["a.grp", "a.s"]}),
    ]


def _queries(width: int) -> dict[str, Any]:
    return {
        "wide": w.all_fields(w.QB, width=width),
        "nested": w.all_fields(w.QB2, width=width),
        "list_field": SlayerQuery.model_validate({"population": w.SRC, "dimensions": [f"{w.SRC}.tags.value"]}),
        "derived": SlayerQuery.model_validate({
            "population": w.SRC, "dimensions": [f"{w.SRC}.grp", f"{w.SRC}.total"],
            "metrics": [{"metric": f"sum({w.SRC}.c2)", "alias": "s"}],
        }),
        "stages": _stages(),
    }


def _store(engine: SlayerQueryEngine) -> YAMLStorage:
    store = engine.storage.inner if isinstance(engine.storage, EngineStorage) else engine.storage
    assert isinstance(store, YAMLStorage)
    return store


async def _compile(engine: SlayerQueryEngine, query: Any) -> SlayerResponse:
    return await engine.execute(query, dry_run=True, variables=dict(w.VARIABLES))


# --------------------------------------------------------------------------- store load (D2)


@pytest.mark.parametrize("case", ["wide", "stages", "nested"])
async def test_one_store_load_per_statement(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    loads: Counter[str] = Counter()
    async with w.wide_engine(8) as engine:
        query = _queries(8)[case]
        await _compile(engine, query)
        storage_type = type(_store(engine))
        original = storage_type.load_datasets

        async def counting(self: Any, **kwargs: Any) -> Any:
            loads[json.dumps(kwargs, sort_keys=True)] += 1
            return await original(self, **kwargs)

        monkeypatch.setattr(storage_type, "load_datasets", counting)
        await _compile(engine, query)
    assert loads
    assert {k: n for k, n in loads.items() if n > 1} == {}


async def test_a_read_through_a_composite_loads_the_store_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    loads: Counter[str] = Counter()
    async with shop_engine("duckdb", tmp_path) as engine:
        query = {"population": "customer", "dimensions": ["customer.plan"]}
        await engine.execute(query, dry_run=True)
        assert isinstance(engine.storage, EngineStorage)
        storage_type = type(engine.storage.inner)
        original = storage_type.load_datasets

        async def counting(self: Any, **kwargs: Any) -> Any:
            loads[json.dumps(kwargs, sort_keys=True)] += 1
            return await original(self, **kwargs)

        monkeypatch.setattr(storage_type, "load_datasets", counting)
        await engine.execute(query, dry_run=True)
    assert loads
    assert {k: n for k, n in loads.items() if n > 1} == {}


async def test_an_unloadable_peer_is_reported_once_per_statement() -> None:
    async with w.wide_engine(8) as engine:
        storage = _store(engine)
        folder = os.path.join(storage.models_dir, w.DS)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "broken.yaml"), "w", encoding="utf-8") as f:  # NOSONAR(S7493) — test seed
            f.write("columns: [unclosed\n")
        async with owned_query_engine(storage=YAMLStorage(base_dir=storage.base_dir)) as fresh:
            for query in (_queries(8)["wide"], _queries(8)["nested"]):
                with pytest.warns(SlayerUnloadableDocumentWarning, match="broken"):
                    resp = await _compile(fresh, query)
                unloadable = [x for x in resp.warnings if x.kind == "unloadable_document"]
                assert len(unloadable) == 1
                assert "broken" in unloadable[0].human_message()


async def test_every_peer_read_gets_the_failures_with_the_datasets(monkeypatch: pytest.MonkeyPatch) -> None:
    """A load served from the statement's one load still hands its reader the failures."""
    seen: list[list[str]] = []
    original = DocumentLoadFailures.skip

    def skip(self: DocumentLoadFailures, loaded: Any) -> Any:
        documents, errors = loaded
        if any(getattr(d, "name", None) == w.SRC for d in documents):
            seen.append([e.name for e in errors])
        return original(self, loaded)

    async with w.wide_engine(8) as engine:
        storage = _store(engine)
        folder = os.path.join(storage.models_dir, w.DS)
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "broken.yaml"), "w", encoding="utf-8") as f:  # NOSONAR(S7493) — test seed
            f.write("columns: [unclosed\n")
        async with owned_query_engine(storage=YAMLStorage(base_dir=storage.base_dir)) as fresh:
            monkeypatch.setattr(DocumentLoadFailures, "skip", skip)
            query = _queries(8)["nested"]
            with pytest.warns(SlayerUnloadableDocumentWarning, match="broken"):
                await _compile(fresh, query)
    assert len(seen) >= 2
    assert all(names == ["broken"] for names in seen), seen


# --------------------------------------------------------------------------- builders (D3)


async def _copied_nodes(monkeypatch: pytest.MonkeyPatch, *, width: int) -> int:
    copied = [0]
    original = Expression.__deepcopy__

    def counting(self: Expression, memo: Any) -> Any:
        copied[0] += sum(1 for _ in self.walk())
        return original(self, memo)

    async with w.wide_engine(width) as engine:
        query = w.all_fields(w.QB, width=width)
        await _compile(engine, query)
        with monkeypatch.context() as m:
            m.setattr(Expression, "__deepcopy__", counting)
            await _compile(engine, query)
    return copied[0]


async def test_copied_nodes_grow_linearly_with_width(monkeypatch: pytest.MonkeyPatch) -> None:
    narrow = await _copied_nodes(monkeypatch, width=WIDTH)
    wide = await _copied_nodes(monkeypatch, width=2 * WIDTH)
    assert wide <= 2.3 * narrow, (narrow, wide)


SHARED_EXPRESSION_SQL = """SELECT
  wide_src.grp AS "wide_src.grp",
  CAST(wide_src.c0 + wide_src.c1 AS DOUBLE) AS "wide_src.total",
  CAST(SUM(wide_src.c2) AS DOUBLE) AS "s"
FROM (
  SELECT
    id,
    grp,
    seen,
    tags,
    c0,
    c1,
    c2,
    c3
  FROM wide_t
  WHERE
    seen <= CAST('2025-06-30' AS DATE)
) AS wide_src
GROUP BY
  wide_src.grp,
  CAST(wide_src.c0 + wide_src.c1 AS DOUBLE)
ORDER BY
  "wide_src.grp" ASC,
  "wide_src.total" ASC"""


async def test_an_expression_in_select_and_group_by_renders_in_both() -> None:
    async with w.wide_engine(4) as engine:
        resp = await _compile(engine, _queries(4)["derived"])
    assert resp.sql == SHARED_EXPRESSION_SQL


# --------------------------------------------------------------------------- derived facts (D5)

_inside: ContextVar[tuple[str, int] | None] = ContextVar("inside_fact", default=None)


class _Scans:
    """Per (fact, dataset object): property reads made inside the fact's calls, and the dataset's size."""

    def __init__(self) -> None:
        self.reads: Counter[tuple[str, int]] = Counter()
        self.sizes: dict[tuple[str, int], tuple[str, int]] = {}
        self._keep: list[Any] = []

    def wrap(self, label: str, func: Callable[..., Any], *, dataset_of: Callable[..., SlayerDataset],
             size_of: Callable[[SlayerDataset], int]) -> Callable[..., Any]:
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            dataset = dataset_of(*args, **kwargs)
            self._keep.append(dataset)
            key = (label, id(dataset))
            self.sizes[key] = (dataset.name, size_of(dataset))
            token = _inside.set(key)
            try:
                return func(*args, **kwargs)
            finally:
                _inside.reset(token)
        return wrapper

    def count_property(self, monkeypatch: pytest.MonkeyPatch, cls: type, name: str) -> None:
        prop = getattr(cls, name)

        def getter(obj: Any) -> Any:
            key = _inside.get()
            if key is not None:
                self.reads[key] += 1
            return prop.fget(obj)
        monkeypatch.setattr(cls, name, property(getter))

    def overruns(self, label: str) -> dict[str, tuple[int, int]]:
        """Datasets whose ``label`` calls read more than their size, with (reads, size)."""
        return {f"{self.sizes[k][0]}@{k[1]}": (n, self.sizes[k][1]) for k, n in self.reads.items()
                if k[0] == label and n > self.sizes[k][1]}


def _windowed_count(dataset: SlayerDataset) -> int:
    return sum(1 for f in dataset.fields if f.windowed)


@pytest.fixture
def scans(monkeypatch: pytest.MonkeyPatch) -> _Scans:
    out = _Scans()
    size = len
    _patch_everywhere(monkeypatch, models.declared_columns, out.wrap(
        "declared_columns", models.declared_columns, dataset_of=lambda d: d, size_of=lambda d: size(d.fields)))
    _patch_everywhere(monkeypatch, zoned_reads.field_for_column, out.wrap(
        "field_for_column", zoned_reads.field_for_column, dataset_of=lambda d, _c: d,
        size_of=lambda d: size(d.fields)))
    _patch_everywhere(monkeypatch, naming.windowed_column, out.wrap(
        "windowed_column", naming.windowed_column, dataset_of=lambda _f, *, dataset: dataset,
        size_of=_windowed_count))
    original_mint = naming._windowed_name

    def counting_mint(field: str, *, taken: set[str]) -> str:
        key = _inside.get()
        if key is not None and key[0] == "windowed_column":
            out.reads[key] += 1
        return original_mint(field, taken=taken)
    monkeypatch.setattr(naming, "_windowed_name", counting_mint)
    edt = SlayerDataset.effective_default_time_dimension.fget
    assert edt is not None
    monkeypatch.setattr(SlayerDataset, "effective_default_time_dimension", property(out.wrap(
        "default_time_dimension", edt, dataset_of=lambda d: d, size_of=lambda d: size(d.fields))))
    out.count_property(monkeypatch, DatasetField, "is_base")
    out.count_property(monkeypatch, DatasetField, "axis_candidate")
    return out


@pytest.mark.parametrize("fact", ["declared_columns", "field_for_column", "windowed_column"])
async def test_a_field_index_is_built_once_per_dataset(scans: _Scans, fact: str) -> None:
    async with w.wide_engine(WIDTH) as engine:
        scans.reads.clear()
        await _compile(engine, w.all_fields(w.QB, width=WIDTH))
    assert any(k[0] == fact for k in scans.reads)
    assert scans.overruns(fact) == {}


async def test_the_default_time_dimension_is_found_once_per_dataset(scans: _Scans) -> None:
    async with w.wide_engine(WIDTH) as engine:
        scans.reads.clear()
        await _compile(engine, w.all_fields(w.QB2, width=WIDTH))
    assert any(k[0] == "default_time_dimension" for k in scans.reads)
    assert scans.overruns("default_time_dimension") == {}


Universe = tuple[tuple[str, int], ...]


def _universe(datasets_by_name: Any, keep: list[Any]) -> Universe:
    keep.extend(datasets_by_name.values())
    return tuple((n, id(d)) for n, d in datasets_by_name.items())


async def test_list_children_are_built_once_per_universe(monkeypatch: pytest.MonkeyPatch) -> None:
    builds: Counter[Universe] = Counter()
    keep: list[Any] = []
    original = rw.with_list_children

    def children(datasets_by_name: dict[str, SlayerDataset]) -> dict[str, SlayerDataset]:
        builds[_universe(datasets_by_name, keep)] += 1
        return original(datasets_by_name)

    async with w.wide_engine(WIDTH) as engine:
        await _compile(engine, w.all_fields(w.QB, width=WIDTH))
        _patch_everywhere(monkeypatch, rw.with_list_children, children)
        await _compile(engine, w.all_fields(w.QB, width=WIDTH))
    assert builds
    assert {k: n for k, n in builds.items() if n > 1} == {}


async def test_list_child_names_scan_each_universe_once(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: Counter[Universe] = Counter()
    keep: list[Any] = []
    inside: ContextVar[Universe | None] = ContextVar("list_child_universe", default=None)
    original = rw.list_child_name
    list_of = SlayerDataset.list_of.fget
    assert list_of is not None

    def name(*, parent: str, field: str, datasets_by_name: Any) -> str:
        token = inside.set(_universe(datasets_by_name, keep))
        try:
            return original(parent=parent, field=field, datasets_by_name=datasets_by_name)
        finally:
            inside.reset(token)

    def counting(dataset: SlayerDataset) -> Any:
        universe = inside.get()
        if universe is not None:
            reads[universe] += 1
        return list_of(dataset)

    async with w.wide_engine(WIDTH) as engine:
        await _compile(engine, w.all_fields(w.QB, width=WIDTH))
        _patch_everywhere(monkeypatch, rw.list_child_name, name)
        monkeypatch.setattr(SlayerDataset, "list_of", property(counting))
        await _compile(engine, w.all_fields(w.QB, width=WIDTH))
    assert reads
    assert {k: n for k, n in reads.items() if n > len(k)} == {}


# --------------------------------------------------------------------------- binding and expansion (D6)


async def test_each_dataset_is_bound_once_per_layering(monkeypatch: pytest.MonkeyPatch) -> None:
    work: Counter[tuple[Any, ...]] = Counter()
    keep: list[Any] = []
    key: ContextVar[tuple[Any, ...] | None] = ContextVar("bind_key", default=None)
    original_bind = plan.bind_dataset

    def bind(dataset: SlayerDataset, *, layers: Any, bundle: Any, strict_mode_b: bool = True) -> SlayerDataset:
        keep.append(dataset)
        token = key.set((dataset.name, id(dataset), json.dumps(layers, sort_keys=True, default=str), strict_mode_b,
                         bundle.datasource_type, bundle.dialect))
        try:
            return original_bind(dataset, layers=layers, bundle=bundle, strict_mode_b=strict_mode_b)
        finally:
            key.reset(token)

    def counted(func: Callable[..., Any]) -> Callable[..., Any]:
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            k = key.get()
            if k is not None:
                work[k] += 1
            return func(*args, **kwargs)
        return wrapper

    async with w.wide_engine(8) as engine:
        query = w.all_fields(w.QB, width=8)
        await _compile(engine, query)
        monkeypatch.setattr(plan, "bind_dataset", bind)
        monkeypatch.setattr(plan, "substitute_dataset_sql_surfaces", counted(plan.substitute_dataset_sql_surfaces))
        monkeypatch.setattr(plan, "bind_dataset_metrics", counted(plan.bind_dataset_metrics))
        await _compile(engine, query)
    assert work
    assert {k: n for k, n in work.items() if n > 1} == {}


async def test_each_derived_reference_is_expanded_once_per_request(monkeypatch: pytest.MonkeyPatch) -> None:
    requests: Counter[tuple[Any, ...]] = Counter()
    keep: list[Any] = []
    original = reference_closure.expand_derived_refs_sync

    def expand(**kwargs: Any) -> Any:
        universe = kwargs["datasets_by_name"]
        keep.extend([kwargs["dataset"], *universe.values()])
        requests[(id(kwargs["dataset"]), kwargs["sql"], kwargs["alias_path"], tuple(kwargs["owner_path"]),
                  kwargs["dialect"], kwargs.get("sibling_first", False),
                  tuple((n, id(d)) for n, d in universe.items()))] += 1
        return original(**kwargs)

    async with w.wide_engine(8) as engine:
        query = w.all_fields(w.QB, width=8)
        await _compile(engine, query)
        monkeypatch.setattr(reference_closure, "expand_derived_refs_sync", expand)
        await _compile(engine, query)
    assert requests
    assert {k: n for k, n in requests.items() if n > 1} == {}


# --------------------------------------------------------------------------- unchanged output (D8)


def _shape(resp: SlayerResponse, records: list[Any]) -> tuple[Any, ...]:
    return (resp.sql, [x.model_dump() for x in resp.warnings], resp.columns, resp.population, resp.row_sources,
            [sorted(map(repr, r.items())) if isinstance(r, dict) else r.model_dump() for r in records])


@contextlib.contextmanager
def _no_memo() -> Generator[None]:
    yield


def _capturing(collector: Callable[[], Any], into: list[Any]) -> Callable[[], Any]:
    @contextlib.contextmanager
    def capture() -> Generator[Any]:
        with collector() as collected:
            yield collected
        into.append(collected)
    return capture


@pytest.mark.parametrize("case", ["wide", "nested", "list_field", "derived", "stages"])
async def test_the_statement_memo_changes_no_output(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    """Same SQL, warnings, bind records and read notices with the statement memo on and off."""
    records: list[Any] = []
    monkeypatch.setattr(query_engine, "collect_bind_records", _capturing(query_engine.collect_bind_records, records))
    monkeypatch.setattr(query_engine, "collect_read_notices", _capturing(query_engine.collect_read_notices, records))
    async with w.wide_engine(8) as engine:
        query = _queries(8)[case]
        records.clear()
        memoised = _shape(await _compile(engine, query), records)
        monkeypatch.setattr(query_engine, "relationship_graph_memo", _no_memo)
        records.clear()
        plain = _shape(await _compile(engine, query), records)
    assert len(memoised[-1]) >= 2
    assert memoised == plain
