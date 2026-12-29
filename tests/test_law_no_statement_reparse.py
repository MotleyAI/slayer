"""Law (python.sql.arc42.md §3.1): statements are composed as AST and rendered to text once.

The conftest autouse fixture (``tests/_statement_render_law.py``) fails any test
in which an AST statement builder renders a query node to SQL text; these are
its self-tests plus a compile sweep over every assembly seam.
"""

from __future__ import annotations

import ast
import asyncio
import gc
import inspect
import sys
import textwrap
import types
from typing import cast

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect

import slayer.engine.query_engine as query_engine_module
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.generator import SQLGenerator
from tests import _statement_render_law as law
from tests._dev1965_fixtures import cumsum_chain, gen, month_td, orders_dataset, q
from tests._engine_helpers import _engine_generate
from tests.test_query_backed_identifier_length import _expand


def _fake_builder(fn):
    return law.guard_builder(fn, "fake_builder")


def _inner() -> exp.Select:
    return exp.select("a").from_("t")


class TestSelfCheck:
    def test_render_then_parse_inside_a_builder_fails(self) -> None:
        @_fake_builder
        def build() -> exp.Select:
            text = _inner().sql()
            return exp.select("*").from_(cast(exp.Select, sqlglot.parse_one(text)).subquery("x"))

        with pytest.raises(law.StatementRenderedDuringComposition, match="fake_builder"):
            build()

    def test_render_edit_then_parse_inside_a_builder_fails(self) -> None:
        @_fake_builder
        def build() -> exp.Select:
            text = _inner().sql().replace("a", "b")
            return exp.select("*").from_(cast(exp.Select, sqlglot.parse_one(text)).subquery("x"))

        with pytest.raises(law.StatementRenderedDuringComposition):
            build()

    def test_render_of_an_embedded_query_inside_a_builder_fails(self) -> None:
        @_fake_builder
        def build() -> str:
            return exp.column("a").isin(query=_inner()).sql()

        with pytest.raises(law.StatementRenderedDuringComposition):
            build()

    def test_ast_only_composition_passes(self) -> None:
        @_fake_builder
        def build() -> exp.Select:
            return exp.select("*").from_(_inner().subquery("x"))

        assert build().sql() == "SELECT * FROM (SELECT a FROM t) AS x"

    def test_value_render_inside_a_builder_passes(self) -> None:
        @_fake_builder
        def build() -> str:
            return exp.column("a").eq(1).sql()

        assert build() == "a = 1"

    def test_the_finisher_may_render_inside_a_builder(self) -> None:
        finish = law.guard_builder(lambda select: select.sql(), None)

        @_fake_builder
        def build() -> str:
            return finish(_inner())

        assert build() == "SELECT a FROM t"

    def test_async_builder_is_guarded(self) -> None:
        async def build() -> str:
            return _inner().sql()

        coroutine = _fake_builder(build)()
        with pytest.raises(law.StatementRenderedDuringComposition):
            asyncio.run(coroutine)


class TestTargets:
    @pytest.mark.parametrize(
        ("module", "qualname"), [*law.BUILDERS, *law.FINISHERS, *law.VALUE_LAYER_EXEMPT],
    )
    def test_every_target_exists(self, module: str, qualname: str) -> None:
        assert law.resolve(module, qualname) is not None, (
            f"law target {module}.{qualname} is gone; re-point BUILDERS at its successor"
        )

    def test_a_missing_builder_resolves_to_none(self) -> None:
        assert law.resolve("slayer.sql.generator", "SQLGenerator._no_such_builder") is None
        assert law.resolve("slayer.sql.generator", "_no_such_builder") is None

    def test_fixture_guards_every_present_builder(self) -> None:
        for module, qualname in law.BUILDERS:
            target = law.resolve(module, qualname)
            if target is not None:
                assert getattr(target[2], law.GUARD_MARK, None) == qualname, qualname
        for module, qualname in (*law.FINISHERS, *law.VALUE_LAYER_EXEMPT):
            target = law.resolve(module, qualname)
            if target is not None:
                assert getattr(target[2], law.GUARD_MARK, None) == "finisher", qualname
        assert getattr(Dialect.generate, law.GUARD_MARK, None) == "Dialect.generate"

    def test_by_name_imports_are_guarded(self) -> None:
        fn = query_engine_module.build_flat_rename_wrapper
        assert getattr(fn, law.GUARD_MARK, None) == "build_flat_rename_wrapper"

    def test_install_survives_an_import_during_its_module_scan(self) -> None:
        # A finalizer run by GC mid-scan may import, growing sys.modules; each import holds a by-name copy.
        target = law.resolve("slayer.sql.stage_wrapper", "build_flat_rename_wrapper")
        assert target is not None
        _, attr, guard = target
        added: list[str] = []

        def _import_on_gc(phase: str, _info: dict) -> None:
            if phase == "start":
                added.append(f"slayer._law_gc_probe_{len(added)}")
                module = types.ModuleType(added[-1])
                setattr(module, attr, inspect.unwrap(guard))
                sys.modules[added[-1]] = module

        threshold = gc.get_threshold()
        gc.callbacks.append(_import_on_gc)
        gc.set_threshold(1)
        try:
            with pytest.MonkeyPatch.context() as mp:
                try:
                    law.install(mp)
                finally:
                    gc.set_threshold(*threshold)
                    gc.callbacks.remove(_import_on_gc)
                law.install(mp)  # the next test's scan
                unguarded = [name for name in added if getattr(getattr(sys.modules[name], attr), law.GUARD_MARK, None) is None]
        finally:
            for name in added:
                sys.modules.pop(name, None)
        assert added
        assert unguarded == []


class TestEngine:
    def test_prepare_pipeline_never_parses_rendered_sql(self) -> None:
        source = textwrap.dedent(inspect.getsource(SlayerQueryEngine._prepare_pipeline))
        called = {
            node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, "id", "")
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call)
        }
        assert "parse_one" not in called


class TestLiveGenerator:
    async def test_a_statement_render_inside_the_generator_is_caught(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def _renders(**_kw) -> None:
            _inner().sql()

        monkeypatch.setattr(SQLGenerator, "_assert_stages_assigned", staticmethod(_renders))
        query = q(dimensions=["orders.status"], metrics=["sum(orders.amount)"])
        with pytest.raises(law.StatementRenderedDuringComposition):
            await gen(query, dialect="postgres")


# --------------------------------------------------------------------------- #
# Every assembly seam compiles under the law.
# --------------------------------------------------------------------------- #
def _stats_datasets() -> list[SlayerDataset]:
    orders = orders_dataset()
    orders.relationships = [DatasetRelationship(to="customers", from_columns=["id"], to_columns=["id"])]
    customers = SlayerDataset(
        name="customers", source="customers", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="tier", expression="tier", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    return [orders, customers]


_SEAMS = {
    "plain_hidden_order": q(
        dimensions=["orders.status"], metrics=["sum(orders.amount)"],
        order=[{"field": "max(orders.amount)", "direction": "desc"}], limit=2,
    ),
    "where_having": q(
        dimensions=["orders.region"], metrics=["sum(orders.amount)"],
        filters=["orders.amount > 15", "orders.region == 'US' or orders.region == 'EU'", "sum(orders.amount) > 55 or count(orders.amount) > 2"],
    ),
    "chain_post_filter_paginated": cumsum_chain(
        filters=["cumsum(sum(orders.amount)) > 50"],
        order=[{"field": "orders.created_at", "direction": "desc"}], limit=2, offset=1,
    ),
    "windowed_producer": q(
        time_dimensions=month_td(),
        metrics=[{"metric": "covar_samp(orders.amount, other=orders.qty, window='90d')", "alias": "cv"}],
    ),
    "cross_model_combined": q(
        dimensions=["orders.status"],
        metrics=[{"metric": "sum(orders.amount) / count(customers.id)", "alias": "r"}],
    ),
    "multi_stage": [
        {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
         "time_dimensions": month_td(),
         "metrics": [{"metric": "covar_samp(orders.amount, other=orders.qty, window='90d')", "alias": "cv"}]},
        {"population": "s1", "dimensions": ["s1.status"], "metrics": [{"metric": "max(s1.cv)", "alias": "m"}]},
    ],
}


@pytest.mark.parametrize("dialect", ["postgres", "mysql", "tsql", "bigquery"])
@pytest.mark.parametrize("seam", sorted(_SEAMS))
async def test_every_seam_composes_without_a_statement_render(seam: str, dialect: str) -> None:
    models = _stats_datasets()
    sql = await _engine_generate(
        query=_SEAMS[seam], dataset=models[0], extra_datasets=models[1:],
        dialect=dialect, validate=False,
    )
    assert sql


@pytest.mark.parametrize("ds_type", ["postgres", "mssql", "bigquery"])
async def test_query_backed_expansion_composes_without_a_statement_render(ds_type: str) -> None:
    _, sql = await _expand(
        ds_type=ds_type,
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
        ],
        dimensions=["orders.status"],
    )
    assert sql
