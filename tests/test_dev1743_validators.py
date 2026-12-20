"""Validator relaxation (WP1): ``__`` is legal in dataset/query names, and a ``__slayer_`` name is a name like any
other."""

from __future__ import annotations

import tempfile

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.syntax import parse_expr
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev1743_fixtures import datasource


# --------------------------------------------------------------------------- #
# The ban is lifted: __ is legal in dataset / query names.
# --------------------------------------------------------------------------- #
class TestDunderNamesAccepted:
    def test_model_name_with_dunder_constructs(self) -> None:
        m = SlayerDataset(name="customer__region", data_source="ds",
                        source="customer_region")
        assert m.name == "customer__region"

    def test_query_name_with_dunder_constructs(self) -> None:
        q = SlayerQuery(name="stage__two", population="orders")
        assert q.name == "stage__two"

    def test_triple_underscore_model_name_constructs(self) -> None:
        m = SlayerDataset(name="a___b", data_source="ds", source="a___b")
        assert m.name == "a___b"


# --------------------------------------------------------------------------- #
# The remaining bans stay: dots and colons are still illegal in names.
# --------------------------------------------------------------------------- #
class TestDottedAndColonedNamesAccepted:
    @pytest.mark.parametrize("name", ["a.b", "orders.customers", "a:b"])
    def test_dotted_or_coloned_model_name_accepted(self, name: str) -> None:
        assert SlayerDataset(name=name, data_source="ds", source="t").name == name

    @pytest.mark.parametrize("name", ["a.b", "a:b"])
    def test_dotted_or_coloned_column_name_accepted(self, name: str) -> None:
        assert DatasetField(name=name, datatype=DataType.STRING).name == name

    @pytest.mark.parametrize("name", ["a.b", "a:b"])
    def test_dotted_or_coloned_measure_name_accepted(self, name: str) -> None:
        assert DatasetMetric(name=name, expression="sum(amount)").name == name

    @pytest.mark.parametrize("name", ["a.b", "a:b"])
    def test_dotted_or_coloned_query_name_accepted(self, name: str) -> None:
        assert SlayerQuery(name=name, population="orders").name == name


# --------------------------------------------------------------------------- #
# Field names with __ stay legal (D5 carve-out — unchanged).
# --------------------------------------------------------------------------- #
class TestFlatColumnNamesUnchanged:
    def test_flat_column_name_still_allowed(self) -> None:
        col = DatasetField(name="stores__name", datatype=DataType.STRING)
        assert col.name == "stores__name"


# --------------------------------------------------------------------------- #
# The __slayer_ prefix is accepted on every user-facing name surface.
# --------------------------------------------------------------------------- #
class TestSlayerPrefixAcceptedOnNames:
    def test_model_name_accepted(self) -> None:
        assert SlayerDataset(name="__slayer_x", data_source="ds", source="t").name == "__slayer_x"

    def test_query_name_accepted(self) -> None:
        assert SlayerQuery(name="__slayer_x", population="orders").name == "__slayer_x"

    def test_column_name_accepted(self) -> None:
        assert DatasetField(name="__slayer_agg_0__", datatype=DataType.STRING).name == "__slayer_agg_0__"

    def test_measure_name_accepted(self) -> None:
        assert DatasetMetric(name="__slayer_x", expression="sum(amount)").name == "__slayer_x"


# --------------------------------------------------------------------------- #
# The parser reads a __slayer_ identifier like any other.
# --------------------------------------------------------------------------- #
class TestParserSlayerPrefix:
    def test_literal_placeholder_spelling_parses(self) -> None:
        assert parse_expr("__slayer_agg_0__") is not None

    def test_slayer_prefixed_identifier_parses(self) -> None:
        assert parse_expr("__slayer_secret + 1") is not None

    def test_embedded_slayer_run_still_parses(self) -> None:
        parsed = parse_expr("foo__slayer_bar")
        assert parsed is not None

    def test_dotted_embedded_slayer_run_still_parses(self) -> None:
        parsed = parse_expr("sum(customers.foo__slayer_bar)")
        assert parsed is not None

    def test_unicode_embedded_slayer_run_still_parses(self) -> None:
        assert parse_expr("é__slayer_bar") is not None
        assert parse_expr("变量__slayer_bar") is not None

    def test_dunder_bearing_identifier_now_parses(self) -> None:
        # A bare __-bearing reference is no longer rejected by the parser
        # (binding legality is the binder's concern, not the parser's). A
        # aggregation like ``sum(a__b.col)`` would hide the dunder inside the
        # placeholder map, so a BARE name is the real probe for the relaxation.
        parsed = parse_expr("a__b")
        assert parsed is not None


# --------------------------------------------------------------------------- #
# A __-named dataset round-trips through both storage backends.
# --------------------------------------------------------------------------- #
class TestDunderNameRoundTripsStorage:
    @pytest.mark.asyncio
    async def test_yaml_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            storage = YAMLStorage(base_dir=d)
            await storage.save_datasource(datasource())
            m = SlayerDataset(name="a__b", data_source="test", source="a_b",
                            fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'])
            await storage.save_dataset(m)
            loaded = await storage.get_dataset("a__b", data_source="test")
            assert loaded is not None
            assert loaded.name == "a__b"

    @pytest.mark.asyncio
    async def test_sqlite_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            storage = SQLiteStorage(db_path=f"{d}/s.db")
            await storage.save_datasource(datasource())
            m = SlayerDataset(name="a__b", data_source="test", source="a_b",
                            fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'])
            await storage.save_dataset(m)
            loaded = await storage.get_dataset("a__b", data_source="test")
            assert loaded is not None
            assert loaded.name == "a__b"
