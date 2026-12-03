"""The one Mode-A resolution door (WP2), through public seams.

Exercised end-to-end (``engine.save_dataset`` for the save-time pass [C5],
``_engine_generate`` for the generation-time door) rather than against a private
helper, so the tests are robust to the resolver's internal shape.

Fail-first behaviors (feature missing today):
* a ``__``-named dataset resolves as an exact-match relationship target in Mode-A SQL;
* the legacy ``customers__regions`` split-alias form is a hard D2 error naming
  the dotted replacement, at BOTH save time and generation time;
* a dotted chain whose later hop is not a relationship raises naming the failing hop.

Invariant locks (must hold before and after):
* a physical ``schema.table.column`` reference stays opaque (never split).
"""

from __future__ import annotations

import tempfile

import pytest
import sqlglot
from sqlglot import exp

import slayer.engine.query_engine as qe_mod
from slayer.core.enums import DataType
from slayer.core.errors import UnresolvableDimensionRelationshipError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.field_expansion import _requalify
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev1743_fixtures import (
    ai_a,
    ai_a__b,
    ai_b,
    chain_customers,
    chain_regions,
    dunder_target,
)
from tests._engine_helpers import _engine_generate


async def _engine_with(datasets, *, dialect="postgres"):
    """Build an engine over ``datasets`` saved through the ENGINE (save-time pass)."""
    d = tempfile.mkdtemp()
    storage = YAMLStorage(base_dir=d)
    await storage.save_datasource(DatasourceConfig(name="test", type=dialect))
    engine = SlayerQueryEngine(storage=storage)
    for m in datasets:
        await engine.save_dataset(m)
    return engine


def _joined_table_names(sql: str) -> set[str]:
    """Physical table names that appear as ``exp.Table`` in the SQL — proves a
    join is actually WIRED (vs a raw substring hit anywhere in the text)."""
    tree = sqlglot.parse_one(sql, read="postgres")
    return {t.name for t in tree.find_all(exp.Table)}


# --------------------------------------------------------------------------- #
# A __-named dataset resolves as an exact-match Mode-A relationship target.
# --------------------------------------------------------------------------- #
class TestDunderTargetResolves:
    def _host_with_label(self) -> SlayerDataset:
        return SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="cr_id", datatype=DataType.INTEGER),
                # Mode-A reference to a DIRECT relationship target literally named
                # ``customer__region`` — exact match, single hop.
                DatasetField(name="region_label", datatype=DataType.STRING,
                       expression="customer__region.label"),
            ],
            relationships=[DatasetRelationship(to="customer__region",
                             from_columns=["cr_id"], to_columns=["id"])],
        )

    @pytest.mark.asyncio
    async def test_dunder_target_joins_and_projects(self) -> None:
        host = self._host_with_label()
        sql = await _engine_generate(
            query=SlayerQuery(population="orders", dimensions=["orders.region_label"]),
            dataset=host, extra_datasets=[dunder_target()],
        )
        # The dim's physical table is joined and its label column read.
        assert "customer_region_dim" in sql
        assert "label" in sql


# --------------------------------------------------------------------------- #
# The legacy __ split-alias form is a hard D2 error — save time.
# --------------------------------------------------------------------------- #
class TestLegacyDunderIsHardErrorAtSave:
    def _orders_with_legacy_alias(self) -> SlayerDataset:
        return SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                # No dataset literally named ``customers__regions`` exists; the
                # naive split walks customers -> regions, so this must be a D2
                # error naming the dotted replacement.
                DatasetField(name="rn", datatype=DataType.STRING,
                       expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression="customers__regions.name")])),
            ],
            relationships=[DatasetRelationship(to="customers",
                             from_columns=["customer_id"], to_columns=["id"])],
        )

    @pytest.mark.asyncio
    async def test_save_raises_d2_with_dotted_suggestion(self) -> None:
        engine = await _engine_with([chain_regions(), chain_customers()])
        model = self._orders_with_legacy_alias()
        with pytest.raises(ValueError) as ei:
            await engine.save_dataset(model)
        msg = str(ei.value)
        # Names BOTH the rejected legacy qualifier and the dotted replacement,
        # so an unrelated downstream error that merely quotes the path can't
        # satisfy it.
        assert "customers__regions" in msg
        assert "customers.regions.name" in msg


# --------------------------------------------------------------------------- #
# The legacy form ALSO errors at generation time (door covers bypass paths) [C5].
# _engine_generate saves via storage.save_model, bypassing the save-time pass.
# --------------------------------------------------------------------------- #
class TestLegacyDunderIsHardErrorAtGeneration:
    def _orders_with_legacy_alias(self) -> SlayerDataset:
        return SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="rn", datatype=DataType.STRING,
                       expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression="customers__regions.name")])),
            ],
            relationships=[DatasetRelationship(to="customers",
                             from_columns=["customer_id"], to_columns=["id"])],
        )

    @pytest.mark.asyncio
    async def test_generation_raises_d2(self) -> None:
        query = SlayerQuery(population="orders", dimensions=["orders.rn"])
        model = self._orders_with_legacy_alias()
        extras = [chain_customers(), chain_regions()]
        with pytest.raises(ValueError) as ei:
            await _engine_generate(
                query=query, dataset=model, extra_datasets=extras,
                validate=False,  # bypass save-time pass; door must still fire
            )
        msg = str(ei.value)
        assert "customers__regions" in msg
        assert "customers.regions.name" in msg


# --------------------------------------------------------------------------- #
# Save-time Mode-A validation covers reverse-only chains on relationship-less datasets.
# --------------------------------------------------------------------------- #
class TestModeAValidationOverReverseOnlyEdge:
    @pytest.mark.asyncio
    async def test_broken_tail_hop_rejected_on_joinless_model(self) -> None:
        # orders declares the only edge; customers has NO relationships, but its
        # Mode-A chain over the reverse hop still validates.
        orders = SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
            ],
            relationships=[DatasetRelationship(to="customers",
                             from_columns=["customer_id"], to_columns=["id"])],
        )
        engine = await _engine_with([orders])
        customers = SlayerDataset(
            name="customers", data_source="test", sql_table="customers",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="bad", datatype=DataType.STRING,
                       expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression="orders.nonexistent.name")])),
            ],
        )
        with pytest.raises(UnresolvableDimensionRelationshipError):
            await engine.save_dataset(customers)


# --------------------------------------------------------------------------- #
# A dotted chain whose later hop is not a relationship raises naming the failing hop.
# --------------------------------------------------------------------------- #
class TestBrokenChainNamesFailingHop:
    def _orders_broken_chain(self) -> SlayerDataset:
        return SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                # customers is a relationship target; nonexistent is not one on it.
                DatasetField(name="bad", datatype=DataType.STRING,
                       expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="POSTGRES", expression="customers.nonexistent.name")])),
            ],
            relationships=[DatasetRelationship(to="customers",
                             from_columns=["customer_id"], to_columns=["id"])],
        )

    @pytest.mark.asyncio
    async def test_save_raises_naming_the_hop(self) -> None:
        engine = await _engine_with([chain_regions(), chain_customers()])
        model = self._orders_broken_chain()
        with pytest.raises(UnresolvableDimensionRelationshipError) as ei:
            await engine.save_dataset(model)
        assert "nonexistent" in str(ei.value)


# Physical-ref opacity ("a non-relationship-target qualifier is never segmented") is a
# resolver-level invariant tested against the normalizer in the flipped
# tests/test_dot_path_in_sql.py — end-to-end it fights the scope checker, since
# a 3-part ref to a table that is not actually joined leaks scope regardless of
# the flip.


# --------------------------------------------------------------------------- #
# Invariant: an explicit host-name qualifier resolves to the host (2-part ref
# where the qualifier equals the source relation).
# --------------------------------------------------------------------------- #
class TestExactHostQualifier:
    @pytest.mark.asyncio
    async def test_host_qualified_column_resolves(self) -> None:
        host = SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                # Explicit host qualifier — resolves to the host relation.
                DatasetField(name="doubled", datatype=DataType.FLOAT, expression="orders.amount * 2"),
                DatasetField(name="amount", datatype=DataType.FLOAT),
            ],
        )
        sql = await _engine_generate(
            query=SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.doubled)"}]}),
            dataset=host,
        )
        assert "amount" in sql


# --------------------------------------------------------------------------- #
# The same resolution applies on the OTHER two Mode-A free-SQL surfaces:
# DatasetField.filter and SlayerDataset.filters (the plan changes all three).
# --------------------------------------------------------------------------- #
class TestFilterSurfacesResolve:
    def _host(self, *, col_filter=None, dataset_filters=None) -> SlayerDataset:
        return SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="customer_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT, filter=col_filter),
            ],
            relationships=[DatasetRelationship(to="customers",
                             from_columns=["customer_id"], to_columns=["id"])],
            filters=list(dataset_filters) if dataset_filters else [],
        )

    @pytest.mark.asyncio
    async def test_column_filter_legacy_dunder_is_d2(self) -> None:
        engine = await _engine_with([chain_regions(), chain_customers()])
        host = self._host(col_filter="customers__regions.name = 'US'")
        with pytest.raises(ValueError) as ei:
            await engine.save_dataset(host)
        assert "customers.regions.name" in str(ei.value)

    @pytest.mark.asyncio
    async def test_model_filter_legacy_dunder_is_d2(self) -> None:
        engine = await _engine_with([chain_regions(), chain_customers()])
        host = self._host(dataset_filters=["customers__regions.name = 'US'"])
        with pytest.raises(ValueError) as ei:
            await engine.save_dataset(host)
        assert "customers.regions.name" in str(ei.value)


# --------------------------------------------------------------------------- #
# D1 headline: ambiguity is structurally impossible. With a direct dataset named
# ``a__b`` AND a chain ``a → b``, ``a__b.x`` is the direct dataset and ``a.b.x`` is
# the chain — both resolve, to DIFFERENT relations, no error.
# --------------------------------------------------------------------------- #
class TestAmbiguityImpossible:
    def _host(self) -> SlayerDataset:
        return SlayerDataset(
            name="host", data_source="test", sql_table="host",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="a_id", datatype=DataType.INTEGER),
                DatasetField(name="ab_id", datatype=DataType.INTEGER),
                DatasetField(name="chain_val", datatype=DataType.STRING, expression="a.b.val"),
                DatasetField(name="direct_val", datatype=DataType.STRING, expression="a__b.val"),
            ],
            relationships=[
                DatasetRelationship(to="a", from_columns=["a_id"], to_columns=["id"]),
                DatasetRelationship(to="a__b", from_columns=["ab_id"], to_columns=["id"]),
            ],
        )

    @pytest.mark.asyncio
    async def test_direct_model_and_chain_resolve_to_distinct_relations(self) -> None:
        sql = await _engine_generate(
            query=SlayerQuery(population="host",
                              dimensions=["host.chain_val", "host.direct_val"]),
            dataset=self._host(), extra_datasets=[ai_a(), ai_b(), ai_a__b()],
        )
        # The chain's leaf table and the direct dataset's table are BOTH joined
        # (assert on parsed exp.Table names, not a raw substring).
        joined = _joined_table_names(sql)
        assert "a_b_direct" in joined, f"direct dataset a__b not joined:\n{sql}"
        assert "b" in joined, f"chain leaf table b not joined:\n{sql}"


# --------------------------------------------------------------------------- #
# Deep dotted chain (5 name parts -> nested Dot AST, not flat Column.parts) [C4].
# --------------------------------------------------------------------------- #
class TestDeepDottedChainResolves:
    def _four_hop_datasets(self):
        d = lambda name, cols, joins=(): SlayerDataset(  # noqa: E731
            name=name, data_source="test", sql_table=name,
            fields=cols, relationships=list(joins),
        )
        leaf = d("dd", [DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                        DatasetField(name="v", datatype=DataType.STRING)])
        cc = d("cc", [DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                      DatasetField(name="dd_id", datatype=DataType.INTEGER)],
               [DatasetRelationship(to="dd", from_columns=["dd_id"], to_columns=["id"])])
        bb = d("bb", [DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                      DatasetField(name="cc_id", datatype=DataType.INTEGER)],
               [DatasetRelationship(to="cc", from_columns=["cc_id"], to_columns=["id"])])
        aa = d("aa", [DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                      DatasetField(name="bb_id", datatype=DataType.INTEGER)],
               [DatasetRelationship(to="bb", from_columns=["bb_id"], to_columns=["id"])])
        host = SlayerDataset(
            name="hh", data_source="test", sql_table="hh",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="aa_id", datatype=DataType.INTEGER),
                # 5 name parts: aa.bb.cc.dd.v — a nested-Dot AST, not 4-part
                # Column.parts. The extraction layer must still walk it.
                DatasetField(name="deep", datatype=DataType.STRING, expression="aa.bb.cc.dd.v"),
            ],
            relationships=[DatasetRelationship(to="aa", from_columns=["aa_id"], to_columns=["id"])],
        )
        return host, [aa, bb, cc, leaf]

    @pytest.mark.asyncio
    async def test_five_part_chain_resolves(self) -> None:
        host, extra = self._four_hop_datasets()
        sql = await _engine_generate(
            query=SlayerQuery(population="hh", dimensions=["hh.deep"]),
            dataset=host, extra_datasets=extra,
        )
        # Every hop's physical table is actually joined (parsed exp.Table names,
        # not a raw substring — the aliases are the __-joined path aa__bb__cc__dd).
        joined = _joined_table_names(sql)
        for tbl in ("aa", "bb", "cc", "dd"):
            assert tbl in joined, f"hop table {tbl} not joined:\n{sql}"


# --------------------------------------------------------------------------- #
# The save-time Mode-A door parses with the datasource's OWN dialect (Codex/CR),
# not a hardcoded postgres — else valid non-Postgres Mode-A SQL can be rejected.
# --------------------------------------------------------------------------- #
class TestModeAValidationDialect:
    @pytest.mark.asyncio
    async def test_save_time_mode_a_uses_datasource_dialect(self, monkeypatch: pytest.MonkeyPatch) -> None:
        captured: dict = {}

        def _spy(*, sql, dataset, alias_path, datasets_by_name, dialect):
            captured["dialect"] = dialect

        monkeypatch.setattr(qe_mod, "expand_derived_refs_sync", _spy)

        d = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=d)
        await storage.save_datasource(DatasourceConfig(name="test", type="mysql"))
        engine = SlayerQueryEngine(storage=storage)
        host = SlayerDataset(
            name="orders", data_source="test", sql_table="orders",
            fields=[
                DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="cr_id", datatype=DataType.INTEGER),
                DatasetField(name="rl", datatype=DataType.STRING, expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="MYSQL", expression="customer__region.label")])),
            ],
            relationships=[DatasetRelationship(to="customer__region",
                             from_columns=["cr_id"], to_columns=["id"])],
        )
        await engine.save_dataset(host)
        assert captured.get("dialect") == "mysql"


# --------------------------------------------------------------------------- #
# A quoted / mixed-case leaf in a deep (nested-Dot) chain keeps its quoting when
# re-qualified — else it mis-references the physical column on case-folding
# dialects (CR).
# --------------------------------------------------------------------------- #
def test_requalify_preserves_quoted_mixed_case_deep_leaf() -> None:
    node = sqlglot.parse_one('a.b.c.d."Spend"')  # nested Dot, quoted mixed-case leaf
    out = _requalify(node, alias="x__y", leaf="Spend")
    assert '"Spend"' in out.sql(), out.sql()
