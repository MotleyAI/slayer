"""Explicit time arg on first/last (bugs b, c, d-cross), end-to-end over SQLite."""
from __future__ import annotations

import os
import re
import tempfile
from decimal import Decimal
from typing import AsyncIterator
from unittest import mock

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.keys import (
    AggregateKey,
    FieldKey,
    FieldSqlKey,
    Phase,
)
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, TimeDimension
from slayer.ir.planned import ValueSlot
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.ranked_planner import (
    explicit_ranking_key,
    resolve_ranking_time_key,
)
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.storage.sqlite_conn import transaction
from slayer.sql.generator import SQLGenerator
from slayer.sql.naming import AliasAllocator
from slayer.sql.scope import ScopeFrame
from slayer.storage.yaml_storage import YAMLStorage
from tests._trusted import trusting_all




def _orders_dataset(with_amount: bool = False) -> SlayerDataset:
    """Orders joined to customers; ``with_amount`` adds amount/created_at."""
    columns = [
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="status", datatype=DataType.STRING),
    ]
    if with_amount:
        columns += [
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
        ]
    columns.append(DatasetField(name="customer_id", datatype=DataType.INTEGER))
    return SlayerDataset(
        name="orders",
        sql_table="orders",
        data_source="prod",
        fields=columns,
        relationships=[DatasetRelationship(
            to="customers",
            from_columns=["customer_id"], to_columns=["id"],
        )],
    )


async def _engine_from_sql(
    *,
    ddl: list[str],
    inserts: list[tuple[str, list[tuple]]],
    datasets: list[SlayerDataset],
) -> SlayerQueryEngine:
    """Build a ``SlayerQueryEngine`` over a throwaway seeded SQLite file."""
    d = tempfile.mkdtemp()
    db_path = os.path.join(d, "t.db")
    with transaction(db_path) as con:
        cur = con.cursor()
        for stmt in ddl:
            cur.execute(stmt)
        for sql, rows in inserts:
            cur.executemany(sql, rows)

    storage = YAMLStorage(base_dir=os.path.join(d, "store"))
    await storage.save_datasource(
        DatasourceConfig(name="prod", type="sqlite", database=db_path)
    )
    for model in trusting_all(datasets):
        await storage.save_dataset(model)
    return SlayerQueryEngine(storage=storage)


@pytest.fixture
async def engine_with_seeded_data() -> AsyncIterator[SlayerQueryEngine]:
    """SQLite with two orders per status, ``created_at`` strictly ordered."""
    yield await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, amount REAL, "
            "created_at TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, amount REAL, "
            "signup_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?,?,?)", [
                (1, "paid", 10.0, "2024-01-01", 1),
                (2, "paid", 20.0, "2024-01-05", 1),
                (3, "open", 7.0, "2024-01-02", 2),
                (4, "open", 14.0, "2024-01-08", 3),
            ]),
            ("INSERT INTO customers VALUES (?,?,?,?)", [
                (1, "NA", 100.0, "2023-06-01"),
                (2, "NA", 50.0, "2023-07-01"),
                (3, "EU", 70.0, "2023-08-01"),
            ]),
        ],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                    DatasetField(name="signup_at", datatype=DataType.DATETIME),
                    DatasetField(
                        name="signup_at_alias",
                        expression="signup_at",
                        datatype=DataType.DATETIME,
                    ),
                ],
            ),
            _orders_dataset(with_amount=True),
        ],
    )




async def test_b_no_time_dimension_with_explicit_time_arg(
    engine_with_seeded_data: SlayerQueryEngine,
) -> None:
    engine = engine_with_seeded_data
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "last(orders.amount, orders.created_at)"}],
    }))
    assert resp.data, resp.sql
    by_status = {row["orders.status"]: row for row in resp.data}
    last_key = next(
        k for k in by_status["paid"].keys() if "last" in k.lower()
    )
    assert by_status["paid"][last_key] == pytest.approx(20.0)
    assert by_status["open"][last_key] == pytest.approx(14.0)




async def test_c_cross_model_bare_column_explicit_time_arg(
    engine_with_seeded_data: SlayerQueryEngine,
) -> None:
    engine = engine_with_seeded_data
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(customers.amount, customers.signup_at)"}],
    }))
    assert resp.data, resp.sql
    by_region = {row["customers.region"]: row for row in resp.data}
    last_key = next(
        k for k in by_region["NA"].keys() if "last" in k.lower()
    )
    assert by_region["NA"][last_key] == pytest.approx(50.0)
    assert by_region["EU"][last_key] == pytest.approx(70.0)




async def test_local_first_last_over_derived_column_expands_inner_refs(
    engine_with_seeded_data: SlayerQueryEngine,
) -> None:
    """Derived ``ColumnSqlKey`` aggregate source must qualify inner bare refs; the execute is the pin (an unqualified ref fails 'no such column')."""
    engine = engine_with_seeded_data
    orders = await engine.storage.get_dataset("orders")
    assert orders is not None
    orders = orders.model_copy(update={
        "fields": list(orders.fields) + [
            DatasetField(
                name="net_amount",
                expression="amount * 0.9",
                datatype=DataType.FLOAT,
            ),
        ],
    })
    await engine.storage.save_dataset(orders)

    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "last(orders.net_amount, orders.created_at)"}],
    }))
    assert resp.data, resp.sql


async def test_cross_model_first_last_uses_target_default_time_dimension() -> None:
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, amount REAL, "
            "created_at TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, amount REAL, "
            "signup_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?,?,?)", [
                (1, "paid", 10.0, "2024-01-01", 1),
                (2, "open", 7.0, "2024-01-02", 2),
            ]),
            ("INSERT INTO customers VALUES (?,?,?,?)", [
                (1, "NA", 100.0, "2023-06-01"),
                (2, "NA", 50.0, "2023-07-01"),
                (3, "EU", 70.0, "2023-08-01"),
            ]),
        ],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                default_time_dimension="signup_at",  # ← the fallback target
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                    DatasetField(name="signup_at", datatype=DataType.DATETIME),
                ],
            ),
            _orders_dataset(with_amount=True),
        ],
    )

    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(customers.amount)"}],
    }))
    by_region = {row["customers.region"]: row for row in resp.data}
    assert set(by_region) == {"NA"}, resp.sql
    last_key = next(k for k in by_region["NA"].keys() if "last" in k.lower())
    assert by_region["NA"][last_key] == pytest.approx(50.0), resp.sql


async def test_cross_model_first_last_with_no_time_at_all_raises() -> None:
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, amount REAL)",
        ],
        inserts=[],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                ],
            ),
            SlayerDataset(
                name="orders",
                sql_table="orders",
                data_source="prod",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                ],
                relationships=[DatasetRelationship(
                    to="customers",
                    from_columns=["customer_id"], to_columns=["id"],
                )],
            ),
        ],
    )

    query = SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(customers.amount)"}],
    })
    with pytest.raises(ValueError, match=r"first/last.*ranking time"):
        await engine.execute(query)


async def test_d_cross_cross_model_derived_time_arg(
    engine_with_seeded_data: SlayerQueryEngine,
) -> None:
    engine = engine_with_seeded_data
    resp = await engine.execute(SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.DAY,
        )],
        metrics=[{
            "metric": "last(customers.amount, customers.signup_at_alias)",
        }],
        to_many_handling="broadcast",
    ))
    assert resp.data, resp.sql


async def test_cross_model_last_with_target_filter_ranks_filtered_rows() -> None:
    """Target-dataset filter must be pushed INSIDE the ranked subquery, else the newest-but-excluded row wins ``_last_rn = 1`` and the outer MAX returns NULL."""
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, amount REAL, "
            "signup_at TEXT, deleted_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?)",
             [(1, "paid", 1), (2, "paid", 2)]),
            ("INSERT INTO customers VALUES (?,?,?,?,?)", [
                (1, "NA", 100.0, "2023-06-01", None),
                (2, "NA", 999.0, "2023-08-01", "2024-01-01"),
            ]),
        ],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                default_time_dimension="signup_at",
                filters=["deleted_at IS NULL"],
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                    DatasetField(name="signup_at", datatype=DataType.DATETIME),
                    DatasetField(name="deleted_at", datatype=DataType.DATETIME),
                ],
            ),
            _orders_dataset(),
        ],
    )

    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(customers.amount)"}],
    }))
    by_region = {row["customers.region"]: row for row in resp.data}
    # Orders of a deleted customer read the filtered-out target as NULL.
    assert set(by_region) == {"NA", None}, resp.sql
    last_key = next(k for k in by_region["NA"].keys() if "last" in k.lower())
    # The newer (999.0) row is deleted; ranking should skip it and surface
    # the older active row's amount (100.0). A NULL here is the regression.
    assert by_region["NA"][last_key] == pytest.approx(100.0), resp.sql


async def test_cross_model_last_over_column_filter_masks_the_newest_row() -> None:
    """A ``DatasetField.filter`` masks the value; it never restricts the
    ranking. ``last(customers.active_amount)`` ranks customers by ``signup_at`` and
    the newest (id 3, 2023-09-01) is ``inactive``, so its masked value is NULL —
    the older active 100.0 is not reached (a row-restricting WHERE belongs in the
    query, not the field)."""
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, amount REAL, "
            "signup_at TEXT, status TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?)", [(1, "paid", 1)]),
            ("INSERT INTO customers VALUES (?,?,?,?,?)", [
                (1, "NA", 100.0, "2023-06-01", "active"),
                (2, "NA", 200.0, "2023-07-01", "inactive"),
                (3, "NA", 300.0, "2023-09-01", "inactive"),
            ]),
        ],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                default_time_dimension="signup_at",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                    DatasetField(name="signup_at", datatype=DataType.DATETIME),
                    DatasetField(name="status", datatype=DataType.STRING),
                    DatasetField(
                        name="active_amount",
                        expression="amount",
                        filter="status = 'active'",
                        datatype=DataType.FLOAT,
                    ),
                ],
            ),
            _orders_dataset(),
        ],
    )

    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(customers.active_amount)"}],
    }))
    by_region = {row["customers.region"]: row for row in resp.data}
    assert set(by_region) == {"NA"}, resp.sql
    last_key = next(k for k in by_region["NA"].keys() if "last" in k.lower())
    assert by_region["NA"][last_key] is None, resp.sql


async def test_local_last_over_derived_complex_time_col_qualifies_under_join() -> None:
    """Both joined tables carry ``created_at``; a derived complex time arg must qualify the inner ref to ``orders`` or SQLite raises 'ambiguous column'."""
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, amount REAL, "
            "created_at TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, created_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?,?)", [
                (1, 10.0, "2024-01-01", 1),
                (2, 20.0, "2024-01-05", 1),   # newest NA order → last = 20
                (3, 7.0, "2024-01-02", 2),
            ]),
            ("INSERT INTO customers VALUES (?,?,?)", [
                (1, "NA", "2099-01-01"),  # later than any order, to lose if unqualified
                (2, "NA", "2099-02-01"),
            ]),
        ],
        datasets=[
            SlayerDataset(
                name="customers",
                sql_table="customers",
                data_source="prod",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="region", datatype=DataType.STRING),
                    DatasetField(name="created_at", datatype=DataType.DATETIME),
                ],
            ),
            SlayerDataset(
                name="orders",
                sql_table="orders",
                data_source="prod",
                fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                    DatasetField(name="amount", datatype=DataType.FLOAT),
                    DatasetField(name="created_at", datatype=DataType.DATETIME),
                    DatasetField(name="customer_id", datatype=DataType.INTEGER),
                    DatasetField(
                        name="created_day",
                        expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="date(created_at)")]),
                        datatype=DataType.DATETIME,
                    ),
                ],
                relationships=[DatasetRelationship(
                    to="customers",
                    from_columns=["customer_id"], to_columns=["id"],
                )],
            ),
        ],
    )

    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(orders.amount, orders.created_day)"}],
    }))
    assert resp.data, resp.sql
    by_region = {row["customers.region"]: row for row in resp.data}
    last_key = next(k for k in by_region["NA"].keys() if "last" in k.lower())
    assert by_region["NA"][last_key] == pytest.approx(20.0), resp.sql




def _u_regions() -> SlayerDataset:
    return SlayerDataset(
        name="regions", sql_table="regions", data_source="prod",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="name", datatype=DataType.STRING),
            DatasetField(name="opened_at", datatype=DataType.DATETIME),
        ],
    )


def _u_customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers", sql_table="customers", data_source="prod",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="signup_at", datatype=DataType.DATETIME),
            DatasetField(name="signup_at_alias", expression="signup_at", datatype=DataType.DATETIME),
        ],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    )


def _u_orders(extra: list[DatasetField] | None = None) -> SlayerDataset:
    cols = [
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="status", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.FLOAT),
        DatasetField(name="created_at", datatype=DataType.DATETIME),
        DatasetField(name="customer_id", datatype=DataType.INTEGER),
    ]
    cols += extra or []
    return SlayerDataset(
        name="orders", sql_table="orders", data_source="prod",
        fields=cols,
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )


def _u_bundle(orders: SlayerDataset) -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=orders,
        referenced_datasets=[orders, _u_customers(), _u_regions()],
    )


def _planned_slots(query: SlayerQuery, bundle: ResolvedSourceBundle):
    planned = plan_query(query=query, bundle=bundle)
    slots_by_id = {
        s.id: s
        for s in (
            list(planned.row_slots)
            + list(planned.aggregate_slots)
            + list(planned.combined_expression_slots)
        )
    }
    return list(planned.projection), slots_by_id


def _host_scope(
    gen: SQLGenerator, *, source_dataset: SlayerDataset, bundle: ResolvedSourceBundle,
    relation: str | None = None,
) -> ScopeFrame:
    alloc = AliasAllocator()
    rel = relation or source_dataset.name
    return ScopeFrame(
        scope_id=alloc.next_scope_id(rel),
        root_dataset=source_dataset, root_relation=rel,
        bundle=bundle, dialect=gen._dialect, allocator=alloc,
    )


class TestExplicitTimeArgOf:
    def _gen(self) -> SQLGenerator:
        return SQLGenerator(dialect="postgres")

    def test_returns_first_columnkey(self) -> None:
        key = AggregateKey(
            source=FieldKey(leaf="amount"), agg="last",
            args=(FieldKey(leaf="created_at"),),
        )
        assert self._gen()._explicit_time_arg_of(key) == FieldKey(leaf="created_at")

    def test_returns_first_columnsqlkey(self) -> None:
        arg = FieldSqlKey(path=(), dataset="orders", field_name="created_at_alias")
        key = AggregateKey(source=FieldKey(leaf="amount"), agg="first", args=(arg,))
        assert self._gen()._explicit_time_arg_of(key) == arg

    def test_returns_path_bearing_arg_as_is(self) -> None:
        arg = FieldKey(path=("customers",), leaf="signup_at")
        key = AggregateKey(source=FieldKey(leaf="amount"), agg="last", args=(arg,))
        assert self._gen()._explicit_time_arg_of(key) == arg

    def test_none_for_non_first_last(self) -> None:
        key = AggregateKey(
            source=FieldKey(leaf="amount"), agg="sum",
            args=(FieldKey(leaf="created_at"),),
        )
        assert self._gen()._explicit_time_arg_of(key) is None

    def test_none_for_empty_args(self) -> None:
        key = AggregateKey(source=FieldKey(leaf="amount"), agg="last", args=())
        assert self._gen()._explicit_time_arg_of(key) is None

    def test_none_when_first_arg_is_scalar(self) -> None:
        key = AggregateKey(
            source=FieldKey(leaf="amount"), agg="last",
            args=(Decimal("5"),),
        )
        assert self._gen()._explicit_time_arg_of(key) is None


class TestTimeArgJoinDiscovery:
    def _gen(self) -> SQLGenerator:
        return SQLGenerator(dialect="postgres")

    def _run(self, query: SlayerQuery, orders: SlayerDataset) -> ScopeFrame:
        bundle = _u_bundle(orders)
        planned = plan_query(query=query, bundle=bundle)
        sub = (
            planned.regroup_attach_plans[0].producer_plan
            if planned.regroup_attach_plans
            else planned
        )
        slots = {
            s.id: s
            for s in (
                list(sub.row_slots)
                + list(sub.aggregate_slots)
                + list(sub.combined_expression_slots)
            )
        }
        order = list(sub.projection)
        gen = self._gen()
        scope = _host_scope(gen, source_dataset=orders, bundle=bundle)
        gen._resolve_agg_inputs_via_scope(
            base_render_order=order, slots_by_id=slots, scope=scope,
        )
        return scope

    def test_single_hop_time_arg_registers_join(self) -> None:
        scope = self._run(
            SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "last(orders.amount, customers.signup_at)"}],
            }),
            _u_orders(),
        )
        assert ("customers",) in scope.relationship_paths.as_list()

    def test_multi_hop_time_arg_registers_every_prefix(self) -> None:
        scope = self._run(
            SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "last(orders.amount, customers.regions.opened_at)"}],
            }),
            _u_orders(),
        )
        assert ("customers",) in scope.relationship_paths.as_list()
        assert ("customers", "regions") in scope.relationship_paths.as_list()

    def test_local_derived_crossing_time_arg_registers_join(self) -> None:
        orders = _u_orders(extra=[
            DatasetField(name="cust_signup", expression="customers.signup_at", datatype=DataType.DATETIME),
        ])
        scope = self._run(
            SlayerQuery.model_validate({
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "last(orders.amount, orders.cust_signup)"}],
            }),
            orders,
        )
        assert ("customers",) in scope.relationship_paths.as_list()

    def test_composite_time_arg_registers_join(self) -> None:
        scope = self._run(
            SlayerQuery(
                population="orders", dimensions=["orders.status"],
                metrics=[{
                    "metric": "last(orders.amount, customers.signup_at) + 1", "alias": "plus1",
                }],
            ),
            _u_orders(),
        )
        assert ("customers",) in scope.relationship_paths.as_list()

    def test_cross_model_time_arg_not_registered_on_host(self) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "last(customers.amount, customers.signup_at)"}],
        })
        bundle = _u_bundle(_u_orders())
        order, slots = _planned_slots(query, bundle)
        planned = plan_query(query=query, bundle=bundle)
        attach = next(
            a for a in planned.regroup_attach_plans
            if a.producer_root == "customers"
        )
        prod_agg = next(
            s for s in attach.producer_plan.aggregate_slots
            if isinstance(s.key, AggregateKey) and s.key.agg == "last"
        )
        assert isinstance(prod_agg.key, AggregateKey)
        assert prod_agg.key.locus == "target", prod_agg.key
        assert not any(isinstance(s.key, AggregateKey) for s in slots.values())
        gen = self._gen()
        scope = _host_scope(gen, source_dataset=_u_orders(), bundle=bundle)
        seen: list = []
        real = ScopeFrame.resolve

        def _spy(self, ref, *, consumer=None):
            seen.append(ref)
            return real(self, ref, consumer=consumer)

        with mock.patch.object(ScopeFrame, "resolve", _spy):
            gen._resolve_agg_inputs_via_scope(
                base_render_order=order, slots_by_id=slots, scope=scope,
            )
        assert scope.relationship_paths.as_list() == []
        assert seen == [], f"cross-dataset arg was resolved: {seen!r}"

    def test_residual_path_bearing_columnsqlkey_skipped_without_raise(self) -> None:
        # Path-bearing ColumnSqlKey time arg (a hop past the target) must be skipped by discovery — no raise, no registration. Built by hand: only arises post-reroot.
        gen = self._gen()
        orders = _u_orders()
        bundle = _u_bundle(orders)
        residual = FieldSqlKey(path=("regions",), dataset="regions", field_name="opened_day")
        key = AggregateKey(
            source=FieldKey(path=(), leaf="amount"), agg="last", args=(residual,),
        )
        slot = ValueSlot(
            id="s0", key=key, declared_name="x", public_name="x",
            phase=Phase.AGGREGATE, type=DataType.FLOAT,
        )
        scope = _host_scope(gen, source_dataset=orders, bundle=bundle)
        seen: list = []
        real = ScopeFrame.resolve

        def _spy(self, ref, *, consumer=None):
            seen.append(ref)
            return real(self, ref, consumer=consumer)

        with mock.patch.object(ScopeFrame, "resolve", _spy):
            gen._resolve_agg_inputs_via_scope(
                base_render_order=["s0"], slots_by_id={"s0": slot}, scope=scope,
            )
        assert scope.relationship_paths.as_list() == []
        assert residual not in seen, f"residual arg was resolved: {seen!r}"


class TestGateUsesSharedArgSelection:
    def _scalar_first_arg_key(self) -> AggregateKey:
        return AggregateKey(
            source=FieldKey(leaf="amount"), agg="last",
            args=(Decimal("5"), FieldKey(leaf="created_at")),
        )

    def test_scalar_first_positional_is_not_an_explicit_time_arg(self) -> None:
        assert explicit_ranking_key(self._scalar_first_arg_key()) is None

    def test_scalar_first_arg_gate_requires_default_time(self) -> None:
        # no default_time_dimension, and two temporal fields: no sole-field default
        orders = _u_orders(extra=[DatasetField(name="updated_at", expression="created_at", datatype=DataType.DATETIME)])
        bundle = _u_bundle(orders)
        key = self._scalar_first_arg_key()
        with pytest.raises(ValueError, match="ranking time"):
            resolve_ranking_time_key(key=key, root_dataset=orders, bundle=bundle)


async def _multi_hop_engine() -> SlayerQueryEngine:
    return await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, amount REAL, "
            "created_at TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, region_id INTEGER, "
            "amount REAL, signup_at TEXT)",
            "CREATE TABLE regions ("
            "id INTEGER PRIMARY KEY, name TEXT, opened_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?,?,?)", [
                (1, "paid", 10.0, "2024-01-01", 1),
                (2, "paid", 20.0, "2024-01-05", 2),
                (3, "open", 7.0, "2024-01-02", 1),
            ]),
            ("INSERT INTO customers VALUES (?,?,?,?,?)", [
                (1, "NA", 10, 100.0, "2023-06-01"),
                (2, "EU", 20, 50.0, "2023-07-01"),
            ]),
            ("INSERT INTO regions VALUES (?,?,?)", [
                (10, "NA", "2020-01-01"),
                (20, "EU", "2021-01-01"),  # opened later → wins `last`
            ]),
        ],
        datasets=[
            _u_regions(),
            _u_customers(),
            _u_orders(),
        ],
    )


async def test_e2e_noncomposite_local_crossing_time_arg() -> None:
    engine = await _multi_hop_engine()
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "last(orders.amount, customers.signup_at)"}],
    }))
    assert resp.data, resp.sql
    assert re.search(r"JOIN\s+customers\b", resp.sql, re.I), resp.sql
    by_status = {row["orders.status"]: row for row in resp.data}
    last_key = next(k for k in by_status["paid"].keys() if "last" in k.lower())
    assert by_status["paid"][last_key] == pytest.approx(20.0), resp.sql
    assert by_status["open"][last_key] == pytest.approx(7.0), resp.sql


async def test_e2e_multi_hop_local_crossing_time_arg() -> None:
    engine = await _multi_hop_engine()
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "last(orders.amount, customers.regions.opened_at)"}],
    }))
    assert resp.data, resp.sql
    assert re.search(r"JOIN\s+customers\b", resp.sql, re.I), resp.sql
    assert re.search(r"customers__regions", resp.sql, re.I), resp.sql
    by_status = {row["orders.status"]: row for row in resp.data}
    last_key = next(k for k in by_status["paid"].keys() if "last" in k.lower())
    assert by_status["paid"][last_key] == pytest.approx(20.0), resp.sql


async def test_e2e_local_derived_crossing_time_arg() -> None:
    orders = _u_orders(extra=[
        DatasetField(name="cust_signup", expression="customers.signup_at", datatype=DataType.DATETIME),
    ])
    engine = await _engine_from_sql(
        ddl=[
            "CREATE TABLE orders ("
            "id INTEGER PRIMARY KEY, status TEXT, amount REAL, "
            "created_at TEXT, customer_id INTEGER)",
            "CREATE TABLE customers ("
            "id INTEGER PRIMARY KEY, region TEXT, region_id INTEGER, "
            "amount REAL, signup_at TEXT)",
            "CREATE TABLE regions ("
            "id INTEGER PRIMARY KEY, name TEXT, opened_at TEXT)",
        ],
        inserts=[
            ("INSERT INTO orders VALUES (?,?,?,?,?)", [
                (1, "paid", 10.0, "2024-01-01", 1),
                (2, "paid", 20.0, "2024-01-05", 2),
            ]),
            ("INSERT INTO customers VALUES (?,?,?,?,?)", [
                (1, "NA", 10, 100.0, "2023-06-01"),
                (2, "EU", 20, 50.0, "2023-07-01"),  # later signup → wins `last`
            ]),
            ("INSERT INTO regions VALUES (?,?,?)", [(10, "NA", "2020-01-01")]),
        ],
        datasets=[_u_regions(), _u_customers(), orders],
    )
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "last(orders.amount, orders.cust_signup)"}],
    }))
    assert resp.data, resp.sql
    assert re.search(r"JOIN\s+customers\b", resp.sql, re.I), resp.sql
    by_status = {row["orders.status"]: row for row in resp.data}
    last_key = next(k for k in by_status["paid"].keys() if "last" in k.lower())
    assert by_status["paid"][last_key] == pytest.approx(20.0), resp.sql


async def test_e2e_time_arg_join_dedup_with_dimension() -> None:
    """A crossing time arg isolates the aggregate into its own ``_cm_`` CTE; the ``customers`` join appears once per scope (host base + CTE), never twice within one."""
    engine = await _multi_hop_engine()
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.region"],
        "metrics": [{"metric": "last(orders.amount, customers.signup_at)"}],
    }))
    assert resp.data, resp.sql
    assert "_cm_" in resp.sql, (
        f"crossing time arg must isolate:\n{resp.sql}"
    )
    assert "ROW_NUMBER" in resp.sql.upper(), (
        f"the isolated CTE must still carry the ranking:\n{resp.sql}"
    )
    joins = re.findall(r"JOIN\s+customers\b", resp.sql, re.I)
    assert len(joins) == 2, (
        f"expected one customers join per scope (host base + isolation "
        f"CTE), got {len(joins)}:\n{resp.sql}"
    )
