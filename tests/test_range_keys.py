"""Range keys, as-of keys and the interval-hop proof (spec: models/range-keys).

Seeds: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.relationship_walker import provably_to_one, trusted_to_one
from slayer.storage.yaml_storage import YAMLStorage

from tests._conditioned_fixtures import (
    BACKENDS,
    LEAD_END,
    OVERLAPPING_TIER_ROWS,
    REVENUE,
    TIED_CHANGE_ROWS,
    TIER_AT_SALE_REVENUE,
    TIER_NOW_REVENUE,
    TOTAL,
    _f,
    all_datasets,
    by,
    customers_dataset,
    dataset,
    engine,
    interval_test,
    orders_dataset,
    q,
    range_key,
    refusal,
    rel,
    revenue_by,
    rows,
    salgrade_dataset,
    tier_asof,
    tier_at_sale,
    tier_changes_dataset,
    tier_history_dataset,
    tier_now,
)


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


async def _save(tmp_path, *datasets: SlayerDataset) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    for d in datasets:
        await storage.save_dataset(d)


# --------------------------------------------------------------------------- #
# A dataset declares range keys
# --------------------------------------------------------------------------- #
class TestDeclaration:
    async def test_a_tier_history_saves_with_its_range_key(self, tmp_path) -> None:
        history = tier_history_dataset()
        await _save(tmp_path, customers_dataset(relationships=[]), history)
        (entry,) = history.range_keys
        assert (entry.key, entry.start, entry.end, entry.end_inclusive, entry.contiguous) == (
            ["customer_id"], "valid_from", "valid_to", False, False)

    async def test_a_band_table_saves(self, tmp_path) -> None:
        band = salgrade_dataset()
        await _save(tmp_path, band)
        (entry,) = band.range_keys
        assert (entry.key, entry.start, entry.end, entry.end_inclusive) == ([], "losal", "hisal", True)

    def test_a_dataset_without_range_keys_dumps_as_before(self) -> None:
        plain = tier_history_dataset(with_range_key=False)
        assert plain.range_keys == []
        assert "range_keys" not in plain.model_dump(mode="json", exclude_defaults=True)

    async def test_mismatched_bound_types_are_refused_naming_both(self, tmp_path) -> None:
        fields = [_f("customer_id", DataType.INTEGER), _f("tier"), _f("valid_from", DataType.DATE),
                  _f("valid_to", DataType.STRING)]
        dataset = tier_history_dataset(fields=fields, relationships=[])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, dataset)
        text = refusal(raised.value)
        assert all(word in text for word in ("valid_from", "valid_to", "Date", "String")), text

    @pytest.mark.parametrize(("entry", "named"), [
        (range_key(["customer_id"], end="valid_until"), "valid_until"),
        (range_key(["account"]), "account"),
        (range_key(["customer_id"], end="valid_from"), "valid_from"),
        (range_key(["customer_id"], end="VALID_FROM"), "valid_from"),
    ], ids=["undeclared end", "undeclared key field", "start and end one field",
            "start and end one field spelled apart"])
    async def test_a_malformed_range_key_is_refused(self, tmp_path, entry: dict, named: str) -> None:
        dataset = tier_history_dataset(range_keys=[entry], relationships=[])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, dataset)
        assert named in refusal(raised.value), refusal(raised.value)

    async def test_an_unorderable_bound_type_is_refused(self, tmp_path) -> None:
        fields = [_f("customer_id", DataType.INTEGER), _f("tier"), _f("valid_from", DataType.BOOLEAN),
                  _f("valid_to", DataType.BOOLEAN)]
        dataset = tier_history_dataset(fields=fields, relationships=[])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, dataset)
        assert "valid_from" in refusal(raised.value), refusal(raised.value)

    @pytest.mark.parametrize(("start_type", "end_type", "named"), [
        (None, DataType.BOOLEAN, "valid_to"), (DataType.BOOLEAN, None, "valid_from")],
        ids=["unknown start, unorderable end", "unorderable start, unknown end"])
    async def test_one_unorderable_bound_is_refused_naming_it(self, tmp_path, start_type: DataType | None,
                                                              end_type: DataType | None, named: str) -> None:
        fields = [_f("customer_id", DataType.INTEGER), _f("tier"), DatasetField(name="valid_from", datatype=start_type),
                  DatasetField(name="valid_to", datatype=end_type)]
        dataset = tier_history_dataset(fields=fields, relationships=[])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, dataset)
        assert named in refusal(raised.value), refusal(raised.value)

    async def test_bounds_of_any_orderable_type_are_accepted(self, tmp_path) -> None:
        fields = [_f("customer_id", DataType.INTEGER), _f("tier"), _f("valid_from", DataType.STRING),
                  _f("valid_to", DataType.STRING)]
        await _save(tmp_path, tier_history_dataset(fields=fields, relationships=[]))


# --------------------------------------------------------------------------- #
# An end defined as the next start makes an as-of key
# --------------------------------------------------------------------------- #
class TestAsOfKeys:
    def test_a_change_log_is_an_as_of_key(self) -> None:
        assert trusted_to_one(edge=tier_asof(), target_dataset=tier_changes_dataset())

    def test_the_partition_fields_may_come_in_any_order(self) -> None:
        end = "lead(changed_at) over (partition by region, customer_id order by changed_at)"
        changes = dataset("tier_changes", [
            _f("customer_id", DataType.INTEGER), _f("region"), _f("tier"), _f("changed_at", DataType.DATE),
            _f("valid_to", DataType.DATE, expression=end)],
            range_keys=[range_key(["customer_id", "region"], start="changed_at")])
        hop = rel("tier_changes", pairs=[("customer_id", "customer_id"), ("region", "region")],
                  condition=interval_test("order_date", via="tier_changes", start="changed_at"))
        assert trusted_to_one(edge=hop, target_dataset=changes)

    async def test_each_row_ends_at_its_customers_next_change(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(population="tier_changes", distinct_dimension_values=False, dimensions=[
                "tier_changes.customer_id", "tier_changes.changed_at", "tier_changes.valid_to"]))
        assert rows(resp, "tier_changes.customer_id", "tier_changes.changed_at", "tier_changes.valid_to") == [
            (7.0, "2023-01-01", "2025-01-01"), (7.0, "2025-01-01", None), (8.0, "2024-06-01", None)]

    async def test_an_inclusive_as_of_key_is_refused_naming_the_range_key(self, tmp_path) -> None:
        inclusive = tier_changes_dataset(range_keys=[range_key(["customer_id"], start="changed_at",
                                                               end_inclusive=True)])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, inclusive)
        text = refusal(raised.value)
        assert "changed_at" in text, text
        assert "valid_to" in text, text

    def test_an_end_defined_only_for_one_dialect_is_an_ordinary_range_key(self) -> None:
        end = DatasetField(name="valid_to", datatype=DataType.DATE, expression=ExpressionObject(
            nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression=LEAD_END)]))
        changes = tier_changes_dataset(end_field=end)
        assert provably_to_one(edge=tier_asof(), target_dataset=changes)
        assert not trusted_to_one(edge=tier_asof(), target_dataset=changes)

    def test_a_different_window_is_an_ordinary_range_key(self) -> None:
        changes = tier_changes_dataset(end="lead(changed_at, 2) over (partition by customer_id order by changed_at)")
        assert provably_to_one(edge=tier_asof(), target_dataset=changes)
        assert not trusted_to_one(edge=tier_asof(), target_dataset=changes)

    def test_a_window_over_another_partition_is_an_ordinary_range_key(self) -> None:
        changes = tier_changes_dataset(end="lead(changed_at) over (order by changed_at)")
        assert not trusted_to_one(edge=tier_asof(), target_dataset=changes)

    @pytest.mark.parametrize("remapped", [
        DatasetField(name="customer_id", datatype=DataType.INTEGER, expression="seg"),
        DatasetField(name="changed_at", datatype=DataType.DATE, expression="cast(seen_at as date)"),
        DatasetField(name="customer_id", datatype=DataType.INTEGER, filter="customer_id > 0"),
    ], ids=["key field reads another column", "start reads another column", "filtered key field"])
    def test_a_window_whose_names_read_other_columns_is_an_ordinary_range_key(self, remapped: DatasetField) -> None:
        fields = {f.name: f for f in tier_changes_dataset().fields}
        changes = dataset("tier_changes", list({**fields, remapped.name: remapped}.values()),
                          primary_key=["customer_id", "changed_at"],
                          range_keys=[range_key(["customer_id"], start="changed_at")])
        assert provably_to_one(edge=tier_asof(), target_dataset=changes)
        assert not trusted_to_one(edge=tier_asof(), target_dataset=changes)

    def test_a_window_over_the_declared_fields_is_an_as_of_key(self) -> None:
        end = ("lead(tier_changes.changed_at) over (partition by tier_changes.customer_id "
               "order by tier_changes.changed_at)")
        assert trusted_to_one(edge=tier_asof(), target_dataset=tier_changes_dataset(end=end))

    async def test_an_as_of_hop_is_trusted_and_a_tie_keeps_one_version(self, backend: str) -> None:
        async with engine(backend, change_rows=TIED_CHANGE_ROWS) as eng:
            per_order = await eng.execute(q(dimensions=["orders.id"], metrics=[
                {"metric": "count(orders.tier_asof.*)", "alias": "versions"}]))
            by_tier = await eng.execute(q(metrics=[REVENUE], dimensions=["orders.tier_asof.tier"]))
        assert all(r["versions"] <= 1 for r in per_order.data), per_order.data
        assert sum(r["revenue"] for r in by_tier.data) == TOTAL

    async def test_an_as_of_hop_gives_the_tiers_a_range_key_gives(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_asof.tier") == TIER_AT_SALE_REVENUE


# --------------------------------------------------------------------------- #
# An interval hop is provably to-one
# --------------------------------------------------------------------------- #
GUARDED = interval_test("order_date", via="tier_at_sale")


class TestIntervalHopProof:
    @pytest.mark.parametrize("condition", [
        GUARDED,
        "tier_at_sale.valid_from <= order_date and (tier_at_sale.valid_to is null or tier_at_sale.valid_to > order_date)",
        "(tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to) and order_date >= tier_at_sale.valid_from",
        "order_date >= tier_at_sale.valid_from and order_date < tier_at_sale.valid_to",
        f"{GUARDED} and tier_at_sale.tier <> 'gold'",
        interval_test("orders.order_date", via="tier_at_sale"),
        ("order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
         "orders.order_date < tier_at_sale.valid_to)"),
        interval_test("current_date()", via="tier_at_sale"),
        interval_test("date '2025-06-01'", via="tier_at_sale"),
        interval_test("order_date + interval '30 day'", via="tier_at_sale"),
    ], ids=["guarded", "operands reversed", "conjuncts reversed", "no NULL guard", "an extra conjunct",
            "qualified instant", "bare and qualified instant", "current date", "a date literal",
            "an expression over the row"])
    def test_an_accepted_spelling_is_an_interval_hop(self, condition: str) -> None:
        hop = tier_at_sale(condition=condition)
        assert provably_to_one(edge=hop, target_dataset=tier_history_dataset())
        assert not trusted_to_one(edge=hop, target_dataset=tier_history_dataset())

    def test_an_inclusive_end_takes_an_inclusive_upper_test(self) -> None:
        history = tier_history_dataset(range_keys=[range_key(["customer_id"], end_inclusive=True)])
        hop = tier_at_sale(condition=(
            "order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
            "order_date <= tier_at_sale.valid_to)"))
        assert provably_to_one(edge=hop, target_dataset=history)

    @pytest.mark.parametrize("condition", [
        ("order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
         "order_date <= tier_at_sale.valid_to)"),
        "order_date >= tier_at_sale.valid_from",
        "tier_at_sale.valid_to is null or order_date < tier_at_sale.valid_to",
        "order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or amount < 0)",
        ("order_date >= tier_at_sale.valid_from and (tier_at_sale.valid_to is null or "
         "current_date() < tier_at_sale.valid_to)"),
        f"({GUARDED}) or tier_at_sale.tier = 'gold'",
    ], ids=["inclusive test on an exclusive end", "lower test only", "upper test only", "upper test of another value",
            "two different instants", "under an or"])
    def test_a_non_interval_condition_is_not_an_interval_hop(self, condition: str) -> None:
        assert not provably_to_one(edge=tier_at_sale(condition=condition), target_dataset=tier_history_dataset())

    def test_pairs_not_covering_the_range_keys_key_are_not_an_interval_hop(self) -> None:
        hop = rel("tier_history", condition=GUARDED.replace("tier_at_sale.", "tier_history."))
        assert not provably_to_one(edge=hop, target_dataset=tier_history_dataset())

    @pytest.mark.parametrize(("condition", "proved"), [
        (interval_test("order_date", via="tier_at_sale", start="VALID_FROM"), False),
        (interval_test("order_date", via="tier_at_sale"), True),
    ], ids=["the other field", "the range key's field"])
    def test_a_field_differing_only_by_case_is_another_field(self, condition: str, proved: bool) -> None:
        """A stored dataset may still hold names that collide by case: ``VALID_FROM`` is not ``valid_from``."""
        fields = [*tier_history_dataset().fields, DatasetField(name="VALID_FROM", datatype=DataType.DATE)]
        history = tier_history_dataset(fields=fields)
        assert provably_to_one(edge=tier_at_sale(condition=condition), target_dataset=history) is proved

    def test_a_dataset_without_a_range_key_proves_nothing(self) -> None:
        assert not provably_to_one(edge=tier_at_sale(), target_dataset=tier_history_dataset(with_range_key=False))

    def test_a_stored_interval_hop_is_trusted_only_when_marked(self) -> None:
        assert trusted_to_one(edge=tier_at_sale(trusted=True), target_dataset=tier_history_dataset())

    async def test_an_incomparable_instant_is_refused(self, tmp_path) -> None:
        coded = orders_dataset(relationships=[tier_at_sale(condition=interval_test("order_code", via="tier_at_sale"))],
                               fields=[_f("order_code")])
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_dataset(customers_dataset(relationships=[]))
        await storage.save_dataset(tier_history_dataset())
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(coded)
        text = refusal(raised.value)
        assert all(word in text for word in ("tier_at_sale", "order_code", "valid_from")), text


# --------------------------------------------------------------------------- #
# Interval hops at work
# --------------------------------------------------------------------------- #
class TestResults:
    async def test_tier_at_the_order_date(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["orders.id", "orders.tier_at_sale.tier"]))
        assert rows(resp, "orders.id", "orders.tier_at_sale.tier") == [
            (1.0, "silver"), (2.0, "gold"), (3.0, "gold"), (4.0, None), (5.0, "bronze"), (6.0, None)]

    async def test_tier_at_sale_revenue(self, backend: str) -> None:
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE

    async def test_a_constant_instant(self, backend: str) -> None:
        assert provably_to_one(edge=tier_now(), target_dataset=tier_history_dataset())
        async with engine(backend) as eng:
            assert await revenue_by(eng, "orders.tier_now.tier") == TIER_NOW_REVENUE

    async def test_an_unguarded_upper_test_drops_open_ended_versions(self, backend: str) -> None:
        unguarded = "order_date >= tier_at_sale.valid_from and order_date < tier_at_sale.valid_to"
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(condition=unguarded)]))
        async with engine(backend, datasets) as eng:
            assert await revenue_by(eng, "orders.tier_at_sale.tier") == {"silver": 100.0, None: 650.0}

    async def test_a_band_lookup_with_an_inclusive_end(self, backend: str) -> None:
        async with engine(backend) as eng:
            resp = await eng.execute(q(dimensions=["emp.ename", "emp.grade.grade"]))
        assert rows(resp, "emp.ename", "emp.grade.grade") == [("A", 1.0), ("B", 3.0), ("C", 4.0), ("D", 5.0)]


class TestOverlap:
    async def test_overlapping_versions_are_not_double_counted(self, backend: str) -> None:
        async with engine(backend, tier_rows=OVERLAPPING_TIER_ROWS) as eng:
            grouped = await revenue_by(eng, "orders.tier_at_sale.tier")
            total = await eng.execute(q(metrics=[REVENUE]))
            filtered = await eng.execute(q(metrics=[REVENUE], filters=["orders.tier_at_sale.tier = 'gold'"]))
        assert grouped == {"silver": 100.0, "gold": 500.0, "platinum": 500.0, "bronze": 50.0, None: 100.0}
        assert [r["revenue"] for r in total.data] == [TOTAL]
        assert [r["revenue"] for r in filtered.data] == [500.0]

    async def test_a_trusted_interval_hop_is_lowered_as_a_plain_join(self, backend: str) -> None:
        datasets = all_datasets(orders=orders_dataset(relationships=[tier_at_sale(trusted=True), tier_now()]))
        async with engine(backend, datasets) as eng:
            resp = await eng.execute(q(dimensions=["orders.tier_at_sale.tier"], metrics=[REVENUE]))
        assert by(resp, "orders.tier_at_sale.tier") == TIER_AT_SALE_REVENUE
        assert resp.sql is not None
        joined = [j.this for j in sqlglot.parse_one(resp.sql, read=backend).find_all(exp.Join)]
        assert any(isinstance(t, exp.Table) and t.name == "tier_history" for t in joined), resp.sql
