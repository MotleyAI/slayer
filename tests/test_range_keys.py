"""Range keys, as-of keys and the interval-hop proof (spec: models/range-keys).

Seeds: ``tests/_conditioned_fixtures.py``.
"""

from __future__ import annotations

import re
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.relationship_walker import edge_interval, provably_to_one, trusted_to_one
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
from tests._point_fixtures import (
    CUR,
    CUR_REORDERED,
    POINT_KEY,
    cur_rel,
    lead_end,
    levels_dataset,
    lower_test,
    other_log_dataset,
    periods_dataset,
    point_test,
    spans_dataset,
    steps_dataset,
    upper_test,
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


# --------------------------------------------------------------------------- #
# Bounds are points
# --------------------------------------------------------------------------- #
def _refused_levels(**changes: Any) -> SlayerDataset:
    extra = [_f("next_label"), _f("flag", DataType.BOOLEAN), _f("next_flag", DataType.BOOLEAN)]
    return levels_dataset(relationships=[], extra_fields=extra, range_keys=[{**POINT_KEY, **changes}])


async def _save_refused(tmp_path, **changes: Any) -> None:
    await _save(tmp_path, _refused_levels(**changes))


class TestPointDeclaration:
    async def test_a_change_log_ordered_by_date_and_sequence_saves(self, tmp_path) -> None:
        levels = levels_dataset(relationships=[])
        await _save(tmp_path, levels)
        (entry,) = levels.range_keys
        assert (entry.key, entry.start, entry.end) == (["account", "line"], ["date", "seq"], ["next_date", "next_seq"])

    def test_each_bound_is_dumped_as_written(self) -> None:
        (pair,) = levels_dataset(relationships=[]).model_dump(mode="json")["range_keys"]
        (single,) = tier_history_dataset().model_dump(mode="json")["range_keys"]
        assert (pair["start"], pair["end"]) == (["date", "seq"], ["next_date", "next_seq"])
        assert (single["start"], single["end"]) == ("valid_from", "valid_to")

    async def test_bounds_of_different_lengths_are_refused_naming_both_lengths(self, tmp_path) -> None:
        with pytest.raises(ValueError) as raised:
            await _save_refused(tmp_path, end="next_date")
        text = refusal(raised.value)
        assert "next_date" in text, text
        assert re.search(r"\b2\b", text), text
        assert re.search(r"\b1\b", text), text

    async def test_mismatched_types_at_one_position_are_refused_naming_both(self, tmp_path) -> None:
        with pytest.raises(ValueError) as raised:
            await _save_refused(tmp_path, end=["next_date", "next_label"])
        text = refusal(raised.value)
        assert all(word in text for word in ("seq", "next_label", "Integer", "String")), text

    @pytest.mark.parametrize(("changes", "named"), [
        ({"end": ["next_date", "seq"]}, "seq"),
        ({"start": ["date", "date"]}, "date"),
        ({"start": ["date", "flag"], "end": ["next_date", "next_flag"]}, "flag"),
        ({"end": ["next_date", "next_sequence"]}, "next_sequence"),
        ({"start": [], "end": []}, "start"),
    ], ids=["one field in both bounds", "one field twice in a bound", "an unorderable later field",
            "an undeclared later field", "an empty bound"])
    async def test_a_malformed_point_bound_is_refused(self, tmp_path, changes: dict, named: str) -> None:
        with pytest.raises(ValueError) as raised:
            await _save_refused(tmp_path, **changes)
        assert named in refusal(raised.value), refusal(raised.value)


class TestPointAsOfKeys:
    @pytest.mark.parametrize("date_column", ["date", "changed_on"], ids=["a column", "a renamed column"])
    def test_a_change_log_ordered_by_date_and_sequence_is_an_as_of_key(self, date_column: str) -> None:
        levels = levels_dataset(date_column=date_column, relationships=[])
        assert trusted_to_one(edge=cur_rel(), target_dataset=levels)

    @pytest.mark.parametrize("ends", [
        {"next_seq": lead_end("seq", order="changed_on")},
        {"next_date": lead_end("changed_on", order="seq, changed_on")},
        {"next_seq": lead_end("seq", offset=", 2")},
        {"next_seq": lead_end("changed_on")},
    ], ids=["one end ordered by the date alone", "ordered by the start fields out of order", "another offset",
            "an end reading another start field"])
    def test_an_end_field_with_another_window_makes_an_ordinary_range_key(self, ends: dict[str, str]) -> None:
        levels = levels_dataset(relationships=[], next_date=ends.get("next_date"), next_seq=ends.get("next_seq"))
        assert provably_to_one(edge=cur_rel(), target_dataset=levels)
        assert not trusted_to_one(edge=cur_rel(), target_dataset=levels)

    async def test_an_inclusive_point_as_of_key_is_refused(self, tmp_path) -> None:
        inclusive = levels_dataset(relationships=[], range_keys=[{**POINT_KEY, "end_inclusive": True}])
        with pytest.raises(ValueError) as raised:
            await _save(tmp_path, inclusive)
        text = refusal(raised.value)
        assert "next_date" in text, text
        assert "next_seq" in text, text


def _instant(edge: Any, target: SlayerDataset) -> list[Any]:
    """The names of the values of the instant ``edge`` tests against ``target``."""
    hop = edge_interval(edge=edge, target_dataset=target)
    assert hop is not None
    return [getattr(value, "name", None) for value in hop.instant]


LOWER3 = "a > t.x or (a = t.x and (b > t.y or (b = t.y and c >= t.z)))"
UPPER3 = "t.ex is null or a < t.ex or (a = t.ex and (b < t.ey or (b = t.ey and c < t.ez)))"
SPAN_LOWER = "(day > x.d or (day = x.d and seq >= x.s))"


def _three_fields() -> SlayerDataset:
    names = ("k", "x", "y", "z", "ex", "ey", "ez")
    return dataset("t", [_f(n, DataType.INTEGER) for n in names],
                   range_keys=[{"key": ["k"], "start": ["x", "y", "z"], "end": ["ex", "ey", "ez"]}])


def _span_rel(condition: str) -> Any:
    return rel("spans", pairs=[("k", "k")], condition=condition, name="x")


class TestPointHopProof:
    @pytest.mark.parametrize("condition", [
        CUR,
        CUR_REORDERED,
        point_test("cur", guarded=False),
        f"{lower_test('cur')} and (cur.next_date is null or ({upper_test('cur', guarded=False)}))",
        f"{upper_test('cur')} and {lower_test('cur')}",
        f"{CUR} and cur.tier <> 'gold'",
        point_test("cur", day="steps.day"),
        f"{lower_test('cur', day='steps.day')} and {upper_test('cur', seq='steps.seq')}",
        point_test("cur", day="current_date()"),
        point_test("cur", seq="seq + 1"),
        f"(day > cur.date or (day = cur.DATE and seq >= cur.seq)) and {upper_test('cur')}",
        (f"{lower_test('cur')} and (cur.NEXT_DATE is null or day < cur.next_date or "
         f"(day = cur.next_date and seq < cur.next_seq))"),
    ], ids=["as the spec writes it", "operands and branches reversed", "no NULL guard", "the guard around the test",
            "conjuncts reversed", "an extra conjunct", "a qualified value", "bare and qualified values",
            "a value reading the clock", "an expression over the row", "a tie in another case",
            "a guard in another case"])
    def test_an_expanded_point_test_is_an_interval_hop(self, condition: str) -> None:
        levels = levels_dataset(relationships=[])
        hop = edge_interval(edge=cur_rel(condition), target_dataset=levels)
        assert hop is not None
        assert len(hop.instant) == 2
        assert provably_to_one(edge=cur_rel(condition), target_dataset=levels)
        assert trusted_to_one(edge=cur_rel(condition), target_dataset=levels)

    def test_operands_and_branches_in_another_order_test_the_same_instant(self) -> None:
        levels = levels_dataset(relationships=[])
        assert _instant(cur_rel(CUR_REORDERED), levels) == _instant(cur_rel(CUR), levels) == ["day", "seq"]

    def test_a_test_on_three_fields(self) -> None:
        hop = rel("t", pairs=[("k", "k")], condition=f"({LOWER3}) and ({UPPER3})", name="t")
        assert provably_to_one(edge=hop, target_dataset=_three_fields())
        assert _instant(hop, _three_fields()) == ["a", "b", "c"]

    def test_a_point_test_on_an_ordinary_range_key_is_proven_but_not_trusted(self) -> None:
        hop = _span_rel(f"{SPAN_LOWER} and (x.e is null or day < x.e or (day = x.e and seq < x.es))")
        assert provably_to_one(edge=hop, target_dataset=spans_dataset())
        assert not trusted_to_one(edge=hop, target_dataset=spans_dataset())

    def test_an_inclusive_end_takes_an_inclusive_last_comparison(self) -> None:
        hop = _span_rel(f"{SPAN_LOWER} and (x.e is null or day < x.e or (day = x.e and seq <= x.es))")
        assert provably_to_one(edge=hop, target_dataset=spans_dataset(end_inclusive=True))
        assert not provably_to_one(edge=hop, target_dataset=spans_dataset())

    @pytest.mark.parametrize("condition", [
        f"{lower_test('cur')} and {upper_test('cur', seq='other_seq')}",
        f"(day > cur.date or (day = cur.date and seq > cur.seq)) and {upper_test('cur')}",
        f"(day >= cur.date or (day = cur.date and seq >= cur.seq)) and {upper_test('cur')}",
        f"(seq > cur.seq or (seq = cur.seq and day >= cur.date)) and {upper_test('cur')}",
        f"(day > cur.date or (day = cur.next_date and seq >= cur.seq)) and {upper_test('cur')}",
        f"(day > cur.date or (other_day = cur.date and seq >= cur.seq)) and {upper_test('cur')}",
        f"(day > cur.date and (day = cur.date or seq >= cur.seq)) and {upper_test('cur')}",
        f"{lower_test('cur')} and (cur.next_date is null or day < cur.next_date or "
        f"(day = cur.next_date and seq <= cur.next_seq))",
        f"{lower_test('cur')} and (cur.next_seq is null or {upper_test('cur', guarded=False)})",
        lower_test("cur"),
        upper_test("cur"),
        f"({CUR}) or cur.tier = 'gold'",
    ], ids=["different points in the two tests", "a strict last comparison", "a non-strict first comparison",
            "the fields out of order", "an equality on another bound", "an equality of another value",
            "and and or exchanged", "an inclusive test on an exclusive end", "a guard on a later end field",
            "lower test only", "upper test only", "under an or"])
    def test_another_spelling_is_not_an_interval_hop(self, condition: str) -> None:
        assert edge_interval(edge=cur_rel(condition), target_dataset=levels_dataset(relationships=[])) is None

    def test_two_independent_ranges_test_one_value(self) -> None:
        condition = "day >= cur.date and seq >= cur.seq and (cur.next_date is null or day < cur.next_date)"
        levels = levels_dataset(relationships=[])
        assert provably_to_one(edge=cur_rel(condition), target_dataset=levels)
        assert _instant(cur_rel(condition), levels) == ["day"]

    def test_a_date_against_a_date_and_sequence_range_key(self) -> None:
        levels = levels_dataset(relationships=[])
        (level_at,) = periods_dataset().relationships
        assert _instant(level_at, levels) == ["last_day"]
        assert trusted_to_one(edge=level_at, target_dataset=levels)

    @pytest.mark.parametrize(("upper", "proved"), [("day <= x.e", False), ("day < x.e", True)],
                             ids=["inclusive", "exclusive"])
    def test_a_shorter_instant_takes_an_exclusive_upper_test_on_an_inclusive_end(self, upper: str,
                                                                                 proved: bool) -> None:
        hop = _span_rel(f"day >= x.d and (x.e is null or {upper})")
        assert provably_to_one(edge=hop, target_dataset=spans_dataset(end_inclusive=True)) is proved

    def test_an_instant_longer_than_the_bounds_is_not_an_interval_hop(self) -> None:
        condition = ("(order_date > tier_at_sale.valid_from or (order_date = tier_at_sale.valid_from and "
                     "id >= tier_at_sale.customer_id)) and order_date < tier_at_sale.valid_to")
        assert not provably_to_one(edge=tier_at_sale(condition=condition), target_dataset=tier_history_dataset())

    def test_pairs_not_covering_the_key_are_not_an_interval_hop(self) -> None:
        hop = cur_rel(pairs=[("account", "account")])
        assert not provably_to_one(edge=hop, target_dataset=levels_dataset(relationships=[]))

    def test_a_hop_whose_instant_reads_as_of_values_is_an_interval_hop(self) -> None:
        (other, *_) = [r for r in levels_dataset().relationships if r.name == "other"]
        hop = edge_interval(edge=other, target_dataset=other_log_dataset())
        assert hop is not None
        assert len(hop.instant) == 2

    async def test_an_incomparable_value_of_a_point_is_refused(self, tmp_path) -> None:
        steps = steps_dataset()
        coded = dataset("steps", [*steps.fields, _f("label")],
                        relationships=[cur_rel(point_test("cur", seq="label"))])
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_dataset(levels_dataset(relationships=[]))
        with pytest.raises(ValueError) as raised:
            await storage.save_dataset(coded)
        text = refusal(raised.value)
        assert all(word in text for word in ("cur", "label", "seq")), text

    async def test_a_comparable_point_saves(self, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_dataset(levels_dataset(relationships=[]))
        await storage.save_dataset(dataset("steps", steps_dataset().fields, relationships=[cur_rel()]))
        assert await storage.get_dataset("steps", data_source="test") is not None
