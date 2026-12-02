"""Entity-text rendering for the search index.

Pins what each entity kind contributes to its tantivy `text` field:

* Named children (fields / metrics / aggregations / relationship targets) are
  mentioned by name + kind only — never with their descriptions.
* Non-named children (dataset filters, dataset sql, join_pairs, aggregation
  params) get their full text content included.
* Leaf entities include parent dataset + datasource name in their text so
  that a search for "orders amount" finds `orders.amount`.
* `meta` is **excluded** from indexed text in v1 (DEV-1377 follow-up).
* Hidden fields / datasets are skipped entirely (callers must filter
  before passing entities into the renderer).
* `DatasetField.sampled` appears when non-null.
"""

from __future__ import annotations

import json

import pytest

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetRelationship,
    DatasetMetric,
    SlayerDataset,
)
from slayer.memories.models import Memory
from slayer.search.render import (
    render_aggregation_text,
    render_field_text,
    render_datasource_text,
    render_metric_text,
    render_memory_text,
    render_dataset_text,
)

# ---------------------------------------------------------------------------
# Datasource
# ---------------------------------------------------------------------------


def _make_orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        sql_table="public.orders",
        data_source="warehouse",
        description="One row per checkout order.",
        fields=[
            DatasetField(
                name="id",
                datatype=DataType.INTEGER,
                primary_key=True,
                description="Primary key.",
            ),
            DatasetField(
                name="amount",
                datatype=DataType.FLOAT,
                description="Net amount in USD.",
                sampled="0.0 .. 9999.99",
            ),
            DatasetField(
                name="status",
                datatype=DataType.STRING,
                description="paid|refunded|cancelled.",
                sampled="paid, refunded, cancelled",
            ),
            DatasetField(name="customer_id", datatype=DataType.INTEGER, hidden=True),
        ],
        metrics=[
            DatasetMetric(
                name="aov",
                expression="sum(amount) / count(*)",
                description="Average order value.",
            ),
        ],
        aggregations=[
            Aggregation(
                name="weighted_avg_qty",
                expression="SUM({col} * {weight}) / SUM({weight})",
                params=[
                    AggregationParam(name="col", sql="amount"),
                    AggregationParam(name="weight", sql="quantity"),
                ],
                description="Quantity-weighted average.",
            ),
        ],
        relationships=[
            DatasetRelationship(
                to="customers",
                from_columns=["customer_id"], to_columns=["id"],
            ),
        ],
        filters=["status != 'cancelled'"],
    )


def test_datasource_text_includes_name_and_model_mentions() -> None:
    orders = _make_orders_dataset()
    customers = SlayerDataset(
        name="customers", sql_table="public.customers", data_source="warehouse",
    )
    text = render_datasource_text(name="warehouse", datasets=[orders, customers])
    assert "warehouse" in text
    # Named children: dataset names mentioned by name + kind only.
    assert "orders" in text
    assert "customers" in text
    # Crucially, the dataset's description is NOT pulled into the datasource
    # text (avoids duplication; child has its own indexed doc).
    assert "checkout order" not in text


# ---------------------------------------------------------------------------
# Dataset
# ---------------------------------------------------------------------------


def test_model_text_includes_self_metadata() -> None:
    text = render_dataset_text(dataset=_make_orders_dataset())
    assert "orders" in text
    assert "warehouse" in text  # datasource-qualified
    assert "checkout order" in text  # description
    assert "public.orders" in text  # sql_table


def test_model_text_mentions_named_children_by_name_and_kind() -> None:
    text = render_dataset_text(dataset=_make_orders_dataset()).lower()
    # Fields mentioned by name; their descriptions stay in their own doc.
    assert "id" in text
    assert "amount" in text
    assert "status" in text
    assert "primary key" not in text or text.count("primary key") <= 1
    assert "net amount in usd" not in text  # field description excluded
    # Metric mentioned by name, expression & description excluded.
    assert "aov" in text
    assert "average order value" not in text
    # Aggregation mentioned by name; description excluded.
    assert "weighted_avg_qty" in text
    assert "quantity-weighted average" not in text
    # Relationship target mentioned by name.
    assert "customers" in text


def test_model_text_includes_non_named_children_in_full() -> None:
    text = render_dataset_text(dataset=_make_orders_dataset())
    # Dataset-level filters: actual SQL is in.
    assert "status != 'cancelled'" in text
    # Join pairs: source/target spelled out.
    assert "customer_id" in text


def test_model_text_excludes_meta() -> None:
    """v1: meta is excluded from indexed text (DEV-1377 follow-up)."""
    m = _make_orders_dataset()
    m.meta = {"owner": "secret-team", "policy": "internal"}
    text = render_dataset_text(dataset=m)
    assert "secret-team" not in text
    assert "internal" not in text
    assert "owner" not in text or "owner" in text.split("status")[0]  # spurious match in URL etc


def test_model_text_includes_sql_block_when_set() -> None:
    m = SlayerDataset(
        name="custom",
        sql="SELECT * FROM raw_orders WHERE deleted_at IS NULL",
        data_source="warehouse",
    )
    text = render_dataset_text(dataset=m)
    assert "SELECT * FROM raw_orders WHERE deleted_at IS NULL" in text


# ---------------------------------------------------------------------------
# Field
# ---------------------------------------------------------------------------


def test_column_text_includes_parent_and_datasource_in_qualified_name() -> None:
    m = _make_orders_dataset()
    col = m.get_field("amount")
    text = render_field_text(dataset=m, field=col)
    # Searching "orders amount" should hit this doc.
    assert "amount" in text
    assert "orders" in text
    assert "warehouse" in text


def test_column_text_includes_per_field_metadata() -> None:
    m = _make_orders_dataset()
    col = m.get_field("amount")
    text = render_field_text(dataset=m, field=col)
    assert "Float" in text
    assert "Net amount in USD" in text


def test_column_text_includes_sampled_when_present() -> None:
    """Legacy ``sampled``-only fallback path: when ``sampled_values is None``
    the renderer falls back to the persisted text. Used by numeric fields
    and legacy data persisted before ``sampled_values`` existed."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    # Wipe sampled_values to force the fallback path.
    col.sampled_values = None
    text = render_field_text(dataset=m, field=col)
    assert "paid, refunded, cancelled" in text


def test_column_text_omits_sampled_when_absent() -> None:
    m = _make_orders_dataset()
    col = m.get_field("id")
    text = render_field_text(dataset=m, field=col)
    assert "Sample values" not in text
    assert "Distinct count" not in text
    assert "None" not in text


def test_column_text_omits_sampled_when_empty_string_and_no_list() -> None:
    """An all-NULL profiled categorical field persisted before ``sampled_values`` existed
    has ``sampled=""`` and ``sampled_values=None``. Renderer must skip the
    ``Sample values:`` line for the empty-string fallback so the embedded text
    doesn't get a bare ``Sample values: `` trailer."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled = ""
    col.sampled_values = None
    col.distinct_count = None
    text = render_field_text(dataset=m, field=col)
    assert "Sample values" not in text


def test_column_text_renders_full_sampled_values_when_present() -> None:
    """When ``sampled_values`` is populated, the renderer surfaces
    the full list (typically 50) instead of falling back to the 20-truncated
    ``sampled`` text. This is the per-field-data-pull contract.

    CodeRabbit thread 2: the list is JSON-encoded so values containing
    commas survive unambiguously to the consumer."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    fifty = [f"v{i:02d}" for i in range(50)]
    # Set ``sampled`` to the legacy 20-truncated text to prove the list wins.
    col.sampled = ", ".join(fifty[:20])
    col.sampled_values = fifty
    col.distinct_count = 50
    text = render_field_text(dataset=m, field=col)
    expected_line = f"Sample values: {json.dumps(fifty, ensure_ascii=False)}"
    assert expected_line in text
    # Last value must appear — proves it's not the 20-truncated fallback.
    assert "v49" in text
    # Order is preserved.
    v00_pos = text.index('"v00"')
    v49_pos = text.index('"v49"')
    assert v00_pos < v49_pos


def test_column_text_overflow_appends_distinct_count_line() -> None:
    """On overflow (distinct_count > len(sampled_values)) the
    renderer emits a follow-up ``Distinct count: N`` line so the agent can
    tell the field has more values than the top-50 we returned."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    fifty = [f"v{i:02d}" for i in range(50)]
    col.sampled = "v00, v01, v02 ... (12345 distinct)"
    col.sampled_values = fifty
    col.distinct_count = 12345
    text = render_field_text(dataset=m, field=col)
    # All 50 values rendered in the JSON-encoded list form.
    assert json.dumps(fifty, ensure_ascii=False) in text
    # Distinct-count line present.
    assert "Distinct count: 12345" in text
    # Order: sample-values line comes first, distinct-count line after.
    assert text.index("Sample values:") < text.index("Distinct count:")


def test_column_text_no_distinct_line_when_count_equals_len_sampled_values() -> None:
    """Emit the ``Distinct count`` line only when STRICTLY greater
    than ``len(sampled_values)``. Equal means we returned every value; no
    need to hint at more."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = ["paid", "refunded", "cancelled"]
    col.distinct_count = 3
    col.sampled = "paid, refunded, cancelled"
    text = render_field_text(dataset=m, field=col)
    assert 'Sample values: ["paid", "refunded", "cancelled"]' in text
    assert "Distinct count" not in text


def test_column_text_no_distinct_line_when_distinct_count_is_none() -> None:
    """The distinct_count line only fires when distinct_count is set."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = ["paid", "refunded"]
    col.distinct_count = None
    col.sampled = "paid, refunded"
    text = render_field_text(dataset=m, field=col)
    assert 'Sample values: ["paid", "refunded"]' in text
    assert "Distinct count" not in text


def test_column_text_sampled_values_with_commas_survive_intact() -> None:
    """CodeRabbit thread 2: values containing commas (e.g. ``"R$ 1,000–3,000"``)
    must survive intact in the rendered text — that's why we switched from
    comma-join to JSON encoding. The structured ``sampled_values`` field is
    the unambiguous channel; the rendered EntityHit.text must preserve it."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = ["R$ 1,000–3,000", "R$ 3,001–5,000", "Other"]
    col.distinct_count = 3
    text = render_field_text(dataset=m, field=col)
    # The literal commas inside each value must appear inside quotes —
    # JSON encoding makes them unambiguous from the list separator.
    assert '"R$ 1,000–3,000"' in text
    assert '"R$ 3,001–5,000"' in text
    assert '"Other"' in text


def test_column_text_authoritative_empty_list_wins_over_stale_sampled() -> None:
    """Codex finding #3: ``sampled_values=[]`` is authoritative
    (we ran the profile and there were no values). It must NOT fall back to
    a stale ``sampled`` text — that would surface ghost values the agent
    would mistake for real data. The empty list also means the renderer
    must SKIP the ``Sample values:`` line entirely — emitting a bare
    ``Sample values: `` trailer would leak into the search index and tantivy
    would parse the trailing colon as noise."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = []
    col.sampled = "stale_value, leftover"  # would-be fallback; must NOT win
    col.distinct_count = 0
    text = render_field_text(dataset=m, field=col)
    # Stale text MUST NOT leak.
    assert "stale_value" not in text
    assert "leftover" not in text
    # Empty-list contract: NO ``Sample values:`` line at all (no bare trailer).
    assert "Sample values" not in text
    # No distinct-count line (0 == len([])).
    assert "Distinct count" not in text


def test_column_text_overflow_legacy_fallback_no_duplicate_distinct_line() -> None:
    """Codex finding #4: a legacy categorical field persisted
    before ``sampled_values`` existed has ``sampled_values=None`` and the overflow suffix baked
    into the ``sampled`` text (``"... (N distinct)"``). The new
    distinct-count line must NOT fire on that fallback path — it would
    duplicate the suffix."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = None
    col.sampled = "a, b, c ... (1234 distinct)"
    col.distinct_count = 1234
    text = render_field_text(dataset=m, field=col)
    # Fallback line present.
    assert "Sample values: a, b, c ... (1234 distinct)" in text
    # No extra "Distinct count:" line that would double-report 1234.
    assert "Distinct count" not in text


def test_column_text_preserves_value_order() -> None:
    """The renderer must NOT sort or shuffle ``sampled_values`` — they're
    already ordered by frequency (most common first) and the agent relies
    on that ordering to identify dominant values."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = ["z_dominant", "a_minor", "m_middle"]
    col.distinct_count = 3
    text = render_field_text(dataset=m, field=col)
    expected = 'Sample values: ["z_dominant", "a_minor", "m_middle"]'
    assert expected in text


def test_column_text_both_none_emits_no_sample_lines() -> None:
    """Defensive: when both ``sampled`` and ``sampled_values`` are None
    (unprofiled field), the renderer must emit neither the sample-values
    line nor the distinct-count line."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled = None
    col.sampled_values = None
    col.distinct_count = None
    text = render_field_text(dataset=m, field=col)
    assert "Sample values" not in text
    assert "Distinct count" not in text


def test_column_text_includes_overflow_sampled_with_total_legacy_path() -> None:
    """Overflow legacy path: when ``sampled_values is None`` the
    renderer falls back to the persisted ``sampled`` text which already
    carries the ``... (N distinct)`` suffix. Kept to pin the fallback shape
    for legacy / count_distinct-failed retry rows."""
    m = _make_orders_dataset()
    col = m.get_field("status")
    assert col is not None
    col.sampled_values = None
    col.sampled = "a, b, c ... (1234 distinct)"
    text = render_field_text(dataset=m, field=col)
    assert "Sample values: a, b, c ... (1234 distinct)" in text


def test_column_text_excludes_meta() -> None:
    m = _make_orders_dataset()
    col = m.get_field("amount")
    col.meta = {"pii_class": "secret-pii-tag"}
    text = render_field_text(dataset=m, field=col)
    assert "secret-pii-tag" not in text


def test_column_text_marks_primary_key() -> None:
    m = _make_orders_dataset()
    col = m.get_field("id")
    text = render_field_text(dataset=m, field=col).lower()
    assert "primary key" in text


# ---------------------------------------------------------------------------
# Metric
# ---------------------------------------------------------------------------


def test_measure_text_includes_parent_and_formula() -> None:
    m = _make_orders_dataset()
    measure = m.get_metric("aov")
    text = render_metric_text(dataset=m, metric=measure)
    assert "aov" in text
    assert "orders" in text
    assert "warehouse" in text
    assert "sum(amount) / count(*)" in text
    assert "Average order value" in text


def test_measure_text_excludes_meta() -> None:
    m = _make_orders_dataset()
    measure = m.get_metric("aov")
    measure.meta = {"audit": "secret-audit-tag"}
    text = render_metric_text(dataset=m, metric=measure)
    assert "secret-audit-tag" not in text


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------


def test_aggregation_text_includes_formula_and_params() -> None:
    m = _make_orders_dataset()
    agg = m.get_aggregation("weighted_avg_qty")
    text = render_aggregation_text(dataset=m, aggregation=agg)
    assert "weighted_avg_qty" in text
    assert "orders" in text
    assert "warehouse" in text
    # Non-named children: param name=sql pairs in full.
    assert "col" in text
    assert "amount" in text
    assert "weight" in text
    assert "quantity" in text
    # Expression included.
    assert "SUM" in text


def test_aggregation_text_excludes_meta() -> None:
    m = _make_orders_dataset()
    agg = m.get_aggregation("weighted_avg_qty")
    agg.meta = {"author": "secret-author-tag"}
    text = render_aggregation_text(dataset=m, aggregation=agg)
    assert "secret-author-tag" not in text


# ---------------------------------------------------------------------------
# Memory
# ---------------------------------------------------------------------------


def test_memory_text_includes_learning_and_tagged_entities() -> None:
    memory = Memory(
        id=42,
        learning="Use status='paid' to filter completed orders.",
        entities=["warehouse.orders.status", "warehouse.orders"],
    )
    text = render_memory_text(memory=memory)
    assert "status='paid'" in text
    assert "completed orders" in text
    # Tagged entities also included so a search for the canonical entity
    # string surfaces the memory directly.
    assert "warehouse.orders.status" in text
    assert "warehouse.orders" in text


def test_memory_text_handles_empty_entities() -> None:
    memory = Memory(id=1, learning="Standalone note with no tags.", entities=[])
    text = render_memory_text(memory=memory)
    assert "Standalone note with no tags." in text


# ---------------------------------------------------------------------------
# Adversarial render tests
# ---------------------------------------------------------------------------


def test_huge_meta_blob_is_excluded_so_text_size_unaffected() -> None:
    m = _make_orders_dataset()
    m.meta = {"big": "x" * 10_000}
    text = render_dataset_text(dataset=m)
    assert len(text) < 5_000  # blob would have made it ~10K+ otherwise


def test_non_ascii_identifiers_pass_through() -> None:
    m = SlayerDataset(
        name="café",
        sql_table="café_table",
        data_source="warehouse",
        fields=[DatasetField(name="café_id", datatype=DataType.INTEGER)],
    )
    text = render_dataset_text(dataset=m)
    assert "café" in text


def test_long_column_sql_block_included() -> None:
    long_sql = "CASE " + " ".join(f"WHEN x = {i} THEN '{i}'" for i in range(100)) + " END"
    m = SlayerDataset(
        name="big",
        sql_table="big_table",
        data_source="warehouse",
        fields=[DatasetField(name="cat", expression=long_sql, datatype=DataType.STRING)],
    )
    col = m.get_field("cat")
    text = render_field_text(dataset=m, field=col)
    assert long_sql in text


def _field_text(field: DatasetField) -> list[str]:
    m = SlayerDataset(name="t", sql_table="t", data_source="w", fields=[field])
    return render_field_text(dataset=m, field=m.fields[0]).splitlines()


def test_each_dialect_entry_of_a_field_is_rendered() -> None:
    expression = ExpressionObject(sql="amount * 2", nonportable_dialects=[
        DialectEntry(dialect="DUCKDB", expression="amount * 2"), DialectEntry(dialect="SQLITE", expression="amount + amount")])
    lines = _field_text(DatasetField(name="d", expression=expression, datatype=DataType.FLOAT))
    assert [ln for ln in lines if ln.startswith("Expression")] == [
        "Expression: amount * 2", "Expression (DUCKDB): amount * 2", "Expression (SQLITE): amount + amount"]


@pytest.mark.parametrize("expression", ["amount", ExpressionObject(sql="amount")], ids=["shorthand", "object"])
def test_a_self_name_read_renders_no_definition(expression) -> None:
    lines = _field_text(DatasetField(name="amount", expression=expression, datatype=DataType.FLOAT))
    assert not [ln for ln in lines if ln.startswith(("Expression", "SQL"))]


def test_a_deprecated_field_sql_still_renders() -> None:
    lines = _field_text(DatasetField(name="d", sql="amount * 2", datatype=DataType.FLOAT))
    assert "SQL: amount * 2" in lines


def test_memory_with_many_tagged_entities_renders_all() -> None:
    entities = [f"ds.model.col{i}" for i in range(100)]
    memory = Memory(id=99, learning="Note across all columns.", entities=entities)
    text = render_memory_text(memory=memory)
    for ent in entities:
        assert ent in text
