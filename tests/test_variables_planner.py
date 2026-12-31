"""``slayer.ir.variables``: layer merging, query-surface substitution, saved-metric substitution."""

from __future__ import annotations

from functools import partial

import pytest

from slayer.core.enums import DataType
from slayer.core.errors import VariableError
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.core.query import (
    DatasetExtension,
    QueryDimension,
    QueryMetric,
    QueryRefinement,
    SlayerQuery,
    TimeDimension,
    refine_query,
)
from slayer.core.syntax import BoundVariable, Cmp, parse_bound_expr
from slayer.engine.population.stage_reading import stage_names
from slayer.sql.dialects import MysqlDialect, SqliteDialect
from slayer.sql.mode_a_variables import bind_mode_a
from slayer.ir.variables import (
    apply_variables_to_query,
    extract_placeholder_names,
    merge_query_variables,
    dataset_needs_substitution_pass,
    dataset_placeholder_names,
    substitute_dataset_sql_surfaces,
)
from slayer.core.query import extract_placeholder_names as core_epn

_SQLITE_BIND = partial(bind_mode_a, dialect=SqliteDialect())



def _bound_right(text: str, variables: dict) -> object:
    """The right-hand side ``parse_bound_expr`` gives an ``IN`` comparison."""
    parsed = parse_bound_expr(text, variables)
    assert isinstance(parsed, Cmp), parsed
    return parsed.right

class TestMergeQueryVariables:
    def test_precedence_runtime_wins(self) -> None:
        merged = merge_query_variables(
            runtime={"k": "runtime"},
            stage={"k": "stage"},
            outer={"k": "outer"},
            dataset_defaults={"k": "model"},
        )
        assert merged["k"] == "runtime"

    def test_precedence_stage_over_outer_over_model(self) -> None:
        merged = merge_query_variables(
            runtime=None,
            stage={"k": "stage"},
            outer={"k": "outer"},
            dataset_defaults={"k": "model"},
        )
        assert merged["k"] == "stage"

    def test_precedence_outer_over_model(self) -> None:
        merged = merge_query_variables(
            runtime=None,
            stage=None,
            outer={"k": "outer"},
            dataset_defaults={"k": "model"},
        )
        assert merged["k"] == "outer"

    def test_model_defaults_only(self) -> None:
        merged = merge_query_variables(
            runtime=None,
            stage=None,
            outer=None,
            dataset_defaults={"k": "model"},
        )
        assert merged == {"k": "model"}

    def test_all_none_returns_empty_dict(self) -> None:
        merged = merge_query_variables(
            runtime=None,
            stage=None,
            outer=None,
            dataset_defaults=None,
        )
        assert merged == {}

    def test_disjoint_keys_combined(self) -> None:
        merged = merge_query_variables(
            runtime={"r": 1},
            stage={"s": 2},
            outer={"o": 3},
            dataset_defaults={"m": 4},
        )
        assert merged == {"r": 1, "s": 2, "o": 3, "m": 4}

    def test_empty_dicts_treated_like_none(self) -> None:
        merged = merge_query_variables(
            runtime={},
            stage={},
            outer={},
            dataset_defaults={"k": "v"},
        )
        assert merged == {"k": "v"}

    def test_does_not_mutate_inputs(self) -> None:
        runtime = {"k": "runtime"}
        stage = {"k": "stage"}
        outer = {"o": 3}
        model_defaults = {"m": 4}
        snapshot_runtime = dict(runtime)
        snapshot_stage = dict(stage)
        snapshot_outer = dict(outer)
        snapshot_model = dict(model_defaults)
        merge_query_variables(
            runtime=runtime,
            stage=stage,
            outer=outer,
            dataset_defaults=model_defaults,
        )
        assert runtime == snapshot_runtime
        assert stage == snapshot_stage
        assert outer == snapshot_outer
        assert model_defaults == snapshot_model


class TestApplyVariablesToQuery:
    def test_simple_string_substitution(self) -> None:
        q = SlayerQuery(population="orders", filters=["status = '{status}'"])
        out = apply_variables_to_query(query=q, variables={"status": "active"})
        assert out.filters == ["status = 'active'"]

    def test_integer_value_inserted_as_string(self) -> None:
        q = SlayerQuery(population="orders", filters=["amount > {min_amt}"])
        out = apply_variables_to_query(query=q, variables={"min_amt": 100})
        assert out.filters == ["amount > 100"]

    def test_float_value(self) -> None:
        q = SlayerQuery(population="orders", filters=["rate >= {r}"])
        out = apply_variables_to_query(query=q, variables={"r": 0.5})
        assert out.filters == ["rate >= 0.5"]

    def test_returns_new_query_without_mutating_input(self) -> None:
        q = SlayerQuery(population="orders", filters=["status = '{s}'"])
        assert q.filters is not None
        original_filters = list(q.filters)
        out = apply_variables_to_query(query=q, variables={"s": "active"})
        assert q.filters == original_filters
        assert out is not q
        assert out.filters == ["status = 'active'"]

    def test_double_brace_escape_to_literal_braces(self) -> None:
        q = SlayerQuery(population="orders", filters=["data = '{{literal}}'"])
        out = apply_variables_to_query(query=q, variables={})
        assert out.filters == ["data = '{literal}'"]

    def test_escaped_braces_around_real_placeholder(self) -> None:
        """``{{`` and ``}}`` escape independently of a real ``{var}``."""
        q = SlayerQuery(
            population="orders", filters=["label = '{{{x}}}'"]
        )
        out = apply_variables_to_query(query=q, variables={"x": "abc"})
        assert out.filters == ["label = '{abc}'"]

    def test_unmatched_open_brace_left_alone(self) -> None:
        """Legacy regex leaves stray ``{`` / ``}`` characters unchanged
        when they do not form a placeholder or escape. Pin that no-op
        behaviour so the new helper does not accidentally reject existing
        filters."""
        q = SlayerQuery(
            population="orders",
            filters=["note = '{literal' AND x = 1"],
        )
        out = apply_variables_to_query(query=q, variables={})
        assert out.filters == ["note = '{literal' AND x = 1"]

    def test_undefined_variable_raises_valueerror(self) -> None:
        q = SlayerQuery(
            population="orders", filters=["status = '{undefined_var}'"]
        )
        with pytest.raises(ValueError, match="Undefined variable 'undefined_var'"):
            apply_variables_to_query(query=q, variables={"other": "x"})

    def test_invalid_variable_name_raises_valueerror(self) -> None:
        q = SlayerQuery(population="orders", filters=["status = '{bad-name}'"])
        with pytest.raises(ValueError, match="Invalid variable name"):
            apply_variables_to_query(query=q, variables={})

    def test_list_value_renders_an_in_list(self) -> None:
        """A list value fills the whole ``IN`` list; one element is still a list."""
        q = SlayerQuery(population="orders", filters=["a in ({b})"])
        out = apply_variables_to_query(query=q, variables={"b": [1, 2, 3]})
        assert out.filters == ["a in ({b})"], out.filters
        assert _bound_right("a in ({b})", out.bound_variables) == BoundVariable(name="b", values=(1, 2, 3), listed=True)

        single = apply_variables_to_query(
            query=SlayerQuery(population="orders", filters=["a in ({b})"]),
            variables={"b": ["x"]},
        )
        assert single.filters == ["a in ({b})"], single.filters
        assert _bound_right("a in ({b})", single.bound_variables) == BoundVariable(name="b", values=("x",), listed=True)

    def test_dict_value_raises(self) -> None:
        q = SlayerQuery(population="orders", filters=["a = {b}"])
        with pytest.raises(ValueError, match="must be a string, number, boolean, or list"):
            apply_variables_to_query(query=q, variables={"b": {"k": "v"}})

    def test_none_value_raises(self) -> None:
        q = SlayerQuery(population="orders", filters=["a = {b}"])
        with pytest.raises(ValueError, match="must be a string, number, boolean, or list"):
            apply_variables_to_query(query=q, variables={"b": None})

    def test_filters_none_returns_copy_unchanged(self) -> None:
        q = SlayerQuery(population="orders")
        out = apply_variables_to_query(query=q, variables={"x": 1})
        assert out is not q
        assert out == q
        assert out.filters is None

    def test_empty_filters_list_returns_copy_unchanged(self) -> None:
        q = SlayerQuery(population="orders", filters=[])
        out = apply_variables_to_query(query=q, variables={"x": 1})
        assert out is not q
        assert out == q
        assert out.filters is None

    def test_filters_with_no_placeholders_returns_copy_unchanged(self) -> None:
        q = SlayerQuery(population="orders", filters=["status = 'active'"])
        out = apply_variables_to_query(query=q, variables={"unused": "x"})
        assert out is not q
        assert out == q

    def test_variables_defaults_to_none_no_substitution_required(self) -> None:
        """Caller may omit ``variables`` when filters carry no placeholders.

        Matches the engine path where ``variables=None`` is the natural
        signal for "no caller-supplied overrides".
        """
        q = SlayerQuery(population="orders", filters=["status = 'active'"])
        out = apply_variables_to_query(query=q)
        assert out is not q
        assert out == q

    def test_variables_none_with_placeholder_raises(self) -> None:
        """``variables=None`` is equivalent to an empty dict, so a referenced
        placeholder still raises."""
        q = SlayerQuery(population="orders", filters=["status = '{s}'"])
        with pytest.raises(ValueError, match="Undefined variable 's'"):
            apply_variables_to_query(query=q, variables=None)

    def test_empty_filters_list_is_not_shared_with_input(self) -> None:
        """``filters=[]`` produces a fresh empty list on the output so
        downstream mutation can't bleed back into the input query."""
        q = SlayerQuery(population="orders", filters=[])
        out = apply_variables_to_query(query=q, variables={"x": 1})
        assert out.filters is None

    def test_multiple_filters_all_substituted(self) -> None:
        q = SlayerQuery(
            population="orders",
            filters=["status = '{s}'", "amount > {m}", "literal_only = 1"],
        )
        out = apply_variables_to_query(
            query=q, variables={"s": "active", "m": 100}
        )
        assert out.filters == [
            "status = 'active'",
            "amount > 100",
            "literal_only = 1",
        ]

    def test_multiple_substitutions_in_one_filter(self) -> None:
        q = SlayerQuery(
            population="orders",
            filters=["status = '{s}' AND amount > {m}"],
        )
        out = apply_variables_to_query(
            query=q, variables={"s": "active", "m": 100}
        )
        assert out.filters == ["status = 'active' AND amount > 100"]

    def test_non_filter_fields_untouched(self) -> None:
        """Metric metadata (``label``) is not a variable surface."""
        q = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(
                    metric="sum(amount)", alias="rev", label="display_{x}"
                )
            ],
            filters=["status = '{s}'"],
        )
        out = apply_variables_to_query(
            query=q, variables={"s": "active", "x": "ignored"}
        )
        assert out.filters == ["status = 'active'"]
        assert out.metrics is not None
        assert out.metrics[0].label == "display_{x}"

    def test_measure_formula_substituted(self) -> None:
        q = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(amount) * {x}", alias="rev")],
            filters=["status = '{s}'"],
        )
        out = apply_variables_to_query(
            query=q, variables={"s": "active", "x": 10}
        )
        assert out.metrics is not None
        assert out.metrics[0].metric == "sum(amount) * 10"
        assert out.metrics[0].alias == "rev"

    def test_applying_twice_with_same_vars_is_a_no_op_on_second_pass(self) -> None:
        """A second call has no placeholders left to substitute, so the
        result equals the first call. Pins the simple idempotence case;
        the function is NOT idempotent across `{{`/`}}` escape unwrap
        — escapes are intentionally one-shot, matching legacy."""
        q = SlayerQuery(population="orders", filters=["status = '{s}'"])
        once = apply_variables_to_query(query=q, variables={"s": "active"})
        twice = apply_variables_to_query(
            query=once, variables={"s": "ignored"}
        )
        assert twice == once

    def test_other_fields_preserved_after_substitution(self) -> None:
        q = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(amount)", alias="rev")],
            dimensions=[QueryDimension(field="status")],
            filters=["status = '{s}'"],
            limit=10,
            offset=5,
        )
        out = apply_variables_to_query(query=q, variables={"s": "active"})
        assert out.population == "orders"
        assert out.metrics is not None
        assert len(out.metrics) == 1
        assert out.metrics[0].alias == "rev"
        assert out.dimensions is not None
        assert [d.field for d in out.dimensions] == ["status"]
        assert out.limit == 10
        assert out.offset == 5
        assert out.filters == ["status = 'active'"]


def _q(**kw) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", **kw})


def _template(entry) -> str | None:
    return entry._template


class TestFormulaSurfaces:
    def test_unnamed_measure_substituted_with_template(self) -> None:
        out = apply_variables_to_query(query=_q(metrics=["sum(amount) * {k} / 100"]), variables={"k": 10})
        assert out.metrics is not None
        (m,) = out.metrics
        assert m.metric == "sum(amount) * 10 / 100"
        assert m.alias is None
        assert _template(m) == "sum(amount) * {k} / 100"

    def test_unchanged_measure_has_no_template(self) -> None:
        out = apply_variables_to_query(query=_q(metrics=["sum(amount)"], filters=["a > {k}"]), variables={"k": 1})
        assert out.metrics is not None
        assert _template(out.metrics[0]) is None

    @pytest.mark.parametrize("dimension", ["amount * {k}", {"field": "amount * {k}"}])
    def test_computed_dimension_substituted_name_kept(self, dimension) -> None:
        out = apply_variables_to_query(query=_q(dimensions=[dimension]), variables={"k": 10})
        assert out.dimensions is not None
        (d,) = out.dimensions
        assert d.ref is None
        assert d.field == "amount * 10"
        assert d.name is None
        assert list(stage_names(out, among=(), datasets={}, data_source="test").outputs) == ["amount_k"]
        assert _template(d) == "amount * {k}"

    def test_unchanged_computed_dimension_has_no_template(self) -> None:
        out = apply_variables_to_query(query=_q(dimensions=[{"field": "amount * 2"}]), variables={"k": 1})
        assert out.dimensions is not None
        assert _template(out.dimensions[0]) is None

    def test_column_dimension_untouched(self) -> None:
        out = apply_variables_to_query(query=_q(dimensions=["region"]), variables={"k": 1})
        assert out.dimensions == [QueryDimension(field="region")]

    def test_order_expression_substituted(self) -> None:
        out = apply_variables_to_query(
            query=_q(order=[{"field": "sum(amount) * {k}", "direction": "desc"}]), variables={"k": -1},
        )
        assert out.order is not None
        assert out.order[0].raw_expression == "sum(amount) * -1"
        assert out.order[0].direction == "desc"

    def test_date_range_bounds_substituted(self) -> None:
        q = _q(time_dimensions=[{
            "field": "ordered_at", "granularity": "month", "date_range": ["{start}", "{end}"],
        }])
        out = apply_variables_to_query(query=q, variables={"start": "2024-01-01", "end": "2024-02-28"})
        assert out.time_dimensions is not None
        assert out.time_dimensions[0].date_range == ["2024-01-01", "2024-02-28"]

    def test_substituted_date_range_bound_is_shape_checked(self) -> None:
        q = _q(time_dimensions=[{"field": "ordered_at", "granularity": "month", "date_range": ["{start}", None]}])
        with pytest.raises(ValueError) as info:
            apply_variables_to_query(query=q, variables={"start": "2025/01/01"})
        msg = str(info.value)
        for form in ("YYYY-Qn", "YYYY-MM", "last N"):
            assert form in msg, msg

    def test_equal_template_time_dimensions_collapse_after_substitution(self) -> None:
        td = {"field": "ordered_at", "granularity": "month", "date_range": ["{start}", None]}
        out = apply_variables_to_query(query=_q(time_dimensions=[td, dict(td)]), variables={"start": "2024-01-01"})
        assert out.time_dimensions is not None
        assert [t.date_range for t in out.time_dimensions] == [["2024-01-01", None]]

    def test_string_value_sql_quoted(self) -> None:
        q = _q(metrics=["sum(CASE WHEN status == '{name}' THEN 1 ELSE 0 END)"])
        out = apply_variables_to_query(query=q, variables={"name": "O'Brien"})
        assert out.metrics is not None
        assert out.metrics[0].metric == "sum(CASE WHEN status == 'O''Brien' THEN 1 ELSE 0 END)"

    def test_list_value_renders_tuple_in_dimension(self) -> None:
        q = _q(dimensions=[{"field": "region in ({regions})", "alias": "ns"}])
        out = apply_variables_to_query(query=q, variables={"regions": ["North", "South"]})
        assert out.dimensions is not None
        (d,) = out.dimensions
        assert d.ref is None
        assert d.field == "region in ({regions})"
        assert _bound_right(d.field, out.bound_variables) == BoundVariable(
            name="regions", values=("North", "South"), listed=True)

    @pytest.mark.parametrize("kw", [
        {"metrics": ["sum(amount) * {? {k} ?}"]},
        {"dimensions": [{"field": "amount * {? {k} ?}", "alias": "d"}]},
    ])
    def test_optional_block_rejected(self, kw) -> None:
        query = _q(**kw)
        with pytest.raises(ValueError, match=r"Optional blocks") as info:
            apply_variables_to_query(query=query, variables={"k": 1})
        assert "filters" not in str(info.value)

    @pytest.mark.parametrize("kw", [
        {"metrics": ["sum(amount) * {k}"]},
        {"dimensions": ["amount * {k}"]},
        {"order": [{"field": "sum(amount) * {k}"}]},
    ])
    def test_undefined_variable_raises(self, kw) -> None:
        query = _q(**kw)
        with pytest.raises(ValueError, match="Undefined variable 'k'"):
            apply_variables_to_query(query=query, variables={})

    def test_invalid_variable_name_in_measure_raises(self) -> None:
        query = _q(metrics=["amount:sum * {bad-name}"])
        with pytest.raises(ValueError, match="Invalid variable name"):
            apply_variables_to_query(query=query, variables={})


class TestRebuild:
    def test_fields_set_and_version_preserved(self) -> None:
        q = _q(metrics=["sum(amount) * {k}"])
        out = apply_variables_to_query(query=q, variables={"k": 2})
        assert out.model_fields_set == q.model_fields_set
        assert out.version == q.version

    def test_extensions_preserved(self) -> None:
        ext = DatasetExtension(dataset="orders", metrics=[DatasetMetric(name="x", expression="sum(amount)")])
        q = SlayerQuery.model_validate({"population": "orders", "extensions": [ext], "metrics": ["sum(amount) * {k}"]})
        out = apply_variables_to_query(query=q, variables={"k": 2})
        assert out.population == "orders"
        assert out.extensions == [ext]

    def test_refined_saved_query_preserved(self) -> None:
        saved = _q(dimensions=["region"], metrics=["sum(amount) * {k}"], limit=5)
        refined = refine_query(saved=saved, refinement=QueryRefinement.model_validate({"filters": ["status == '{s}'"]}))
        out = apply_variables_to_query(query=refined, variables={"k": 3, "s": "ok"})
        assert out.model_fields_set == refined.model_fields_set
        assert out.filters == ["status == 'ok'"]
        assert out.metrics is not None
        assert out.metrics[0].metric == "sum(amount) * 3"
        assert out.dimensions == [QueryDimension(field="region")]
        assert out.limit == 5

    def test_input_not_mutated(self) -> None:
        q = _q(metrics=["sum(amount) * {k}"], dimensions=["amount * {k}"])
        apply_variables_to_query(query=q, variables={"k": 2})
        assert q.metrics is not None
        assert q.metrics[0].metric == "sum(amount) * {k}"
        assert q.dimensions is not None
        d = q.dimensions[0]
        assert d.ref is None
        assert d.field == "amount * {k}"


class TestPlaceholderNames:
    def _all_surfaces(self) -> SlayerQuery:
        return _q(
            filters=["amount > {f}"],
            metrics=["sum(amount) * {m}"],
            dimensions=["amount * {d}"],
            order=[{"field": "sum(amount) * {o}"}],
            time_dimensions=[TimeDimension.model_validate(
                {"field": "ordered_at", "granularity": "month", "date_range": ["{s}", None]},
            )],
        )

    def test_extract_placeholder_names_covers_every_surface(self) -> None:
        assert extract_placeholder_names(self._all_surfaces()) == {"f", "m", "d", "o", "s"}


def _dataset_with_metric(expression: str, **kw) -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="ds",
        fields=[
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING),
        ],
        metrics=[DatasetMetric(name="scaled", expression=expression)],
        **kw,
    )


class TestSavedMeasureSubstitution:
    def test_placeholder_names_include_saved_measures(self) -> None:
        assert dataset_placeholder_names(_dataset_with_metric("sum(amount) * {k}")) == {"k"}

    def test_saved_measure_block_needs_pass(self) -> None:
        assert dataset_needs_substitution_pass(_dataset_with_metric("sum(amount) * {? {k} ?}"))

    def test_saved_measure_formula_substituted(self) -> None:
        out = substitute_dataset_sql_surfaces(
            dataset=_dataset_with_metric("sum(amount) * {k}"), variables={"k": 10}, bind_mode_a=_SQLITE_BIND,
        )
        assert out.metrics[0].expression == "sum(amount) * 10"
        assert out.metrics[0].name == "scaled"

    @pytest.mark.parametrize("backslash_escapes", [False, True])
    def test_saved_measure_uses_sql_quoting(self, backslash_escapes: bool) -> None:
        out = substitute_dataset_sql_surfaces(
            dataset=_dataset_with_metric("sum(CASE WHEN status == '{n}' THEN 1 ELSE 0 END)"),
            variables={"n": "O'Brien"},
            bind_mode_a=partial(bind_mode_a, dialect=MysqlDialect() if backslash_escapes else SqliteDialect()),
        )
        assert out.metrics[0].expression == "sum(CASE WHEN status == 'O''Brien' THEN 1 ELSE 0 END)"

    def test_saved_measure_optional_block_rejected(self) -> None:
        model = _dataset_with_metric("sum(amount) * {? {k} ?}")
        with pytest.raises(ValueError, match="Optional blocks"):
            substitute_dataset_sql_surfaces(dataset=model, variables={"k": 1}, bind_mode_a=_SQLITE_BIND)

    def test_saved_measure_undefined_variable_is_carried_for_the_read(self) -> None:
        model = _dataset_with_metric("sum(amount) * {k}")
        out = substitute_dataset_sql_surfaces(dataset=model, variables={"j": 1}, bind_mode_a=_SQLITE_BIND)
        [metric] = out.metrics
        assert metric.expression == "sum(amount) * {k}"
        assert isinstance(metric.binding_error, VariableError)
        assert "Undefined variable 'k'" in str(metric.binding_error)

    def test_a_failed_metric_rebound_with_the_value_drops_its_error(self) -> None:
        failed = substitute_dataset_sql_surfaces(
            dataset=_dataset_with_metric("sum(amount) * {k}"), variables={"j": 1}, bind_mode_a=_SQLITE_BIND)
        out = substitute_dataset_sql_surfaces(dataset=failed, variables={"k": 2}, bind_mode_a=_SQLITE_BIND)
        [metric] = out.metrics
        assert metric.binding_error is None
        assert metric.expression == "sum(amount) * 2"


class TestReExportsMatchCoreQuery:
    """Re-exported helpers stay symbolically identical to the originals
    so callers can import either path."""

    def test_extract_placeholder_names_is_core_query_re_export(self) -> None:

        assert extract_placeholder_names is core_epn
