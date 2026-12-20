"""A name derived before the one namer keeps resolving as a deprecated spelling until 3.0.

Spec: queries/measure-naming › Old derived names resolve as deprecated spellings. Data: ``tests/_dev2598_fixtures.py``.
"""

from __future__ import annotations

import warnings
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import contextmanager
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.core.warnings import SlayerWarning
from slayer.engine.population.stage_reading import stage_names
from slayer.engine.legacy_references import StageRenames, old_metric_alias, renamed_text
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.memories.models import Memory
from slayer.storage.migrations import CURRENT_VERSIONS
from tests._dev2420_fixtures import outcome
from tests._dev2598_fixtures import BACKENDS, namer_engine

#: The versions every document written before this change carries.
PRE = {"SlayerModel": 32, "SlayerQuery": 20, "Memory": 15}

FORMULA = "sum(orders.amount - 1) * 2"
OLD, NEW = "sum_amount_1_2", "amount_1_sum_2"
#: A computed dimension renamed by the time bucket inside it.
BUCKETED = "coalesce(date_trunc('day', orders.created_at), orders.created_at)"
OLD_DIM, NEW_DIM = "coalesce_date_trunc_day_created_at_created_at", "coalesce_created_at_day_created_at"

S1 = {"name": "s1", "population": "orders", "dimensions": ["orders.region"], "metrics": [FORMULA]}


def _downstream(field: str) -> list[dict[str, Any]]:
    return [S1, {"population": "s1", "dimensions": ["s1.region"], "metrics": [{"metric": f"max(s1.{field})",
                                                                                 "alias": "x"}]}]


def _filtered(field: str) -> dict[str, Any]:
    return {"population": "orders", "dimensions": ["orders.region"], "metrics": [FORMULA],
            "filter": [f"{field} > 205"], "order": [{"field": field, "direction": "desc"}]}


def _partitioned(field: str) -> dict[str, Any]:
    return {"population": "orders", "dimensions": ["orders.region", BUCKETED],
            "metrics": [{"metric": f"sum(orders.amount, partition_by={field})", "alias": "t"}]}


def _main_axis(field: str) -> dict[str, Any]:
    return {"population": "orders", "main_time_dimension": field,
            "time_dimensions": [{"field": BUCKETED, "granularity": "month"},
                                {"field": "orders.created_at", "granularity": "year"}],
            "metrics": [{"metric": "cumsum(sum(orders.amount))", "alias": "run"}]}


#: position → (query reading a name, old name, current name).
POSITIONS: dict[str, tuple[Any, str, str]] = {
    "downstream_stage": (_downstream, OLD, NEW),
    "filter_and_order": (_filtered, OLD, NEW),
    "partition_by": (_partitioned, OLD_DIM, NEW_DIM),
    "main_time_dimension": (_main_axis, OLD_DIM, NEW_DIM),
}


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with namer_engine(request.param) as eng:
        yield eng


@contextmanager
def recorded() -> Generator[list[warnings.WarningMessage]]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        yield caught


def future_naming(caught: Sequence[warnings.WarningMessage], name: str) -> list[str]:
    """``FutureWarning`` messages naming ``name`` and SLayer 3.0."""
    return [str(w.message) for w in caught
            if issubclass(w.category, FutureWarning) and name in str(w.message) and "3.0" in str(w.message)]


def structured_naming(entries: Sequence[SlayerWarning], name: str) -> list[str]:
    return [w.human_message() for w in entries if name in w.human_message() and "3.0" in w.human_message()]


def _parse(query: Any) -> Any:
    return [SlayerQuery.model_validate(s) for s in query] if isinstance(query, list) else SlayerQuery.model_validate(query)


async def _run(engine: SlayerQueryEngine, query: Any) -> tuple[SlayerResponse, list[warnings.WarningMessage]]:
    with recorded() as caught:
        resp = await engine.execute(_parse(query))
    return resp, caught


def _rows(resp: SlayerResponse) -> list[tuple[Any, ...]]:
    return sorted((tuple(str(r[c]) for c in resp.columns) for r in resp.data))


# --------------------------------------------------------------------------- #
# Fresh input
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("position", list(POSITIONS))
async def test_old_name_resolves_with_one_warning_pair(engine: SlayerQueryEngine, position: str) -> None:
    build, old, new = POSITIONS[position]
    current, quiet = await _run(engine, build(new))
    legacy, caught = await _run(engine, build(old))
    assert _rows(legacy) == _rows(current)
    assert legacy.columns == current.columns
    assert len(future_naming(caught, new)) == 1, [str(w.message) for w in caught]
    assert len(structured_naming(legacy.warnings, new)) == 1, legacy.warnings
    assert future_naming(quiet, new) == []
    assert structured_naming(current.warnings, new) == []


async def test_downstream_stage_reads_an_old_name_by_executed_values(engine: SlayerQueryEngine) -> None:
    resp, _ = await _run(engine, _downstream(OLD))
    assert {r["s1.region"]: r["x"] for r in resp.data} == {"North": 202.0, "South": 214.0}


async def test_old_name_in_filter_and_order(engine: SlayerQueryEngine) -> None:
    resp, _ = await _run(engine, _filtered(OLD))
    assert resp.columns == ["orders.region", f"orders.{NEW}"]
    assert [(r["orders.region"], r[f"orders.{NEW}"]) for r in resp.data] == [("South", 214.0)]


async def test_a_current_name_wins_over_an_old_name(engine: SlayerQueryEngine) -> None:
    s1 = {**S1, "metrics": [FORMULA, {"metric": "count(orders.*)", "alias": OLD}]}
    outer = {"population": "s1", "dimensions": ["s1.region"], "metrics": [{"metric": f"max(s1.{OLD})", "alias": "x"}]}
    resp, caught = await _run(engine, [s1, outer])
    assert {r["s1.region"]: r["x"] for r in resp.data} == {"North": 4, "South": 3}
    assert future_naming(caught, NEW) == []
    assert structured_naming(resp.warnings, NEW) == []


async def test_old_names_are_never_emitted(engine: SlayerQueryEngine) -> None:
    o = await outcome(engine, _downstream(OLD))
    assert o.error is None, o
    assert o.sql is not None
    assert OLD not in o.sql


async def test_saving_rewrites_an_old_name(engine: SlayerQueryEngine) -> None:
    out: list[SlayerWarning] = []
    with recorded() as caught:
        await engine.create_dataset_from_query(_filtered(OLD), name="saved_old", warnings_out=out)
    stored = await engine.storage.get_dataset("saved_old")
    assert stored is not None
    [stage] = query_stages(stored.source_queries)
    assert stage.filters == [f"{NEW} > 205"]
    assert [o.field for o in stage.order or []] == [NEW]
    assert len(structured_naming(out, NEW)) == 1, out
    assert len(future_naming(caught, NEW)) == 1


# --------------------------------------------------------------------------- #
# Stored documents
# --------------------------------------------------------------------------- #
def test_versions_bumped() -> None:
    assert all(CURRENT_VERSIONS[e] >= v + 1 for e, v in PRE.items())


def _stored_query(**body: Any) -> dict[str, Any]:
    return {"version": PRE["SlayerQuery"], **body}


def test_stored_query_is_migrated_silently() -> None:
    with recorded() as caught:
        query = SlayerQuery.model_validate(_stored_query(**_filtered(OLD)))
    assert query.filters == [f"{NEW} > 205"]
    assert [o.field for o in query.order or []] == [NEW]
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)] == []


def test_stored_partition_by_and_main_time_dimension_are_migrated() -> None:
    partitioned = SlayerQuery.model_validate(_stored_query(**_partitioned(OLD_DIM)))
    assert [m.metric for m in partitioned.metrics or []] == [f"sum(orders.amount, partition_by={NEW_DIM})"]
    axis = SlayerQuery.model_validate(_stored_query(**_main_axis(OLD_DIM)))
    assert axis.main_time_dimension == NEW_DIM


def _stored_saved_query() -> dict[str, Any]:
    return {"version": PRE["SlayerModel"], "name": "q", "data_source": "test",
            "source_queries": [_stored_query(**s) for s in _downstream(OLD)]}


def test_stored_saved_query_is_migrated_silently() -> None:
    with recorded() as caught:
        dataset = SlayerDataset.model_validate(_stored_saved_query())
    outer = query_stages(dataset.source_queries)[-1]
    assert [m.metric for m in outer.metrics or []] == [f"max(s1.{NEW})"]
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)] == []


async def test_stored_saved_query_runs_without_warnings(engine: SlayerQueryEngine) -> None:
    dataset = SlayerDataset.model_validate(_stored_saved_query())
    stages: list[SlayerQuery | dict] = [*query_stages(dataset.source_queries)]
    with recorded() as caught:
        resp = await engine.execute(stages)
    assert {r["s1.region"]: r["x"] for r in resp.data} == {"North": 202.0, "South": 214.0}
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)] == []
    assert structured_naming(resp.warnings, NEW) == []


def test_stored_memory_is_migrated_silently() -> None:
    doc = {"version": PRE["Memory"], "id": "m", "learning": "learning m", "entities": [],
           "query": _stored_query(**_filtered(OLD))}
    with recorded() as caught:
        memory = Memory.model_validate(doc)
    assert memory.query is not None
    assert memory.query.filters == [f"{NEW} > 205"]
    assert [str(w.message) for w in caught if issubclass(w.category, FutureWarning)] == []


def test_a_current_document_is_not_rewritten() -> None:
    s1 = {**S1, "metrics": [FORMULA, {"metric": "count(orders.*)", "alias": OLD}]}
    stored = {"version": CURRENT_VERSIONS["SlayerModel"], "name": "q", "data_source": "test",
              "source_queries": [{"version": CURRENT_VERSIONS["SlayerQuery"], **s} for s in (
                  s1, {"population": "s1", "dimensions": ["s1.region"], "metrics": [f"max(s1.{OLD})"]})]}
    dataset = SlayerDataset.model_validate(stored)
    assert [m.metric for m in query_stages(dataset.source_queries)[-1].metrics or []] == [f"max(s1.{OLD})"]


async def test_an_old_name_through_a_stage_spelled_in_another_case(engine: SlayerQueryEngine) -> None:
    outer = {"population": "s1", "dimensions": ["S1.region"], "metrics": [{"metric": f"max(S1.{OLD})", "alias": "x"}]}
    resp, caught = await _run(engine, [S1, outer])
    assert {r["s1.region"]: r["x"] for r in resp.data} == {"North": 202.0, "South": 214.0}
    assert len(future_naming(caught, NEW)) == 1


# --------------------------------------------------------------------------- #
# Old-name recognition edge cases
# --------------------------------------------------------------------------- #
#: A middle stage over ``s1``'s old name, and a last stage reading the middle one's own old name.
_MID_OLD = {"name": "s2", "population": "s1", "dimensions": ["s1.region"], "metrics": [f"max(s1.{OLD})"]}
_MID_NEW = {**_MID_OLD, "metrics": [f"max(s1.{NEW})"]}


def _mid_names() -> tuple[str, str]:
    """The middle stage's name over its stored text and its current name (over its rewritten text); they differ."""
    old_mid, new_mid = (stage_names(SlayerQuery.model_validate(s), among=(), datasets={}, data_source="test").outputs[-1]
                        for s in (_MID_OLD, _MID_NEW))
    assert old_mid != new_mid
    return old_mid, new_mid


def _three_stages(old_mid: str) -> list[dict[str, Any]]:
    return [S1, _MID_OLD, {"population": "s2", "dimensions": ["s2.region"],
                           "metrics": [{"metric": f"max(s2.{old_mid})", "alias": "x"}]}]


def test_a_three_stage_chain_migrates_to_the_rewritten_middle_name() -> None:
    old_mid, new_mid = _mid_names()
    stored = {"version": PRE["SlayerModel"], "name": "q", "data_source": "test",
              "source_queries": [_stored_query(**s) for s in _three_stages(old_mid)]}
    last = query_stages(SlayerDataset.model_validate(stored).source_queries)[-1]
    assert [m.metric for m in last.metrics or []] == [f"max(s2.{new_mid})"]


async def test_a_three_stage_chain_reads_the_middle_stage_by_its_old_name(engine: SlayerQueryEngine) -> None:
    old_mid, _new_mid = _mid_names()
    resp, _ = await _run(engine, _three_stages(old_mid))
    assert {r["s2.region"]: r["x"] for r in resp.data} == {"North": 202.0, "South": 214.0}


def test_a_long_multi_parameter_aggregate_keeps_its_old_name() -> None:
    # The name the derivation before the one namer gave it (its seed joins parameters with ", ").
    formula = "wsum2(orders.amount_with_a_long_name, weight=orders.id, offset=orders.region)"
    assert old_metric_alias(formula, root="orders") == "amount_with_a_long_name_wsum_076430c5_t_region"


def test_an_old_name_that_names_a_current_name_in_another_case_is_kept() -> None:
    own = StageRenames(renames={OLD: NEW}, current=frozenset({OLD.upper()}))
    assert renamed_text(f"{OLD} > 1", own=own, stages={}, note=lambda _o, _n: None) == f"{OLD} > 1"


def test_a_quoted_old_leaf_through_a_stage_is_renamed_quoted() -> None:
    stages = {"s1": StageRenames(renames={OLD: NEW}, current=frozenset())}
    empty = StageRenames(renames={}, current=frozenset())
    renamed = renamed_text(f's1."{OLD}" > 1', own=empty, stages=stages, note=lambda _o, _n: None)
    assert renamed == f's1."{NEW}" > 1'


async def test_an_unquoted_old_name_in_another_case_resolves(engine: SlayerQueryEngine) -> None:
    resp, caught = await _run(engine, _downstream(OLD.upper()))
    assert {r["s1.region"]: r["x"] for r in resp.data} == {"North": 202.0, "South": 214.0}
    assert len(future_naming(caught, NEW)) == 1
    filtered, _ = await _run(engine, _filtered(OLD.upper()))
    assert [r["orders.region"] for r in filtered.data] == ["South"]


def test_a_quoted_old_name_matches_only_as_a_quoted_identifier_does() -> None:
    # A quoted name reaches a declared one exactly or by its normalized form (queries/identifier-case), never mixed case.
    stages = {"s1": StageRenames(renames={OLD: NEW}, current=frozenset())}
    empty = StageRenames(renames={}, current=frozenset())
    text = f's1."{OLD.title()}" > 1'
    assert renamed_text(text, own=empty, stages=stages, note=lambda _o, _n: None) == text
