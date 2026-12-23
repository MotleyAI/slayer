"""What planning did for one query: its binds, its planning attempts, its row plans and its planned stages.

``observing`` patches the planner's entry points (a module wraps it in its ``planning`` fixture); the routing seed (``tests/test_dev2212_home_routing.py``) and the
parallel variant (``orders`` joined to ``customers`` as ``customer`` and as ``buyer``) are built here.
"""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator, Generator
from typing import Any, Optional

import pytest

import slayer.engine.elaborate as elaborate
import slayer.engine.plan as plan
import slayer.engine.query_engine as query_engine
from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.engine.compile import row_supply
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.ir.planned import PlannedQuery

from tests._dev1737_fixtures import seed_backend
from tests._dev2212_fixtures import orders_dataset, seed_datasets, seed_engine
from tests._engine_helpers import seeded_exec_engine
import tests.test_dev2212_home_routing as home_routing


class Planning:
    """Counters and records of one planning run."""

    def __init__(self) -> None:
        self.binds = 0
        self.attempts = 0
        self.row_plans: list[Any] = []
        self.stages: list[PlannedQuery] = []

    def reset(self) -> None:
        self.__init__()

    @property
    def root(self) -> PlannedQuery:
        return self.stages[-1]

    def host(self, stage: Optional[PlannedQuery] = None) -> Optional[str]:
        """The dataset ``stage`` (default the root) was bound under."""
        bundle = (stage or self.root).stage_bundle
        return None if bundle is None or bundle.population is None else bundle.population.name


@contextlib.contextmanager
def observing(monkeypatch: pytest.MonkeyPatch) -> Generator[Planning]:
    seen = Planning()
    bind, attempt = elaborate.bind_query_inputs, plan._StagePlanner._attempt
    rows, stages = row_supply.row_plan, query_engine.plan_stages

    def counted_bind(*args: Any, **kwargs: Any) -> Any:
        seen.binds += 1
        return bind(*args, **kwargs)

    def counted_attempt(self: Any, *args: Any, **kwargs: Any) -> Any:
        seen.attempts += 1
        return attempt(self, *args, **kwargs)

    def recorded_rows(*args: Any, **kwargs: Any) -> Any:
        out = rows(*args, **kwargs)
        seen.row_plans.append(out)
        return out

    def recorded_stages(*args: Any, **kwargs: Any) -> Any:
        out = stages(*args, **kwargs)
        seen.stages = list(out)
        return out

    monkeypatch.setattr(elaborate, "bind_query_inputs", counted_bind)
    monkeypatch.setattr(plan._StagePlanner, "_attempt", counted_attempt)
    monkeypatch.setattr(row_supply, "row_plan", recorded_rows)
    monkeypatch.setattr(query_engine, "plan_stages", recorded_stages)
    yield seen


def parallel_orders() -> SlayerDataset:
    """``orders`` joined many-to-one to ``customers`` twice, as ``customer`` and as ``buyer``."""
    def edge(name: str) -> DatasetRelationship:
        return DatasetRelationship(name=name, to="customers", from_columns=["customer_id"],
                                   to_columns=["customer_id"], cardinality=RelationshipCardinality.MANY_TO_ONE)
    return orders_dataset().model_copy(update={"relationships": [edge("customer"), edge("buyer")]})


@contextlib.asynccontextmanager
async def parallel_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    """The orphan variant of the Appendix B seed with ``parallel_orders``."""
    async with seed_engine(backend, orphan=True, datasets=seed_datasets(orders=parallel_orders())) as eng:
        yield eng


@contextlib.asynccontextmanager
async def routing_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, home_routing.TABLES),
                                  datasets=home_routing.DATASETS) as (eng, _):
        yield eng


def result_rows(resp: SlayerResponse) -> list[tuple]:
    """Every row's values in column order, sorted: numbers as floats, dates and timestamps as SQLite writes them."""
    return sorted((tuple(_value(v) for v in row) for row in resp.positional_rows()), key=repr)


def _value(v: Any) -> Any:
    if isinstance(v, (datetime.date, datetime.datetime)):
        return str(v)
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return v
    return round(float(v), 9)
