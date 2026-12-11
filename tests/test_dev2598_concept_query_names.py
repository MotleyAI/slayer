"""A concept-query entry is claimed under the name it projects as: its written one (spec: queries/measure-naming)."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.errors import NameCollisionError
from tests._dev2476_fixtures import BACKENDS, concept_query, flights_engine, run

# ``departs_at`` reads column ``departure``: the written and executed names differ.
_EXPR = "coalesce(Flight.departs_at, Flight.scheduled_departure)"


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_written_time_dimension_collides_under_its_written_name(tmp_path: Path, backend: str) -> None:
    query = concept_query(population="Flight", dimensions=[_EXPR], metrics=["count(Flight.*)"],
                          time_dimensions=[{"field": _EXPR, "granularity": "month"}])
    async with flights_engine(backend, tmp_path) as engine:
        # Claimed at binding, as an ordinary query's clash is, not caught later as a duplicate declaration.
        with pytest.raises(NameCollisionError, match="both take the name 'coalesce_departs_at_scheduled_departure'"):
            await run(engine, query)
