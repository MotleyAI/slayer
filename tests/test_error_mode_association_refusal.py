"""``to_many_handling: "error"`` refuses a dimension the aggregate's home does not determine with ``AssociationError``."""

from __future__ import annotations

import pytest

from slayer.core.errors import AssociationError

from tests._dev2102_fixtures import DIALECTS, q, shop

SHAPES = {
    "local": "orders.id",
    "cross-dataset": "orders.billing_address.city",
}


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("dimension", list(SHAPES.values()), ids=list(SHAPES))
async def test_error_mode_refuses_an_undetermined_dimension(dialect: str, dimension: str) -> None:
    query = q(population="orders", dimensions=[dimension], to_many_handling="error",
              metrics=[{"metric": "sum(customers.credit)", "alias": "c"}])
    async with shop(dialect) as engine:
        with pytest.raises(AssociationError) as ei:
            await engine.execute(query)
    assert type(ei.value) is AssociationError
    msg = str(ei.value)
    assert "broadcast" not in msg, msg
    assert "unattributable dimension(s)" in msg, msg
    assert "metric 'c'" in msg, msg
