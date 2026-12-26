"""``StorageBackend.qualified_stored_queries`` warns of its 3.0 removal, naming ``upgrade_queries``, and keeps its result.

Spec: models/stored-upgrade › The stored-stage qualification method is deprecated.
"""

from __future__ import annotations

from pathlib import Path

from slayer.core.query import SlayerQuery
from tests import _upgrade_queries_fixtures as uq
from tests._integrator_1x import one_deprecation


async def test_the_method_warns_and_keeps_its_result(tmp_path: Path) -> None:
    snapshot = await uq.snapshot_of(await uq.shop_store(str(tmp_path)))
    old = SlayerQuery.model_validate({"population": "orders", "metrics": ["sum(amount)"]})
    latest = SlayerQuery.model_validate({"population": "orders", "metrics": ["sum(orders.amount)"]})
    unversioned = SlayerQuery.model_validate({"population": "orders", "metrics": ["count(*)"]})
    with one_deprecation(naming="upgrade_queries") as record:
        out = await snapshot.qualified_stored_queries([old, latest, unversioned], versions=[6, 25, None],
                                                      data_source=uq.DS, document="doc")
    assert len([w for w in record if issubclass(w.category, FutureWarning)]) == 1
    assert [m.metric for m in out[0].metrics or []] == ["sum(orders.amount)"]
    assert out[1:] == [latest, unversioned]
