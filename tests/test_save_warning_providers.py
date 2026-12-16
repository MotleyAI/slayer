"""A dataset save returns the warnings of the save-warning providers its engine holds; a provider never fails a save."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.warnings import GraphQLNameWarning, SlayerWarning
from slayer.engine.query_engine import SlayerQueryEngine
from tests._graphql_fixtures import build_shop, orders_dataset

_NOTE = DatasetField(name="note", datatype=DataType.STRING, expression="status")


def _orders_with_note() -> SlayerDataset:
    return orders_dataset().model_copy(update={"fields": [*orders_dataset().fields, _NOTE]})


def _warning(member: str) -> GraphQLNameWarning:
    return GraphQLNameWarning(data_source="shop", dataset="orders", member=member, member_kind="field",
                              reason="reserved name")


def _saved(engine: SlayerQueryEngine) -> list[SlayerWarning]:
    found: list[SlayerWarning] = []
    run_sync(engine.save_dataset(_orders_with_note(), warnings_out=found))
    return found


def test_no_provider(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=build_shop(tmp_path))
    assert engine.save_warning_providers == []
    saved = orders_dataset().model_copy(update={"fields": [
        *orders_dataset().fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]})
    found: list[SlayerWarning] = []
    run_sync(engine.save_dataset(saved, warnings_out=found))
    assert not [w for w in found if isinstance(w, GraphQLNameWarning)]


def test_a_providers_warning(tmp_path: Path) -> None:
    engine = SlayerQueryEngine(storage=build_shop(tmp_path))
    given: list[dict[str, Any]] = []

    def provider(**kwargs: Any) -> list[SlayerWarning]:
        given.append(kwargs)
        return [_warning("note")]

    engine.save_warning_providers.append(provider)
    assert _warning("note") in _saved(engine)
    [call] = given
    assert set(call) == {"before", "after", "saved", "data_source_types"}
    assert call["data_source_types"] == {"shop": "sqlite"}
    assert call["saved"].name == "orders"
    before = {d.name: d for d in call["before"]["shop"]}
    after = {d.name: d for d in call["after"]["shop"]}
    assert set(before) == set(after) == {"orders", "customers"}
    assert "note" not in {f.name for f in before["orders"].fields}
    assert "note" in {f.name for f in after["orders"].fields}


def test_a_provider_that_raises(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    engine = SlayerQueryEngine(storage=storage)

    def broken(**_kwargs: Any) -> list[SlayerWarning]:
        raise RuntimeError("the provider is broken")

    engine.save_warning_providers.extend([broken, lambda **_kwargs: [_warning("note")]])
    with caplog.at_level(logging.ERROR):
        found = _saved(engine)
    assert _warning("note") in found
    stored = run_sync(storage.get_dataset("orders", data_source="shop"))
    assert stored is not None
    assert "note" in {f.name for f in stored.fields}
    assert any("the provider is broken" in r.getMessage() or (r.exc_info and "the provider is broken" in str(
        r.exc_info[1])) for r in caplog.records)
