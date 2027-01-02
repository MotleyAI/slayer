"""Unknown types over a parameterized ``sql`` source resolve from the bound source (spec: models/semantic-model-documents
› Unknown types over a parameterized sql source resolve from the bound source)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import DatasetField
from tests._parameterized_source_fixtures import fx_dataset, fx_engine, fx_fields

SOURCE = "SELECT * FROM fx WHERE {? recorded_at <= '{as_of}' ?}"


@pytest.mark.parametrize(("variables", "expected"), [
    pytest.param({}, Decimal("2.8"), id="block-collapsed"),
    pytest.param({"as_of": "2024-02-01"}, Decimal("1.1"), id="variable-passed"),
])
async def test_an_untyped_field_over_a_block_bearing_source_aggregates(
    tmp_path: Path, variables: dict[str, Any], expected: Decimal,
) -> None:
    fields = [f for f in fx_fields() if f.name != "rate"] + [DatasetField(name="rate", datatype=None)]
    async with fx_engine(tmp_path, fx_dataset(SOURCE, fields=fields)) as (engine, _):
        stored = await engine.storage.get_dataset("fx", data_source="ds")
        assert stored is not None
        assert next(f for f in stored.fields if f.name == "rate").datatype is None
        result = await engine.execute({"population": "fx", "metrics": [{"metric": "sum(fx.rate)", "alias": "s"}],
                                       "variables": variables})
    assert Decimal(str(result.data[0]["s"])) == expected
