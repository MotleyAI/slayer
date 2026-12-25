"""``slayer inspect`` without ``--type``: the reference's prefix or a unique name tells the kind."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process


@pytest.fixture
async def store(tmp_path: Path) -> str:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=str(tmp_path / "shop.db")))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, description="Order id."),
                DatasetField(name="amount", datatype=DataType.FLOAT, description="Order total in EUR.")],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)", description="Paid revenue.")],
        primary_key=["id"],
    ))
    return str(tmp_path / "store")


@pytest.mark.parametrize(("reference", "expected"), [
    ("orders", "amount"), ("orders.amount", "Order total in EUR."), ("shop.orders.revenue", "Paid revenue."),
    ("help:intro", "SLayer"),
])
def test_the_kind_is_inferred(store: str, reference: str, expected: str) -> None:
    result = run_cli_in_process(["inspect", reference, "--storage", store])
    assert result.returncode == 0, result.stderr
    assert expected in result.stdout


def test_an_unknown_name_asks_for_the_type(store: str) -> None:
    result = run_cli_in_process(["inspect", "nothing_here", "--storage", store])
    assert result.returncode == 1
    assert "pass --type" in result.stderr


def test_an_explicit_type_still_wins(store: str) -> None:
    result = run_cli_in_process(["inspect", "orders", "--type", "dataset", "--storage", store])
    assert result.returncode == 0, result.stderr
    assert "amount" in result.stdout
