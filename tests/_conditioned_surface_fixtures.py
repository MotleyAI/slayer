"""Helpers for the save-check, validation, stored-format, export and surface tests of conditioned relationships and
range keys (shared seed: ``tests/_conditioned_fixtures.py``)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage
from tests._conditioned_fixtures import (
    TIER_AT_SALE,
    orders_dataset,
    rel,
    tier_at_sale,
    tier_history_dataset,
    to_customer,
)

#: Pydantic's refusal of a key the model does not have; never the refusal a test expects.
UNKNOWN_KEY = "Unknown key"


def refusal_text(exc: ValueError) -> str:
    """A refusal's own message: a validation error's messages without the input it echoes."""
    text = "; ".join(str(e["msg"]) for e in exc.errors()) if isinstance(exc, ValidationError) else str(exc)
    assert UNKNOWN_KEY not in text, text
    return text


async def refusal(build: Callable[[], Awaitable[Any]]) -> str:
    """The message of the ``ValueError`` building and saving raises; the refusal of an undeclared key fails."""
    try:
        await build()
    except ValueError as exc:
        return refusal_text(exc)
    raise AssertionError("not refused")


def storage(tmp_path: Path) -> YAMLStorage:
    return YAMLStorage(base_dir=str(tmp_path / "store"))


def tier_history_plain() -> SlayerDataset:
    """``tier_history`` without a range key, its ``customer`` hop dropped."""
    return tier_history_dataset(with_range_key=False, relationships=[])


def orders_with(*relationships: Any, fields: list[DatasetField] | None = None,
                **extra: Any) -> SlayerDataset:
    return orders_dataset(relationships=list(relationships), fields=fields or [], **extra)


def orders_tier_at_sale(condition: Any = TIER_AT_SALE, **extra: Any) -> SlayerDataset:
    return orders_with(tier_at_sale(condition, **extra))


def string_field(name: str) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.STRING)


def plain_orders() -> SlayerDataset:
    """``orders`` with only its plain ``customer`` hop."""
    return orders_with(to_customer())


def as_dict(entry: Any) -> dict[str, Any]:
    return entry.model_dump(mode="json") if hasattr(entry, "model_dump") else dict(entry)


def range_key_findings(entries: list[Any]) -> list[dict[str, Any]]:
    """The ``range_key`` findings among ``validate_datasets`` entries, as dicts."""
    return [d for d in map(as_dict, entries) if d.get("finding") == "range_key"]


def flat(values: Any) -> list[Any]:
    """``values`` with nested lists flattened."""
    if isinstance(values, (list, tuple)):
        return [v for item in values for v in flat(item)]
    return [values]


def declared_key(finding: dict[str, Any]) -> tuple[Any, Any, Any]:
    """``(key, start, end)`` of the range key a finding names."""
    key = finding["range_key"]
    return tuple(key["key"]), key["start"], key["end"]


def kinds(findings: list[dict[str, Any]], *, dataset: str) -> set[str]:
    return {f["kind"] for f in findings if f["dataset_name"] == dataset}


__all__ = ["UNKNOWN_KEY", "as_dict", "declared_key", "flat", "kinds", "orders_tier_at_sale", "orders_with",
           "plain_orders", "range_key_findings", "refusal", "refusal_text", "rel", "storage", "string_field", "tier_history_plain"]
