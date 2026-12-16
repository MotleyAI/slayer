"""LAW carriers hold, never re-check (system.arc42.md §3 principle 14): every pydantic model in ``slayer.sql``,
``slayer.engine`` and ``slayer.ir`` holds dataset and query objects as ``InstanceOf[...]``."""

from __future__ import annotations

import importlib
import pkgutil
from collections.abc import Callable
from typing import Annotated, Any, cast, get_args, get_origin

from pydantic import BaseModel, InstanceOf

import slayer.engine
import slayer.ir
import slayer.sql
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery

PACKAGES = (slayer.sql, slayer.engine, slayer.ir)
DOMAIN = (SlayerDataset, DatasetField, DatasetRelationship, SlayerQuery)
#: ``InstanceOf`` is a class at runtime; checkers see an ``Annotated`` alias.
INSTANCE_OF = cast(type, InstanceOf)


def _modules() -> list[str]:
    names = []
    for package in PACKAGES:
        names.append(package.__name__)
        names.extend(m.name for m in pkgutil.walk_packages(package.__path__, prefix=f"{package.__name__}."))
    return names


def _carrier_models() -> list[type[BaseModel]]:
    prefixes = tuple(f"{p.__name__}." for p in PACKAGES)
    seen: dict[str, type[BaseModel]] = {}
    for name in _modules():
        try:
            module = importlib.import_module(name)
        except ImportError as e:
            if " moved to " in str(e):
                continue  # a 2.0 moved-module tripwire
            raise
        for value in vars(module).values():
            if (isinstance(value, type) and issubclass(value, BaseModel)
                    and value.__module__.startswith(prefixes)):
                seen[f"{value.__module__}.{value.__qualname__}"] = value
    return [seen[k] for k in sorted(seen)]


def _unchecked(annotation: Any, *, held: bool = False) -> bool:
    """``annotation`` holds a domain object somewhere without ``InstanceOf`` on it (``held``: on ``annotation``)."""
    if get_origin(annotation) is Callable:
        return False  # a function: pydantic never validates its arguments or result
    if get_origin(annotation) is Annotated:
        inner, *extras = get_args(annotation)
        return _unchecked(inner, held=any(isinstance(e, INSTANCE_OF) for e in extras))
    if isinstance(annotation, type) and issubclass(annotation, DOMAIN):
        return not held
    return any(_unchecked(a) for a in get_args(annotation))


def _violations() -> list[str]:
    out = []
    for model in _carrier_models():
        for name, info in model.model_fields.items():
            if _unchecked(info.annotation, held=any(isinstance(m, INSTANCE_OF) for m in info.metadata)):
                out.append(f"{model.__module__}.{model.__qualname__}.{name}")
    return out


def test_finder_sees_carrier_models() -> None:
    names = {f"{m.__module__}.{m.__qualname__}" for m in _carrier_models()}
    assert "slayer.sql.zoned_reads.ReadSite" in names
    assert "slayer.ir.source_bundle.ResolvedSourceBundle" in names


def test_unchecked_detects_nesting() -> None:
    assert _unchecked(SlayerDataset)
    assert _unchecked(list[SlayerDataset])
    assert _unchecked(dict[str, SlayerDataset | None])
    assert _unchecked(tuple[DatasetField, ...])
    assert not _unchecked(InstanceOf[SlayerDataset])
    assert not _unchecked(list[InstanceOf[SlayerDataset]])
    assert not _unchecked(dict[str, InstanceOf[SlayerQuery] | None])
    assert not _unchecked(str)
    assert _unchecked(Annotated[list[SlayerDataset], INSTANCE_OF()])
    assert _unchecked(list[SlayerDataset], held=True)
    assert not _unchecked(Callable[[str], SlayerQuery])


def test_carriers_hold_domain_objects() -> None:
    violations = _violations()
    assert not violations, "carrier fields re-validating domain objects (type them InstanceOf[...]):\n" + "\n".join(
        violations)
