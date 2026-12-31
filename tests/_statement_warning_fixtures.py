"""The list datasets with a sampled ``customers.tier`` and an optional datasource granularity, and the checks of a
statement's errors and warnings: no internal term, and a place in the statement's terms."""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any, get_args

import pytest
import pytest_asyncio

import slayer.lang
from slayer.core import warnings as core_warnings
from slayer.core.enums import DataType
from slayer.core.granularity import CustomGranularity
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import CUSTOMERS, LIST_DS, LISTS, MINTED, ORDERS, PRODUCTS, list_datasets
from tests._ossie_gate_fixtures import file_provider, gate_engine

QUARTER_HOUR = "quarter_hour"
TIERS = ["gold", "silver"]
#: "Mode A" / "Mode B", spaced, hyphenated, underscored or joined, in any case.
INTERNAL_TERM = re.compile(r"\bmode[\s_-]*[ab]\b", re.IGNORECASE)
STAGE_INDEX = re.compile(r"\bstages?\s*\[")
#: A native location: a part kind of the query object, then its name.
NATIVE_PLACE = re.compile(r"^(metric|dimension|time dimension|transform|filter|order item|stage)\b")
#: The keys of a query object a statement does not spell.
QUERY_OBJECT_KEYS = re.compile(r"\b(dimensions|time_dimensions|metrics|filters|population|distinct_dimension_values|"
                               r"source_queries|partition_by)\b|(?<!in )\border\b(?! by)")


def _datasets() -> list[SlayerDataset]:
    tier = DatasetField(name="tier", datatype=DataType.STRING, sampled=", ".join(TIERS), sampled_values=TIERS,
                        distinct_count=len(TIERS))
    return [d.model_copy(update={"fields": [tier if f.name == "tier" else f for f in d.fields]})
            if d.name == "customers" else d for d in list_datasets()]


@contextlib.asynccontextmanager
async def statement_engine(base: Path, *, granularity: bool) -> AsyncGenerator[SlayerQueryEngine]:
    """The list engine on DuckDB; with ``granularity`` its datasource defines ``quarter_hour``."""
    provider = file_provider("duckdb", base / "db", [PRODUCTS, CUSTOMERS, ORDERS])
    provider.run(LISTS)
    defined = [CustomGranularity(name=QUARTER_HOUR, base="minute", multiple=15).model_dump(mode="json")]
    async with gate_engine(provider, base / "engine", data_source=LIST_DS, datasets=_datasets(),
                           datasource_fields={"granularities": defined} if granularity else None) as engine:
        yield engine


def statement_fixture(name: str, *, granularity: bool) -> Any:
    """Module fixture ``name``: the statement engine."""

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name=name)
    async def built(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with statement_engine(tmp_path_factory.mktemp(name), granularity=granularity) as engine:
            yield engine

    return built


def located_kinds() -> list[type[core_warnings.SlayerWarning]]:
    """Every warning class of the response union that carries a place."""
    union = get_args(core_warnings.AnySlayerWarning)[0]
    return [cls for cls in get_args(union) if "location" in cls.model_fields]


def kind_of(cls: type[core_warnings.SlayerWarning]) -> str:
    return cls.model_fields["kind"].default


def restated(warning: Any, conversion: Any) -> Any:
    """``warning`` of a native query of ``conversion``, as its statement shows it."""
    return getattr(slayer.lang, "warning_in_sql")(warning, conversion)


def error_text(error: BaseException) -> str:
    """Everything of ``error`` its reader sees."""
    shown = [str(error), *(str(getattr(error, name, None) or "") for name in ("summary", "location", "suggestion"))]
    return "\n".join(text for text in shown if text)


def names_part(place: str, names: Sequence[str]) -> bool:
    """Whether ``place`` holds one of ``names``, statement parts as written, as a text of its own."""
    return any(re.search(rf"(?<!\w){re.escape(name)}(?!\w)", place) for name in names)


def place_problems(warning: Any, *, names: Sequence[str]) -> list[str]:
    """Why ``warning`` is not placed and worded in its statement's terms; ``names`` are the statement's parts."""
    place, sentence = str(warning.location), warning.human_message()
    found = []
    if not place.strip():
        found.append("no place")
    if "statement" not in place.lower() and not names_part(place, names):
        found.append(f"place {place!r} is neither the statement nor one of {list(names)}")
    if NATIVE_PLACE.match(place.strip()):
        found.append(f"place {place!r} is a native query's")
    for text in (place, sentence):
        if STAGE_INDEX.search(text):
            found.append(f"a stage by its index: {text!r}")
        if QUERY_OBJECT_KEYS.search(text):
            found.append(f"a query object's key: {text!r}")
        if any(minted in text for minted in MINTED):
            found.append(f"a minted name: {text!r}")
        if INTERNAL_TERM.search(text):
            found.append(f"an internal term: {text!r}")
    return found
