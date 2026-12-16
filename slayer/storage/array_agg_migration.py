"""SlayerModel v35 / SlayerQuery v24 / Memory v18: a stored ``ARRAY_AGG(DISTINCT x)`` keeps the meaning it had
before ``ARRAY_AGG`` took SQL's, as ``collect(x)``. Stored-only; custom aggregation expressions are SQL the database
runs as written, never rewritten."""

from typing import Any

from slayer.storage.document_keys import keys_for
from slayer.storage.migrations import register_migration, stamp_stored
from slayer.storage.mode_b_texts import distinct_array_aggs_as_collect
from slayer.storage.rank_direction_migration import rewrite_query_texts, stamp_memory_query
from slayer.sql.ossie_dialects import ANSI_SQL, OSSIE_SQL

_DATASET_VERSION, _QUERY_VERSION = 34, 23
#: Expression entries SLayer reads as Mode B.
_MODE_B_DIALECTS = frozenset({ANSI_SQL, OSSIE_SQL})


def upgraded_expression(expression: Any) -> Any:
    """A stored field or metric expression (text, or ``sql`` and dialect entries) with each Mode-B text rewritten."""
    if isinstance(expression, str):
        return distinct_array_aggs_as_collect(expression)
    if not isinstance(expression, dict):
        return expression
    out = dict(expression)
    if isinstance(out.get("sql"), str):
        out["sql"] = distinct_array_aggs_as_collect(out["sql"])
    entries = out.get("nonportable_dialects")
    if isinstance(entries, list):
        out["nonportable_dialects"] = [
            {**e, "expression": distinct_array_aggs_as_collect(e["expression"])}
            if isinstance(e, dict) and str(e.get("dialect", "")).upper() in _MODE_B_DIALECTS
            and isinstance(e.get("expression"), str) else e
            for e in entries]
    return out if out != expression else expression


def _member(member: Any, *, key: str) -> Any:
    if not isinstance(member, dict) or key not in member:
        return member
    expression = upgraded_expression(member[key])
    return member if expression is member[key] else {**member, key: expression}


def upgrade_dataset(data: dict) -> dict:
    """Rewrite every field, metric and filter text; mark nested stored queries as stored."""
    keys = keys_for(entity="SlayerModel", version=_DATASET_VERSION)
    for kind in (keys.fields, keys.metrics):
        if isinstance(data.get(kind), list):
            data[kind] = [_member(m, key=keys.expression) for m in data[kind]]
    if isinstance(data.get("filters"), list):
        data["filters"] = [distinct_array_aggs_as_collect(f) if isinstance(f, str) else f for f in data["filters"]]
    if isinstance(data.get("source_queries"), list):
        data["source_queries"] = [stamp_stored(q) for q in data["source_queries"]]
    return data


def upgrade_query(data: dict) -> dict:
    """Rewrite every Mode-B field; mark an inline dataset as stored."""
    return rewrite_query_texts(data, distinct_array_aggs_as_collect,
                               keys_for(entity="SlayerQuery", version=_QUERY_VERSION))


register_migration(entity="SlayerModel", source_version=_DATASET_VERSION, stored_only=True)(upgrade_dataset)
register_migration(entity="SlayerQuery", source_version=_QUERY_VERSION, stored_only=True)(upgrade_query)
register_migration(entity="Memory", source_version=17, stored_only=True)(stamp_memory_query)
