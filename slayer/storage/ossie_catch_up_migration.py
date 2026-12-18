"""SlayerModel v34 / SlayerQuery v22 / Memory v17: an expression's ``dialects`` key is spelled ``nonportable_dialects``
and an aggregation named ``metric`` (reserved for metric definition) ``metric_aggregation`` with
every call to it. Stored-only."""

from functools import partial
from typing import Any

from slayer.core.vocabulary import EXPRESSION_KEYS
from slayer.storage.document_keys import SINGULAR_FILTER_KEYS
from slayer.storage.migrations import document_label, register_migration, stamp_stored
from slayer.storage.mode_b_texts import renamed_calls
from slayer.storage.ossie_alignment_migration import renamed_reserved
from slayer.storage.rank_direction_migration import rewrite_query_texts, stamp_memory_query

_RESERVED = "metric"
_RENAMED = "metric_aggregation"


def _renamed_calls(text: Any, *, rename: bool) -> Any:
    return renamed_calls(text, old=_RESERVED, new=_RENAMED) if rename and isinstance(text, str) else text


def _member(member: Any, *, rename: bool) -> Any:
    """A stored field or metric with its expression's dialect key respelled and its Mode-B text's calls renamed."""
    if not isinstance(member, dict):
        return member
    expression = member.get("expression")
    if isinstance(expression, dict):
        expression = {EXPRESSION_KEYS.get(k, k) if EXPRESSION_KEYS.get(k, k) not in expression else k: v
                      for k, v in expression.items()}
        expression = {**expression, "sql": _renamed_calls(expression["sql"], rename=rename)} \
            if "sql" in expression else expression
    else:
        expression = _renamed_calls(expression, rename=rename)
    return member if expression == member.get("expression") else {**member, "expression": expression}


def upgrade_dataset(data: dict) -> dict:
    """Respell expression keys and rename a stored ``metric`` aggregation with its calls; mark nested stored queries as
    stored."""
    rename = True
    if isinstance(data.get("aggregations"), list):
        data["aggregations"], rename = renamed_reserved(data["aggregations"], dataset=document_label(data),
                                                        reserved=_RESERVED, renamed=_RENAMED)
    for key in (SINGULAR_FILTER_KEYS.fields, SINGULAR_FILTER_KEYS.metrics):
        if isinstance(data.get(key), list):
            data[key] = [_member(m, rename=rename) for m in data[key]]
    if isinstance(data.get("source_queries"), list):
        data["source_queries"] = [stamp_stored(q) for q in data["source_queries"]]
    return data


def upgrade_query(data: dict) -> dict:
    """Rename every ``metric(…)`` call; mark an inline dataset as stored."""
    return rewrite_query_texts(data, partial(_renamed_calls, rename=True), SINGULAR_FILTER_KEYS)


register_migration(entity="SlayerModel", source_version=33, stored_only=True)(upgrade_dataset)
register_migration(entity="SlayerQuery", source_version=21, stored_only=True)(upgrade_query)
register_migration(entity="Memory", source_version=16, stored_only=True)(stamp_memory_query)
