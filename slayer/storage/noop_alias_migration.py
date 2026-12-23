"""SlayerModel v36 / SlayerQuery v25 / Memory v19: a stored dimension alias equal to its reference's parts joined by
``_`` named nothing, and is dropped, silently; under a joined population it named its column, and is kept.
Stored-only."""

from typing import Any

from slayer.core.vocabulary import is_joined_relation_data, is_noop_alias
from slayer.storage.migrations import register_migration, stamp_stored
from slayer.storage.rank_direction_migration import stamp_memory_query


def _dimension(item: Any) -> Any:
    if not isinstance(item, dict) or not is_noop_alias(item):
        return item
    rest = {k: v for k, v in item.items() if k != "alias"}
    return rest["field"] if rest.keys() == {"field"} else rest


def upgrade_query(data: dict) -> dict:
    """Drop each such dimension alias outside a joined population; mark an inline dataset as stored."""
    if is_joined_relation_data(data.get("population")):
        return data
    if isinstance(data.get("dimensions"), list):
        data["dimensions"] = [_dimension(d) for d in data["dimensions"]]
    if isinstance(data.get("population"), dict):
        data["population"] = stamp_stored(data["population"])
    return data


def upgrade_dataset(data: dict) -> dict:
    """Mark nested stored queries as stored."""
    if isinstance(data.get("source_queries"), list):
        data["source_queries"] = [stamp_stored(q) for q in data["source_queries"]]
    return data


register_migration(entity="SlayerModel", source_version=36, stored_only=True)(upgrade_dataset)
register_migration(entity="SlayerQuery", source_version=25, stored_only=True)(upgrade_query)
register_migration(entity="Memory", source_version=19, stored_only=True)(stamp_memory_query)
