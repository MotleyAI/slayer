"""SlayerModel v36 / SlayerQuery v25 / Memory v19: a reference to a key SLayer emitted for a non-regular name before
quoted names reads it by its current name, and a memory's entity ids spell such names quoted. Stored-only."""

from typing import Any

from slayer.core.names import entity_reference
from slayer.storage import derived_names_migration
from slayer.storage.migrations import register_migration
from slayer.storage.rank_direction_migration import stamp_memory_query

_MEMORY_PREFIX = "memory:"


def _respelled(entity: Any) -> Any:
    """A stored entity id, its names joined unquoted by ``.``, spelled by the reference rule."""
    if not isinstance(entity, str) or entity.startswith(_MEMORY_PREFIX):
        return entity
    return entity_reference(*entity.split("."))


def upgrade_memory(data: dict) -> dict:
    """Respell the entity ids; mark the bundled query as stored."""
    if isinstance(data.get("entities"), list):
        data["entities"] = [_respelled(e) for e in data["entities"]]
    return stamp_memory_query(data)


register_migration(entity="SlayerModel", source_version=35, stored_only=True)(derived_names_migration.dataset_step(query_version=25))
register_migration(entity="SlayerQuery", source_version=24, stored_only=True)(derived_names_migration.query_step(version=25))
register_migration(entity="Memory", source_version=18, stored_only=True)(upgrade_memory)
