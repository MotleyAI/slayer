"""SlayerModel v33 / SlayerQuery v21 / Memory v16: a reference to an unnamed entry by the name derived before the one
namer (queries/measure-naming) reads it by its current name, silently. Stored-only."""

import logging
import warnings
from typing import TYPE_CHECKING, Any, Dict, Optional

from slayer.storage.document_keys import SINGULAR_FILTER_KEYS
from slayer.storage.migrations import CURRENT_VERSIONS, document_label, migrating_document, register_migration
from slayer.storage.rank_direction_migration import rewrite_query_texts_at, stamp_memory_query

if TYPE_CHECKING:  # pragma: no cover — typing only
    from slayer.core.query import SlayerQuery
    from slayer.engine.legacy_references import StageRenames

logger = logging.getLogger(__name__)


def _ignored(_old: str, _new: str) -> None:
    return None


def _as_query(data: dict) -> Optional["SlayerQuery"]:
    """``data`` read as a current query, without migrating or warning; ``None`` when it does not validate."""
    from slayer.core.query import SlayerQuery  # ALLOW(import-not-top): circular — slayer.core.query imports the migration registry, which registers this module

    try:
        with warnings.catch_warnings(), migrating_document(document_label(data), stored=True):
            warnings.simplefilter("ignore")
            return SlayerQuery.model_validate({**data, "version": CURRENT_VERSIONS["SlayerQuery"]})
    except Exception:  # noqa: BLE001 — a stored query that does not validate is reported where it loads
        logger.warning("stored document %r: a query does not validate; its derived names are left unchanged",
                       document_label(data))
        return None


def _renamed(data: dict, *, stages: Dict[str, "StageRenames"]) -> Optional["StageRenames"]:
    """``data`` with its old-name references renamed in place; its renames for later stages afterwards: old names as
    stored, current names as rewritten (``None``: unreadable)."""
    from slayer.engine.legacy_references import own_renames, renamed_query, renamed_text, stage_renames  # ALLOW(import-not-top): circular — the old-name derivation imports slayer.core.query, which imports the migration registry

    query = _as_query(data)
    if query is None:
        return None
    own = own_renames(query, stages=stages)
    if not own.renames and not stages:
        return own
    rewrite_query_texts_at(
        data, lambda text, _field, /, *, filter: renamed_text(text, own=own, stages=stages, note=_ignored),
        SINGULAR_FILTER_KEYS)
    return stage_renames(query, current=renamed_query(query, stages=stages, note=_ignored, own=own))


def upgrade_query(data: dict) -> dict:  # NOSONAR(S3516) — a migration returns its document, renamed in place
    _renamed(data, stages={})
    return data


def upgrade_dataset(data: dict) -> dict:  # NOSONAR(S3516) — a migration returns its document, renamed in place
    queries: Any = data.get("source_queries")
    if not isinstance(queries, list):
        return data
    stages: Dict[str, "StageRenames"] = {}
    for query in queries:
        if isinstance(query, dict) and "population" in query:
            renames = _renamed(query, stages=dict(stages))
            name = query.get("name")
            if renames is not None and isinstance(name, str) and name:
                stages[name] = renames
    return data


register_migration(entity="SlayerModel", source_version=32, stored_only=True)(upgrade_dataset)
register_migration(entity="SlayerQuery", source_version=20, stored_only=True)(upgrade_query)
register_migration(entity="Memory", source_version=15, stored_only=True)(stamp_memory_query)
