"""Schema migration registry for persisted SLayer entities.

Migrations run as pure dict→dict transforms BEFORE Pydantic validates the data,
so they can rename fields, restructure shapes, or fill in defaults that the
target schema requires. They are triggered automatically by a
``model_validator(mode="before")`` on each persisted class — every caller that
does ``Model.model_validate(dict)`` gets migrations transparently, regardless
of which storage backend produced the dict.

Per-entity versions evolve independently. ``CURRENT_VERSIONS[entity]`` is the
version that ``.save_*()`` will write today.
"""

import json
from collections.abc import Callable, Generator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, TypeGuard

from slayer.core.strict_flag import without_strict
from slayer.core.vocabulary import extension_dataset, is_extension_object

# Per-entity current version. Bump independently when an entity's schema changes.
CURRENT_VERSIONS: dict[str, int] = {
    "SlayerModel": 37,
    "SlayerQuery": 26,
    "DatasourceConfig": 6,
    "Memory": 20,
    "Embedding": 2,
}
#: The version SLayer 2.0.0 wrote per entity: a stored form below it no 2.x release wrote.
FIRST_2X_VERSIONS: dict[str, int] = {
    "SlayerModel": 30,
    "DatasourceConfig": 3,
    "Memory": 14,
    "Embedding": 2,
}

_document: ContextVar[str | None] = ContextVar("slayer_migrated_document", default=None)
_stored: ContextVar[bool] = ContextVar("slayer_stored_document", default=False)


@contextmanager
def migrating_document(label: str | None, *, stored: bool) -> Generator[None, None, None]:
    """Name the document whose nested documents migrate inside the block; ``stored`` when it carries a version."""
    token = _document.set(label or _document.get())
    stored_token = _stored.set(stored or _stored.get())
    try:
        yield
    finally:
        _stored.reset(stored_token)
        _document.reset(token)


def in_stored_document() -> bool:
    """Whether validation runs inside a stored (versioned) model's or memory's nested documents."""
    return _stored.get()


def document_label(data: dict) -> str | None:
    """``data``'s own name, else the enclosing stored document's."""
    name = data.get("name")
    return name if isinstance(name, str) and name else _document.get()

# Registry: (entity_name, source_version) -> converter producing source_version+1.
_REGISTRY: dict[tuple[str, int], Callable[[dict], dict]] = {}
# Registry keys whose converter runs only on stored (explicitly versioned) dicts.
_STORED_ONLY: set[tuple[str, int]] = set()


def register_migration(
    entity: str, source_version: int, stored_only: bool = False,
) -> Callable[[Callable[[dict], dict]], Callable[[dict], dict]]:
    """Register a converter from ``source_version`` to ``source_version+1``.

    A ``stored_only`` converter runs only on a dict that carries an explicit
    ``version`` (a stored document); a version-less fresh payload skips it.

    Used as a decorator::

        @register_migration("SlayerModel", 1)
        def _v1_to_v2(data: dict) -> dict:
            ...
            return data
    """

    def deco(fn: Callable[[dict], dict]) -> Callable[[dict], dict]:
        key = (entity, source_version)
        if key in _REGISTRY:
            raise ValueError(
                f"Duplicate migration for {entity} v{source_version}"
            )
        _REGISTRY[key] = fn
        if stored_only:
            _STORED_ONLY.add(key)
        return fn

    return deco


def stamp_stored(data: Any) -> Any:
    """Mark a stored dict without ``version`` as v1, so stored-only steps run on it."""
    if isinstance(data, dict) and "version" not in data:
        return {**data, "version": 1}
    return data


def migrate_nested(entity: str, data: Any) -> Any:
    """``migrate`` a nested document, keeping an absent ``version`` absent for the stored-only gate."""
    out = migrate(entity, data)
    if isinstance(data, dict) and "version" not in data:
        out.pop("version", None)
    return out


@register_migration("SlayerModel", 9)
def _dataset_v9_to_v10(data: dict) -> dict:
    """v10: per-doc no-op; the cross-document exact-inverse join dedup runs in
    the storage load path (``_migrate_and_refine_on_load``)."""
    return data


@register_migration("SlayerModel", 10)
def _dataset_v10_to_v11(data: dict) -> dict:
    """v11: per-doc no-op; join-key canonicalisation needs the peer, so it runs
    in the storage load path (``_migrate_and_refine_on_load``)."""
    return data


@register_migration(entity="SlayerModel", source_version=24, stored_only=True)
def _dataset_v24_to_v25(data: dict) -> dict:
    """v25: per-doc no-op; join targets are respelled against their peers in the storage load path."""
    return data


@register_migration(entity="DatasourceConfig", source_version=2)
def _datasource_v2_to_v3(data: dict) -> dict:
    """v3: per-doc no-op; the library-name granularity rename rewrites dependants, so it runs in the
    storage load path on every load."""
    return data


@register_migration(entity="DatasourceConfig", source_version=3)
def _datasource_v3_to_v4(data: dict) -> dict:
    """v4: per-doc no-op; a renamed granularity records ``renamed_from``, set in the storage load path."""
    return data


@register_migration(entity="DatasourceConfig", source_version=4)
def _datasource_v4_to_v5(data: dict) -> dict:
    """v5: per-doc no-op; the documents' field labels are copied into ``display_name`` in the storage load path,
    gated on the stored version (``slayer.storage.label_copy``)."""
    return data


@register_migration(entity="DatasourceConfig", source_version=5)
def _datasource_v5_to_v6(data: dict) -> dict:
    """v6: per-doc no-op; a document's ``ARRAY_AGG(DISTINCT x)`` keeps ``collect(x)``'s meaning through a ``SLAYER``
    override set in the storage load path, gated on the stored version (``slayer.storage.array_agg_documents``)."""
    return data


def _blank(v: Any) -> bool:
    return isinstance(v, str) and not v.strip()


@register_migration(entity="SlayerModel", source_version=11)
def _dataset_v11_to_v12(data: dict) -> dict:
    """v12: drop blank formulas / param defaults ("absent") and params named `value` (now reserved)."""
    aggs = data.get("aggregations")
    if isinstance(aggs, list):
        data["aggregations"] = [_drop_blank_agg_fields(a) if isinstance(a, dict) else a for a in aggs]
    return data


@register_migration(entity="SlayerModel", source_version=14)
def _dataset_v14_to_v15(data: dict) -> dict:
    """v15: drop the cached ``backing_query_sql`` (a ``dry_run`` query renders it); ``access_tags`` defaults to public."""
    data.pop("backing_query_sql", None)
    return data


def _dead_param(p: Any) -> bool:
    # Blank default = none; a `value` param could only clobber the aggregated column.
    return isinstance(p, dict) and (_blank(p.get("sql")) or p.get("name") == "value")


def _drop_blank_agg_fields(agg: dict) -> dict:
    out = {k: v for k, v in agg.items() if not (k == "formula" and _blank(v))}
    if isinstance(out.get("params"), list):
        out["params"] = [p for p in out["params"] if not _dead_param(p)]
    return out


@register_migration(entity="SlayerQuery", source_version=3, stored_only=True)
def _query_v3_to_v4(data: dict) -> dict:
    """v4: retire ``strict`` — ``strict: true`` → ``to_many_handling: "error"``;
    ``false``/absent leaves the mode omitted (the default). Fresh ``strict`` converts with a deprecation instead."""
    return without_strict(data) if "strict" in data else data


def is_legacy_root_extension(source: Any) -> TypeGuard[dict[str, Any]]:
    """Whether a raw population (``source_model`` before 2.0) is the legacy extension object (its target spelled
    ``source_name``, or already ``dataset``)."""
    return is_extension_object(source)


def hoist_root_extension(data: dict, *, key: str = "source_model") -> dict:
    """A query whose ``key`` (its population) is an extension object, as ``key: <base>`` plus that extension."""
    source = data.get(key)
    if not isinstance(source, dict) or not is_legacy_root_extension(source):
        return data
    return with_root_extension(data, extension=source, base=extension_dataset(source), key=key)


def with_root_extension(data: dict, *, extension: Any, base: Any, key: str = "source_model") -> dict:
    """``data`` sourced from ``base`` (under ``key``) with ``extension`` first in its extensions; a non-list
    ``extensions`` is left to validation."""
    extensions = data.get("extensions")
    if extensions is not None and not isinstance(extensions, list):
        return data
    return {**data, key: base, "extensions": [extension, *(extensions or [])]}


register_migration(entity="SlayerQuery", source_version=12, stored_only=True)(hoist_root_extension)


@register_migration(entity="SlayerQuery", source_version=17, stored_only=True)
def _query_v17_to_v18(data: dict) -> dict:
    """v18: ``population_inferred`` (default ``false``), stamp only."""
    return data


@register_migration(entity="SlayerQuery", source_version=22, stored_only=True)
def _query_v22_to_v23(data: dict) -> dict:
    """v23: the row filters are ``filters``."""
    if "filter" in data and "filters" not in data:
        data["filters"] = data.pop("filter")
    return data


_OSI_OLD, _OSI_NEW = "osi_custom_extensions", "osi_nonportable_extensions"
_OSI_SEMANTIC = "osi_semantic_model"


def _decoded_extension(entry: Any) -> Any:
    """``entry`` with string ``data`` that decodes to a JSON object decoded; anything else unchanged."""
    if not isinstance(entry, dict) or not isinstance(entry.get("data"), str):
        return entry
    try:
        decoded = json.loads(entry["data"])
    except (ValueError, RecursionError):
        return entry
    return {**entry, "data": decoded} if isinstance(decoded, dict) else entry


def _moved_extensions(meta: dict, *, old: str, new: str) -> dict:
    entries, current = meta.get(old), meta.get(new)
    if not isinstance(entries, list) or not isinstance(current, (list, type(None))):
        return meta
    out = {k: v for k, v in meta.items() if k != old}
    out[new] = [*(current or []), *(_decoded_extension(e) for e in entries)]
    return out


def _owner_extensions(owner: Any) -> Any:
    if not isinstance(owner, dict) or not isinstance(owner.get("meta"), dict):
        return owner
    meta = _moved_extensions(owner["meta"], old=_OSI_OLD, new=_OSI_NEW)
    if isinstance(meta.get(_OSI_SEMANTIC), dict):
        meta = {**meta, _OSI_SEMANTIC: _moved_extensions(meta[_OSI_SEMANTIC], old="custom_extensions",
                                                         new="nonportable_extensions")}
    return {**owner, "meta": meta}


@register_migration(entity="SlayerModel", source_version=22, stored_only=True)
def _dataset_v22_to_v23(data: dict) -> dict:
    """v23: stored Ossie foreign extensions move to ``nonportable_extensions`` with object data."""
    data = _owner_extensions(data)
    for key in ("columns", "measures", "joins"):
        if isinstance(data.get(key), list):
            data[key] = [_owner_extensions(x) for x in data[key]]
    return data


def is_pre_2_0(entity: str, data: Any) -> bool:
    """Whether stored ``data`` of ``entity`` is in a form no SLayer 2.x release wrote."""
    if not isinstance(data, dict):
        return False
    try:
        version = int(data.get("version", 1))
    except (TypeError, ValueError):
        return False
    return version < FIRST_2X_VERSIONS[entity]


def migrate(entity: str, data: Any) -> Any:
    """Walk migrations from ``data['version']`` up to ``CURRENT_VERSIONS[entity]``.

    Non-dict inputs (e.g. an already-built model instance passed to
    ``model_validate``) pass through untouched. Dicts whose ``version`` is
    higher than ``CURRENT_VERSIONS[entity]`` also pass through — Pydantic's
    default ``extra="ignore"`` lets older code load forward-versioned files
    on a best-effort basis.
    """
    if not isinstance(data, dict):
        return data
    if entity not in CURRENT_VERSIONS:
        raise KeyError(f"Unknown entity '{entity}' in migrate()")
    data = dict(data)  # never mutate caller's payload
    target = CURRENT_VERSIONS[entity]
    stored = "version" in data
    current = int(data.get("version", 1))
    while current < target:
        fn = _REGISTRY.get((entity, current))
        if fn is None:
            raise RuntimeError(
                f"No migration registered for {entity} v{current} → v{current + 1}"
            )
        if stored or (entity, current) not in _STORED_ONLY:
            data = fn(dict(data))
        current += 1
        data["version"] = current
    data.setdefault("version", target)
    return data


# Register concrete migrations. The import is deferred to the bottom of this
# module to avoid a circular import (the v2 module imports BUILTIN_AGGREGATIONS
# from slayer.core.enums and must register against the register_migration
# decorator defined above).
from slayer.storage import v2_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v2_memory_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v2_datasource_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v3_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v4_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v5_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v6_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v7_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v8_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import v9_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import rank_direction_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import stored_repair_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import sql_string_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import time_dimension_text_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import distinct_column_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import colon_spelling_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import ossie_alignment_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import many_handling_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import extension_columns_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import date_only_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import ossie_vocabulary_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import field_expression_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import qualified_references_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import trusted_relationships_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import agg_field_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import instant_field_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import ossie_functions_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import ossie_catch_up_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import derived_names_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import array_agg_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import quoted_names_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
from slayer.storage import noop_alias_migration  # noqa: E402, F401  # ALLOW(import-not-top): circular — migration modules import register_migration from here
