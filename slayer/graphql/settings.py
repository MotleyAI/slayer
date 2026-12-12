"""GraphQL limits, read once at startup from ``SLAYER_GRAPHQL_*`` environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict

_PREFIX = "SLAYER_GRAPHQL_"
_LIMITS = ("max_request_bytes", "max_document_bytes", "max_fields", "max_root_fields", "max_aliases", "max_depth",
           "default_limit", "max_limit", "max_rows", "max_concurrent_fields", "rebuild_backoff_seconds",
           "max_list_values", "max_where_conditions", "introspection_cache_bytes")
# The range of GraphQL's ``Int``, which ``limit`` uses.
_MAX_SETTING = 2_147_483_647
_SWITCH = {"on": True, "true": True, "1": True, "off": False, "false": False, "0": False}


def _variable(name: str) -> str:
    return _PREFIX + name.upper()


def _limit(name: str, *, raw: str) -> int:
    """The limit ``raw`` sets for the setting ``name``; ``ValueError`` names the variable when it is out of range."""
    error = ValueError(f"{_variable(name)} must be a positive integer no larger than {_MAX_SETTING}, not {raw!r}.")
    try:
        number = int(raw.strip())
    except ValueError:
        raise error from None
    if not 1 <= number <= _MAX_SETTING:
        raise error
    return number


class GraphQLSettings(BaseModel):
    """Validation limits, the row budget, root fields at a time, the rebuild back-off, the ``where`` caps, the
    introspection answer cache's bytes and the introspection switch."""

    model_config = ConfigDict(frozen=True)

    max_request_bytes: int = 1024 * 1024
    max_document_bytes: int = 64 * 1024
    max_fields: int = 1000
    max_root_fields: int = 10
    max_aliases: int = 50
    max_depth: int = 5
    default_limit: int = 10_000
    max_limit: int = 100_000
    max_rows: int = 100_000
    max_concurrent_fields: int = 4
    rebuild_backoff_seconds: int = 10
    max_list_values: int = 1000
    max_where_conditions: int = 100
    introspection_cache_bytes: int = 64 * 1024 * 1024
    introspection: bool = True

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> GraphQLSettings:
        """The settings the environment sets; a value that does not parse, or settings that contradict each other,
        raise ``ValueError`` naming the variable."""
        environ = os.environ if environ is None else environ
        values: dict[str, int | bool] = {}
        for name in _LIMITS:
            raw = environ.get(_variable(name))
            if raw is not None and raw.strip():
                values[name] = _limit(name, raw=raw)
        raw = environ.get(_variable("introspection"))
        if raw is not None and raw.strip():
            if raw.strip().lower() not in _SWITCH:
                raise ValueError(f"{_variable('introspection')} must be on or off, not {raw!r}.")
            values["introspection"] = _SWITCH[raw.strip().lower()]
        if "default_limit" not in values and "max_limit" in values:
            values["default_limit"] = min(cls.model_fields["default_limit"].default, values["max_limit"])
        settings = cls.model_validate(values)
        if settings.default_limit > settings.max_limit:
            raise ValueError(f"{_variable('default_limit')} ({settings.default_limit}) exceeds "
                             f"{_variable('max_limit')} ({settings.max_limit}).")
        if settings.max_document_bytes > settings.max_request_bytes:
            raise ValueError(f"{_variable('max_document_bytes')} ({settings.max_document_bytes}) exceeds "
                             f"{_variable('max_request_bytes')} ({settings.max_request_bytes}).")
        return settings
