"""Connection-field rules the dialects share: the field names, typed refusals, and URL option readers."""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING

from sqlalchemy.engine.url import URL

from slayer.core.env_references import holds_reference
from slayer.core.errors import DatasourceFieldError

if TYPE_CHECKING:
    from slayer.core.models import DatasourceConfig

#: Connection fields introduced with the Tier-2 types; set on a type that reads none of them, each only warns.
TIER2_CONNECTION_FIELDS: tuple[str, ...] = (
    "catalog", "http_path", "client_id", "client_secret", "service_name", "sid", "tls", "ca_certificate", "region",
    "s3_staging_dir", "workgroup", "transport", "auth_mechanism", "connect_timeout",
)

#: Every field a type may read to connect; the rest of a datasource (its name, description, granularities…) is not one.
CONNECTION_FIELDS: frozenset[str] = frozenset({
    "host", "port", "database", "username", "password", "schema_name", "connection_name", "warehouse", "role",
    "credentials_json", "oauth_credentials_json", *TIER2_CONNECTION_FIELDS,
})

#: Everything of a datasource an offline compile never reads: how to connect, and the identity it is stored under.
OFFLINE_UNREAD_FIELDS: frozenset[str] = CONNECTION_FIELDS | {
    "connection_string", "postgres_schema", "transaction_pooler", "name", "type",
}

#: Seconds a connection may take to establish, unless ``connect_timeout`` says otherwise.
DEFAULT_CONNECT_TIMEOUT = 30.0

#: The ``database`` of a file database held in memory.
MEMORY_DATABASE = ":memory:"

#: Connection fields a ``connection_string`` does not replace, so one the type does not read is refused with it too.
CHECKED_WITH_URL: frozenset[str] = frozenset({"ca_certificate"})

#: Fields naming how a connection verifies its server, as a refused URL names them.
TLS_FIELDS = ("tls", "ca_certificate")

_FALSE = frozenset({"false", "0", "no", "off", "none"})
_TRUE = frozenset({"true", "1", "yes", "on"})


def is_set(datasource: DatasourceConfig, field: str) -> bool:
    return getattr(datasource, field) not in (None, "")


def referenced(*, datasource: DatasourceConfig, field: str) -> bool:
    """Whether ``field`` holds a ``${NAME}`` reference: set, with its form checked only once resolved, to connect."""
    return holds_reference(getattr(datasource, field))


def refusal(datasource: DatasourceConfig, *fields: str, reason: str) -> DatasourceFieldError:
    return DatasourceFieldError(datasource_name=datasource.name, ds_type=datasource.type, fields=fields, reason=reason)


def require(datasource: DatasourceConfig, *fields: str) -> None:
    """Refuse ``datasource`` when any of ``fields`` is unset."""
    missing = [f for f in fields if not is_set(datasource, f)]
    if missing:
        raise refusal(datasource, *missing, reason=f"type {datasource.type!r} needs {', '.join(missing)}")


def require_one(datasource: DatasourceConfig, *fields: str, exactly: bool) -> None:
    """Refuse ``datasource`` unless it sets one of ``fields`` (``exactly``: no more than one)."""
    count = sum(is_set(datasource, f) for f in fields)
    if count == 0 or (exactly and count > 1):
        quantity = "exactly one" if exactly else "at least one"
        raise refusal(datasource, *fields, reason=f"type {datasource.type!r} needs {quantity} of {', '.join(fields)}")


def require_choice(datasource: DatasourceConfig, field: str, *, choices: Iterable[str]) -> None:
    """Refuse a set ``field`` whose value is not one of ``choices``."""
    allowed = tuple(choices)
    value = getattr(datasource, field)
    if value is not None and value not in allowed and not referenced(datasource=datasource, field=field):
        raise refusal(datasource, field, reason=f"{field} must be one of {', '.join(allowed)}")


def file_database_url(datasource: DatasourceConfig) -> str:
    """A file database's URL; no ``database`` named is the in-memory one."""
    return f"{datasource.type}:///{datasource.database or MEMORY_DATABASE}"


def unread_field_warning(datasource: DatasourceConfig, field: str) -> str:
    return f"Datasource {datasource.name!r} (type {datasource.type!r}) does not read {field!r}; it has no effect."


def url_flag(url: URL, name: str) -> bool | None:
    """A URL query option read as a switch; ``None`` when absent or not a switch value."""
    raw = url.query.get(name)
    value = (raw[-1] if isinstance(raw, tuple) else raw or "").strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    return None


def url_option(url: URL, name: str) -> str | None:
    raw = url.query.get(name)
    return raw[-1] if isinstance(raw, tuple) else raw


def unverified_tls(datasource: DatasourceConfig, *, reason: str) -> DatasourceFieldError:
    return refusal(datasource, *TLS_FIELDS, reason=f"its connection_string {reason}; TLS must verify the server")
