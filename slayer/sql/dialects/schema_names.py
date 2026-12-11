"""Schema names by SLayer's identifier rule: the one reader and writer of schema spellings, for every consumer
(a live connection's scope and drift, and a dialect's connection setup alike)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Optional

from pydantic import BaseModel
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp

from slayer.core.deprecation import warn_deprecated
from slayer.sql.dialects.reflection import LiveName, SchemaLocation
from slayer.sql.schema_spelling import SpelledPart, read_schema_spelling

if TYPE_CHECKING:
    from slayer.sql.dialects.base import SqlDialect

_PLAIN_PART_RE = re.compile(r"[^\W\d]\w*")


def denoted_identifier(ident: exp.Identifier, *, dialect: Optional[SqlDialect]) -> str:
    """The exact name SLayer reads ``ident`` as: quoted or holding an upper-case letter as written, else folded."""
    if ident.quoted or any(c.isupper() for c in ident.name) or dialect is None:
        return ident.name
    return dialect.unquoted_identifier(ident.name)


def denoted_live(name: str, *, dialect: Optional[SqlDialect]) -> str:
    """The exact name a live name in SQLAlchemy's spelling denotes: a ``quoted_name`` or a name needing quotes as
    written (SQLAlchemy folds only a plain one), else folded."""
    exact = getattr(name, "quote", None) is True or not _PLAIN_PART_RE.fullmatch(str(name))
    return denoted_identifier(exp.Identifier(this=str(name), quoted=exact), dialect=dialect)


def same_live_name(found: str, wanted: str, *, dialect: SqlDialect) -> bool:
    """Whether two live names name one object: exactly by their denoted names where either is a ``quoted_name``,
    else case-insensitively (a database that never flags a name folds or compares without case)."""
    if getattr(found, "quote", None) is True or getattr(wanted, "quote", None) is True:
        return denoted_live(found, dialect=dialect) == denoted_live(wanted, dialect=dialect)
    return found.casefold() == wanted.casefold()


def listing_has(listed: Sequence[SchemaLocation], location: SchemaLocation, *, dialect: SqlDialect) -> bool:
    """Whether ``location`` is among ``listed`` (no catalog: in any)."""
    catalog = location.catalog
    return any(
        same_live_name(found.name, location.name, dialect=dialect)
        and (not catalog or same_live_name(found.catalog or "", catalog, dialect=dialect))
        for found in listed
    )


def needs_quotes(part: str, *, dialect: SqlDialect) -> bool:
    """Whether a live name part needs quotes to read back as itself (reserved words: the generator quotes them)."""
    if not _PLAIN_PART_RE.fullmatch(part):
        return True
    # SQLAlchemy's ``quoted_name``: a name SLayer would otherwise read with the database's folding.
    return getattr(part, "quote", None) is True and denoted_identifier(exp.to_identifier(part), dialect=dialect) != part


def spelled_live_name(part: SpelledPart, *, dialect: SqlDialect) -> str:
    """A spelled part in SQLAlchemy's spelling: a quoted one is a ``quoted_name`` where folding would change it."""
    if not part.quoted or denoted_identifier(exp.Identifier(this=part.text, quoted=False), dialect=dialect) == part.text:
        return part.text
    return quoted_name(part.text, True)


def schema_spelling(parts: Sequence[str], *, dialect: SqlDialect) -> str:
    """The spelling ``read_schema_spelling`` reads back as the live names ``parts`` (``[catalog.]schema``)."""
    return ".".join('"' + str(p).replace('"', '""') + '"' if needs_quotes(p, dialect=dialect) else str(p) for p in parts)


def location_of_legacy_token(token: str, *, dialect: SqlDialect) -> SchemaLocation:
    """A deprecated schema token's location: ``catalog.schema`` where the dialect's tokens are, else one name."""
    if dialect.catalog_qualified_schema_tokens and "." in token:
        catalog, _, name = token.partition(".")
        return SchemaLocation(name=name, catalog=catalog or None)
    return SchemaLocation(name=token)


class SpelledSchema(BaseModel, frozen=True):
    """A schema spelling resolved against a connection: where it points and the catalog it typed."""

    location: SchemaLocation
    typed_catalog: Optional[LiveName] = None


def _is_current(catalog: Optional[str], *, dialect: SqlDialect, current_catalog: Optional[str]) -> bool:
    return catalog is None or denoted_live(catalog, dialect=dialect) == current_catalog


def _legacy_reading(text: str, *, dialect: SqlDialect, current_catalog: Optional[str]) -> SpelledSchema:
    legacy = location_of_legacy_token(text.strip(), dialect=dialect)
    own = _is_current(legacy.catalog, dialect=dialect, current_catalog=current_catalog)
    read_as = schema_spelling([legacy.name] if own else [str(legacy.catalog), legacy.name], dialect=dialect)
    warn_deprecated(
        f"Schema {text!r} is read as {read_as}: quote a schema name holding a dot "
        f"({schema_spelling([legacy.name], dialect=dialect)}); the unquoted form is deprecated and removed in 3.0.",
        removal="3.0", stacklevel=3,
    )
    return SpelledSchema(location=legacy, typed_catalog=legacy.catalog)


def read_schema_location(text: str, *, dialect: SqlDialect, current_catalog: Optional[str]) -> SpelledSchema:
    """A typed or persisted schema spelling by SLayer's identifier rule, ``current_catalog`` the connection's (a
    denoted name, ``None`` when unknown); an unquoted dotted spelling that does not read as a reachable
    ``[catalog.]schema`` keeps its old reading, with a ``FutureWarning``."""
    if not text.strip():
        raise ValueError("an empty schema name")
    parts = read_schema_spelling(text)
    if parts is not None and (len(parts) == 1 or (len(parts) == 2 and any(p.quoted for p in parts))):
        *catalog, name = [spelled_live_name(p, dialect=dialect) for p in parts]
        typed = catalog[0] if catalog else None
        return SpelledSchema(location=SchemaLocation(name=name, catalog=typed), typed_catalog=typed)
    if parts is not None and len(parts) == 2 and (
        dialect.catalog_qualified_schema_tokens
        or (current_catalog is not None and _is_current(parts[0].text, dialect=dialect, current_catalog=current_catalog))
    ):
        return SpelledSchema(location=SchemaLocation(name=parts[1].text, catalog=parts[0].text),
                             typed_catalog=parts[0].text)
    return _legacy_reading(text, dialect=dialect, current_catalog=current_catalog)


def persisted_schema_location(
    spelling: Optional[str], *, dialect: SqlDialect, catalog: Optional[str],
) -> Optional[SchemaLocation]:
    """A persisted ``schema_name`` read without a connection, ``catalog`` the configured one standing in for the
    connection's current catalog; ``None`` without one."""
    if not spelling:
        return None
    current = denoted_live(catalog, dialect=dialect) if catalog else None
    return read_schema_location(spelling, dialect=dialect, current_catalog=current).location


def persisted_schema_part(spelling: Optional[str], *, dialect: SqlDialect, catalog: Optional[str]) -> Optional[str]:
    """The schema name a connection URL's schema part takes for a persisted ``schema_name``; ``None`` without one."""
    location = persisted_schema_location(spelling, dialect=dialect, catalog=catalog)
    return None if location is None else str(location.name)
