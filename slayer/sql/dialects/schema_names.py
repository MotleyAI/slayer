"""Schema names by SLayer's identifier rule: the one reader and writer of schema spellings, for every consumer
(a live connection's scope and drift, and a dialect's connection setup alike)."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Optional

from pydantic import BaseModel
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp

from slayer.core.deprecation import warn_deprecated
from slayer.sql.dialects.reflection import LiveName, NameEquality, SchemaLocation
from slayer.sql.schema_spelling import SpelledPart, read_schema_spelling

if TYPE_CHECKING:
    from slayer.sql.dialects.base import SqlDialect


def denoted_identifier(ident: exp.Identifier, *, dialect: Optional[SqlDialect]) -> str:
    """The exact name SLayer reads ``ident`` as: quoted or holding an upper-case letter as written, else folded."""
    if ident.quoted or any(c.isupper() for c in ident.name) or dialect is None:
        return ident.name
    return dialect.unquoted_identifier(ident.name)


def denoted_live(name: str, *, dialect: Optional[SqlDialect]) -> str:
    """The exact name a live name in SQLAlchemy's spelling denotes: a ``quoted_name`` or a name needing quotes as
    written (SQLAlchemy folds only a plain one), else folded."""
    if dialect is None:
        return str(name)
    exact = getattr(name, "quote", None) is True or not dialect.reads_unquoted(name)
    return denoted_identifier(exp.Identifier(this=str(name), quoted=exact), dialect=dialect)


def denoted_live_column(name: str, *, quoted: bool, dialect: Optional[SqlDialect]) -> str:
    """The exact name of a reflected column; ``quoted`` is SQLAlchemy's flag, carried apart from ``name``."""
    return denoted_live(quoted_name(name, True) if quoted else name, dialect=dialect)


def catalog_name_key(name: str, *, dialect: Optional[SqlDialect], equality: NameEquality) -> str:
    """A live catalog name's key under ``equality``: two names are one catalog exactly when their keys are equal."""
    return equality.catalog_key(denoted_live(name, dialect=dialect))


def schema_name_key(name: str, *, dialect: Optional[SqlDialect], equality: NameEquality) -> str:
    """A live schema name's key under ``equality``."""
    return equality.schema_key(denoted_live(name, dialect=dialect))


def listed_match(
    listed: Sequence[SchemaLocation], location: SchemaLocation, *, dialect: SqlDialect, equality: NameEquality,
) -> Optional[SchemaLocation]:
    """``location`` spelled as ``listed`` spells it (no catalog: found in any, kept unset), compared by ``equality``;
    ``None`` when absent."""
    name = schema_name_key(location.name, dialect=dialect, equality=equality)
    catalog = None if not location.catalog else catalog_name_key(location.catalog, dialect=dialect,
                                                                 equality=equality)
    for found in listed:
        if schema_name_key(found.name, dialect=dialect, equality=equality) == name and (
                catalog is None or catalog_name_key(found.catalog or "", dialect=dialect, equality=equality) == catalog):
            return location.model_copy(update={"name": found.name,
                                               "catalog": (found.catalog or location.catalog) if catalog else None})
    return None


def listing_has(
    listed: Sequence[SchemaLocation], location: SchemaLocation, *, dialect: SqlDialect, equality: NameEquality,
) -> bool:
    """Whether ``location`` is among ``listed`` (no catalog: in any), compared by ``equality``."""
    return listed_match(listed, location, dialect=dialect, equality=equality) is not None


def needs_quotes(part: str, *, dialect: SqlDialect) -> bool:
    """Whether a live name part needs quotes to read back as itself (reserved words: the generator quotes them)."""
    if not dialect.reads_unquoted(part):
        return True
    # SQLAlchemy's ``quoted_name``: a name the database would fold to another.
    return getattr(part, "quote", None) is True and _folds(part, dialect=dialect)


def _folds(name: str, *, dialect: SqlDialect) -> bool:
    return dialect.unquoted_identifier(str(name)) != name


def identifier_live_name(text: str, *, quoted: bool, dialect: SqlDialect) -> str:
    """A written identifier part in SQLAlchemy's spelling: ``text`` where ``denoted_live`` reads it back as SLayer
    reads the part and it is no quoted plain name the database would fold; else a ``quoted_name`` of that reading."""
    reading = denoted_identifier(exp.Identifier(this=text, quoted=quoted), dialect=dialect)
    folded_quoted = quoted and dialect.reads_unquoted(text) and _folds(text, dialect=dialect)
    return text if denoted_live(text, dialect=dialect) == reading and not folded_quoted else quoted_name(reading, True)


def spelled_live_name(part: SpelledPart, *, dialect: SqlDialect) -> str:
    """A spelled schema part in SQLAlchemy's spelling."""
    return identifier_live_name(part.text, quoted=part.quoted, dialect=dialect)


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


def _is_current(
    catalog: Optional[str], *, dialect: SqlDialect, current_catalog: Optional[str], equality: NameEquality,
) -> bool:
    return catalog is None or (
        current_catalog is not None
        and catalog_name_key(catalog, dialect=dialect, equality=equality) == equality.catalog_key(current_catalog)
    )


def _legacy_reading(
    text: str, *, dialect: SqlDialect, current_catalog: Optional[str], equality: NameEquality,
) -> SpelledSchema:
    legacy = location_of_legacy_token(text.strip(), dialect=dialect)
    own = _is_current(legacy.catalog, dialect=dialect, current_catalog=current_catalog, equality=equality)
    read_as = schema_spelling([legacy.name] if own else [str(legacy.catalog), legacy.name], dialect=dialect)
    warn_deprecated(
        f"Schema {text!r} is read as {read_as}: quote a schema name holding a dot "
        f"({schema_spelling([legacy.name], dialect=dialect)}); the unquoted form is deprecated and removed in 3.0.",
        removal="3.0", stacklevel=3,
    )
    return SpelledSchema(location=legacy, typed_catalog=legacy.catalog)


def read_schema_location(
    text: str, *, dialect: SqlDialect, current_catalog: Optional[str], equality: Optional[NameEquality] = None,
) -> SpelledSchema:
    """A typed or persisted schema spelling by SLayer's identifier rule, ``current_catalog`` the connection's (a
    denoted name, ``None`` when unknown) and ``equality`` its name equality (default: the dialect's static one);
    an unquoted dotted spelling that does not read as a reachable ``[catalog.]schema`` keeps its old reading, with
    a ``FutureWarning``."""
    equality = equality if equality is not None else dialect.name_equality
    if not text.strip():
        raise ValueError("an empty schema name")
    parts = read_schema_spelling(text)
    if parts is not None and (len(parts) == 1 or (len(parts) == 2 and any(p.quoted for p in parts))):
        *catalog, name = [spelled_live_name(p, dialect=dialect) for p in parts]
        typed = catalog[0] if catalog else None
        return SpelledSchema(location=SchemaLocation(name=name, catalog=typed), typed_catalog=typed)
    if parts is not None and len(parts) == 2 and (
        dialect.catalog_qualified_schema_tokens
        or _is_current(parts[0].text, dialect=dialect, current_catalog=current_catalog, equality=equality)
    ):
        catalog, name = [spelled_live_name(p, dialect=dialect) for p in parts]
        return SpelledSchema(location=SchemaLocation(name=name, catalog=catalog), typed_catalog=catalog)
    return _legacy_reading(text, dialect=dialect, current_catalog=current_catalog, equality=equality)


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
