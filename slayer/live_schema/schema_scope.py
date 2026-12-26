"""Schema identity and ingest-scope resolution.

``SchemaRef`` is the single owner of a schema's identity: a ``SchemaLocation`` (catalog and name, each one name),
whether a user named it, and whether it is the connection default. Every surface that qualifies an ingested table
(``sql_table``), probes columns / keys / comments, or lists ingestable objects goes through a ``SchemaRef``; no
code joins or splits schema text. Every schema spelling a user types or SLayer prints is read and written by
SLayer's identifier rule (``slayer.sql.dialects.schema_names``), resolved against the connection here.
"""

from __future__ import annotations

import logging
from typing import Optional, TypedDict

from pydantic import BaseModel
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp
from sqlglot.errors import SqlglotError

from slayer.core.models import DatasourceConfig
from slayer.database.client import (
    AuthenticationRefused,
    DatabaseUnavailable,
    SqlClient,
    name_equality_of,
    schema_locations_of,
)
from slayer.sql.dialects import SqlDialect, dialect_for_ds_type
from slayer.sql.dialects.reflection import LiveName, NameEquality, SchemaLocation, TableLocation
from slayer.sql.dialects.schema_names import (
    SpelledSchema,
    catalog_name_key,
    identifier_live_name,
    read_schema_location,
    schema_name_key,
    schema_spelling,
)
from slayer.sql.naming import denoted_live_name, render_table_name
from slayer.sql.render.parse import parse_table

logger = logging.getLogger(__name__)


class SchemaEnumerationError(Exception):
    """The schema list could not be read. Raised only for ``all_schemas`` — an empty scope there would masquerade
    as an empty datasource; the default / requested branches still work from a bare default."""


def is_quoted_name(name: object) -> bool:
    """Whether ``name`` is a SQLAlchemy ``quoted_name`` naming its object exactly (a lower-case Snowflake name)."""
    return getattr(name, "quote", None) is True


def live_key(name: str) -> tuple[str, bool]:
    """A live name's identity: SQLAlchemy reports Snowflake's ``FOO`` and ``"foo"`` alike, the quote flag apart."""
    return str(name), is_quoted_name(name)


def live_name(name: str, *, quoted: bool) -> str:
    """``name`` in SQLAlchemy's spelling, a ``quoted_name`` when ``quoted``."""
    return quoted_name(name, True) if quoted else name


def is_system_schema(name: str, *, dialect: SqlDialect, equality: Optional[NameEquality] = None) -> bool:
    """Whether live name ``name`` is one of the database's own schemas, matched as the database resolves it
    (``equality``; default: the dialect's static one)."""
    if str(name).lower() in dialect.system_schemas_any_case:
        return True
    equality = equality if equality is not None else dialect.name_equality
    key = schema_name_key(name, dialect=dialect, equality=equality)
    if key in {equality.schema_key(system) for system in dialect.system_schemas}:
        return True
    return denoted_live_name(name, dialect=dialect).startswith(dialect.system_schema_prefixes)


def is_system_catalog(catalog: Optional[str], *, dialect: SqlDialect, equality: Optional[NameEquality] = None) -> bool:
    """Whether ``catalog`` is one of the database's own catalogs, matched by ``equality``."""
    if catalog is None:
        return False
    equality = equality if equality is not None else dialect.name_equality
    key = catalog_name_key(catalog, dialect=dialect, equality=equality)
    return key in {equality.catalog_key(system) for system in dialect.system_catalogs}


def is_system_location(
    location: SchemaLocation, *, dialect: SqlDialect, equality: Optional[NameEquality] = None,
) -> bool:
    """Whether ``location`` is one of the database's own schemas: in a system catalog, or system-named."""
    return (is_system_catalog(location.catalog, dialect=dialect, equality=equality)
            or is_system_schema(location.name, dialect=dialect, equality=equality))


class SchemaRef(BaseModel, frozen=True):
    """One schema's identity — the single owner of schema qualification.

    ``location`` is ``None`` only for a connection default whose name is unknown. ``explicit``: a user named it,
    so it is qualified even as the default; ``typed_catalog``: the catalog they named, written into ``sql_table``.
    """

    location: Optional[SchemaLocation] = None
    explicit: bool = False
    typed_catalog: Optional[LiveName] = None
    is_default: bool = False

    def qualify(self, obj_name: str, *, dialect: SqlDialect) -> str:
        """The persisted ``sql_table`` of live object ``obj_name`` in this schema: an explicit request names its
        schema (a catalog only when typed); an auto-resolved default stays bare; an auto non-default names its
        schema, never the catalog."""
        location = self.location
        if location is None or (self.is_default and not self.explicit):
            qualifiers: list[str] = []
        elif self.explicit and self.typed_catalog is not None:
            qualifiers = [self.typed_catalog, location.name]
        else:
            qualifiers = [location.name]
        return render_table_name(parts=[*qualifiers, obj_name], dialect=dialect)


class SkippedSchema(BaseModel):
    """A visible schema left out of scope, with an actionable reason; ``token`` is its read-back spelling."""

    token: str
    reason: str


def table_live_parts(table: exp.Table, *, dialect: SqlDialect) -> list[str]:
    """``table``'s ``[[catalog,] schema,] object`` names in SQLAlchemy's spelling."""
    return [identifier_live_name(p.name, quoted=p.quoted, dialect=dialect)
            for p in (table.args.get("catalog"), table.args.get("db"), table.this) if isinstance(p, exp.Identifier)]


def sql_table_parts(sql_table: str, *, dialect: SqlDialect) -> list[str]:
    """The live names a persisted ``sql_table`` reads (``[[catalog,] schema,] object``); unparseable: itself."""
    try:
        table = parse_table(name=sql_table, dialect=dialect)
    except SqlglotError:
        return [sql_table]
    return table_live_parts(table, dialect=dialect)


def sql_table_location(sql_table: str, *, dialect: SqlDialect) -> TableLocation:
    """The live table a persisted ``sql_table`` names, each part with its own quote flag."""
    *qualifiers, name = sql_table_parts(sql_table, dialect=dialect)
    return TableLocation(name=name, schema_name=qualifiers[-1] if qualifiers else None,
                         catalog=qualifiers[-2] if len(qualifiers) > 1 else None)


def read_sql_table(sql_table: str, *, dialect: SqlDialect) -> Optional[TableLocation]:
    """The live table a persisted ``sql_table`` names; ``None`` when it does not read as ``[[catalog.]schema.]name``."""
    try:
        table = parse_table(name=sql_table, dialect=dialect)
    except SqlglotError:
        return None
    if not all(isinstance(p, exp.Identifier) for p in table.parts) or len(table.parts) > 3:
        return None
    return sql_table_location(sql_table, dialect=dialect)


#: A schema's identity: the name-equality keys of its catalog (``None``: the connection's own) and of its name.
SchemaIdentity = tuple[Optional[str], Optional[str]]
#: A table's identity: its schema's and its own key.
TableIdentity = tuple[SchemaIdentity, str]


class SchemaContext(BaseModel, frozen=True):
    """What resolving a schema spelling or identity reads off one connection; every live name is compared by
    ``name_equality``."""

    ds_type: Optional[str] = None
    current_catalog: Optional[str] = None
    default_schema: Optional[LiveName] = None
    name_equality: NameEquality = NameEquality()

    @classmethod
    async def read(cls, client: SqlClient) -> SchemaContext:
        return cls(ds_type=client.datasource.type, current_catalog=await _current_catalog(client),
                   default_schema=await client.default_schema(), name_equality=await _name_equality(client))

    @property
    def dialect(self) -> SqlDialect:
        return dialect_for_ds_type(self.ds_type)

    def _denoted(self, name: str) -> str:
        return denoted_live_name(name, dialect=self.dialect)

    def catalog_key(self, catalog: Optional[str]) -> Optional[str]:
        """``catalog``'s key; ``None`` for the connection's own (or none)."""
        if catalog is None:
            return None
        key = catalog_name_key(catalog, dialect=self.dialect, equality=self.name_equality)
        current = None if self.current_catalog is None else self.name_equality.catalog_key(self.current_catalog)
        return None if key == current else key

    def schema_key(self, name: str) -> str:
        """Live schema name ``name``'s key."""
        return schema_name_key(name, dialect=self.dialect, equality=self.name_equality)

    def identity(self, location: Optional[SchemaLocation]) -> SchemaIdentity:
        """``location``'s identity: the own catalog dropped, no location the connection default."""
        if location is None:
            return None, None if self.default_schema is None else self.schema_key(self.default_schema)
        return self.catalog_key(location.catalog), self.schema_key(location.name)

    def object_key(self, name: str, *, location: Optional[SchemaLocation]) -> str:
        """Live table name ``name``'s key in ``location`` (``None``: the connection default)."""
        schema = location.name if location is not None else self.default_schema
        return self.name_equality.table_key(self._denoted(name),
                                            schema=None if schema is None else self._denoted(schema))

    def table_identity(self, sql_table: str) -> Optional[TableIdentity]:
        """The table a persisted ``sql_table`` names; ``None`` when it does not read as one."""
        at = read_sql_table(sql_table, dialect=self.dialect)
        if at is None:
            return None
        return self.identity(at.schema_location), self.object_key(at.name, location=at.schema_location)

    def is_system_location(self, location: SchemaLocation) -> bool:
        return is_system_location(location, dialect=self.dialect, equality=self.name_equality)

    def is_default(self, location: Optional[SchemaLocation]) -> bool:
        return self.identity(location) == self.identity(None)

    def readable(self, location: SchemaLocation) -> SchemaLocation:
        """``location`` as reads take it: the own catalog named on DuckDB (its reads span catalogs), else dropped."""
        own = self.catalog_key(location.catalog) is None
        if not own:
            return location
        catalog = self.current_catalog if self.dialect.catalog_qualified_schema_tokens else None
        return SchemaLocation(name=location.name, catalog=catalog)

    def default_location(self) -> Optional[SchemaLocation]:
        if self.default_schema is None:
            return None
        return self.readable(SchemaLocation(name=self.default_schema))

    def spelling(self, location: SchemaLocation) -> str:
        """The read-back spelling of ``location``: its catalog only when not the connection's own."""
        parts = [location.name] if self.catalog_key(location.catalog) is None else [location.catalog, location.name]
        return schema_spelling([p for p in parts if p is not None], dialect=self.dialect)

    def read_spelling(self, text: str) -> SpelledSchema:
        """A typed or persisted schema spelling by SLayer's identifier rule, resolved against this connection."""
        return read_schema_location(text, dialect=self.dialect, current_catalog=self.current_catalog,
                                    equality=self.name_equality)

    def spelled_ref(self, text: str, *, explicit: bool) -> SchemaRef:
        """The ref a typed or persisted spelling names (unresolved against the listing)."""
        spelled = self.read_spelling(text)
        location = self.readable(spelled.location)
        return SchemaRef(location=location, explicit=explicit, is_default=self.is_default(location),
                         typed_catalog=spelled.typed_catalog if explicit else None)


class IngestScope(BaseModel):
    """The resolved set of schemas to ingest, plus hints and skips."""

    schemas: list[SchemaRef]
    #: Own-catalog schemas present but NOT in scope, as read-back spellings — the "new schema available" hint.
    #: Populated only when exactly one schema is in scope and ``all_schemas`` is off.
    other_schemas: list[str] = []
    #: Foreign-catalog / system schemas explicitly dropped, never silently.
    skipped: list[SkippedSchema] = []
    #: Every own-catalog non-system schema enumerated; ``None`` when the list could not be read.
    own_schemas: Optional[list[SchemaRef]] = None
    #: The connection the scope was resolved against.
    ctx: SchemaContext = SchemaContext()


async def _current_catalog(client: SqlClient) -> Optional[str]:
    """The connection's current catalog; ``None`` where unknown (an unreachable database raises)."""
    try:
        return await client.current_catalog()
    except UNREACHABLE:
        raise
    except Exception:  # noqa: BLE001 — unknown: a catalog-qualified spelling reads unresolved
        logger.debug("Reading the current catalog failed", exc_info=True)
        return None


async def _name_equality(client: SqlClient) -> NameEquality:
    """The database's name equality; exact where unknown (an unreachable database raises)."""
    try:
        return await name_equality_of(client)
    except UNREACHABLE:
        raise
    except Exception:  # noqa: BLE001 — unknown: names compare exactly
        logger.debug("Reading the name equality failed", exc_info=True)
        return NameEquality()


def requested_schema_ref(name: Optional[str]) -> Optional[SchemaRef]:
    """The ref of one schema a user named (a live name), or ``None`` (the connection default) when absent."""
    if not name:
        return None
    return SchemaRef(location=SchemaLocation(name=name), explicit=True)


async def persisted_schema_ref(datasource: DatasourceConfig, client: SqlClient) -> Optional[SchemaRef]:
    """The persisted ``schema_name`` read by SLayer's identifier rule; ``None`` without one."""
    if not datasource.schema_name:
        return None
    ctx = await SchemaContext.read(client)
    return ctx.spelled_ref(datasource.schema_name, explicit=True)


async def table_schema_ref(*, catalog: Optional[str], schema: Optional[str], client: SqlClient) -> Optional[SchemaRef]:
    """The ref locating a parsed table's schema (live names); a catalog the connection cannot reach raises."""
    if not schema:
        return None
    location = SchemaLocation(name=schema, catalog=catalog or None)
    if catalog:
        ctx = await SchemaContext.read(client)
        if ctx.catalog_key(catalog) is not None and not ctx.dialect.catalog_qualified_schema_tokens:
            raise ValueError(f"catalog {catalog!r} is not reachable over this connection")
        location = ctx.readable(location)
    return SchemaRef(location=location, explicit=True)


def split_spelling_list(text: str) -> list[str]:
    """Comma-separated spellings, split only outside double quotes; empty entries dropped."""
    entries, current, inside = [], [], False
    for ch in text:
        if ch == '"':
            inside = not inside
        if ch == "," and not inside:
            entries.append("".join(current))
            current = []
        else:
            current.append(ch)
    entries.append("".join(current))
    return [e.strip() for e in entries if e.strip()]


class IngestScopeArgs(TypedDict, total=False):
    """The scan-scope keywords every ingestion entry point takes."""

    include_tables: list[str] | None
    exclude_tables: list[str] | None
    schema: str | None
    schemas: list[str] | None
    all_schemas: bool
    include_views: bool
    surface_internals: bool


def validate_scope_args(
    *,
    schema: Optional[str] = None,
    schemas: Optional[list[str]] = None,
    all_schemas: bool = False,
) -> None:
    """Reject conflicting scope requests at every entry point: ``all_schemas`` is exclusive with any named schema,
    and the legacy single ``schema`` with the plural ``schemas``."""
    if all_schemas and (schema is not None or schemas is not None):
        raise ValueError(
            "all_schemas cannot be combined with an explicit schema / schemas "
            "request — choose one."
        )
    if schema is not None and schemas is not None:
        raise ValueError(
            "Pass either a single schema or a list of schemas, not both."
        )


# ---------------------------------------------------------------------------
# Live connection helpers
# ---------------------------------------------------------------------------


#: Failures that mean the datasource gave no answer at all; never read as "nothing there".
UNREACHABLE = (DatabaseUnavailable, AuthenticationRefused)


async def default_schema_ref(client: SqlClient, *, ctx: Optional[SchemaContext] = None) -> SchemaRef:
    """The connection default, its catalog named on DuckDB, so a bare lookup never sweeps an attached catalog."""
    ctx = ctx or await SchemaContext.read(client)
    return SchemaRef(location=ctx.default_location(), is_default=True)


async def listed_schema_locations(client: SqlClient) -> Optional[list[SchemaLocation]]:
    """The visible schemas, ``None`` when they cannot be listed (an unreachable database raises)."""
    try:
        return await schema_locations_of(client)
    except UNREACHABLE:
        raise
    except Exception:  # noqa: BLE001 — no schema listing → default-only scope
        logger.debug("Listing schemas failed", exc_info=True)
        return None


# ---------------------------------------------------------------------------
# Scope resolution
# ---------------------------------------------------------------------------


def _dedup_refs(refs: list[SchemaRef], *, ctx: SchemaContext) -> list[SchemaRef]:
    """Collapse refs naming the same schema, first wins."""
    seen: set[SchemaIdentity] = set()
    out: list[SchemaRef] = []
    for ref in refs:
        identity = ctx.identity(ref.location)
        if identity not in seen:
            seen.add(identity)
            out.append(ref)
    return out


def _out_of_scope_reason(location: SchemaLocation, *, ctx: SchemaContext, requested: bool) -> Optional[str]:
    """Why ``location`` is never ingested (another catalog, a system schema), or ``None``."""
    what = "requested schema" if requested else "schema"
    catalog = ctx.catalog_key(location.catalog)
    if catalog is not None:
        if is_system_catalog(location.catalog, dialect=ctx.dialect, equality=ctx.name_equality):
            return "system catalog is never ingested"
        return (f"{what} belongs to catalog {location.catalog!r}; point a separate datasource at "
                f"{location.catalog!r} to ingest it")
    if is_system_schema(location.name, dialect=ctx.dialect, equality=ctx.name_equality):
        return "system / bookkeeping schema is never ingested"
    return None


def _enumerate_own_schemas(
    locations: list[SchemaLocation], *, ctx: SchemaContext,
) -> tuple[list[SchemaRef], list[SkippedSchema]]:
    """The visible schemas split into own-catalog non-system refs and skips (another catalog's, never silently)."""
    own_refs: list[SchemaRef] = []
    skipped: list[SkippedSchema] = []
    for location in locations:
        if is_system_catalog(location.catalog, dialect=ctx.dialect, equality=ctx.name_equality):
            continue
        reason = _out_of_scope_reason(location, ctx=ctx, requested=False)
        if reason is None:
            own_refs.append(SchemaRef(location=location, is_default=ctx.is_default(location)))
        elif ctx.catalog_key(location.catalog) is not None:
            skipped.append(SkippedSchema(token=ctx.spelling(location), reason=reason))
    return own_refs, skipped


def _drop_out_of_scope_refs(
    schemas: list[SchemaRef], *, ctx: SchemaContext, skipped: list[SkippedSchema],
) -> list[SchemaRef]:
    """Drop refs that must never be ingested into ``skipped`` (in place), returning the kept refs. Applied after
    an explicit / persisted spelling is resolved: enumeration's filter only sees the discovered set."""
    kept: list[SchemaRef] = []
    for ref in schemas:
        reason = None if ref.location is None else _out_of_scope_reason(ref.location, ctx=ctx, requested=True)
        if reason is None:
            kept.append(ref)
        else:
            assert ref.location is not None
            skipped.append(SkippedSchema(token=ctx.spelling(ref.location), reason=reason))
    return kept


async def resolve_ingest_scope(
    *,
    client: SqlClient,
    requested: Optional[list[str]],
    all_schemas: bool,
    datasource_schema: Optional[str],
) -> IngestScope:
    """Resolve which schemas to ingest, as ``SchemaRef``s.

    Precedence: ``all_schemas`` → every own-catalog non-system schema; a ``requested`` list of spellings → those
    schemas (a single one is explicit, several keep the default bare); else a persisted ``datasource_schema``
    spelling (explicit); else the bare connection default. Other catalogs' and system schemas — discovered,
    requested or persisted — are reported in ``skipped``. With exactly one schema in scope (and ``all_schemas``
    off) the remaining own schemas are offered as ``other_schemas`` spellings.

    Raises :class:`SchemaEnumerationError` for ``all_schemas`` when the schema list can't be read.
    """
    ctx = await SchemaContext.read(client)
    listed = await listed_schema_locations(client)
    own_refs, skipped = _enumerate_own_schemas(listed or [], ctx=ctx)
    own_by_identity: dict[SchemaIdentity, SchemaRef] = {}
    for ref in own_refs:
        own_by_identity.setdefault(ctx.identity(ref.location), ref)

    if all_schemas:
        if listed is None:
            raise SchemaEnumerationError(
                "--all-schemas requested but the datasource's schema list could "
                "not be read (revoked metadata permission or a transient error); "
                "refusing to report an empty scope, which would look like an "
                "empty datasource."
            )
        return IngestScope(schemas=list(own_refs), other_schemas=[], skipped=skipped, own_schemas=own_refs, ctx=ctx)

    def resolve(text: str, *, explicit: bool) -> SchemaRef:
        ref = ctx.spelled_ref(text, explicit=explicit)
        base = own_by_identity.get(ctx.identity(ref.location))
        return ref if base is None else ref.model_copy(update={"location": base.location})

    if requested:
        explicit = len(set(requested)) == 1
        schemas = _dedup_refs([resolve(text, explicit=explicit) for text in requested], ctx=ctx)
    elif datasource_schema:
        schemas = [resolve(datasource_schema, explicit=True)]
    else:
        base = own_by_identity.get(ctx.identity(None))
        schemas = [base or SchemaRef(location=ctx.default_location(), is_default=True)]

    schemas = _drop_out_of_scope_refs(schemas, ctx=ctx, skipped=skipped)
    other = _hint_schemas(own_refs, schemas, ctx=ctx) if len(schemas) == 1 else []
    return IngestScope(schemas=schemas, other_schemas=other, skipped=skipped,
                       own_schemas=own_refs if listed is not None else None, ctx=ctx)


def _hint_schemas(own_refs: list[SchemaRef], in_scope: list[SchemaRef], *, ctx: SchemaContext) -> list[str]:
    """Read-back spellings of the own-catalog schemas present but not covered by ``in_scope``."""
    covered = {ctx.identity(r.location) for r in in_scope}
    out: list[str] = []
    for ref in own_refs:
        if ref.location is not None and ctx.identity(ref.location) not in covered:
            spelling = ctx.spelling(ref.location)
            if spelling not in out:
                out.append(spelling)
    return out
