"""Auto-ingestion: introspect a database and generate SlayerDatasets with FK relationships."""

import logging
import sys
from collections import defaultdict
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING, Any, TextIO, TypeVar

from pydantic import BaseModel, ConfigDict, Field, model_validator
from sqlglot import exp, parse_one
from sqlglot.optimizer.annotate_types import annotate_types
from sqlglot.optimizer.qualify import qualify
from typing_extensions import deprecated
from sqlglot.schema import MappingSchema

from slayer.async_utils import run_sync
from slayer.core import probes
from slayer.core.enums import (
    DEFAULT_AGGREGATIONS_BY_TYPE,
    DataType,
    NUMERIC_DATATYPES,
    ObjectKind,
    RelationshipCardinality,
    TypeKind,
    finer_datatype,
    kind_of,
)
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
    is_key_set_unique,
    sanitize_dataset_name,
)
from slayer.core.relationship_edges import edge_reference
from slayer.core.names import name_taken
from slayer.core.query import extract_variable_refs
from slayer.core.syntax import entity_segments
from slayer.core.time_spine import default_time_field
from slayer.core.vocabulary import name_twins
from slayer.live_schema import schema_drift
from slayer.live_schema import broken_dependents as dependents  # module import: in an import cycle
from slayer.engine.cardinality.inference import infer_structural_cardinality
from slayer.live_schema.fk_edges import FkEdgePlan, plan_fk_edges
from slayer.live_schema.internal_tables import internal_table_rule
from slayer.live_schema.introspect_utils import dialect_of, reflect_columns, reflect_table_keys, table_location
from slayer.database import sqlite_introspect
from slayer.database.client import (
    ObjectNotFound,
    SqlClient,
    render_type_probe,
    schema_objects_of,
    sql_dataset_trial_query,
)
from slayer.sql.dialects import UNTYPED_LIST_TYPES, SqlDialect, dialect_for_ds_type
from slayer.sql.naming import render_table_name
from slayer.sql.ossie_source import ossie_source
from slayer.sql.dialects.schema_names import schema_name_key
from slayer.sql.dialects.reflection import (
    NameEquality,
    ReflectedColumn,
    ReflectedForeignKey,
    ResultColumnType,
    SchemaLocation,
    TableKeyReadFailure,
    TableKeys,
    TableLocation,
)
from slayer.live_schema.schema_scope import (
    IngestScope,
    SchemaRef,
    UNREACHABLE,
    SkippedSchema,
    default_schema_ref,
    is_quoted_name,
    live_key,
    live_name,
    SchemaContext,
    TableIdentity,
    listed_schema_locations,
    resolve_ingest_scope,
    sql_table_location,
    validate_scope_args,
)
from slayer.core.errors import AmbiguousDatasetError, EntityResolutionError, StoredDocumentLoadError
from slayer.memories.models import MEMORY_CANONICAL_PREFIX as _MEMORY_PREFIX
from slayer.memories.resolver import (
    canonical_id_rooted_at,
    extract_entities_from_query,
)
from slayer.storage.base import StorageBackend
from slayer.storage.dependents import database_driven
from slayer.storage.document_loading import DocumentLoadFailures

if TYPE_CHECKING:
    # Runtime import is lazy: keeps the optional search extra off cold start.
    from slayer.search.service import SearchService


logger = logging.getLogger(__name__)

_T = TypeVar("_T")


class IntrospectedColumn(BaseModel):
    """One column as read from the live database during introspection."""

    name: str
    type: DataType
    element_type: DataType | None = None
    primary_key: bool = False
    is_float: bool = False
    db_type: str | None = None
    comment: str | None = None
    quoted: bool = False  # SQLAlchemy's ``quoted_name`` flag on ``name``
    nullable: bool | None = None  # ``None``: the catalog did not state it


_NUMERIC_TYPES = NUMERIC_DATATYPES
_ID_SUFFIXES = ("_id", "_key", "_pk", "_fk")


def _is_id_field(name: str) -> bool:
    """Check if a column name looks like an ID/key rather than a quantity."""
    lower = name.lower()
    return lower == "id" or lower.endswith(_ID_SUFFIXES)


# --- Relationship generation from FKs ---


def _is_cross_schema_fk(
    fk: dict, schema: str | None, default_schema: str | None = None, dialect: SqlDialect | None = None,
    equality: NameEquality | None = None,
) -> bool:
    """Does this FK point outside the ingested schema (it would mis-bind by bare name)? Schema names compare by
    ``equality`` (default: the dialect's static one)."""
    referred_schema = fk.get("referred_schema")
    if referred_schema is None:  # same-schema FK; always None on SQLite
        return False
    effective_schema = schema if schema is not None else default_schema
    # Unknown ingested schema: skip rather than risk binding to the wrong table.
    if effective_schema is None:
        return True
    if equality is None:
        equality = dialect.name_equality if dialect is not None else NameEquality()
    return (schema_name_key(referred_schema, dialect=dialect, equality=equality)
            != schema_name_key(effective_schema, dialect=dialect, equality=equality))


class ForeignTarget(BaseModel):
    """An object ingested in another schema of the same pass: a cross-schema FK to it binds."""

    model_config = ConfigDict(frozen=True)
    dataset_name: str
    live_name: str
    ref: SchemaRef


ForeignTargets = dict[tuple[str | None, str], ForeignTarget]


class SkippedForeignKey(BaseModel):
    """A declared FK that became no relationship, and why."""

    table: str
    columns: list[str]
    referred: str
    reason: str


class _FkGroup(BaseModel):
    """One in-scope FK constraint: its target's live name, its pairs, and, across schemas, the target itself."""

    target: str
    pairs: list[tuple[str, str]]
    foreign: ForeignTarget | None = None


_SELF_FK_REASON = "self-referential; a dataset cannot join to itself — add an alias dataset (see docs: ingestion)"
_OUT_OF_SCOPE_FK_REASON = "the referred schema is not ingested in this run; add it with --schema a,b"
_UNINGESTED_TARGET_FK_REASON = (
    "the referred table is not ingested in this run: a table filter left it out or it lost a name collision"
)


def _qualified(schema: str | None, table: str) -> str:
    return f"{schema}.{table}" if schema else table


def _fk_groups(
    keys: TableKeys,
    *,
    table_name: str,
    table_set: set[str],
    schema: str | None,
    default_schema: str | None,
    ctx: SchemaContext,
    ref: SchemaRef | None,
    foreign_targets: ForeignTargets | None = None,
    scope_schemas: frozenset[str] | None = None,
    skipped_fks: list[SkippedForeignKey] | None = None,
) -> list[_FkGroup]:
    """One group per in-scope FK constraint, each referred table matched to its listed name by ``ctx``. A
    cross-schema FK binds when ``foreign_targets`` holds its target; an FK that binds nowhere goes to ``skipped_fks``."""
    location = ref.location if ref is not None else None
    table_index = {ctx.object_key(t, location=location): t for t in table_set}
    own = ctx.object_key(table_name, location=location)
    result: list[_FkGroup] = []

    def skip(fk: ReflectedForeignKey, reason: str) -> None:
        if skipped_fks is not None:
            skipped_fks.append(SkippedForeignKey(
                table=_qualified(schema, table_name), columns=list(fk.columns),
                referred=_qualified(fk.referred_schema or schema, fk.referred_table), reason=reason,
            ))

    for fk in keys.foreign_keys:
        pairs = list(zip(fk.columns, fk.referred_columns))
        if _is_cross_schema_fk(fk.model_dump(), schema=schema, default_schema=default_schema, dialect=ctx.dialect,
                               equality=ctx.name_equality):
            foreign = _foreign_target(fk, ctx=ctx, foreign_targets=foreign_targets)
            if foreign is None:
                in_scope = (fk.referred_schema is not None and scope_schemas is not None
                            and ctx.schema_key(fk.referred_schema) in scope_schemas)
                skip(fk, _UNINGESTED_TARGET_FK_REASON if in_scope else _OUT_OF_SCOPE_FK_REASON)
            elif pairs:
                result.append(_FkGroup(target=foreign.live_name, pairs=pairs, foreign=foreign))
            continue
        referred = ctx.object_key(fk.referred_table, location=location)
        target = table_index.get(referred)
        if referred == own:
            skip(fk, _SELF_FK_REASON)
            continue
        if target is None:
            continue
        if pairs:
            result.append(_FkGroup(target=target, pairs=pairs))
    return result


def _foreign_target(
    fk: ReflectedForeignKey, *, ctx: SchemaContext, foreign_targets: ForeignTargets | None,
) -> ForeignTarget | None:
    """The object of another ingested schema ``fk`` refers to, or ``None``."""
    if not foreign_targets or fk.referred_schema is None:
        return None
    at = SchemaLocation(name=fk.referred_schema)
    return foreign_targets.get((ctx.schema_key(fk.referred_schema), ctx.object_key(fk.referred_table, location=at)))


def foreign_targets_of(
    winners: dict[str, tuple[SchemaRef, "IngestableObject"]], *, ctx: SchemaContext,
) -> ForeignTargets:
    """Every winning object of a multi-schema pass, keyed by its schema and name."""
    return {
        (ctx.schema_key(ref.location.name), ctx.object_key(obj.live_name, location=ref.location)):
            ForeignTarget(dataset_name=name, live_name=obj.live_name, ref=ref)
        for name, (ref, obj) in winners.items() if ref.location is not None
    }


def _key_sets(keys: TableKeys) -> list[list[str]]:
    """Every key set of a table: its primary key, then its unique keys."""
    return ([keys.primary_key] if keys.primary_key else []) + keys.unique_key_sets


def _logical_field_name(live_name: str) -> str:
    """A live column's field name: ``_count`` would shadow the COUNT(*) alias."""
    return "count_col" if live_name == "_count" else live_name


class _Unread:
    """Marks a ``default_schema`` the callee reads itself (``None`` is a real value)."""


_UNREAD = _Unread()


async def _relationship_context(
    client: SqlClient, *, default_schema: str | None | _Unread, ctx: SchemaContext | None,
) -> tuple[str | None, SchemaContext]:
    """The default schema and the connection context, each read when not given."""
    resolved = await client.default_schema() if isinstance(default_schema, _Unread) else default_schema
    return resolved, ctx or await SchemaContext.read(client)


async def _generate_relationships(
    *,
    client: SqlClient,
    source_table: str,
    schema: str | None,
    table_set: set[str],
    dataset_name_by_table: dict[str, str] | None = None,
    ref: SchemaRef | None = None,
    keys_by_table: dict[str, TableKeys] | None = None,
    default_schema: str | None | _Unread = _UNREAD,
    lost: list[TableKeyReadFailure] | None = None,
    ctx: SchemaContext | None = None,
    foreign_targets: ForeignTargets | None = None,
    scope_schemas: frozenset[str] | None = None,
    skipped_fks: list[SkippedForeignKey] | None = None,
) -> list[DatasetRelationship]:
    """Direct DatasetRelationships from the table's own FKs; one grouped relationship per composite FK.

    ``schema`` names the table's schema (``ref`` locates it, default: that name alone). Relationships name the
    DATASET (via ``dataset_name_by_table``); a target with no dataset is dropped. ``keys_by_table`` memoizes each
    table's keys across calls; ``default_schema`` is read when not given; ``lost`` collects each key read that fails;
    names compare by ``ctx`` (read when not given). A cross-schema FK binds to a ``foreign_targets`` object;
    ``skipped_fks`` collects the FKs that bind nowhere.
    """
    resolved_default, ctx = await _relationship_context(client, default_schema=default_schema, ctx=ctx)
    if ref is None and schema is not None:
        ref = SchemaRef(location=SchemaLocation(name=schema))
    cache = keys_by_table if keys_by_table is not None else {}

    async def keys_of(table: str) -> TableKeys:
        if table not in cache:
            cache[table] = await reflect_table_keys(client=client, table_name=table, ref=ref)
            if lost is not None:
                location = table_location(table, ref)
                lost.extend(
                    TableKeyReadFailure(location=location, read=f.read, error=f.error)
                    for f in cache[table].failed_reads
                )
        return cache[table]

    source_keys = await keys_of(source_table)
    groups = _fk_groups(
        source_keys,
        table_name=source_table,
        table_set=table_set,
        schema=schema,
        default_schema=resolved_default,
        ctx=ctx,
        ref=ref,
        foreign_targets=foreign_targets,
        scope_schemas=scope_schemas,
        skipped_fks=skipped_fks,
    )
    relationships = []
    seen_signatures: set[tuple] = set()
    for group in groups:
        pairs = group.pairs
        if group.foreign is not None:
            target_name: str | None = group.foreign.dataset_name
        else:
            # Dataset names strip `__`, so the live name is not always the dataset name; ``None``: the target
            # collided on sanitization and was never ingested.
            target_name = group.target if dataset_name_by_table is None else dataset_name_by_table.get(group.target)
        signature = (target_name if group.foreign is not None else group.target, tuple(pairs))
        if target_name is None or signature in seen_signatures:
            continue
        seen_signatures.add(signature)
        target_keys = (await reflect_table_keys(client=client, table_name=group.target, ref=group.foreign.ref)
                       if group.foreign is not None else await keys_of(group.target))
        relationships.append(_fk_relationship(
            to=target_name, pairs=pairs, source_keys=source_keys, target_keys=target_keys,
        ))
    return relationships


def _fk_relationship(
    *, to: str, pairs: list[tuple[str, str]], source_keys: TableKeys, target_keys: TableKeys,
) -> DatasetRelationship:
    """The relationship one FK group spells, its cardinality from both sides' unique keys."""
    cardinality = infer_structural_cardinality(
        source_unique=is_key_set_unique(key_fields=[s for s, _ in pairs], unique_key_sets=_key_sets(source_keys)),
        target_verified_unique=is_key_set_unique(
            key_fields=[t for _, t in pairs], unique_key_sets=_key_sets(target_keys),
        ),
    )
    return DatasetRelationship(
        to=to,
        from_columns=[_logical_field_name(s) for s, _ in pairs],
        to_columns=[_logical_field_name(t) for _, t in pairs],
        cardinality=cardinality,
    )


async def _safe_get_table_comment(client: SqlClient, table_name: str, ref: SchemaRef | None) -> str | None:
    """Table comment; None when unsupported or failing."""
    try:
        return await client.table_comment(table_location(table_name, ref))
    except Exception:  # noqa: BLE001 — a comment is optional
        return None


def _introspected_field(col: ReflectedColumn, *, name: str, primary_key: bool) -> IntrospectedColumn:
    """One live column, its type narrowed by the database's type name; ``db_type`` only where ``DataType`` is lossy
    (opaque, a list, exact NUMERIC/DECIMAL, JSON or a zoned timestamp)."""
    return IntrospectedColumn(
        name=name, type=col.narrowed_type, element_type=col.element_type, primary_key=primary_key,
        is_float=col.is_float,
        db_type=col.db_type, comment=col.comment, quoted=col.quoted, nullable=col.nullable,
    )


async def _introspect_table_columns(
    *,
    client: SqlClient,
    table_name: str,
    ref: SchemaRef | None,
    primary_key: list[str] | None = None,
) -> list[IntrospectedColumn]:
    """Introspect the table's own columns; ``primary_key`` defaults to the table's reflected one."""
    if primary_key is None:
        primary_key = (await reflect_table_keys(client=client, table_name=table_name, ref=ref)).primary_key
    pk_columns = set(primary_key)
    # Dotted names (BigQuery STRUCT subfields, quoted dotted identifiers) cannot be dataset fields.
    columns = [
        _introspected_field(col, name=col.name, primary_key=col.name in pk_columns)
        for col in await reflect_columns(client=client, table_name=table_name, ref=ref)
        if "." not in col.name
    ]
    return [await _inferred_elements(c, client=client, table_name=table_name, ref=ref) for c in columns]


def _reads_elements(field: IntrospectedColumn, *, dialect: SqlDialect) -> bool:
    """Whether ``field``'s data names its element type: an opaque list's, or a column of an untyped list type's."""
    if field.type is DataType.ARRAY:
        return kind_of(field.element_type) is TypeKind.UNKNOWN
    return (field.db_type or "").strip().upper() in dialect.untyped_list_types


def _table_ref(table_name: str, *, ref: SchemaRef | None) -> exp.Table:
    location = ref.location if ref is not None else None
    return exp.Table(
        this=exp.to_identifier(table_name, quoted=is_quoted_name(table_name) or None),
        db=exp.to_identifier(location.name, quoted=location.name_quoted or None) if location else None,
        catalog=exp.to_identifier(location.catalog, quoted=location.catalog_quoted or None)
        if location and location.catalog else None,
    )


async def _inferred_elements(
    field: IntrospectedColumn, *, client: SqlClient, table_name: str, ref: SchemaRef | None,
) -> IntrospectedColumn:
    """An untyped list's element type read from its data with one query (Snowflake semi-structured ARRAY); for a
    column of an untyped list type that is no list yet (Redshift ``SUPER``), whether it is one (``None``: no)."""
    dialect = dialect_of(client)
    if not _reads_elements(field, dialect=dialect):
        return field
    query = dialect.list_element_types_query(table=_table_ref(table_name, ref=ref),
                                             column=exp.to_identifier(field.name, quoted=field.quoted or None))
    if query is None:
        return field
    try:
        rows = (await client.execute(query.sql(dialect=dialect.sqlglot_name))).rows
    except UNREACHABLE:
        raise
    except Exception:  # noqa: BLE001 — an unreadable table keeps its elements opaque
        logger.warning("Could not infer the element type of %s.%s", table_name, field.name, exc_info=True)
        return field
    element = dialect.list_element_type([next(iter(row.values()), None) for row in rows])
    if element is None:
        return field
    return field.model_copy(update={"type": DataType.ARRAY, "element_type": element})


# --- sql-mode result types (live_schema P2) ---


class ResultList(BaseModel):
    """A list column of an ``sql``-mode query's result."""

    element_type: DataType
    db_type: str


class SqlResultTypes(BaseModel):
    """An ``sql``-mode query's result column types: lists typed by sqlglot over the live schema of the tables it
    reads, else by the database's result type."""

    columns: dict[str, DataType]
    lists: dict[str, ResultList] = Field(default_factory=dict)
    #: Each column's database type name, where the database reports one.
    db_types: dict[str, str] = Field(default_factory=dict)

    def result_column_types(self) -> dict[str, ResultColumnType]:
        """Each column as a ``ResultColumnType``; a list carries its element type and list type name."""
        return {
            name: ResultColumnType(type=dt, element_type=found.element_type, db_type=found.db_type)
            if (found := self.lists.get(name)) is not None
            else ResultColumnType(type=dt, db_type=self.db_types.get(name))
            for name, dt in self.columns.items()
        }


_DATA_TYPES: dict[exp.DType, DataType] = {
    exp.DataType.Type.TEXT: DataType.STRING, exp.DataType.Type.BIGINT: DataType.INTEGER,
    exp.DataType.Type.DOUBLE: DataType.FLOAT, exp.DataType.Type.BOOLEAN: DataType.BOOLEAN,
    exp.DataType.Type.DATE: DataType.DATE, exp.DataType.Type.TIMESTAMP: DataType.DATETIME,
}
_SQLGLOT_TYPES: dict[DataType, exp.DType] = {
    t: sqlglot_type for sqlglot_type, canonical in _DATA_TYPES.items() for t in DataType if t.kind is canonical.kind}


def _sqlglot_type(data_type: DataType, element: DataType | None) -> exp.DataType:
    if data_type is DataType.ARRAY:
        return exp.DataType(this=exp.DataType.Type.ARRAY, expressions=[_sqlglot_type(element or DataType.OPAQUE, None)],
                            nested=True)
    return exp.DataType(this=_SQLGLOT_TYPES.get(data_type, exp.DataType.Type.UNKNOWN))


async def _typed_result_lists(*, sql: str, client: SqlClient) -> dict[str, ResultList]:
    """The result columns of ``sql`` that sqlglot types as lists over the reflected tables it reads; ``{}`` when the
    text or a table cannot be typed."""
    dialect = dialect_of(client).sqlglot_name
    try:
        parsed = parse_one(sql, read=dialect)
        schema = await _live_schema(parsed, client=client, dialect=dialect)
        typed = annotate_types(qualify(parsed, schema=schema, dialect=dialect), schema=schema, dialect=dialect)
    except UNREACHABLE:
        raise
    except Exception:  # noqa: BLE001 — untypeable text keeps the database's result types
        logger.debug("sqlglot cannot type the result of %r", sql, exc_info=True)
        return {}
    if not isinstance(typed, exp.Query):
        return {}
    out: dict[str, ResultList] = {}
    for name, result in _list_projections(typed).items():
        inner = result.expressions[0] if result.expressions else None
        element = _DATA_TYPES.get(inner.this, DataType.OPAQUE) if isinstance(inner, exp.DataType) else DataType.OPAQUE
        out[name] = ResultList(element_type=element, db_type=result.sql(dialect=dialect))
    return out


async def _live_schema(parsed: exp.Expr, *, client: SqlClient, dialect: str) -> MappingSchema:
    """The reflected live columns of every table ``parsed`` reads (CTEs excluded), in SLayer types."""
    ctes = {cte.alias_or_name.casefold() for cte in parsed.find_all(exp.CTE)}
    schema = MappingSchema(dialect=dialect)
    for table in parsed.find_all(exp.Table):
        if not table.db and table.name.casefold() in ctes:
            continue
        ref = SchemaRef(location=SchemaLocation(name=table.db, catalog=table.catalog or None)) if table.db else None
        columns = await reflect_columns(client=client, table_name=table.name, ref=ref)
        schema.add_table(
            exp.table_(table.name, db=table.db or None, catalog=table.catalog or None),
            {c.name: _sqlglot_type(c.type, c.element_type) for c in columns if "." not in c.name},
            dialect=dialect,
        )
    return schema


def _list_projections(query: exp.Query) -> dict[str, exp.DataType]:
    """``query``'s list-typed output columns: a set operation's column is a list when a branch types it so
    (``NULL`` in the first, say), matched by position, or by name under ``BY NAME``."""
    if not (isinstance(query, exp.SetOperation) and isinstance(query.left, exp.Query)
            and isinstance(query.right, exp.Query)):
        return {p.alias_or_name: p.type for p in query.selects
                if p.type is not None and p.type.this is exp.DataType.Type.ARRAY}
    left, right = _list_projections(query.left), _list_projections(query.right)
    if query.args.get("by_name"):
        return {**right, **left}
    names = zip((p.alias_or_name for p in query.left.selects), (p.alias_or_name for p in query.right.selects))
    return {**{mine: right[theirs] for mine, theirs in names if theirs in right}, **left}


async def sql_result_types(*, sql: str, client: SqlClient) -> SqlResultTypes:
    """The result column types of an ``sql``-mode query (raises when the query fails)."""
    dialect = dialect_of(client)
    probed = await client.get_result_column_types(
        render_type_probe(sql_dataset_trial_query(sql, dialect=dialect), dialect=dialect))
    columns = {name: finer_datatype(found.type, found.db_type) for name, found in probed.items()}
    typed = await _typed_result_lists(sql=sql, client=client)
    by_name = {name.casefold(): found for name, found in typed.items()}
    lists: dict[str, ResultList] = {}
    for name, data_type in columns.items():
        found = by_name.get(name.casefold())
        # The database's own list type name wins wherever it reports one.
        reported = probed[name].db_type if data_type is DataType.ARRAY else None
        if found is not None:
            columns[name] = DataType.ARRAY
            lists[name] = found.model_copy(update={"db_type": reported}) if reported else found
        elif data_type is DataType.ARRAY:
            lists[name] = ResultList(element_type=DataType.OPAQUE, db_type=reported or "ARRAY")
    db_types = {name: found.db_type for name, found in probed.items() if found.db_type}
    return SqlResultTypes(columns=columns, lists=lists, db_types=db_types)


def retyped_sql_fields(dataset: SlayerDataset, *, lists: dict[str, ResultList]) -> tuple[SlayerDataset, list[str]]:
    """``dataset`` with each stale non-list base field whose result column is a list re-typed to it, and the
    re-typed field names."""
    fields: list[DatasetField] = []
    retyped: list[str] = []
    for field in dataset.fields:
        found = lists.get(field.physical_name) if field.is_base else None
        fresh = None if found is None else DatasetField(
            name=field.name, datatype=DataType.ARRAY, element_type=found.element_type, db_type=found.db_type)
        new = _retyped_list(persisted=field, fresh=fresh) if fresh is not None else None
        fields.append(new or field)
        if new is not None:
            retyped.append(field.name)
    return (dataset.model_copy(update={"fields": fields}) if retyped else dataset), retyped


# --- Dataset generation from introspected columns ---


def case_distinct_names(names: list[str]) -> list[str]:
    """``names`` with each later case-only duplicate given the smallest ``_<n>`` (n ≥ 2) no name takes."""
    taken = {n.casefold() for n in names}
    assigned: set[str] = set()
    out: list[str] = []
    for name in names:
        candidate, n = name, 2
        while candidate.casefold() in assigned or (candidate != name and candidate.casefold() in taken):
            candidate, n = f"{name}_{n}", n + 1
        assigned.add(candidate.casefold())
        out.append(candidate)
    return out


class RenamedField(BaseModel):
    """A physical column whose name differs from another's only in case, ingested under ``field``."""

    dataset: str
    field: str
    physical: str


def _renamed_fields(datasets: list[SlayerDataset]) -> list[RenamedField]:
    out: list[RenamedField] = []
    for dataset in datasets:
        for field in dataset.fields:
            if field.expression is None or not field.is_base:
                continue
            physical = field.physical_name
            if _logical_field_name(physical) != field.name:
                out.append(RenamedField(dataset=dataset.name, field=field.name, physical=physical))
                logger.warning(
                    "dataset %r: physical column %r differs from another only in case; ingested as %r",
                    dataset.name, physical, field.name,
                )
    return out


def _fields_to_dataset(
    name: str,
    fields: list[IntrospectedColumn],
    data_source: str,
    sql_table: str | None = None,
    relationships: list[DatasetRelationship] | None = None,
    unique_keys: Sequence[Sequence[str]] = (),
    dialect: SqlDialect | None = None,
    source_kind: ObjectKind | None = None,
    hidden: bool = False,
    meta: dict[str, Any] | None = None,
    description: str | None = None,
    enforces_keys: bool = False,
    primary_key: Sequence[str] = (),
) -> SlayerDataset:
    """Generate a SlayerDataset with one field per introspected column, keyed by the reflected primary key and
    ``unique_keys`` (live column names); ``enforces_keys``: the database enforces them, recorded as ``enforced_keys``
    (the primary key only when every member of the reflected ``primary_key`` is a field)."""
    cols: list[DatasetField] = []
    field_of: dict[str, str] = {}
    for col, field_name in zip(fields, case_distinct_names([_logical_field_name(c.name) for c in fields])):
        fmt = _ingested_format(col)
        cols.append(
            DatasetField(
                name=field_name,
                # A quoted lower-case Snowflake / Oracle column names itself exactly.
                expression=exp.to_identifier(col.name, quoted=True).sql() if col.quoted else col.name,
                datatype=col.type,
                element_type=(col.element_type or DataType.OPAQUE) if col.type is DataType.ARRAY else None,
                db_type=col.db_type,
                format=fmt,
                description=col.comment,
            )
        )
        field_of[col.name] = field_name

    primary, unique, keys = _ingested_keys(fields, field_of=field_of, unique_keys=unique_keys,
                                           primary_key=primary_key)
    not_null = {field_of[c.name] for c in fields if c.nullable is False}
    return SlayerDataset(
        name=name,
        source=ossie_source(sql_table, dialect=dialect) if sql_table is not None else None,
        data_source=data_source,
        fields=cols,
        primary_key=primary,
        unique_keys=unique,
        enforced_keys=keys if enforces_keys else [],
        enforced_not_null=list(dict.fromkeys(n for k in unique for n in k if n in not_null and n not in primary)),
        relationships=relationships or [],
        source_kind=source_kind,
        hidden=hidden,
        meta=meta,
        description=description,
    ).read_on(dialect)


def _ingested_format(col: IntrospectedColumn) -> NumberFormat | None:
    if col.is_float:
        return NumberFormat(type=NumberFormatType.FLOAT)
    return NumberFormat(type=NumberFormatType.INTEGER) if col.type in _NUMERIC_TYPES else None


def _ingested_keys(fields: list[IntrospectedColumn], *, field_of: dict[str, str], unique_keys: Sequence[Sequence[str]],
                   primary_key: Sequence[str]) -> tuple[list[str], list[list[str]], list[list[str]]]:
    """The primary key, the other unique keys, and the keys to record as enforced, in field names."""
    primary = [field_of[c.name] for c in fields if c.primary_key]
    unique = [[field_of[n] for n in key] for key in unique_keys if key and all(n in field_of for n in key)]
    unique = [k for k in unique if k != primary]
    keys = ([primary] if primary and set(primary_key) <= set(field_of) else []) + unique
    return primary, unique, keys


async def _sqlite_probe_integer_columns(
    *,
    client: SqlClient,
    sql_table: str,
    columns: list[IntrospectedColumn],
) -> list[IntrospectedColumn]:
    """Widen declared-INT base fields whose stored values aren't integers (integer-affinity dialects).

    A ``None`` probe verdict keeps the declared INT.
    """
    if not dialect_of(client).probes_integer_affinity:
        return columns

    location = sql_table_location(sql_table, dialect=dialect_of(client))
    schema, table = location.schema_name, location.name
    out: list[IntrospectedColumn] = []
    for col in columns:
        verdict = await sqlite_introspect.ingested_sqlite_type(
            client=client, table=table, name=col.name, declared=col.type, schema=schema,
        )
        out.append(col if verdict is col.type else col.model_copy(update={
            "type": verdict,
            "is_float": verdict is DataType.FLOAT,
        }))
    return out


async def introspect_table_columns(
    *, client: SqlClient, table_name: str, ref: SchemaRef | None,
) -> list[IntrospectedColumn]:
    """A live table's columns, typed as ingestion types them."""
    ref = ref or await default_schema_ref(client)
    columns = await _introspect_table_columns(client=client, table_name=table_name, ref=ref)
    return await _sqlite_probe_integer_columns(
        client=client, sql_table=ref.qualify(table_name, dialect=dialect_of(client)), columns=columns)


async def introspect_table_to_dataset(
    *,
    client: SqlClient,
    table_name: str,
    ref: SchemaRef | None,
    data_source: str,
    dataset_name: str | None = None,
    source_kind: ObjectKind | None = None,
) -> SlayerDataset:
    """Introspect a single table (no relationships) into a SlayerDataset.

    ``ref=None`` probes the catalog-qualified default (a bare token lets DuckDB
    sweep an attached twin) while ``sql_table`` stays bare.
    """
    ref = ref or await default_schema_ref(client)
    keys = await reflect_table_keys(client=client, table_name=table_name, ref=ref)
    columns = await _introspect_table_columns(
        client=client, table_name=table_name, ref=ref, primary_key=keys.primary_key,
    )
    sql_table = ref.qualify(table_name, dialect=dialect_of(client))
    columns = await _sqlite_probe_integer_columns(client=client, sql_table=sql_table, columns=columns)
    return _fields_to_dataset(
        name=dataset_name or table_name,
        fields=columns,
        data_source=data_source,
        sql_table=sql_table,
        unique_keys=keys.unique_key_sets,
        dialect=dialect_of(client),
        source_kind=source_kind,
        description=await _safe_get_table_comment(client, table_name, ref),
        enforces_keys=dialect_of(client).enforces_unique_keys,
        primary_key=keys.primary_key,
    )


# --- Object discovery ---


class IngestableObject(BaseModel):
    """One database object discovered by :func:`list_ingestable_objects`."""

    name: str
    kind: ObjectKind
    quoted: bool = False  # SQLAlchemy's ``quoted_name`` flag on ``name``
    # The root partitioned table this object is a partition of, in the same schema.
    partition_of: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _quoted_from_name(cls, data: Any) -> Any:
        if isinstance(data, dict) and "quoted" not in data:
            return {**data, "quoted": is_quoted_name(data.get("name"))}
        return data

    @property
    def live_name(self) -> str:
        """``name`` in SQLAlchemy's spelling."""
        return live_name(self.name, quoted=self.quoted)


class SkippedTable(BaseModel):
    """A live object that could not be turned into a dataset.

    Distinct from ``IngestionError`` ("this dataset failed to persist"): separate
    cause, separate fix, reported separately.
    """

    table_name: str
    reason: str
    kind: ObjectKind | None = None


class InternalTable(BaseModel):
    """A live object recognised as ELT/migration bookkeeping.

    Unlike ``SkippedTable`` the dataset exists and stays queryable; ``hidden``
    only keeps it off the listing surfaces (False only when surfaced). Both
    names are kept because ``__``-sanitization makes them differ (live
    ``_dlt_loads__x`` → dataset ``_dlt_loads_x``): the report needs the table name
    to locate the object and the dataset name to un-hide it, and carrying both
    spares consumers re-deriving the live name from ``sql_table`` (lossy for a
    dotted ``--schema``).
    """

    table_name: str
    dataset_name: str
    tool: str
    kind: ObjectKind | None = None
    hidden: bool = True


class IngestionScanReport(BaseModel):
    """Full result of one introspection pass over a datasource."""

    datasets: list[SlayerDataset] = Field(default_factory=list)
    skipped: list[SkippedTable] = Field(default_factory=list)
    # Every recognised internal that produced a dataset, regardless of ``surface_internals``.
    internal_tables: list[InternalTable] = Field(default_factory=list)
    # Every object discovered, modelled or not.
    objects: list[IngestableObject] = Field(default_factory=list)
    # BigQuery only: the dataset description, when the datasource has none.
    schema_description: str | None = None
    # Own-catalog schemas out of scope (single-schema, non-``all_schemas`` passes only).
    other_schemas: list[str] = Field(default_factory=list)
    # Requested schemas dropped from scope, with a reason.
    skipped_schemas: list[SkippedSchema] = Field(default_factory=list)
    # Physical columns renamed because their names differ only in case.
    renamed_fields: list[RenamedField] = Field(default_factory=list)
    # Key reads that failed: those keys are missing until a re-ingest reads them.
    key_read_failures: list[TableKeyReadFailure] = Field(default_factory=list)
    # Declared FKs that became no relationship.
    skipped_foreign_keys: list[SkippedForeignKey] = Field(default_factory=list)

    @property
    def hidden_internals(self) -> list[InternalTable]:
        """The subset this scan hid (the idempotent path uses ``_effective_hidden_internals``)."""
        return [t for t in self.internal_tables if t.hidden]


async def list_ingestable_objects(
    *,
    client: SqlClient,
    ref: SchemaRef | None = None,
    schema: str | None = None,
    include_views: bool = True,
) -> list[IngestableObject]:
    """Discover every ingestable object in ``ref``'s schema (default: connection default; ``schema``: a spelling).

    Deduped across kinds, the most specific kind winning (matview > view > table).
    """
    if ref is None and schema is not None:
        ref = (await SchemaContext.read(client)).spelled_ref(schema, explicit=True)
    listing = await schema_objects_of(client, ref.location if ref is not None else None)

    view_list = listing.views if include_views else []
    matview_list = listing.materialized_views if include_views else []
    view_names, matview_names = {live_key(n) for n in view_list}, {live_key(n) for n in matview_list}

    def _resolve_kind(name: str, default: ObjectKind) -> ObjectKind:
        if live_key(name) in matview_names:
            return "materialized_view"
        if live_key(name) in view_names:
            return "view"
        return default

    objects: list[IngestableObject] = []
    seen: set[tuple[str, bool]] = set()
    parents = {str(child): str(parent) for child, parent in listing.partition_parents.items()}

    def _root(name: str) -> str | None:
        parent = parents.get(str(name))
        hops = 0
        while parent is not None and parent in parents and hops < len(parents):
            parent, hops = parents[parent], hops + 1
        return parent

    def _add(names: list[str], kind: ObjectKind) -> None:
        for name in names:
            if live_key(name) in seen:
                continue
            seen.add(live_key(name))
            objects.append(
                IngestableObject(name=name, kind=_resolve_kind(name, kind), partition_of=_root(name))
            )

    _add(listing.tables, "table")
    if include_views:
        _add(view_list, "view")
        _add(matview_list, "materialized_view")
    return objects


def _collision_sort_key(ref: SchemaRef, obj: IngestableObject) -> tuple:
    """Order-independent winner order: unsanitized name, default schema, schema, object name."""
    is_sanitized = sanitize_dataset_name(obj.name) != obj.name
    return (is_sanitized, not ref.is_default, ref.location.name if ref.location else "", obj.name)


def _resolve_scanned_collisions(
    scanned: list[tuple[SchemaRef, IngestableObject]],
    *,
    multi_schema: bool,
    dialect: SqlDialect,
) -> tuple[
    dict[str, tuple[SchemaRef, IngestableObject]], list[SkippedTable]
]:
    """Pick one winning ``(ref, object)`` per live name across schemas; losers are skipped."""
    groups: dict[str, list[tuple[SchemaRef, IngestableObject]]] = defaultdict(list)
    for ref, obj in scanned:
        groups[obj.name].append((ref, obj))

    winners: dict[str, tuple[SchemaRef, IngestableObject]] = {}
    skipped: list[SkippedTable] = []
    for dataset_name, members in groups.items():
        ordered = sorted(members, key=lambda ro: _collision_sort_key(*ro))
        win_ref, win_obj = ordered[0]
        winners[dataset_name] = (win_ref, win_obj)
        winner_label = (
            win_ref.qualify(win_obj.live_name, dialect=dialect) if multi_schema else win_obj.name
        )
        for ref, obj in ordered[1:]:
            label = (
                render_table_name(parts=[ref.location.name, obj.live_name], dialect=dialect)
                if (multi_schema and ref.location) else obj.name
            )
            skipped.append(
                SkippedTable(
                    table_name=label,
                    kind=obj.kind,
                    reason=(
                        f"name collision: resolves to dataset '{dataset_name}', "
                        f"already taken by '{winner_label}'"
                    ),
                )
            )
    return winners, skipped


# --- Main ingestion ---


def _ingest_probe_attributes(bound: Any) -> dict[str, str]:
    datasource = bound.arguments["datasource"]
    return {"datasource.name": datasource.name, "datasource.type": datasource.type or ""}


def _ingest_outcome(result: "schema_drift.IdempotentIngestResult") -> dict[str, int]:
    added = sum(1 for addition in result.additions if addition.created)
    return {
        "ingest.objects": len(result.objects),
        "ingest.datasets.added": added,
        # The pass also lists unchanged datasets; count only the ones it changed.
        "ingest.datasets.updated": sum(1 for a in result.additions if not a.created and a.has_changes),
        "ingest.datasets.skipped": len(result.skipped),
        "ingest.drift.entries": len(result.to_delete),
        "ingest.errors": len(result.errors),
    }


async def _build_one_dataset(
    *,
    client: SqlClient,
    obj: IngestableObject,
    dataset_name: str,
    ref: SchemaRef,
    data_source: str,
    table_set: set[str],
    dataset_name_by_table: dict[str, str] | None = None,
    internal_tool: str | None = None,
    keys_by_table: dict[str, TableKeys] | None = None,
    default_schema: str | None | _Unread = _UNREAD,
    lost: list[TableKeyReadFailure] | None = None,
    ctx: SchemaContext | None = None,
    foreign_targets: ForeignTargets | None = None,
    scope_schemas: frozenset[str] | None = None,
    skipped_fks: list[SkippedForeignKey] | None = None,
) -> SlayerDataset:
    """Introspect one live object into a dataset; raises on failure.

    A set ``internal_tool`` builds it ``hidden`` with a ``meta.internal_table`` breadcrumb.
    ``keys_by_table`` memoizes each table's keys across the schema's objects; ``lost`` collects failed key reads.
    """
    table = obj.live_name
    sql_table = ref.qualify(table, dialect=dialect_of(client))
    keys_by_table = keys_by_table if keys_by_table is not None else {}
    dataset_relationships = await _generate_relationships(
        client=client,
        source_table=table,
        schema=ref.location.name if ref.location else None,
        table_set=table_set,
        dataset_name_by_table=dataset_name_by_table,
        ref=ref,
        keys_by_table=keys_by_table,
        default_schema=default_schema,
        lost=lost,
        ctx=ctx,
        foreign_targets=foreign_targets,
        scope_schemas=scope_schemas,
        skipped_fks=skipped_fks,
    )
    keys = keys_by_table[obj.name]
    columns = await _introspect_table_columns(
        client=client, table_name=table, ref=ref, primary_key=keys.primary_key,
    )
    columns = await _sqlite_probe_integer_columns(client=client, sql_table=sql_table, columns=columns)
    meta = {"internal_table": internal_tool} if internal_tool else None
    return _fields_to_dataset(
        name=dataset_name,
        fields=columns,
        data_source=data_source,
        sql_table=sql_table,
        relationships=dataset_relationships,
        unique_keys=keys.unique_key_sets,
        dialect=dialect_of(client),
        source_kind=obj.kind,
        hidden=internal_tool is not None,
        meta=meta,
        description=await _safe_get_table_comment(client, table, ref),
        enforces_keys=dialect_of(client).enforces_unique_keys,
        primary_key=keys.primary_key,
    )


async def _fetch_schema_description(
    *,
    client: SqlClient,
    datasource: DatasourceConfig,
    schema: str | None,
) -> str | None:
    """The schema's own description (a BigQuery dataset's), or None."""
    try:
        return await client.schema_description(schema=schema, configured_schema=datasource.schema_name)
    except Exception:  # noqa: BLE001 — a description is optional
        return None


def _requested_list(
    schema: str | None, schemas: list[str] | None
) -> list[str] | None:
    """Merge legacy ``schema`` and ``schemas`` into one requested list (None = default)."""
    if schemas is not None:
        return list(schemas)
    if schema is not None:
        return [schema]
    return None


async def _scan_listing(*, client: SqlClient, ref: SchemaRef, include_views: bool) -> list[IngestableObject]:
    """A scope schema's objects; a missing schema scans empty, so callers name the schemas that exist."""
    try:
        return await list_ingestable_objects(client=client, ref=ref, include_views=include_views)
    except ObjectNotFound:
        return []


@probes.probe(name="ingest.scan.schema", params={"datasource.name": "data_source"})
async def _scan_one_schema(
    *,
    client: SqlClient,
    ref: SchemaRef,
    entries: list[tuple[str, IngestableObject]],
    data_source: str,
    surface_internals: bool,
    ctx: SchemaContext,
    foreign_targets: ForeignTargets | None = None,
    scope_schemas: frozenset[str] | None = None,
    skipped_fks: list[SkippedForeignKey] | None = None,
) -> tuple[list[SlayerDataset], list[SkippedTable], list[InternalTable], list[TableKeyReadFailure]]:
    """Build every winning dataset for one schema, and every failed key read; relationships resolve within this
    schema and to the ``foreign_targets`` of the pass's other schemas."""
    table_set = {obj.live_name for _, obj in entries}
    name_by_object = {obj.name: mn for mn, obj in entries}

    datasets: list[SlayerDataset] = []
    skipped: list[SkippedTable] = []
    internal_tables: list[InternalTable] = []
    keys_by_table: dict[str, TableKeys] = {}
    lost: list[TableKeyReadFailure] = []
    default_schema: str | None | _Unread = _UNREAD
    try:
        default_schema = await client.default_schema() if entries else None
    except Exception:  # noqa: BLE001 — each object then reads it inside its own isolated build
        logger.debug("default-schema read failed; reading it per object", exc_info=True)
    for dataset_name, obj in entries:
        # Classified on the live name; still recorded under ``surface_internals``.
        tool = f"partition of {obj.partition_of}" if obj.partition_of else internal_table_rule(obj.name)
        try:
            datasets.append(
                await _build_one_dataset(
                    client=client,
                    obj=obj,
                    dataset_name=dataset_name,
                    ref=ref,
                    data_source=data_source,
                    table_set=table_set,
                    dataset_name_by_table=name_by_object,
                    internal_tool=None if surface_internals else tool,
                    keys_by_table=keys_by_table,
                    default_schema=default_schema,
                    lost=lost,
                    ctx=ctx,
                    foreign_targets=foreign_targets,
                    scope_schemas=scope_schemas,
                    skipped_fks=skipped_fks,
                )
            )
        except Exception as exc:  # noqa: BLE001 — per-object isolation
            logger.warning(
                "Skipping %s %r in datasource %r: %s",
                obj.kind, obj.name, data_source, exc,
            )
            skipped.append(
                SkippedTable(table_name=obj.name, kind=obj.kind, reason=str(exc))
            )
            continue
        # Only after success: never in both ``skipped`` and ``internal_tables``.
        if tool is not None:
            internal_tables.append(
                InternalTable(
                    table_name=obj.name,
                    dataset_name=dataset_name,
                    tool=tool,
                    kind=obj.kind,
                    hidden=not surface_internals,
                )
            )
    datasets = _with_partition_relationships(
        datasets, entries=entries, keys_by_table=keys_by_table,
        schema=ref.location.name if ref.location is not None else None, skipped_fks=skipped_fks,
    )
    return datasets, skipped, internal_tables, lost


def _with_partition_relationships(
    datasets: list[SlayerDataset],
    *,
    entries: list[tuple[str, IngestableObject]],
    keys_by_table: dict[str, TableKeys],
    schema: str | None,
    skipped_fks: list[SkippedForeignKey] | None,
) -> list[SlayerDataset]:
    """``datasets`` with each partitioned parent also holding the FK relationships declared on its partitions."""
    name_by_object = {obj.name: name for name, obj in entries}
    parent_of = {name: name_by_object.get(obj.partition_of) for name, obj in entries if obj.partition_of}
    parent_object = {name: obj.name for name, obj in entries}
    lifted: dict[str, list[DatasetRelationship]] = defaultdict(list)
    for dataset in datasets:
        parent = parent_of.get(dataset.name)
        if parent is not None:
            lifted[parent].extend(dataset.relationships)
    if not lifted:
        return datasets
    out = []
    for dataset in datasets:
        extra = lifted.get(dataset.name)
        if extra:
            columns = {f.name for f in dataset.fields}
            parent_keys = keys_by_table.get(parent_object.get(dataset.name, ""))
            relationships = list(dataset.relationships)
            seen = {_lift_signature(r) for r in relationships}
            for rel in extra:
                if _lift_signature(rel) in seen or not set(rel.from_columns) <= columns:
                    continue
                seen.add(_lift_signature(rel))
                if rel.to == dataset.name:
                    # A partition's FK to its own parent would make the parent join to itself.
                    if skipped_fks is not None:
                        skipped_fks.append(SkippedForeignKey(
                            table=_qualified(schema, parent_object.get(dataset.name, dataset.name)),
                            columns=list(rel.from_columns),
                            referred=_qualified(schema, rel.to), reason=_SELF_FK_REASON,
                        ))
                    continue
                relationships.append(rel.model_copy(update={"cardinality": _lifted_cardinality(rel, parent_keys)}))
            dataset = dataset.model_copy(update={"relationships": relationships})
        out.append(dataset)
    return out


def _lifted_cardinality(rel: DatasetRelationship, parent_keys: TableKeys | None) -> RelationshipCardinality | None:
    """The cardinality of a lifted relationship: a partition's own unique key does not make the parent unique."""
    if rel.cardinality is None:
        return None
    parent_key_sets = [[_logical_field_name(c) for c in key] for key in _key_sets(parent_keys)] if parent_keys else []
    return infer_structural_cardinality(
        source_unique=is_key_set_unique(key_fields=list(rel.from_columns), unique_key_sets=parent_key_sets),
        target_verified_unique=rel.cardinality in (RelationshipCardinality.ONE_TO_ONE, RelationshipCardinality.MANY_TO_ONE),
    )


def _lift_signature(rel: DatasetRelationship) -> tuple:
    return rel.to, tuple(rel.from_columns), tuple(rel.to_columns)


def _each_once(failures: list[TableKeyReadFailure]) -> list[TableKeyReadFailure]:
    """``failures`` with each location and read once."""
    seen: set[tuple[TableLocation, str]] = set()
    out: list[TableKeyReadFailure] = []
    for failure in failures:
        if (failure.location, failure.read) not in seen:
            seen.add((failure.location, failure.read))
            out.append(failure)
    return out


def _plan_scanned_edges(datasets: list[SlayerDataset]) -> list[SlayerDataset]:
    """The scanned datasets with their FK relationships planned as a first ingest (no stored datasets)."""
    plan = plan_fk_edges(
        datasets={m.name: m.model_copy(update={"relationships": []}) for m in datasets},
        candidates={m.name: m.relationships for m in datasets},
    )
    return [plan.datasets[m.name] for m in datasets]


async def _scan_scope(
    *, client: SqlClient, scope: IngestScope, include_views: bool,
    include_tables: list[str] | None, exclude_tables: list[str] | None,
) -> list[tuple[SchemaRef, IngestableObject]]:
    """Every in-scope object of every schema in ``scope``, with its schema."""
    scanned: list[tuple[SchemaRef, IngestableObject]] = []
    for ref in scope.schemas:
        objs = await _scan_listing(client=client, ref=ref, include_views=include_views)
        scanned.extend(
            (ref, o) for o in objs
            if (not include_tables or o.name in include_tables) and not (exclude_tables and o.name in exclude_tables)
        )
    return scanned


async def _first_schema_description(
    *, client: SqlClient, datasource: DatasourceConfig, scope: IngestScope,
) -> str | None:
    """The first scoped schema's description, for a datasource that has none."""
    if datasource.description:
        return None
    first = scope.schemas[0].location if scope.schemas else None
    return await _fetch_schema_description(
        client=client, datasource=datasource, schema=first.name if first is not None else None,
    )


async def ingest_datasource_report_async(
    datasource: DatasourceConfig,
    *,
    client: SqlClient,
    include_tables: list[str] | None = None,
    exclude_tables: list[str] | None = None,
    schema: str | None = None,
    schemas: list[str] | None = None,
    all_schemas: bool = False,
    include_views: bool = True,
    surface_internals: bool = False,
) -> IngestionScanReport:
    """Introspect ``datasource``, returning datasets plus everything skipped.

    Scope: ``all_schemas`` → ``schemas``/``schema`` → ``datasource.schema_name`` → default.
    ELT bookkeeping is modelled ``hidden`` unless ``surface_internals``, even if in ``include_tables``.
    """
    validate_scope_args(schema=schema, schemas=schemas, all_schemas=all_schemas)
    requested = _requested_list(schema, schemas)

    scope = await resolve_ingest_scope(
        client=client,
        requested=requested,
        all_schemas=all_schemas,
        datasource_schema=datasource.schema_name,
    )
    scanned = await _scan_scope(client=client, scope=scope, include_views=include_views,
                                include_tables=include_tables, exclude_tables=exclude_tables)
    all_objects = [obj for _, obj in scanned]
    winners, skipped = _resolve_scanned_collisions(
        scanned, multi_schema=len(scope.schemas) > 1, dialect=dialect_of(client)
    )

    by_schema: dict[SchemaRef, list[tuple[str, IngestableObject]]] = {}
    for dataset_name, (ref, obj) in winners.items():
        by_schema.setdefault(ref, []).append((dataset_name, obj))

    datasets: list[SlayerDataset] = []
    internal_tables: list[InternalTable] = []
    lost: list[TableKeyReadFailure] = []
    skipped_fks: list[SkippedForeignKey] = []
    foreign_targets = foreign_targets_of(winners, ctx=scope.ctx) if len(by_schema) > 1 else None
    scope_schemas = frozenset(scope.ctx.schema_key(r.location.name) for r in scope.schemas if r.location is not None)
    for ref, entries in by_schema.items():
        m, s, i, k = await _scan_one_schema(
            client=client,
            ref=ref,
            entries=entries,
            data_source=datasource.name,
            surface_internals=surface_internals,
            ctx=scope.ctx,
            foreign_targets=foreign_targets,
            scope_schemas=scope_schemas,
            skipped_fks=skipped_fks,
        )
        datasets.extend(m)
        skipped.extend(s)
        internal_tables.extend(i)
        lost.extend(k)

    return IngestionScanReport(
        renamed_fields=_renamed_fields(datasets),
        datasets=_plan_scanned_edges(datasets),
        skipped=skipped,
        objects=all_objects,
        internal_tables=internal_tables,
        schema_description=await _first_schema_description(client=client, datasource=datasource, scope=scope),
        other_schemas=scope.other_schemas,
        skipped_schemas=scope.skipped,
        key_read_failures=_each_once(lost),
        skipped_foreign_keys=skipped_fks,
    )


async def ingest_datasource_async(
    datasource: DatasourceConfig,
    *,
    client: SqlClient,
    include_tables: list[str] | None = None,
    exclude_tables: list[str] | None = None,
    schema: str | None = None,
    schemas: list[str] | None = None,
    all_schemas: bool = False,
    include_views: bool = True,
    surface_internals: bool = False,
) -> list[SlayerDataset]:
    """Datasets only, for callers that don't need the skip report."""
    return (await ingest_datasource_report_async(
        datasource=datasource,
        client=client,
        include_tables=include_tables,
        exclude_tables=exclude_tables,
        schema=schema,
        schemas=schemas,
        all_schemas=all_schemas,
        include_views=include_views,
        surface_internals=surface_internals,
    )).datasets


def _run_through(client: SqlClient, work: Awaitable[_T]) -> _T:
    """Run ``work`` synchronously, releasing ``client`` after."""

    async def _run() -> _T:
        try:
            return await work
        finally:
            await client.aclose()

    return run_sync(_run())


def ingest_datasource_report(
    datasource: DatasourceConfig,
    include_tables: list[str] | None = None,
    exclude_tables: list[str] | None = None,
    schema: str | None = None,
    schemas: list[str] | None = None,
    all_schemas: bool = False,
    include_views: bool = True,
    surface_internals: bool = False,
    *,
    client: SqlClient,
) -> IngestionScanReport:
    """Synchronous ``ingest_datasource_report_async``."""
    return _run_through(client, ingest_datasource_report_async(
        datasource, client=client, include_tables=include_tables, exclude_tables=exclude_tables, schema=schema,
        schemas=schemas, all_schemas=all_schemas, include_views=include_views, surface_internals=surface_internals,
    ))


def ingest_datasource(
    datasource: DatasourceConfig,
    include_tables: list[str] | None = None,
    exclude_tables: list[str] | None = None,
    schema: str | None = None,
    schemas: list[str] | None = None,
    all_schemas: bool = False,
    include_views: bool = True,
    surface_internals: bool = False,
    *,
    client: SqlClient,
) -> list[SlayerDataset]:
    """Synchronous ``ingest_datasource_async``."""
    return _run_through(client, ingest_datasource_async(
        datasource, client=client, include_tables=include_tables, exclude_tables=exclude_tables, schema=schema,
        schemas=schemas, all_schemas=all_schemas, include_views=include_views, surface_internals=surface_internals,
    ))


# --- Idempotent re-ingestion ---


def _is_auto_default_integer_format(fmt: NumberFormat | None) -> bool:
    """Whether ``fmt`` is the auto-ingested plain INTEGER format (no precision/symbol)."""
    if fmt is None:
        return False
    if fmt.type != NumberFormatType.INTEGER:
        return False
    return fmt.precision is None and fmt.symbol is None


def _format_for_widened_type(verdict: DataType) -> NumberFormat | None:
    """Return the auto-default format for a probed widening verdict."""
    if verdict is DataType.FLOAT:
        return NumberFormat(type=NumberFormatType.FLOAT)
    return None  # TEXT clears format


def _merge_persisted_field_with_probe(
    *,
    persisted_col: DatasetField,
    fresh_col: DatasetField | None,
    dataset_name: str,
    sqlite_widen_enabled: bool,
) -> tuple[DatasetField, bool]:
    """``(merged_column, did_widen)``: widen a persisted INT to a probed DOUBLE/TEXT (SQLite only)."""
    if not (
        sqlite_widen_enabled
        and fresh_col is not None
        and persisted_col.datatype is DataType.INTEGER
        and fresh_col.datatype is not None
        and fresh_col.datatype.kind in (TypeKind.DOUBLE, TypeKind.TEXT)
    ):
        return persisted_col, False
    widened = fresh_col.datatype

    updates: dict[str, Any] = {"datatype": widened}
    if _is_auto_default_integer_format(persisted_col.format):
        updates["format"] = _format_for_widened_type(widened)
    else:
        logger.info(
            "Custom format on %s.%s preserved on SQLite probe widening "
            "(persisted INT -> %s). Review whether the format still applies.",
            dataset_name,
            persisted_col.name,
            widened.value,
        )
    return persisted_col.model_copy(update=updates), True


def _relationship_sig(j: DatasetRelationship) -> tuple:
    return (j.to, tuple(sorted((p[0], p[1]) for p in j.column_pairs)))


def _repair_legacy_relationship_targets(
    persisted: SlayerDataset, fresh: SlayerDataset,
) -> tuple[SlayerDataset, bool]:
    """Rewrite legacy relationship targets that name the live object instead of the dataset.

    Requires a full signature match against a fresh relationship, so hand-authored relationships never move.
    """
    fresh_sigs = {_relationship_sig(j) for j in fresh.relationships}
    claimed = {
        j.to for j in persisted.relationships
        if sanitize_dataset_name(j.to) == j.to
    }
    repaired = False
    relationships: list[DatasetRelationship] = []
    for j in persisted.relationships:
        candidate = sanitize_dataset_name(j.to)
        renamed = j.model_copy(update={"to": candidate})
        if (
            candidate != j.to
            and candidate not in claimed
            and _relationship_sig(renamed) in fresh_sigs
        ):
            relationships.append(renamed)
            claimed.add(candidate)
            repaired = True
        else:
            relationships.append(j)
    if not repaired:
        return persisted, False
    return persisted.model_copy(update={"relationships": relationships}), True


def _merge_stored_relationships(
    persisted: SlayerDataset, fresh: SlayerDataset,
) -> tuple[list[DatasetRelationship], bool]:
    """Stored relationships with legacy targets repaired and unset ``cardinality`` filled from the matching fresh one."""
    persisted, changed = _repair_legacy_relationship_targets(persisted=persisted, fresh=fresh)
    fresh_by_sig = {_relationship_sig(j): j for j in fresh.relationships}
    relationships: list[DatasetRelationship] = []
    for pj in persisted.relationships:
        fj = fresh_by_sig.get(_relationship_sig(pj))
        if pj.cardinality is None and fj is not None and fj.cardinality is not None:
            relationships.append(pj.model_copy(update={"cardinality": fj.cardinality}))
            changed = True
        else:
            relationships.append(pj)
    return relationships, changed


class AdditiveMergeResult(BaseModel):
    """Outcome of :func:`_additive_merge_existing`."""

    merged: SlayerDataset
    new_fields: list[str] = Field(default_factory=list)
    widened_fields: list[str] = Field(default_factory=list)
    kind_changed: bool = False
    #: A metadata-only fill (relationship cardinality / field unique) that still
    #: has to be saved even when no field or relationship was added.
    metadata_changed: bool = False
    #: Existing fields whose empty description was filled from a
    #: DB comment, and whether the dataset-level description was filled.
    described_fields: list[str] = Field(default_factory=list)
    dataset_described: bool = False

    @property
    def has_changes(self) -> bool:
        return bool(
            self.new_fields or self.widened_fields or self.kind_changed or self.metadata_changed
            or self.described_fields or self.dataset_described
        )


def _retyped_list(*, persisted: DatasetField, fresh: DatasetField) -> DatasetField | None:
    """A stored non-list field whose live column is a list, re-typed to it (live_schema P1's exception); a stored list's
    UNKNOWN elements re-inferred for an untyped live list (Snowflake ``ARRAY``, Redshift ``SUPER``). ``None`` when
    nothing changes."""
    if fresh.datatype is not DataType.ARRAY:
        return None
    if persisted.datatype is not DataType.ARRAY:
        return persisted.model_copy(update={
            "datatype": DataType.ARRAY, "element_type": fresh.element_type, "db_type": fresh.db_type,
            # Scalar-only settings; a temporal granularity would fail the list's validation.
            "granularity": None, "format": None, "time_zone": None,
            "allowed_aggregations": [
                a for a in persisted.allowed_aggregations or () if a in DEFAULT_AGGREGATIONS_BY_TYPE[DataType.ARRAY]
            ] or None,
        })
    inferred = (fresh.db_type or "").strip().upper() in UNTYPED_LIST_TYPES
    known = fresh.element_type is not None and not fresh.element_type.is_opaque
    if persisted.datatype is DataType.ARRAY and kind_of(persisted.element_type) is TypeKind.UNKNOWN and inferred and known:
        return persisted.model_copy(update={"element_type": fresh.element_type})
    return None


def _retyped_instant(*, persisted: DatasetField, fresh: DatasetField) -> DatasetField | None:
    """A stored ``DateTime`` field whose live column holds instants, re-typed ``DateTimeTz`` (live_schema P1's
    exception); a source zone does not apply to an instant. ``None`` when nothing changes."""
    if persisted.datatype is not DataType.DATETIME or fresh.datatype is not DataType.DATETIME_TZ:
        return None
    return persisted.model_copy(update={"datatype": DataType.DATETIME_TZ, "time_zone": None})


def _retyped_time_of_day(*, persisted: DatasetField, fresh: DatasetField) -> DatasetField | None:
    """A stored field of another type whose live column is a time of day, re-typed ``Time`` (live_schema P1's
    exception); a setting only its old type takes is dropped. ``None`` when nothing changes."""
    if fresh.datatype is not DataType.TIME or persisted.datatype in (DataType.TIME, DataType.ARRAY):
        return None
    return persisted.model_copy(update={
        "datatype": DataType.TIME, "granularity": None, "time_zone": None,
        "allowed_aggregations": [
            a for a in persisted.allowed_aggregations or () if a in DEFAULT_AGGREGATIONS_BY_TYPE[DataType.TIME]
        ] or None,
    })


def _merge_one_field(
    *,
    persisted_col: DatasetField,
    fresh_col: DatasetField | None,
    dataset_name: str,
    sqlite_widen_enabled: bool,
    time_axis: bool = False,
) -> tuple[DatasetField, bool, bool]:
    """Merge one persisted field against its fresh one → ``(merged, did_widen, described)``;
    ``time_axis``: the field is its dataset's default time dimension, never re-typed to a time of day."""
    merged_col, did_widen = _merge_persisted_field_with_probe(
        persisted_col=persisted_col,
        fresh_col=fresh_col,
        dataset_name=dataset_name,
        sqlite_widen_enabled=sqlite_widen_enabled,
    )
    described = False
    if fresh_col is not None:
        retyped = None
        if _reads(persisted_col, fresh_col):
            retyped = (_retyped_list(persisted=merged_col, fresh=fresh_col)
                       or _retyped_instant(persisted=merged_col, fresh=fresh_col)
                       or (None if time_axis else _retyped_time_of_day(persisted=merged_col, fresh=fresh_col)))
        if retyped is not None:
            merged_col, did_widen = retyped, True
        if fresh_col.description and not merged_col.description:
            merged_col = merged_col.model_copy(
                update={"description": fresh_col.description}
            )
            described = True
    return merged_col, did_widen, described


class _FieldsMerge(BaseModel):
    """The persisted fields merged with the live columns they read."""

    fields: list[DatasetField]
    #: Each fresh field's merged field, where the persisted field reads its live column.
    reading: dict[str, str] = Field(default_factory=dict)
    widened: list[str] = Field(default_factory=list)
    described: list[str] = Field(default_factory=list)
    metadata_changed: bool = False


def _spelling(field: DatasetField) -> str:
    return field.physical_name if field.is_base else field.name


def _reads(persisted_col: DatasetField, fresh_col: DatasetField) -> bool:
    """Whether ``persisted_col`` reads the live column ``fresh_col``: key metadata describes only that one."""
    return persisted_col.is_base and persisted_col.physical_name == _spelling(fresh_col)


def _live_key_lands_whole(*, persisted: SlayerDataset, fresh: SlayerDataset, live_name: dict[str, str]) -> bool:
    """Whether a keyless dataset takes the live primary key: each member is a stored base field reading it, or new."""
    if persisted.primary_key:
        return False
    readers = {c.physical_name for c in persisted.fields if c.is_base}
    matched = {c.name for c in persisted.fields} | set(live_name.values())
    key = [c for c in fresh.fields if c.name in fresh.primary_key]
    return bool(key) and all(
        _spelling(c) in readers or (c.name not in matched and _spelling(c) not in matched) for c in key
    )


def _merge_persisted_fields(
    *, persisted: SlayerDataset, fresh: SlayerDataset, live_name: dict[str, str], sqlite_widen_enabled: bool,
) -> _FieldsMerge:
    """Each persisted field merged with the live column of its spelling."""
    fresh_by_spelling = {_spelling(c): c for c in fresh.fields}
    axis = default_time_field(persisted)
    out = _FieldsMerge(fields=[])
    for persisted_col in persisted.fields:
        fresh_col = fresh_by_spelling.get(live_name[persisted_col.name])
        merged_col, did_widen, described = _merge_one_field(
            persisted_col=persisted_col,
            fresh_col=fresh_col,
            dataset_name=persisted.name,
            sqlite_widen_enabled=sqlite_widen_enabled,
            time_axis=axis is not None and axis.name == persisted_col.name,
        )
        if fresh_col is not None and _reads(persisted_col, fresh_col):
            out.reading[fresh_col.name] = merged_col.name
        out.fields.append(merged_col)
        if described:
            out.described.append(persisted_col.name)
        if did_widen:
            out.widened.append(persisted_col.name)
    return out


def _case_free_new_fields(fields: list[DatasetField], *, taken: list[str], dataset: str) -> list[DatasetField]:
    """``fields``, each whose name a dataset name takes in another case renamed ``<name>_<n>`` (smallest free n)."""
    out: list[DatasetField] = []
    for field in fields:
        name, n = field.name, 2
        while name_taken(name, taken):
            name, n = f"{field.name}_{n}", n + 1
        if name != field.name:
            logger.warning("dataset %r: live column %r differs from a dataset name only in case; ingested as %r",
                           dataset, field.name, name)
            field = field.model_copy(update={"name": name, "expression": field.expression or field.name})
        taken.append(name)
        out.append(field)
    return out


def _additive_merge_existing(
    *,
    persisted: SlayerDataset,
    fresh: SlayerDataset,
    sqlite_widen_enabled: bool = False,
) -> AdditiveMergeResult:
    """Merge ``fresh`` into ``persisted`` additively: existing entries are never overwritten.

    Exceptions: SQLite INT→DOUBLE/TEXT widening, a TEXT field re-typed to its live list, empty-field
    gap-fills, and a non-None ``source_kind`` refresh.
    """
    persisted_names = {c.name for c in persisted.fields}
    # A live column matches the persisted field it is the physical spelling of, else the one named like it.
    live_name = {
        c.name: c.physical_name if c.is_base and c.physical_name not in persisted_names - {c.name} else c.name
        for c in persisted.fields
    }
    # The primary key is gap-filled whole or not at all; a key the dataset has is never changed.
    fill_key = _live_key_lands_whole(persisted=persisted, fresh=fresh, live_name=live_name)
    field_merge = _merge_persisted_fields(
        persisted=persisted, fresh=fresh, live_name=live_name, sqlite_widen_enabled=sqlite_widen_enabled,
    )
    merged_fields = field_merge.fields

    matched = persisted_names | set(live_name.values())
    fresh_new = [c for c in fresh.fields if c.name not in matched and _spelling(c) not in matched]
    new_cols = _case_free_new_fields(
        fresh_new, taken=[*(c.name for c in merged_fields), *(m.name for m in persisted.metrics if m.name)],
        dataset=persisted.name,
    )
    merged_fields.extend(new_cols)
    new_field_names = [c.name for c in new_cols]
    reading = {**field_merge.reading, **{f.name: c.name for f, c in zip(fresh_new, new_cols)}}
    primary_key, unique_keys = _merged_keys(persisted=persisted, fresh=fresh, reading=reading, fill_key=fill_key)

    merged_relationships, relationships_metadata_changed = _merge_stored_relationships(
        persisted=persisted, fresh=fresh
    )
    enforced_keys = _merged_enforced_keys(persisted=persisted, fresh=fresh, merged_fields=merged_fields,
                                          declared=[*([primary_key] if primary_key else []), *unique_keys])
    enforced_not_null = _merged_enforced_not_null(persisted=persisted, fresh=fresh, merged_fields=merged_fields,
                                                  primary_key=primary_key, unique_keys=unique_keys)
    metadata_changed = (relationships_metadata_changed or enforced_keys != persisted.enforced_keys
                        or enforced_not_null != persisted.enforced_not_null
                        or (primary_key, unique_keys) != (persisted.primary_key, persisted.unique_keys))

    kind_changed = (
        fresh.source_kind is not None
        and fresh.source_kind != persisted.source_kind
    )

    dataset_described = bool(fresh.description) and not persisted.description

    if not (
        new_field_names
        or field_merge.widened
        or kind_changed
        or metadata_changed
        or field_merge.described
        or dataset_described
    ):
        return AdditiveMergeResult(merged=persisted)

    update: dict[str, Any] = {"fields": merged_fields, "relationships": merged_relationships,
                              "enforced_keys": enforced_keys, "enforced_not_null": enforced_not_null,
                              "primary_key": primary_key, "unique_keys": unique_keys}
    if kind_changed:
        update["source_kind"] = fresh.source_kind
    if dataset_described:
        update["description"] = fresh.description

    return AdditiveMergeResult(
        merged=persisted.model_copy(update=update),
        new_fields=new_field_names,
        widened_fields=field_merge.widened,
        kind_changed=kind_changed,
        metadata_changed=metadata_changed,
        described_fields=field_merge.described,
        dataset_described=dataset_described,
    )


def _merged_keys(*, persisted: SlayerDataset, fresh: SlayerDataset, reading: dict[str, str],
                 fill_key: bool) -> tuple[list[str], list[list[str]]]:
    """``persisted``'s keys plus each fresh key whose members all read a merged field (``reading``: fresh field to
    merged field): the primary key only when ``fill_key``; none removed."""
    primary = list(persisted.primary_key)
    if fill_key and all(n in reading for n in fresh.primary_key):
        primary = [reading[n] for n in fresh.primary_key]
    unique = [list(k) for k in persisted.unique_keys]
    for key in fresh.unique_keys:
        mapped = [reading[n] for n in key if n in reading]
        if len(mapped) == len(key) and sorted(mapped) not in [sorted(k) for k in [primary, *unique]]:
            unique.append(mapped)
    return primary, unique


def _merged_enforced_keys(
    *, persisted: SlayerDataset, fresh: SlayerDataset, merged_fields: list[DatasetField],
    declared: list[list[str]],
) -> list[list[str]]:
    """``persisted``'s enforced keys plus each fresh one that names a ``declared`` key of the merged fields; none
    removed."""
    columns = {c.name: c.physical_name for c in merged_fields if c.is_base}
    live = {c.name: _spelling(c) for c in fresh.fields}
    out = [list(k) for k in persisted.enforced_keys]
    for key in fresh.enforced_keys:
        enforced = sorted(live.get(n, n) for n in key)
        for names in (sorted(k) for k in declared):
            if all(n in columns for n in names) and sorted(columns[n] for n in names) == enforced and \
                    all(sorted(k) != names for k in out):
                out.append(names)
    return out


def _merged_enforced_not_null(
    *, persisted: SlayerDataset, fresh: SlayerDataset, merged_fields: list[DatasetField], primary_key: list[str],
    unique_keys: list[list[str]],
) -> list[str]:
    """``persisted``'s enforced non-null entries plus each merged unique-key member outside the primary key that reads,
    unfiltered, a column a fresh entry names; none removed."""
    live = {c.name: _spelling(c) for c in fresh.fields}
    members = {n for k in unique_keys for n in k} - set(primary_key)
    out = list(persisted.enforced_not_null)
    for name in fresh.enforced_not_null:
        spelling = live.get(name, name)
        out.extend(c.name for c in merged_fields if c.is_physical_reader and c.physical_name == spelling
                   and c.name in members and c.name not in out)
    return out


class _TableMerge(BaseModel):
    """One fresh table merged into its stored dataset, before FK edges are planned."""

    table_name: str
    fresh: SlayerDataset
    base: SlayerDataset  # stored relationships only; the edge plan adds the fresh FKs
    created: bool = False
    merge: AdditiveMergeResult | None = None
    sql_table_change: str | None = None
    kind_change: str | None = None

    @property
    def changed(self) -> bool:
        return self.created or self.sql_table_change is not None or (self.merge is not None and self.merge.has_changes)


def _qualifier_repair_allowed(
    *,
    bare_name: str,
    fresh_schema: str | None,
    default_schema_name: str | None,
    default_objects: list[str] | None,
    schema_ctx: SchemaContext,
) -> bool:
    """May a persisted BARE dataset be healed to a fresh QUALIFIED ``sql_table``?

    Always for a default-schema twin; for another schema only if the bare name
    isn't a default-schema table. Unknown membership fails closed. Names compare by ``schema_ctx``.
    """
    if (fresh_schema is not None and default_schema_name is not None
            and schema_ctx.schema_key(fresh_schema) == schema_ctx.schema_key(default_schema_name)):
        return True
    if default_objects is None:
        return False
    default = {schema_ctx.object_key(o, location=None) for o in default_objects}
    return schema_ctx.object_key(bare_name, location=None) not in default


def _merge_one_table(
    *,
    table_name: str,
    fresh: SlayerDataset,
    persisted: SlayerDataset | None,
    datasource: DatasourceConfig,
    default_schema_name: str | None = None,
    default_objects: list[str] | None = None,
    schema_ctx: SchemaContext | None = None,
) -> _TableMerge | SkippedTable | None:
    """Merge one fresh dataset into its stored twin (``None``: a sql/query-backed dataset, left alone).

    A stored spelling of the fresh table (by ``schema_ctx``'s identity) is kept; a BARE persisted ``sql_table`` of
    another is healed to the qualified one when safe; a qualified one is never rewritten.
    """
    if persisted is None:
        return _TableMerge(
            table_name=table_name, fresh=fresh, base=fresh.model_copy(update={"relationships": []}), created=True,
        )
    dialect = dialect_for_ds_type(datasource.type)
    stored_table, fresh_table = persisted.source_table(dialect), fresh.source_table(dialect)
    if stored_table is None:
        return None

    sql_table_change: str | None = None
    if (
        fresh_table
        and stored_table != fresh_table
        and not _same_table(stored_table, fresh_table, schema_ctx=schema_ctx)
    ):
        persisted_at = sql_table_location(stored_table, dialect=dialect)
        fresh_at = sql_table_location(fresh_table, dialect=dialect)
        if persisted_at.schema_name is not None:
            # A differently qualified twin is a different physical table.
            return SkippedTable(
                table_name=stored_table,
                reason=(
                    f"kept qualified {stored_table!r}: the fresh "
                    f"{fresh_table!r} is a different physical table"
                ),
            )
        if not _qualifier_repair_allowed(
            bare_name=persisted_at.name,
            fresh_schema=fresh_at.schema_name if fresh_at.catalog is None else None,
            default_schema_name=default_schema_name,
            default_objects=default_objects,
            schema_ctx=schema_ctx or SchemaContext(ds_type=datasource.type),
        ):
            return SkippedTable(
                table_name=stored_table,
                reason=(
                    f"kept unqualified {stored_table!r}: the fresh "
                    f"{fresh_table!r} is a different physical table"
                ),
            )
        sql_table_change = f"{stored_table} → {fresh_table}"
        persisted = persisted.with_source(fresh.source)

    outcome = _additive_merge_existing(
        persisted=persisted,
        fresh=fresh,
        sqlite_widen_enabled=dialect_for_ds_type(datasource.type).probes_integer_affinity,
    )
    kind_change = None
    if outcome.kind_changed:
        kind_change = f"{persisted.source_kind or 'unknown'} → {fresh.source_kind}"
    return _TableMerge(
        table_name=table_name, fresh=fresh, base=outcome.merged, merge=outcome,
        sql_table_change=sql_table_change, kind_change=kind_change,
    )


def _same_table(stored: str, fresh: str, *, schema_ctx: SchemaContext | None) -> bool:
    """Whether two ``sql_table`` spellings name one table."""
    if schema_ctx is None:
        return False
    identity = schema_ctx.table_identity(stored)
    return identity is not None and identity == schema_ctx.table_identity(fresh)


def _bare_table_name(sql_table: str, *, dialect: SqlDialect) -> str:
    """The live object a ``sql_table`` names, without its schema."""
    return sql_table_location(sql_table, dialect=dialect).name


def _table_identity(sql_table: str | None, *, schema_ctx: SchemaContext) -> TableIdentity | None:
    return None if not sql_table else schema_ctx.table_identity(sql_table)


async def _stored_sanitized_identity_map(
    *,
    storage: StorageBackend,
    datasource: DatasourceConfig,
    schema_ctx: SchemaContext,
    failures: DocumentLoadFailures,
) -> tuple[set[str], dict[str, TableIdentity | None]]:
    """Stored dataset names for ``datasource`` plus each loadable one's live-object identity."""
    identities = await storage._list_all_dataset_identities()
    stored_names = {n for d, n in identities if d == datasource.name}
    stored_identity: dict[str, TableIdentity | None] = {
        m.name: _table_identity(m.source_table(dialect_for_ds_type(datasource.type)), schema_ctx=schema_ctx)
        for m in failures.skip(await storage.load_datasets(data_source=datasource.name))
    }
    return stored_names, stored_identity


def _sanitized_rename_map(
    *,
    fresh_by_name: dict[str, "SlayerDataset"],
    stored_names: set[str],
    stored_identity: dict[str, TableIdentity | None],
    schema_ctx: SchemaContext,
) -> dict[str, str]:
    """Map each fresh name onto a stored sanitized spelling of the SAME live object."""
    rename_map: dict[str, str] = {}
    for name, fresh in fresh_by_name.items():
        if name in stored_names:
            continue  # exact stored dataset — additive pass matches it directly
        sanitized = sanitize_dataset_name(name)
        if sanitized == name or sanitized not in stored_names:
            continue
        if sanitized in fresh_by_name:
            continue  # sanitized spelling is a distinct live object — don't collapse
        fresh_identity = _table_identity(fresh.source_table(schema_ctx.dialect), schema_ctx=schema_ctx)
        if fresh_identity is not None and stored_identity.get(sanitized) == fresh_identity:
            rename_map[name] = sanitized
    return rename_map


async def _adopt_stored_sanitized_names(
    *,
    fresh_by_name: dict[str, "SlayerDataset"],
    storage: StorageBackend,
    datasource: DatasourceConfig,
    schema_ctx: SchemaContext,
    failures: DocumentLoadFailures,
) -> tuple[dict[str, "SlayerDataset"], dict[str, str]]:
    """Rename fresh ``a__b`` datasets onto a stored sanitized ``a_b`` of the same object.

    Renames cascade into relationship targets; returns ``(adopted_models, rename_map)``.
    """
    stored_names, stored_identity = await _stored_sanitized_identity_map(
        storage=storage, datasource=datasource, schema_ctx=schema_ctx, failures=failures,
    )
    rename_map = _sanitized_rename_map(
        fresh_by_name=fresh_by_name, stored_names=stored_names, stored_identity=stored_identity,
        schema_ctx=schema_ctx,
    )
    if not rename_map:
        return fresh_by_name, {}

    adopted: dict[str, "SlayerDataset"] = {}
    for name, fresh in fresh_by_name.items():
        new_name = rename_map.get(name, name)
        relationships = [
            j.model_copy(update={"to": rename_map[j.to]})
            if j.to in rename_map else j
            for j in fresh.relationships
        ]
        updates: dict = {}
        if new_name != name:
            updates["name"] = new_name
        if relationships != fresh.relationships:
            updates["relationships"] = relationships
        adopted[new_name] = fresh.model_copy(update=updates) if updates else fresh
    return adopted, rename_map


async def _retype_sql_datasets(
    *, datasource: DatasourceConfig, storage: StorageBackend, client: SqlClient, failures: DocumentLoadFailures,
) -> tuple[dict[str, list[str]], dict[str, str]]:
    """Re-type each stored ``sql``-mode dataset's stale non-list fields to the lists its query returns (live_schema P2):
    ``({dataset: re-typed fields}, {dataset: error})``."""
    retyped: dict[str, list[str]] = {}
    errors: dict[str, str] = {}
    # A parameterized query only runs with its variables bound.
    dialect = dialect_for_ds_type(datasource.type)
    sql_datasets = [
        m for m in failures.skip(await storage.load_datasets(data_source=datasource.name))
        if (query := m.source_query(dialect)) is not None and not any(extract_variable_refs(query))
    ]
    if not sql_datasets:
        return retyped, errors
    for dataset in sql_datasets:
        try:
            types = await sql_result_types(sql=dataset.source_query(dialect) or "", client=client)
            # Re-read after the slow trial so a concurrent edit is not reverted.
            current = await storage.get_dataset(dataset.name, data_source=datasource.name)
            if current is None or current.source_query(dialect) != dataset.source_query(dialect):
                continue
            updated, fields = retyped_sql_fields(current, lists=types.lists)
            if fields:
                await storage.save_dataset(updated)
                retyped[dataset.name] = fields
        except Exception as exc:  # noqa: BLE001 — one dataset's failure must not abort the pass
            errors[dataset.name] = f"sql-mode re-type: {exc}"
    return retyped, errors


async def _scoped_datasets_for_validation(
    *,
    storage: StorageBackend,
    datasource: DatasourceConfig,
    in_scope_table_names: set[str],
    failures: DocumentLoadFailures,
) -> list[SlayerDataset]:
    """Persisted datasets to validate: in-scope ``sql_table`` datasets plus all sql/query-backed ones."""
    dialect = dialect_for_ds_type(datasource.type)
    return [
        m for m in failures.skip(await storage.load_datasets(data_source=datasource.name))
        if (table := m.source_table(dialect)) is None or _bare_table_name(table, dialect=dialect) in in_scope_table_names
    ]


async def _effective_hidden_internals(
    *,
    candidates: list[InternalTable],
    datasource: DatasourceConfig,
    storage: StorageBackend,
    failures: DocumentLoadFailures,
) -> list[InternalTable]:
    """Narrow scan-time internal classifications to datasets actually hidden in storage."""
    effective: list[InternalTable] = []
    for entry in candidates:
        try:
            persisted = await storage.get_dataset(
                entry.dataset_name, data_source=datasource.name
            )
        except StoredDocumentLoadError as exc:
            failures.record(exc)
            continue
        except Exception as exc:  # noqa: BLE001 — reporting must not fail ingest
            logger.debug(
                "hidden-internal re-check failed for %r: %s", entry.dataset_name, exc
            )
            continue
        if persisted is not None and persisted.hidden:
            effective.append(entry)
    return effective


async def _default_schema_membership(
    client: SqlClient, *, ctx: SchemaContext,
) -> tuple[str | None, list[str] | None]:
    """The default schema's name and its objects' live names (``None`` if listing failed)."""
    ref = await default_schema_ref(client, ctx=ctx)
    try:
        objs = await list_ingestable_objects(client=client, ref=ref, include_views=True)
        names: list[str] | None = [o.live_name for o in objs]
    except Exception:  # noqa: BLE001 — unknown membership → fail closed
        names = None
    return (ref.location.name if ref.location else None), names


def _schema_hint_message(other_schemas: list[str]) -> str | None:
    """Hint offering schemas discovered but not ingested this pass."""
    if not other_schemas:
        return None
    return (
        "Other schemas are available and were not ingested: "
        + ", ".join(other_schemas)
        + ". Re-run with --schema <name> or --all-schemas to include them."
    )


def _merge_fresh_tables(
    *,
    fresh_by_name: dict[str, SlayerDataset],
    stored: dict[str, SlayerDataset],
    unloadable: set[str],
    datasource: DatasourceConfig,
    default_schema_name: str | None,
    default_objects: list[str] | None,
    schema_ctx: SchemaContext | None = None,
) -> tuple[dict[str, _TableMerge], list[SkippedTable]]:
    """Merge every fresh dataset into storage's view."""
    merges: dict[str, _TableMerge] = {}
    skipped: list[SkippedTable] = []
    for table_name, fresh in fresh_by_name.items():
        if table_name in unloadable:
            continue
        outcome = _merge_one_table(
            table_name=table_name, fresh=fresh, persisted=stored.get(table_name), datasource=datasource,
            default_schema_name=default_schema_name, default_objects=default_objects, schema_ctx=schema_ctx,
        )
        if isinstance(outcome, SkippedTable):
            skipped.append(outcome)
        elif outcome is not None:
            merges[table_name] = outcome
    return merges, skipped


def _addition_fields(*, merge: _TableMerge, final: SlayerDataset, plan: FkEdgePlan) -> dict[str, Any]:
    """``DatasetAddition`` fields for one merged table."""
    added = final.relationships if merge.created else plan.added.get(final.name, [])
    fields: dict[str, Any] = {
        "dataset_name": merge.table_name,
        "new_relationships": [edge_reference(dataset=final, relationship=j) for j in added],
        "named_relationships": plan.named.get(final.name, []),
        "source_kind": final.source_kind,
    }
    if merge.created:
        return fields | {
            "created": True,
            "new_fields": [c.name for c in final.fields],
            "described_fields": [c.name for c in final.fields if c.description],
            "dataset_described": bool(final.description),
        }
    assert merge.merge is not None
    return fields | {
        "new_fields": merge.merge.new_fields,
        "widened_fields": merge.merge.widened_fields,
        "kind_change": merge.kind_change,
        "described_fields": merge.merge.described_fields,
        "dataset_described": merge.merge.dataset_described,
        "metadata_changed": merge.merge.metadata_changed,
        "sql_table_change": merge.sql_table_change,
    }


@probes.probe(name="ingest.merge", extract=_ingest_probe_attributes)
async def _run_additive_pass(
    *,
    fresh_by_name: dict[str, SlayerDataset],
    datasource: DatasourceConfig,
    storage: StorageBackend,
    default_schema_name: str | None,
    default_objects: list[str] | None,
    failures: DocumentLoadFailures,
    client: SqlClient,
    schema_ctx: SchemaContext,
):
    """Save / merge every fresh dataset, FK edges planned datasource-wide → ``(additions, errors, merge_skipped,
    broken_dependents)``.

    Every name is computed before the first save, and name-only updates save first; the stored definitions a
    list re-type breaks are checked before it is saved.
    """
    loaded, unloaded = await storage.load_datasets(data_source=datasource.name)
    stored = {m.name: m for m in failures.skip((loaded, unloaded))}
    merges, merge_skipped = _merge_fresh_tables(
        fresh_by_name=fresh_by_name, stored=stored, unloadable={e.name for e in unloaded},
        datasource=datasource, default_schema_name=default_schema_name, default_objects=default_objects,
        schema_ctx=schema_ctx,
    )
    plan = plan_fk_edges(
        datasets={**stored, **{n: m.base for n, m in merges.items()}},
        candidates={n: m.fresh.relationships for n, m in merges.items()},
    )

    name_only = [n for n, v in plan.named.items() if not plan.added.get(n) and not (n in merges and merges[n].changed)]
    rest = [n for n in merges if n not in name_only and (merges[n].changed or plan.added.get(n) or plan.named.get(n))]
    found = await dependents.broken_dependents(
        datasource=datasource, storage=storage, client=client, stored=list(stored.values()),
        retyped=[plan.datasets[n] for n in rest if n in stored],
    )
    saved = await storage.save_datasets([plan.datasets[name] for name in [*name_only, *rest]], failures=failures)
    errors = [schema_drift.IngestionError(dataset_name=f.name, data_source=datasource.name, error=str(f.error))
              for f in saved]
    failed = {e.dataset_name for e in errors}
    broken = dependents.report_broken(found, unsaved=failed)

    additions = [
        schema_drift.DatasetAddition(
            data_source=datasource.name, **_addition_fields(merge=m, final=plan.datasets[n], plan=plan),
        )
        for n, m in merges.items() if n not in failed
    ]
    additions.extend(
        schema_drift.DatasetAddition(dataset_name=n, data_source=datasource.name, named_relationships=plan.named[n])
        for n in name_only if n not in merges and n not in failed
    )
    return additions, errors, merge_skipped, broken


@probes.probe(name="ingest", extract=_ingest_probe_attributes, result=_ingest_outcome)
async def ingest_datasource_idempotent(
    *,
    datasource: DatasourceConfig,
    storage: StorageBackend,
    client: SqlClient,
    include_tables: list[str] | None = None,
    exclude_tables: list[str] | None = None,
    schema: str | None = None,
    schemas: list[str] | None = None,
    all_schemas: bool = False,
    include_views: bool = True,
    surface_internals: bool = False,
) -> "schema_drift.IdempotentIngestResult":
    """Idempotent re-ingestion: create missing datasets, additively merge existing ones; a database-driven change.

    User-authored sql/query-backed datasets are skipped. Then validates the same
    scope so drift and dropped tables show up in ``to_delete``.
    """
    with database_driven():
        return await _ingest_datasource_idempotent(
            datasource=datasource, storage=storage, client=client, include_tables=include_tables,
            exclude_tables=exclude_tables, schema=schema, schemas=schemas, all_schemas=all_schemas,
            include_views=include_views, surface_internals=surface_internals,
        )


async def _ingest_datasource_idempotent(
    *,
    datasource: DatasourceConfig,
    storage: StorageBackend,
    client: SqlClient,
    include_tables: list[str] | None,
    exclude_tables: list[str] | None,
    schema: str | None,
    schemas: list[str] | None,
    all_schemas: bool,
    include_views: bool,
    surface_internals: bool,
) -> "schema_drift.IdempotentIngestResult":
    validate_scope_args(schema=schema, schemas=schemas, all_schemas=all_schemas)

    scan = await ingest_datasource_report_async(
        datasource=datasource,
        client=client,
        include_tables=include_tables,
        exclude_tables=exclude_tables,
        schema=schema,
        schemas=schemas,
        all_schemas=all_schemas,
        include_views=include_views,
        surface_internals=surface_internals,
    )
    schema_ctx = await SchemaContext.read(client)
    default_schema_name, default_objects = await _default_schema_membership(client, ctx=schema_ctx)
    failures = DocumentLoadFailures()
    fresh_datasets = scan.datasets
    fresh_by_name = {m.name: m for m in fresh_datasets}
    fresh_by_name, adopted_renames = await _adopt_stored_sanitized_names(
        fresh_by_name=fresh_by_name,
        storage=storage,
        datasource=datasource,
        schema_ctx=schema_ctx,
        failures=failures,
    )
    fresh_datasets = list(fresh_by_name.values())
    # Re-point internal-table entries at adopted names, else the re-check drops them.
    if adopted_renames:
        scan.internal_tables = [
            e.model_copy(update={"dataset_name": adopted_renames[e.dataset_name]})
            if e.dataset_name in adopted_renames else e
            for e in scan.internal_tables
        ]
    # Live object names, not dataset names (the two can differ).
    dialect = dialect_for_ds_type(datasource.type)
    in_scope_table_names: set[str] = {
        _bare_table_name(table, dialect=dialect) for m in fresh_datasets if (table := m.source_table(dialect))
    }

    additions, errors, merge_skipped, broken = await _run_additive_pass(
        fresh_by_name=fresh_by_name,
        datasource=datasource,
        storage=storage,
        default_schema_name=default_schema_name,
        default_objects=default_objects,
        failures=failures,
        client=client,
        schema_ctx=schema_ctx,
    )
    sql_retyped, sql_errors = await _retype_sql_datasets(
        datasource=datasource, storage=storage, client=client, failures=failures,
    )
    additions.extend(
        schema_drift.DatasetAddition(dataset_name=name, data_source=datasource.name, widened_fields=fields)
        for name, fields in sql_retyped.items()
    )
    errors.extend(
        schema_drift.IngestionError(dataset_name=name, data_source=datasource.name, error=error)
        for name, error in sql_errors.items()
    )

    # Fill-if-empty, checked against the freshly-loaded STORED config, not the caller's copy.
    datasource_described = False
    if scan.schema_description and not datasource.description:
        try:
            stored = await storage.get_datasource(datasource.name) or datasource
            if not stored.description:
                await storage.save_datasource(
                    stored.model_copy(update={"description": scan.schema_description})
                )
                datasource_described = True
        except Exception as exc:  # noqa: BLE001 — best-effort isolation
            errors.append(schema_drift.IngestionError(
                dataset_name="",
                data_source=datasource.name,
                error=f"datasource description save: {exc}",
            ))

    scoped_datasets = await _scoped_datasets_for_validation(
        storage=storage,
        datasource=datasource,
        in_scope_table_names=in_scope_table_names,
        failures=failures,
    )
    # No stored dataset → an unregistered datasource is unknown to ``list_datasets``.
    available_in_ds = (
        {*await storage.list_datasets(data_source=datasource.name), *(m.name for m in scoped_datasets)}
        if scoped_datasets else set()
    )
    to_delete = await schema_drift.validate_datasource(
        datasource=datasource, datasets=scoped_datasets, client=client, available_in_ds=available_in_ds,
    )

    # No sample profiling here (a full scan per field); read paths refresh on cache miss.

    embedding_errors = await _refresh_datasource_embeddings(
        datasource_name=datasource.name, storage=storage, failures=failures,
    )
    for dataset_name, err in embedding_errors:
        errors.append(schema_drift.IngestionError(
            dataset_name=dataset_name,
            data_source=datasource.name,
            error=f"embedding refresh: {err}",
        ))

    # Effective state, not the scan's verdict — see ``_effective_hidden_internals``.
    hidden_internals = await _effective_hidden_internals(
        candidates=scan.internal_tables,
        datasource=datasource,
        storage=storage,
        failures=failures,
    )
    errors.extend(
        schema_drift.IngestionError(dataset_name=e.name, data_source=e.data_source, error=str(e))
        for e in failures.errors if e.data_source is not None
    )

    return schema_drift.IdempotentIngestResult(
        additions=additions,
        to_delete=list(to_delete),
        errors=errors,
        skipped=list(scan.skipped) + merge_skipped,
        objects=scan.objects,
        hidden_internals=hidden_internals,
        datasource_described=datasource_described,
        schema_hint=_schema_hint_message(scan.other_schemas),
        skipped_schemas=list(scan.skipped_schemas),
        broken_dependents=broken,
        key_read_failures=list(scan.key_read_failures),
        skipped_foreign_keys=list(scan.skipped_foreign_keys),
    )


# --- Friendly-error helper (shared with the MCP server) ---


def _friendly_db_error(exc: Exception) -> str:
    """Convert a database exception into a user-friendly message with hints."""
    orig = getattr(exc, "orig", None)
    msg = str(orig) if orig else str(exc)

    hints = []
    msg_lower = msg.lower()
    if "no password supplied" in msg_lower or "password authentication failed" in msg_lower:
        hints.append("Check that username and password are correct.")
    elif "does not exist" in msg_lower and "database" in msg_lower:
        hints.append("Verify the database name is correct.")
    elif "could not translate host" in msg_lower or "name or service not known" in msg_lower:
        hints.append("Check that the host address is correct.")
    elif "connection refused" in msg_lower:
        hints.append("Check that the database server is running and the port is correct.")
    elif "timeout" in msg_lower:
        hints.append("The database server is not responding. Check host/port and network access.")

    result = f"Database error: {msg}"
    if hints:
        result += "\nHint: " + " ".join(hints)
    return result


# --- Renderers (shared by `slayer ingest` and the boot-time orchestrator) ---


async def _get_schemas(client: SqlClient) -> list[str]:
    """A datasource's schemas as read-back spellings. Best-effort; empty means no hint."""
    try:
        locations = await listed_schema_locations(client)
        ctx = await SchemaContext.read(client)
    except Exception:  # noqa: BLE001 — hint-only and never fatal
        return []
    return [ctx.spelling(location) for location in locations or []]


async def _empty_ingest_message(
    *,
    schema_name: str,
    client: SqlClient,
    retry_hint: str | None = None,
) -> str:
    """Explain an empty ingest and point at the likely fix; ``retry_hint``'s ``{example}`` is two listed schemas."""
    schema_label = f" in schema '{schema_name}'" if schema_name else ""
    lines = [f"No tables or views found{schema_label}."]
    schemas = await _get_schemas(client)
    if schemas:
        lines.append(f"Available schemas: {', '.join(schemas)}")
        if retry_hint:
            lines.append(retry_hint.replace("{example}", ",".join(schemas[:2])))
    return "\n".join(lines)


def _ingest_result_is_empty(result: "schema_drift.IdempotentIngestResult") -> bool:
    """True when an ingest reports nothing at all, live objects and failed key reads included."""
    return not (
        result.objects
        or result.additions
        or result.to_delete
        or result.skipped
        or result.skipped_schemas
        or result.hidden_internals
        or result.broken_dependents
        or result.errors
        or result.datasource_described
        or result.key_read_failures
        or result.skipped_foreign_keys
    )


_KIND_LABELS = {"view": " [view]", "materialized_view": " [materialized view]"}


def _updated_detail_lines(addition: "schema_drift.DatasetAddition") -> list[str]:
    """The ``Updated: <dataset> (...)`` detail fragments, in display order."""
    described = getattr(addition, "described_fields", []) or []
    widened = getattr(addition, "widened_fields", []) or []
    named = getattr(addition, "named_relationships", []) or []
    entries = [
        f"sql_table: {addition.sql_table_change}"
        if getattr(addition, "sql_table_change", None) else None,
        f"+fields: {', '.join(addition.new_fields)}"
        if addition.new_fields else None,
        f"+relationships: {', '.join(addition.new_relationships)}"
        if addition.new_relationships else None,
        f"named relationships: {', '.join(named)}" if named else None,
        f"widened: {', '.join(widened)}" if widened else None,
        f"source_kind: {addition.kind_change}"
        if getattr(addition, "kind_change", None) else None,
        f"+descriptions: {', '.join(described)}" if described else None,
        "+dataset description" if getattr(addition, "dataset_described", False) else None,
        "+key metadata" if getattr(addition, "metadata_changed", False) else None,
    ]
    return [e for e in entries if e]


def _print_ingest_addition(
    addition: "schema_drift.DatasetAddition", *, file: TextIO | None = None
) -> None:
    out = file if file is not None else sys.stdout
    # Label non-table objects — a view-backed dataset has no PK and no relationships.
    label = _KIND_LABELS.get(getattr(addition, "source_kind", None) or "", "")
    if addition.created:
        described = getattr(addition, "described_fields", []) or []
        suffix = f", {len(described)} described" if described else ""
        print(
            f"Created: {addition.dataset_name} "
            f"({len(addition.new_fields)} fields{suffix}){label}",
            file=out,
        )
        return
    details = _updated_detail_lines(addition)
    if details:
        print(f"Updated: {addition.dataset_name} ({'; '.join(details)})", file=out)


def _print_report_section(
    *,
    entries: list[_T],
    header: str,
    line: Callable[[_T], str],
    out: TextIO,
    footer: str | None = None,
) -> None:
    """Print one ``header`` + indented-bullet section, or nothing when empty."""
    if not entries:
        return
    print(header, file=out)
    for entry in entries:
        print(f"  - {line(entry)}", file=out)
    if footer is not None:
        print(footer, file=out)


def _hidden_internal_line(entry: InternalTable) -> str:
    """``<table>: <tool>``, appending the dataset name (needed to un-hide) when it differs."""
    target = entry.table_name
    if entry.dataset_name != entry.table_name:
        target = f"{entry.table_name} (dataset: {entry.dataset_name})"
    return f"{target}: {entry.tool}"


def key_read_failures_header(count: int) -> str:
    return f"Lost key reads ({count}) — ingested without these keys (their relationships and uniqueness); re-ingest to read them:"


def skipped_foreign_keys_header(count: int) -> str:
    return f"Foreign keys not modelled ({count}) — no relationship was made:"


def skipped_foreign_key_line(entry: SkippedForeignKey) -> str:
    """``<table>(<cols>) → <referred>: <reason>``."""
    return f"{entry.table}({', '.join(entry.columns)}) → {entry.referred}: {entry.reason}"


def key_read_failure_line(entry: TableKeyReadFailure) -> str:
    """``<table>: <read> — <error>``, the table qualified by its catalog and schema."""
    location = entry.location
    table = ".".join(p for p in (location.catalog, location.schema_name, location.name) if p)
    return f"{table}: {entry.read} — {entry.error}"


def _unhide_hint(data_source: str | None = None) -> str:
    """The ``edit_dataset`` call that un-hides an internal (qualified: internals collide across datasources)."""
    if data_source:
        return f'edit_dataset("<dataset>", data_source="{data_source}", hidden=false)'
    return 'edit_dataset("<dataset>", hidden=false)'


def _print_ingest_drift_and_errors(
    result, *, file: TextIO | None = None, data_source: str | None = None
) -> None:
    """Render the non-addition sections of an ingest.

    ``getattr`` because this also takes a bare ``IngestionScanReport``.
    """
    out = file if file is not None else sys.stdout
    if getattr(result, "datasource_described", False):
        print("Datasource description imported.", file=out)
    to_delete: list[schema_drift.ToDeleteEntry] = getattr(result, "to_delete", None) or []
    _print_report_section(
        entries=to_delete,
        header="\nPending drift (run `slayer validate-datasets` to inspect):",
        line=lambda e: f"{e.tool}: {e.dataset_name}",
        out=out,
    )
    skipped = getattr(result, "skipped", None) or []
    _print_report_section(
        entries=skipped,
        header=(
            f"\nSkipped ({len(skipped)}) — not modellable; "
            f"re-run with --exclude to silence:"
        ),
        line=lambda e: f"{e.table_name}: {e.reason}",
        out=out,
    )
    skipped_schemas = getattr(result, "skipped_schemas", None) or []
    _print_report_section(
        entries=skipped_schemas,
        header=f"\nSkipped schemas ({len(skipped_schemas)}):",
        line=lambda e: f"{e.token}: {e.reason}",
        out=out,
    )
    lost = getattr(result, "key_read_failures", None) or []
    _print_report_section(
        entries=lost, header=f"\n{key_read_failures_header(len(lost))}", line=key_read_failure_line, out=out,
    )
    skipped_fks = getattr(result, "skipped_foreign_keys", None) or []
    _print_report_section(
        entries=skipped_fks, header=f"\n{skipped_foreign_keys_header(len(skipped_fks))}",
        line=skipped_foreign_key_line, out=out,
    )
    # Hidden internals never affect the exit code: nothing was declined.
    hidden_internals = getattr(result, "hidden_internals", None) or []
    _print_report_section(
        entries=hidden_internals,
        header=(
            f"\nHidden ({len(hidden_internals)}) — recognised ELT/migration "
            f"internals (excluded from datasets_summary; still queryable by "
            f"name):"
        ),
        line=_hidden_internal_line,
        # The flag only governs datasets this run creates, so mention un-hiding.
        footer=(
            "  --surface-internals ingests NEW internals visible; use "
            f"{_unhide_hint(data_source)} to unhide an existing one."
        ),
        out=out,
    )
    broken = getattr(result, "broken_dependents", None) or []
    _print_report_section(
        entries=broken,
        header=f"\nBroken by a list re-type ({len(broken)}):",
        line=lambda e: e.human_message(),
        out=out,
    )
    errors: list[schema_drift.IngestionError] = getattr(result, "errors", None) or []
    _print_report_section(
        entries=errors,
        header=f"\nErrors ({len(errors)}):",
        line=lambda e: f"{e.dataset_name}: {e.error}",
        out=out,
    )


def print_ingest_result(result, *, file: TextIO | None = None, data_source: str | None = None) -> None:
    """The one renderer of an ingest result: ``Created:`` / ``Updated:`` lines, then every report section."""
    for addition in result.additions:
        _print_ingest_addition(addition, file=file)
    _print_ingest_drift_and_errors(result, file=file, data_source=data_source)


# --- Boot-time orchestrator ---


class StartupIngestFailure(BaseModel):
    """One per-datasource failure surfaced by the startup orchestrator."""

    name: str
    error: str


if TYPE_CHECKING:
    _DriftPending = list[schema_drift.ToDeleteEntry]
else:
    _DriftPending = list  # items are ToDeleteEntry; schema_drift imports this module


class StartupIngestSummary(BaseModel):
    """Outcome of :func:`ingest_all_datasources_idempotent`.

    ``drift_pending`` accumulates ``ToDeleteEntry`` objects from
    :mod:`slayer.live_schema.schema_drift` across every per-datasource result.
    It is typed as ``List[Any]`` to avoid a circular import with
    ``schema_drift``; runtime entries are
    ``EditModelDelete | WholeModelDelete``.
    """

    succeeded: list[str] = Field(default_factory=list)
    failures: list[StartupIngestFailure] = Field(default_factory=list)
    drift_pending: _DriftPending = Field(default_factory=list)


async def ingest_all_datasources_idempotent(
    *,
    storage: StorageBackend,
    client_for: Callable[[DatasourceConfig], SqlClient],
    stream: TextIO | None = None,
) -> StartupIngestSummary:
    """Run idempotent auto-ingestion across every configured datasource.

    Per-datasource failures are accumulated, never raised; output goes to ``stream``
    (default stderr, keeping MCP stdio clean). Drift is reported, never applied.
    """
    out = stream if stream is not None else sys.stderr
    summary = StartupIngestSummary()

    names = await storage.list_datasources()
    if not names:
        print("Ingest-on-startup: no datasources configured", file=out)
        return summary

    for name in names:
        print(f"Ingesting datasource '{name}'…", file=out)
        try:
            ds = await storage.get_datasource(name)
        except Exception as exc:  # noqa: BLE001 — per-datasource isolation
            friendly = _friendly_db_error(exc)
            summary.failures.append(StartupIngestFailure(name=name, error=friendly))
            print(f"Datasource '{name}': failed — {friendly}", file=out)
            continue
        if ds is None:
            err = "datasource config disappeared between listing and load"
            summary.failures.append(StartupIngestFailure(name=name, error=err))
            print(f"Datasource '{name}': failed — {err}", file=out)
            continue
        try:
            result = await ingest_datasource_idempotent(
                datasource=ds,
                storage=storage,
                client=client_for(ds),
                schema=None,
                include_tables=None,
                exclude_tables=None,
            )
        except Exception as exc:  # noqa: BLE001 — per-datasource isolation
            friendly = _friendly_db_error(exc)
            summary.failures.append(StartupIngestFailure(name=name, error=friendly))
            print(f"Datasource '{name}': failed — {friendly}", file=out)
            continue

        print_ingest_result(result, file=out, data_source=name)
        summary.succeeded.append(name)
        summary.drift_pending.extend(result.to_delete)
        print(f"Datasource '{name}': ingested", file=out)

    total = len(summary.succeeded) + len(summary.failures)
    base = f"Ingest-on-startup: {len(summary.succeeded)}/{total} datasources ingested"
    if summary.failures:
        names_failed = ", ".join(f.name for f in summary.failures)
        base += f" ({len(summary.failures)} failed: {names_failed})"
    print(base, file=out)
    return summary


async def _refresh_datasets_for_datasource(
    *,
    datasource_name: str,
    storage: StorageBackend,
    search: "SearchService",
    failures: DocumentLoadFailures,
) -> tuple[list[tuple[str, str]], list[SlayerDataset]]:
    """Refresh every loadable dataset's embeddings → ``(warnings tagged <ds>.<name>, models_in_ds)``."""
    warnings: list[tuple[str, str]] = []
    try:
        datasets_in_ds = failures.skip(await storage.load_datasets(data_source=datasource_name))
    except Exception as exc:  # noqa: BLE001 — defensive
        return [("", f"{datasource_name}: {exc}")], []
    for m in datasets_in_ds:
        tag = f"{m.data_source}.{m.name}"
        try:
            subtree_warnings = await search.refresh_dataset_subtree(m)
        except Exception as exc:  # noqa: BLE001 — defensive per-dataset
            subtree_warnings = [str(exc)]
        for w in subtree_warnings:
            warnings.append((tag, w))
    return warnings, datasets_in_ds


async def _refresh_datasource_doc(
    *,
    datasource_name: str,
    datasets: list[SlayerDataset],
    search: "SearchService",
    storage: StorageBackend,
) -> list[tuple[str, str]]:
    """Refresh the datasource doc embedding; warnings are tagged ``""``."""
    cfg = await storage.get_datasource(datasource_name)
    description = cfg.description if cfg is not None else None
    try:
        doc_warnings = await search.refresh_datasource(
            name=datasource_name, datasets=datasets, description=description,
        )
    except Exception as exc:  # noqa: BLE001 — defensive
        return [("", f"{datasource_name} (datasource doc): {exc}")]
    return [("", w) for w in doc_warnings]


async def _entity_ref_exists(
    *, entity: str, storage: StorageBackend,
) -> bool | None:
    """Does the canonical ref still resolve? ``None`` on a transient lookup failure."""
    if entity.startswith(_MEMORY_PREFIX):
        memory_id = entity[len(_MEMORY_PREFIX):]
        try:
            row = await storage.get_memory_row(memory_id)
        except Exception:  # noqa: BLE001 — transient
            return None
        return row is not None
    # ``<ds>[.<dataset>[.<leaf>]]``
    try:
        datasources = set(await storage.list_datasources())
    except Exception:  # noqa: BLE001 — transient
        return None
    parts = entity_segments(entity)
    if parts is None:
        return False
    head = parts[0]
    if head not in datasources:
        return False
    if len(parts) == 1:
        return True
    dataset_name = parts[1]
    try:
        dataset = await storage.get_dataset(dataset_name, data_source=head)
    except Exception:  # noqa: BLE001 — transient
        return None
    if dataset is None:
        return False
    if len(parts) == 2:
        return True
    leaf = parts[-1]
    if dataset.get_field(leaf) is not None:
        return True
    if dataset.get_metric(leaf) is not None:
        return True
    if dataset.get_aggregation(leaf) is not None:
        return True
    return False


async def _refresh_memories_for_datasource(  # NOSONAR(S3776) — straight-line per-memory walk over the existing-refresh edge plus a stale-ref-cleanup edge; splitting the two phases would force a second iteration over the same memory corpus
    *,
    datasource_name: str,
    storage: StorageBackend,
    search: "SearchService",
    failures: DocumentLoadFailures,
) -> list[tuple[str, str]]:
    """Re-embed memories rooted at this datasource and strip their definitively stale refs.

    Warnings are tagged ``memory:<id>``; a stale ``Memory.query`` is reported, not rewritten.
    """
    try:
        memories = await storage.list_memories(failures=failures)
    except Exception as exc:  # noqa: BLE001 — defensive
        return [("", f"{datasource_name} (memories): {exc}")]
    warnings: list[tuple[str, str]] = []
    for memory in memories:
        rooted_at_ds = any(
            canonical_id_rooted_at(e, datasource_name)
            for e in memory.entities
        )
        # ``memory:<id>`` refs are datasource-agnostic: cleaned here, not re-embedded.
        has_memory_refs = any(
            e.startswith(_MEMORY_PREFIX) for e in memory.entities
        )
        if not rooted_at_ds and not has_memory_refs:
            continue
        tag = f"{_MEMORY_PREFIX}{memory.id}"
        if rooted_at_ds:
            try:
                memory_warnings = await search.upsert_memory(memory)
            except Exception as exc:  # noqa: BLE001 — defensive per-memory
                memory_warnings = [str(exc)]
            for w in memory_warnings:
                warnings.append((tag, w))
        # Drop definitively missing refs; keep ones whose lookup raised.
        cleaned: list[str] = []
        changed = False
        for entity in memory.entities:
            exists = await _entity_ref_exists(
                entity=entity, storage=storage,
            )
            if exists is False:
                changed = True
                continue
            cleaned.append(entity)
        if changed:
            try:
                rewritten = memory.model_copy(update={"entities": cleaned})
                await storage._save_memory_row(rewritten)
            except Exception as exc:  # noqa: BLE001 — defensive
                warnings.append((tag, f"cleanup failed: {exc}"))
        if memory.query is not None and rooted_at_ds:
            try:
                await extract_entities_from_query(
                    query=memory.query, storage=storage,
                )
            except (EntityResolutionError, AmbiguousDatasetError) as exc:
                warnings.append(
                    (tag, f"attached query has stale references: {exc}"),
                )
    return warnings


@probes.probe(name="ingest.embeddings", params={"datasource.name": "datasource_name"})
async def _refresh_datasource_embeddings(
    *, datasource_name: str, storage: StorageBackend, failures: DocumentLoadFailures | None = None,
) -> list[tuple[str, str]]:
    """Refresh embeddings for the datasource's datasets, doc and memories.

    Never raises; returns ``(entity_tag, error_text)`` tuples.
    """
    from slayer.search.service import SearchService  # ALLOW(import-not-top): optional embedding extra off the cold-start path

    search = SearchService(storage=storage)
    failures = failures or DocumentLoadFailures()
    dataset_warnings, datasets_in_ds = await _refresh_datasets_for_datasource(
        datasource_name=datasource_name, storage=storage, search=search, failures=failures,
    )
    doc_warnings = await _refresh_datasource_doc(
        datasource_name=datasource_name,
        datasets=datasets_in_ds,
        search=search,
        storage=storage,
    )
    memory_warnings = await _refresh_memories_for_datasource(
        datasource_name=datasource_name, storage=storage, search=search, failures=failures,
    )
    return dataset_warnings + doc_warnings + memory_warnings


if TYPE_CHECKING:
    @deprecated("introspect_table_to_model is deprecated; use introspect_table_to_dataset", category=None)
    async def introspect_table_to_model(
        *, client: SqlClient, table_name: str, ref: SchemaRef | None, data_source: str,
        dataset_name: str | None = None, source_kind: ObjectKind | None = None,
    ) -> SlayerDataset: ...


__getattr__ = name_twins(
    namespace=globals(), renames={"introspect_table_to_model": "introspect_table_to_dataset"},
    arguments={"introspect_table_to_model": {"model_name": "dataset_name"}},
)
