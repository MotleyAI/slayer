"""DuckDB-backed catalog SQL executor.

Materialises the catalog corpus as in-memory DuckDB tables and runs catalog
queries against it: pre-rewrite the AST (strip catalog qualifiers, resolve
``::regclass``/``::regtype``, substitute session functions, rename stub
functions to ``_slayer_*`` so DuckDB built-ins can't shadow them), transpile
postgres → duckdb, execute, map to ``RowBatch``. ``executor_for`` caches
executors by catalog fingerprint (FIFO, 4 entries; no lock — single-threaded).
"""

from __future__ import annotations

import collections
import hashlib
import json
import logging
import re
import threading
import zlib
from collections.abc import Callable, Iterable, Sequence
from typing import Any

import duckdb
import sqlglot
import sqlglot.expressions as exp
from pydantic import BaseModel, ConfigDict
from sqlglot.expressions.core import Expression
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers

from slayer.core.enums import DataType, TypeKind
from slayer.facade.catalog import CATALOG_NAME, FacadeCatalog, FacadeField, FacadeTable, primary_key_name
from slayer.facade.errors import SQLSTATE_UNDEFINED_TABLE, TranslationError
from slayer.facade.pg_relations import (
    BTREE_AM_OID, FORMAT_TYPE_NAMES, PG14_COLUMNS, PG14_TYPES, default_value, logical_type, stored_type,
)
from slayer.facade.rows import FacadeColumn, RowBatch
from slayer.pg_facade.identity import PG_SERVER_VERSION, PG_SERVER_VERSION_NUM
from slayer.pg_facade.protocol import (
    OID_BOOL, OID_DATE, OID_FLOAT8, OID_INT8, OID_NUMERIC, OID_TEXT, OID_TIME, OID_TIMESTAMP,
)
from slayer.pg_facade.types import datatype_to_oid

logger = logging.getLogger(__name__)


PUBLIC_NAMESPACE_OID = 2200
PG_CATALOG_NAMESPACE_OID = 11
DEFAULT_OWNER_OID = 10

# Real Postgres OIDs, so e.g. ``'pg_class'::regclass`` matches ``pg_description.classoid`` (Metabase).
KNOWN_SYSTEM_OIDS: dict[str, int] = {
    "pg_class": 1259,
    "pg_namespace": 2615,
    "pg_attribute": 1249,
    "pg_type": 1247,
    "pg_proc": 1255,
    "pg_description": 2609,
    "pg_constraint": 2606,
    "pg_index": 2610,
    "pg_attrdef": 2604,
    "pg_am": 2601,
    "pg_database": 1262,
    "pg_authid": 1260,
}

PG_AM_HEAP_OID = 2  # real Postgres heap access-method OID
# Shared-token auth → exactly one principal.
PG_SLAYER_ROLE_OID = 10
PG_SLAYER_ROLE_NAME = "slayer"
PG_ENCODING_UTF8 = 6

# OID → (typname, typlen, typcategory) for the wire types.
_TYPE_META: dict[int, tuple[str, int, str]] = {
    OID_BOOL: ("bool", 1, "B"),
    OID_INT8: ("int8", 8, "N"),
    OID_TEXT: ("text", -1, "S"),
    OID_FLOAT8: ("float8", 8, "N"),
    OID_NUMERIC: ("numeric", -1, "N"),
    OID_DATE: ("date", 4, "D"),
    OID_TIMESTAMP: ("timestamp", 8, "D"),
    OID_TIME: ("time", 8, "D"),
}

# Each spelling of a type → its OID, for resolving ``'<name>'::regtype`` casts: its SQL name (``integer``,
# ``integer[]``), its ``typname`` (``int4``) and that with ``[]``.
_KNOWN_TYPE_OIDS: dict[str, int] = {
    **{name: oid for oid, name in FORMAT_TYPE_NAMES.items()},
    **{typname: oid for oid, typname, *_rest in PG14_TYPES},
    **{f"{typname}[]": array for _oid, typname, *_rest, array in PG14_TYPES if array},
}


_UDT_NAME_BY_KIND: dict[TypeKind, str] = {
    TypeKind.BOOLEAN: "bool",
    TypeKind.INT: "int8",
    TypeKind.TEXT: "text",
    TypeKind.DECIMAL: "numeric",
    TypeKind.DOUBLE: "float8",
    TypeKind.DATE: "date",
    TypeKind.TIMESTAMP: "timestamp",
    TypeKind.TIME: "time",
}
_UDT_NAME_BY_DATATYPE: dict[DataType, str] = {t: _UDT_NAME_BY_KIND[t.kind] for t in DataType if t.kind in _UDT_NAME_BY_KIND}
#: The marker a measure column's reported type name carries after its base type.
MEASURE_MARKER = " MEASURE"
#: The ``constraint_type`` of a stored relationship.
RELATIONSHIP = "RELATIONSHIP"
#: Relations served before measures were columns: reading one fails as reading an unknown relation does.
REMOVED_RELATIONS = frozenset({"metrics", "dimensions"})

#: A datatype's base type name in ``information_schema.columns.data_type``.
TypeNames = Callable[[DataType], str]


def udt_name(datatype: DataType) -> str:
    """The Postgres type name of ``datatype``'s wire type."""
    return _UDT_NAME_BY_DATATYPE.get(datatype, "text")


def measure_type_name(base: str) -> str:
    """A measure column's reported type name: its base type, marked."""
    return base + MEASURE_MARKER


def stable_oid(*parts: str) -> int:
    """Deterministic positive 31-bit OID from a namespaced identifier."""
    key = ".".join(parts).encode("utf-8")
    return zlib.crc32(key) & 0x7FFFFFFF


class CatalogColumn(BaseModel):
    """A column of a catalog relation, with its Postgres type (``[]`` marking an array)."""

    name: str
    pg_type: str

    @property
    def type(self) -> DataType:
        """The ``DataType`` its values are read as."""
        return logical_type(self.pg_type)


class CatalogRelation(BaseModel):
    """One catalog table's content; ``rows`` are ``{column_name: value}`` dicts."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    name: str
    columns: Sequence[FacadeColumn | CatalogColumn]
    rows: list[dict[str, Any]]


def _pg_relation(name: str, rows: Iterable[dict[str, Any]] = ()) -> CatalogRelation:
    """``pg_catalog`` relation ``name`` with Postgres 14's columns, each value a row does not give defaulted."""
    columns = [CatalogColumn(name=column, pg_type=kind) for column, kind in PG14_COLUMNS[name]]
    return CatalogRelation(name=name, columns=list(columns), rows=[
        {c.name: row.get(c.name, default_value(c.pg_type)) for c in columns} for row in rows])


class _Key(BaseModel):
    """A primary key (``p``) or foreign key (``f``) a listed table holds, with the attribute numbers of its columns
    and, for a foreign key, of the primary key it references."""

    kind: str
    schema_name: str
    table: str
    name: str
    oid: int
    table_oid: int
    columns: list[str]
    attnums: list[int]
    index_oid: int = 0
    target_schema: str | None = None
    target_table: str | None = None
    target_columns: list[str] = []
    target_attnums: list[int] = []
    target_oid: int = 0

    @property
    def definition(self) -> str:
        """``pg_get_constraintdef``'s text."""
        columns = ", ".join(map(_quoted, self.columns))
        if self.kind == "p":
            return f"PRIMARY KEY ({columns})"
        assert self.target_schema is not None and self.target_table is not None
        return (f"FOREIGN KEY ({columns}) REFERENCES {_quoted(self.target_schema)}.{_quoted(self.target_table)}"
                f"({', '.join(map(_quoted, self.target_columns))})")

    @property
    def index_definition(self) -> str:
        """``pg_get_indexdef``'s text for a primary key's index, as the Postgres dialect writes it."""
        index = exp.Index(
            this=_identifier(self.name), table=exp.table_(_identifier(self.table), db=_identifier(self.schema_name)),
            params=exp.IndexParameters(using=exp.var("btree"),
                                       columns=[exp.Ordered(this=exp.column(_identifier(c))) for c in self.columns]))
        return exp.Create(this=index, kind="INDEX", unique=True).sql(dialect="postgres")


_UNQUOTED = re.compile(r"[a-z_][a-z0-9_]*")
#: Postgres 14's reserved, column-name and type-or-function-name keywords (``kwlist.h``): ``quote_ident`` quotes each.
_RESERVED_WORDS = frozenset("""
    all analyse analyze and any array as asc asymmetric both case cast check collate column constraint create
    current_catalog current_date current_role current_time current_timestamp current_user default deferrable desc
    distinct do else end except false fetch for foreign from grant group having in initially intersect into lateral
    leading limit localtime localtimestamp not null offset on only or order placing primary references returning
    select session_user some symmetric table then to trailing true union unique user using variadic when where window
    with
    between bigint bit boolean char character coalesce dec decimal exists extract float greatest grouping inout int
    integer interval least national nchar none normalize nullif numeric out overlay position precision real row setof
    smallint substring time timestamp treat trim values varchar xmlattributes xmlconcat xmlelement xmlexists xmlforest
    xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable
    authorization binary collation concurrently cross current_schema freeze full ilike inner is isnull join left like
    natural notnull outer overlaps right similar tablesample verbose
""".split())


def _identifier(name: str) -> exp.Identifier:
    """``name`` as an identifier, quoted where ``quote_ident`` quotes it."""
    return exp.to_identifier(name, quoted=_quoted(name) != name)


def _quoted(name: str) -> str:
    """``name`` as Postgres's ``quote_ident`` writes it."""
    if _UNQUOTED.fullmatch(name) and name not in _RESERVED_WORDS:
        return name
    return '"' + name.replace('"', '""') + '"'


def _index_oid(schema: str, table: FacadeTable) -> int:
    return stable_oid("index", schema, table.name, primary_key_name(table.name))


def catalog_keys(catalog: FacadeCatalog) -> list[_Key]:
    """Every primary and foreign key the catalog's listed tables hold."""
    tables = {(schema, table.name): table for schema, table in _all_tables(catalog)}
    keys: list[_Key] = []
    for schema, table in _all_tables(catalog):
        numbers = {c.name: i for i, c in enumerate(table.columns, start=1)}
        oid = _table_oid(schema, table)
        if table.primary_key:
            name = primary_key_name(table.name)
            keys.append(_Key(kind="p", schema_name=schema, table=table.name, name=name, table_oid=oid,
                             oid=stable_oid("constraint", schema, table.name, name), columns=table.primary_key,
                             attnums=[numbers[c] for c in table.primary_key], index_oid=_index_oid(schema, table)))
        for fk in table.foreign_keys:
            target = tables[(fk.target_schema, fk.target_table)]
            target_numbers = {c.name: i for i, c in enumerate(target.columns, start=1)}
            keys.append(_Key(
                kind="f", schema_name=schema, table=table.name, name=fk.name, table_oid=oid,
                oid=stable_oid("constraint", schema, table.name, fk.name), columns=fk.columns,
                attnums=[numbers[c] for c in fk.columns], index_oid=_index_oid(fk.target_schema, target),
                target_schema=fk.target_schema, target_table=fk.target_table, target_columns=fk.target_columns,
                target_attnums=[target_numbers[c] for c in fk.target_columns],
                target_oid=_table_oid(fk.target_schema, target)))
    return keys


def build_catalog_relations(
    catalog: FacadeCatalog,
    datasource: str | None = None,
    *,
    extra_relations: Iterable[CatalogRelation] | None = None,
    type_names: TypeNames = udt_name,
) -> list[CatalogRelation]:
    """Build every catalog table from ``catalog``.

    ``datasource`` (default: the catalog name) fills ``catalog_name``/``table_catalog``
    to match the ``current_database()`` substitution. ``extra_relations`` replace
    same-named default relations in place, or are appended. ``type_names`` gives each
    datatype's base name in ``information_schema.columns.data_type``.
    """
    ds = datasource or catalog.catalog_name
    keys = catalog_keys(catalog)
    out: list[CatalogRelation] = [
        _build_pg_namespace(catalog),
        _build_pg_class(catalog, keys),
        _build_pg_attribute(catalog, keys),
        _build_pg_type(),
        _pg_relation("pg_proc"),
        _build_pg_settings(),
        _build_pg_description(catalog),
        _build_pg_stat_user_tables(catalog),
        _pg_relation("pg_enum"),
        _build_pg_tables(catalog),
        _build_pg_views(catalog),
        _pg_relation("pg_matviews"),
        _build_pg_constraint(keys),
        _build_pg_index(keys),
        _pg_relation("pg_attrdef"),
        _build_pg_am(),
        _build_pg_database(ds),
        _build_pg_roles(),
        *(_pg_relation(name) for name in _EMPTY_RELATIONS),
        _build_is_columns(catalog, ds, type_names),
        _build_is_table_constraints(catalog, ds, keys),
        _build_is_key_column_usage(catalog, ds, keys),
        _build_is_referential_constraints(ds, keys),
        _build_is_constraint_column_usage(ds, keys),
        _build_is_schemata(catalog, ds),
        _build_is_tables(catalog, ds),
    ]
    if extra_relations is not None:
        extras = {r.name: r for r in extra_relations}
        out = [extras.pop(r.name, r) for r in out]
        out.extend(extras.values())
    return out


#: The ``pg_catalog`` relations a driver reads that hold nothing here.
_EMPTY_RELATIONS = ("pg_collation", "pg_policy", "pg_trigger", "pg_inherits", "pg_publication", "pg_publication_rel",
                    "pg_publication_tables", "pg_partitioned_table", "pg_rewrite", "pg_extension", "pg_sequence",
                    "pg_range")


def _all_tables(catalog: FacadeCatalog):
    """Yield ``(datasource, FacadeTable)`` for every table in the catalog."""
    for sch in catalog.schemas:
        for tbl in sch.tables:
            yield sch.name, tbl


def _table_oid(datasource: str, table: FacadeTable) -> int:
    return stable_oid(datasource, table.name)


def _column_specs(table: FacadeTable):
    """Yield ``(name, DataType)`` for every column of ``table``: a measure has its base type."""
    for column in table.columns:
        yield column.name, column.data_type


def _namespace_oid(schema: str) -> int:
    """Stable namespace OID; ``public`` keeps Postgres's well-known 2200."""
    if schema == "public":
        return PUBLIC_NAMESPACE_OID
    return stable_oid("namespace", schema)


def _user_schema_names(catalog: FacadeCatalog) -> list[str]:
    """Distinct facade schema names in catalog order (no pg_catalog / info)."""
    seen: dict[str, None] = {}
    for sch in catalog.schemas:
        seen.setdefault(sch.name, None)
    return list(seen)


def _build_pg_namespace(catalog: FacadeCatalog) -> CatalogRelation:
    rows = [{"oid": _namespace_oid(name), "nspname": name, "nspowner": DEFAULT_OWNER_OID}
            for name in _user_schema_names(catalog)]
    rows.append({"oid": PG_CATALOG_NAMESPACE_OID, "nspname": "pg_catalog", "nspowner": DEFAULT_OWNER_OID})
    return _pg_relation("pg_namespace", rows)


def _build_pg_class(catalog: FacadeCatalog, keys: list[_Key]) -> CatalogRelation:
    """One row per table, and one per primary key's index."""
    rows = []
    seen_oids: dict[int, str] = {}
    common = {"relowner": DEFAULT_OWNER_OID, "relpersistence": "p", "reltuples": -1.0, "relispopulated": True,
              "relreplident": "d", "relpages": 0}
    keyed = {(k.schema_name, k.table) for k in keys if k.kind == "p"}
    for ds, tbl in _all_tables(catalog):
        oid = _table_oid(ds, tbl)
        _check_collision(seen_oids, oid, f"{ds}.{tbl.name}")
        rows.append({**common, "oid": oid, "relname": tbl.name, "relnamespace": _namespace_oid(ds),
                     "relkind": "v" if tbl.table_type == "VIEW" else "r", "relnatts": len(tbl.columns),
                     "relhasindex": (ds, tbl.name) in keyed, "relam": PG_AM_HEAP_OID})
    for key in keys:
        if key.kind != "p":
            continue
        _check_collision(seen_oids, key.index_oid, f"{key.schema_name}.{key.name}")
        rows.append({**common, "oid": key.index_oid, "relname": key.name, "relnamespace": _namespace_oid(key.schema_name),
                     "relkind": "i", "relnatts": len(key.columns), "relam": BTREE_AM_OID, "reltuples": 0.0})
    return _pg_relation("pg_class", rows)


_ALIGN = {1: "c", 2: "s", 4: "i", 8: "d"}


def _build_pg_attribute(catalog: FacadeCatalog, keys: list[_Key]) -> CatalogRelation:
    """One row per column, and one per column of each primary key's index, numbered in the key."""
    rows = []
    for ds, tbl in _all_tables(catalog):
        attrelid = _table_oid(ds, tbl)
        key = set(tbl.primary_key)
        for attnum, (name, data_type) in enumerate(_column_specs(tbl), start=1):
            oid = datatype_to_oid(data_type)
            length = _TYPE_META[oid][1]
            rows.append({
                "attrelid": attrelid, "attname": name, "atttypid": oid, "attstattarget": -1, "attlen": length,
                "attnum": attnum, "attcacheoff": -1, "atttypmod": -1, "attbyval": length > 0,
                "attalign": _ALIGN.get(length, "i"), "attstorage": "p" if length > 0 else "x", "attcompression": "",
                "attnotnull": name in key, "attidentity": "", "attgenerated": "", "attislocal": True,
                # 0 = default collation: psql's ``\d`` collation sub-select yields NULL.
                "attcollation": 0,
            })
    columns = {(row["attrelid"], row["attname"]): row for row in rows}
    rows += [{**columns[(key.table_oid, column)], "attrelid": key.index_oid, "attnum": attnum, "attnotnull": False}
             for key in keys if key.kind == "p" for attnum, column in enumerate(key.columns, start=1)]
    return _pg_relation("pg_attribute", rows)


def _build_pg_type() -> CatalogRelation:
    rows = [{
        "oid": oid, "typname": typname, "typnamespace": PG_CATALOG_NAMESPACE_OID, "typowner": DEFAULT_OWNER_OID,
        "typlen": typlen, "typbyval": typbyval, "typtype": typtype, "typcategory": typcategory, "typisdefined": True,
        "typdelim": ",", "typelem": typelem, "typarray": typarray, "typalign": typalign, "typstorage": typstorage,
        "typtypmod": -1,
    } for oid, typname, typlen, typbyval, typtype, typcategory, typalign, typstorage, typelem, typarray in PG14_TYPES]
    return _pg_relation("pg_type", rows)


def _build_pg_settings() -> CatalogRelation:
    settings = [
        ("server_version", PG_SERVER_VERSION),
        ("server_version_num", PG_SERVER_VERSION_NUM),
        ("client_encoding", "UTF8"),
        ("server_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("IntervalStyle", "postgres"),
        ("TimeZone", "UTC"),
        ("standard_conforming_strings", "on"),
        ("integer_datetimes", "on"),
        ("max_index_keys", "32"),
        ("block_size", "8192"),
    ]
    return _pg_relation("pg_settings", [
        {"name": name, "setting": value, "category": "Preset Options", "source": "default", "vartype": "string",
         "context": "user", "boot_val": value, "reset_val": value} for name, value in settings])


def _build_pg_description(catalog: FacadeCatalog) -> CatalogRelation:
    rows: list[dict[str, Any]] = []
    for ds, tbl in _all_tables(catalog):
        oid = _table_oid(ds, tbl)
        if tbl.description:
            rows.append({"objoid": oid, "classoid": KNOWN_SYSTEM_OIDS["pg_class"],
                         "objsubid": 0, "description": tbl.description})
        for attnum, column in enumerate(tbl.columns, start=1):  # pg_attribute's attnum space
            if column.description:
                rows.append({"objoid": oid, "classoid": KNOWN_SYSTEM_OIDS["pg_class"],
                             "objsubid": attnum, "description": column.description})
    return _pg_relation("pg_description", rows)


def _build_pg_stat_user_tables(catalog: FacadeCatalog) -> CatalogRelation:
    return _pg_relation("pg_stat_user_tables", [
        {"relid": _table_oid(ds, tbl), "schemaname": ds, "relname": tbl.name, "n_live_tup": None}
        for ds, tbl in _all_tables(catalog)])


def _build_pg_tables(catalog: FacadeCatalog) -> CatalogRelation:
    return _pg_relation("pg_tables", [
        {"schemaname": ds, "tablename": tbl.name, "tableowner": "slayer", "hasindexes": bool(tbl.primary_key)}
        for ds, tbl in _all_tables(catalog) if tbl.table_type == "TABLE"])


def _build_pg_views(catalog: FacadeCatalog) -> CatalogRelation:
    # ``definition`` stays NULL: never leak datasource SQL through the facade.
    return _pg_relation("pg_views", [
        {"schemaname": ds, "viewname": tbl.name, "viewowner": "slayer"}
        for ds, tbl in _all_tables(catalog) if tbl.table_type == "VIEW"])


def _build_pg_constraint(keys: list[_Key]) -> CatalogRelation:
    rows = []
    for key in keys:
        row = {"oid": key.oid, "conname": key.name, "connamespace": _namespace_oid(key.schema_name),
               "contype": key.kind, "convalidated": True, "conrelid": key.table_oid, "conindid": key.index_oid,
               "confupdtype": " ", "confdeltype": " ", "confmatchtype": " ", "conislocal": True,
               "connoinherit": True, "conkey": key.attnums}
        if key.kind == "f":
            row.update({"confrelid": key.target_oid, "confupdtype": "a", "confdeltype": "a", "confmatchtype": "s",
                        "confkey": key.target_attnums})
        rows.append(row)
    return _pg_relation("pg_constraint", rows)


def _build_pg_index(keys: list[_Key]) -> CatalogRelation:
    return _pg_relation("pg_index", [{
        "indexrelid": key.index_oid, "indrelid": key.table_oid, "indnatts": len(key.columns),
        "indnkeyatts": len(key.columns), "indisunique": True, "indisprimary": True, "indimmediate": True,
        "indisvalid": True, "indisready": True, "indislive": True, "indkey": key.attnums,
        "indcollation": [0] * len(key.columns), "indclass": [0] * len(key.columns),
        "indoption": [0] * len(key.columns),
    } for key in keys if key.kind == "p"])


def _build_pg_am() -> CatalogRelation:
    """Access methods: ``heap``, which every table's ``relam`` points at, and ``btree``, every index's."""
    return _pg_relation("pg_am", [{"oid": PG_AM_HEAP_OID, "amname": "heap", "amtype": "t"},
                                  {"oid": BTREE_AM_OID, "amname": "btree", "amtype": "i"}])


def _build_pg_roles() -> CatalogRelation:
    """Roles: one synthetic principal (override via ``extra_relations``)."""
    return _pg_relation("pg_roles", [{
        "oid": PG_SLAYER_ROLE_OID, "rolname": PG_SLAYER_ROLE_NAME, "rolinherit": True, "rolcanlogin": True,
        "rolconnlimit": -1, "rolpassword": "********",
    }])


def _build_pg_database(datasource: str) -> CatalogRelation:
    """Databases: one row, the connected datasource."""
    return _pg_relation("pg_database", [{
        "oid": stable_oid("database", datasource), "datname": datasource, "datdba": PG_SLAYER_ROLE_OID,
        "encoding": PG_ENCODING_UTF8, "datcollate": "en_US.UTF-8", "datctype": "en_US.UTF-8",
        "datallowconn": True, "datconnlimit": -1, "dattablespace": 1663,
    }])


def _column_row(column: FacadeField, *, position: int, keyed: bool, type_names: TypeNames) -> dict[str, Any]:
    base = type_names(column.data_type)
    return {
        "column_name": column.name, "ordinal_position": position, "column_default": None,
        "is_nullable": "NO" if keyed else "YES",
        "data_type": measure_type_name(base) if column.measure else base,
        "udt_schema": "pg_catalog", "udt_name": udt_name(column.data_type),
        "is_identity": "NO", "is_generated": "NEVER",
        "column_kind": "MEASURE" if column.measure else "FIELD",
        "description": column.description, "label": column.label,
    }


def _build_is_columns(catalog: FacadeCatalog, datasource: str, type_names: TypeNames) -> CatalogRelation:
    """``information_schema.columns`` (as ``_is_columns``) plus SLayer's ``column_kind``, ``description`` and ``label``."""
    columns = [
        FacadeColumn(name="table_catalog", type=DataType.STRING),
        FacadeColumn(name="table_schema", type=DataType.STRING),
        FacadeColumn(name="table_name", type=DataType.STRING),
        FacadeColumn(name="column_name", type=DataType.STRING),
        FacadeColumn(name="ordinal_position", type=DataType.INTEGER),
        FacadeColumn(name="column_default", type=DataType.STRING),
        FacadeColumn(name="is_nullable", type=DataType.STRING),
        FacadeColumn(name="data_type", type=DataType.STRING),
        FacadeColumn(name="udt_schema", type=DataType.STRING),
        FacadeColumn(name="udt_name", type=DataType.STRING),
        FacadeColumn(name="is_identity", type=DataType.STRING),
        FacadeColumn(name="is_generated", type=DataType.STRING),
        FacadeColumn(name="column_kind", type=DataType.STRING),
        FacadeColumn(name="description", type=DataType.STRING),
        FacadeColumn(name="label", type=DataType.STRING),
    ]
    rows = [{"table_catalog": datasource, "table_schema": schema, "table_name": tbl.name,
             **_column_row(column, position=position, keyed=column.name in tbl.primary_key, type_names=type_names)}
            for schema, tbl in _all_tables(catalog) for position, column in enumerate(tbl.columns, start=1)]
    return CatalogRelation(name="_is_columns", columns=columns, rows=rows)


_CONSTRAINT_COLUMNS = ("constraint_catalog", "constraint_schema", "constraint_name", "table_catalog", "table_schema",
                       "table_name")


_KEY_TYPES = {"p": "PRIMARY KEY", "f": "FOREIGN KEY"}


def _build_is_table_constraints(catalog: FacadeCatalog, datasource: str, keys: list[_Key]) -> CatalogRelation:
    """One row per stored relationship, on its source table, its SLayer columns naming its target and cardinality;
    one per primary and foreign key."""
    names = (*_CONSTRAINT_COLUMNS, "constraint_type", "is_deferrable", "initially_deferred", "target_table_schema",
             "target_table_name", "target_columns", "relationship_cardinality")
    rows = [{
        "constraint_catalog": datasource, "constraint_schema": schema, "constraint_name": edge.name,
        "table_catalog": datasource, "table_schema": schema, "table_name": tbl.name,
        "constraint_type": RELATIONSHIP, "is_deferrable": "NO", "initially_deferred": "NO",
        "target_table_schema": edge.target_schema, "target_table_name": edge.target_table,
        "target_columns": ",".join(target for _, target in edge.column_pairs),
        "relationship_cardinality": edge.reported_cardinality,
    } for schema, tbl in _all_tables(catalog) for edge in tbl.relationships]
    rows += [{
        "constraint_catalog": datasource, "constraint_schema": key.schema_name, "constraint_name": key.name,
        "table_catalog": datasource, "table_schema": key.schema_name, "table_name": key.table,
        "constraint_type": _KEY_TYPES[key.kind], "is_deferrable": "NO", "initially_deferred": "NO",
        "target_table_schema": None, "target_table_name": None, "target_columns": None,
        "relationship_cardinality": None,
    } for key in keys]
    return CatalogRelation(name="_is_table_constraints", rows=rows,
                           columns=[FacadeColumn(name=n, type=DataType.STRING) for n in names])


def _build_is_key_column_usage(catalog: FacadeCatalog, datasource: str, keys: list[_Key]) -> CatalogRelation:
    """One row per joined column pair of each relationship, in pair order, with the source column; one per column of
    each key, a foreign key's with its position in the key it references."""
    rows = [{
        "constraint_catalog": datasource, "constraint_schema": schema, "constraint_name": edge.name,
        "table_catalog": datasource, "table_schema": schema, "table_name": tbl.name,
        "column_name": source, "ordinal_position": position, "position_in_unique_constraint": None,
    } for schema, tbl in _all_tables(catalog) for edge in tbl.relationships
        for position, (source, _) in enumerate(edge.column_pairs, start=1)]
    rows += [{
        "constraint_catalog": datasource, "constraint_schema": key.schema_name, "constraint_name": key.name,
        "table_catalog": datasource, "table_schema": key.schema_name, "table_name": key.table,
        "column_name": column, "ordinal_position": position,
        "position_in_unique_constraint": position if key.kind == "f" else None,
    } for key in keys for position, column in enumerate(key.columns, start=1)]
    columns = [*(FacadeColumn(name=n, type=DataType.STRING) for n in _CONSTRAINT_COLUMNS),
               FacadeColumn(name="column_name", type=DataType.STRING),
               FacadeColumn(name="ordinal_position", type=DataType.INTEGER),
               FacadeColumn(name="position_in_unique_constraint", type=DataType.INTEGER)]
    return CatalogRelation(name="_is_key_column_usage", columns=columns, rows=rows)


def _build_is_referential_constraints(datasource: str, keys: list[_Key]) -> CatalogRelation:
    """One row per foreign key, naming the primary key it references."""
    names = ("constraint_catalog", "constraint_schema", "constraint_name", "unique_constraint_catalog",
             "unique_constraint_schema", "unique_constraint_name", "match_option", "update_rule", "delete_rule")
    rows = [{
        "constraint_catalog": datasource, "constraint_schema": key.schema_name, "constraint_name": key.name,
        "unique_constraint_catalog": datasource, "unique_constraint_schema": key.target_schema,
        "unique_constraint_name": primary_key_name(key.target_table or ""), "match_option": "NONE",
        "update_rule": "NO ACTION", "delete_rule": "NO ACTION",
    } for key in keys if key.kind == "f"]
    return CatalogRelation(name="_is_referential_constraints", rows=rows,
                           columns=[FacadeColumn(name=n, type=DataType.STRING) for n in names])


def _build_is_constraint_column_usage(datasource: str, keys: list[_Key]) -> CatalogRelation:
    """Each column a key uses: a primary key's own, a foreign key's referenced ones."""
    names = ("table_catalog", "table_schema", "table_name", "column_name", "constraint_catalog",
             "constraint_schema", "constraint_name")
    rows = []
    for key in keys:
        schema, table, columns = (key.schema_name, key.table, key.columns) if key.kind == "p" else (
            key.target_schema, key.target_table, key.target_columns)
        rows += [{"table_catalog": datasource, "table_schema": schema, "table_name": table, "column_name": column,
                  "constraint_catalog": datasource, "constraint_schema": key.schema_name,
                  "constraint_name": key.name} for column in columns]
    return CatalogRelation(name="_is_constraint_column_usage", rows=rows,
                           columns=[FacadeColumn(name=n, type=DataType.STRING) for n in names])


def _build_is_schemata(
    catalog: FacadeCatalog, datasource: str,
) -> CatalogRelation:
    """INFORMATION_SCHEMA.SCHEMATA — one row per distinct facade schema."""
    columns = [
        FacadeColumn(name="catalog_name", type=DataType.STRING),
        FacadeColumn(name="schema_name", type=DataType.STRING),
    ]
    rows = [
        {"catalog_name": datasource, "schema_name": name}
        for name in _user_schema_names(catalog)
    ]
    return CatalogRelation(name="_is_schemata", columns=columns, rows=rows)


def _build_is_tables(
    catalog: FacadeCatalog, datasource: str,
) -> CatalogRelation:
    columns = [
        FacadeColumn(name="table_catalog", type=DataType.STRING),
        FacadeColumn(name="table_schema", type=DataType.STRING),
        FacadeColumn(name="table_name", type=DataType.STRING),
        FacadeColumn(name="table_type", type=DataType.STRING),
    ]
    rows = [{"table_catalog": datasource, "table_schema": sch.name,
             "table_name": tbl.name, "table_type": tbl.table_type}
            for sch in catalog.schemas for tbl in sch.tables]
    return CatalogRelation(name="_is_tables", columns=columns, rows=rows)


def _check_collision(seen: dict[int, str], oid: int, key: str) -> None:
    prior = seen.get(oid)
    if prior is not None and prior != key:
        raise ValueError(
            f"pg_catalog OID collision: {key!r} and {prior!r} both hash to {oid}"
        )
    seen[oid] = key


# Must list every ``_build_pg_*`` relation, or bare refs misroute as user tables.
_PG_CATALOG_NAMES = frozenset(PG14_COLUMNS)

_INFO_SCHEMA_NAMES = frozenset({
    "columns", "table_constraints", "key_column_usage", "referential_constraints", "constraint_column_usage",
    "schemata", "tables",
})


def _is_known_catalog_table(tbl: exp.Table) -> bool:
    """True if ``tbl`` is any ``pg_catalog``/``information_schema`` table, or a known bare pg_catalog name.

    Unknown qualified tables are synthesized empty at execute time; bare names need
    an allowlist match so they never shadow same-named user datasets.
    """
    name = str(tbl.name).lower()
    schema_part = tbl.args.get("db")
    schema = None
    if schema_part is not None:
        schema = (str(schema_part.this) if hasattr(schema_part, "this") else str(schema_part)).lower()
    catalog_part = tbl.args.get("catalog")
    catalog = None
    if catalog_part is not None:
        catalog = (
            str(catalog_part.this) if hasattr(catalog_part, "this") else str(catalog_part)
        ).lower()
        if catalog != CATALOG_NAME.lower():
            return False
    if schema == "information_schema":
        return True
    if schema == "pg_catalog":
        return True
    if schema is None:
        return name in _PG_CATALOG_NAMES
    return False


def is_catalog_only(parsed: exp.Expression) -> bool:
    """True iff every table in ``parsed`` is a catalog relation or CTE, and it references at least one.

    A tableless SELECT qualifies only if it references a catalog function; otherwise
    routing it through DuckDB would widen the accepted SQL surface.
    """
    cte_names = {
        str(cte.alias).lower() for cte in parsed.find_all(exp.CTE)
        if cte.alias
    }
    saw_catalog_table = False
    for tbl in parsed.find_all(exp.Table):
        name = str(tbl.name).lower()
        if name in cte_names:
            continue
        if not _is_known_catalog_table(tbl):
            return False
        saw_catalog_table = True
    if saw_catalog_table:
        return True
    return _references_catalog_function(parsed)


_CATALOG_FUNCTION_NAMES = frozenset({
    # Underscored spellings (Anonymous + bare-word Column refs).
    "current_database", "current_catalog", "current_user", "session_user",
    "current_role", "current_schemas",
    "format_type", "obj_description", "col_description", "pg_get_userbyid",
    "pg_table_is_visible", "pg_get_expr", "pg_total_relation_size",
    "pg_encoding_to_char",
    "has_table_privilege", "has_any_column_privilege", "has_schema_privilege",
    "_pg_expandarray",
    "pg_get_constraintdef", "pg_get_indexdef", "pg_get_triggerdef",
    "pg_get_viewdef", "pg_get_partkeydef", "pg_get_ruledef",
    "pg_get_functiondef", "pg_get_statisticsobjdef",
    "pg_get_statisticsobjdef_columns", "pg_get_statisticsobjdef_expressions",
    "pg_get_serial_sequence", "pg_column_is_updatable",
    "pg_get_object_address", "pg_identify_object", "pg_size_pretty",
    "pg_relation_size", "pg_indexes_size", "pg_table_size",
    "pg_database_size", "pg_tablespace_size",
    # sqlglot Func class keys (no underscore).
    "currentdatabase", "currentcatalog", "currentuser", "sessionuser",
    "currentrole", "currentschema", "currentschemas",
})


def _references_catalog_function(parsed: exp.Expression) -> bool:
    """True iff ``parsed`` has a ``::reg*`` cast, a catalog-qualified call, or a known stub function."""
    return (
        _has_catalog_cast(parsed)
        or _has_catalog_qualified_dot(parsed)
        or _has_catalog_function_call(parsed)
    )


_CATALOG_CAST_KINDS = frozenset({"regclass", "regproc", "regtype"})
_CATALOG_DOT_SCHEMAS = frozenset({"pg_catalog", "information_schema"})


def _has_catalog_cast(parsed: exp.Expression) -> bool:
    for cast in parsed.find_all(exp.Cast):
        to = cast.args.get("to")
        kind = getattr(to, "this", None) if to is not None else None
        if kind is not None and str(kind).lower() in _CATALOG_CAST_KINDS:
            return True
    return False


def _has_catalog_qualified_dot(parsed: exp.Expression) -> bool:
    for dot in parsed.find_all(exp.Dot):
        lhs = dot.this
        if isinstance(lhs, exp.Identifier) and str(lhs.this).lower() in _CATALOG_DOT_SCHEMAS:
            return True
    return False


def _has_catalog_function_call(parsed: exp.Expression) -> bool:
    for node in parsed.walk():
        if _function_name_lower(node) in _CATALOG_FUNCTION_NAMES:
            return True
        # sqlglot parses bareword niladic functions (``current_role``) as an unqualified Column.
        if isinstance(node, exp.Column) and not node.table:
            ident = node.this
            if isinstance(ident, exp.Identifier):
                name = str(ident.this).lower()
                if name in _CATALOG_FUNCTION_NAMES:
                    return True
    return False


# Rewritten to literals, not macros: DuckDB macros can't overload arity (has_*_privilege has 2 and 3).
_CONSTANT_STUB_LITERALS: dict[str, Any] = {
    "has_table_privilege": True,
    "has_any_column_privilege": True,
    "has_schema_privilege": True,
    "pg_get_userbyid": "slayer",
    "pg_table_is_visible": True,
    "pg_total_relation_size": 0,
    "pg_get_expr": None,
    "pg_encoding_to_char": "UTF8",
    "pg_type_is_visible": True,
    # NULL = absent, as real Postgres answers for objects that don't exist.
    "pg_get_triggerdef": None,
    "pg_get_viewdef": None,
    "pg_get_partkeydef": None,
    "pg_get_ruledef": None,
    "pg_get_functiondef": None,
    "pg_get_statisticsobjdef": None,
    "pg_get_statisticsobjdef_columns": None,
    "pg_get_statisticsobjdef_expressions": None,
    "pg_get_serial_sequence": None,
    "pg_column_is_updatable": False,
    "pg_get_object_address": None,
    "pg_identify_object": None,
    "pg_size_pretty": "0 bytes",
    "pg_relation_size": 0,
    "pg_indexes_size": 0,
    "pg_table_size": 0,
    "pg_database_size": 0,
    "pg_tablespace_size": 0,
}

# Renamed to private macros; one taking fewer arguments than Postgres's drops the rest (``pretty`` and the like).
_LOOKUP_STUB_NAMES: dict[str, str] = {
    "format_type": "_slayer_format_type",
    "obj_description": "_slayer_obj_description",
    "col_description": "_slayer_col_description",
    "_pg_expandarray": "_slayer_pg_expandarray",
    "pg_get_constraintdef": "_slayer_constraintdef",
    "pg_get_indexdef": "_slayer_indexdef",
}
_STUB_ARITY: dict[str, int] = {"obj_description": 1, "pg_get_constraintdef": 1, "pg_get_indexdef": 1}


def _function_name_lower(node: exp.Expression) -> str | None:
    """Lowercased function name of ``node``, or None if it isn't a function call."""
    if isinstance(node, exp.Anonymous):
        n = node.args.get("this")
        if n is not None:
            return str(n).lower()
    if isinstance(node, exp.Func):
        return type(node).key.lower()
    return None


def _to_literal(value: Any) -> exp.Expression:
    """Build a sqlglot Literal for ``value``."""
    if value is None:
        return exp.Null()
    if isinstance(value, bool):
        return exp.Boolean(this=value)
    if isinstance(value, int):
        return exp.Literal.number(value)
    return exp.Literal.string(str(value))


def _unwrap_qualified_stub_call(node: exp.Expression) -> exp.Expression | None:
    """Rewrite a ``pg_catalog.``/``information_schema.``-qualified call (a sqlglot Dot) as a bare call, or None."""
    if not isinstance(node, exp.Dot):
        return None
    lhs = node.this
    rhs = node.expression
    if not isinstance(lhs, exp.Identifier):
        return None
    schema = str(lhs.this).lower()
    if schema not in {"information_schema", "pg_catalog"}:
        return None
    name = _function_name_lower(rhs)
    if name is None:
        return None
    if name in _CONSTANT_STUB_LITERALS:
        return _to_literal(_CONSTANT_STUB_LITERALS[name])
    if name in _LOOKUP_STUB_NAMES:
        private = _LOOKUP_STUB_NAMES[name]
        args = list(rhs.args.get("expressions") or [])
        return exp.Anonymous(this=private, expressions=args[:_STUB_ARITY.get(name, len(args))])
    # Unknown fn: bare it — many exist in DuckDB; a left-in Dot reads as a missing column.
    args = list(rhs.args.get("expressions") or [])
    return exp.Anonymous(this=name, expressions=args)


class _AstRewriter:
    """Postgres → DuckDB-ready AST pre-rewrite (qualifiers, ``::reg*`` casts, session functions,
    stub renames, regex and ``OPERATOR(pg_catalog.x)`` operators, ``COLLATE pg_catalog.default``)."""

    def __init__(self, *, datasource: str,
                 regclass_map: dict[str, int] | None = None) -> None:
        self.datasource = datasource
        self.regclass_map: dict[str, int] = regclass_map or {}

    def rewrite(self, parsed: exp.Expression) -> exp.Expression:
        parsed = parsed.transform(self._strip_schema_qualifiers)
        parsed = parsed.transform(self._strip_column_schema_qualifiers)
        parsed = parsed.transform(self._rewrite_current_schemas_indexed)
        parsed = parsed.transform(self._rewrite_current_schemas_bare)
        parsed = parsed.transform(self._rewrite_pg_format_quoted_ident)
        # Before the reg* passes, so ``pg_catalog.regclass`` reaches them as bare ``regclass``.
        parsed = parsed.transform(self._rewrite_schema_qualified_cast)
        parsed = parsed.transform(self._rewrite_regclass_casts)
        parsed = parsed.transform(self._rewrite_regproc_regtype_casts)
        parsed = parsed.transform(self._substitute_context_functions)
        parsed = parsed.transform(self._rename_stub_functions)
        parsed = parsed.transform(self._rewrite_regex_operators)
        parsed = parsed.transform(self._rewrite_schema_qualified_operator)
        parsed = parsed.transform(self._strip_collate_clause)
        parsed = parsed.transform(self._rewrite_json_build_object)
        parsed = parsed.transform(self._rewrite_any_array)
        # Last, so known stubs claim their calls first.
        parsed = parsed.transform(self._stub_unknown_pg_functions)
        return parsed

    @staticmethod
    def _strip_schema_qualifiers(node: exp.Expression) -> exp.Expression:
        if not isinstance(node, exp.Table):
            return node
        schema_part = node.args.get("db")
        if schema_part is None:
            return node
        schema_name = (
            str(schema_part.this) if hasattr(schema_part, "this") else str(schema_part)
        ).lower()
        if schema_name == "pg_catalog":
            new = node.copy()
            new.set("db", None)
            new.set("catalog", None)
            return new
        if schema_name == "information_schema":
            new = node.copy()
            new.set("db", None)
            new.set("catalog", None)
            inner_name = str(new.this.this) if hasattr(new.this, "this") else str(new.this)
            new.set("this", exp.Identifier(this=f"_is_{inner_name.lower()}", quoted=False))
            return new
        return node

    @staticmethod
    def _rewrite_pg_format_quoted_ident(node: exp.Expression) -> exp.Expression:
        """``FORMAT('%I.%I', a, b)`` → ``CONCAT(a, '.', b)`` and ``FORMAT('%I', a)`` → ``a``.

        DuckDB's printf-style ``FORMAT`` doesn't know ``%I``.
        """
        if not isinstance(node, exp.Format):
            return node
        fmt = node.this
        if not (isinstance(fmt, exp.Literal) and fmt.is_string):
            return node
        spec = str(fmt.this)
        rest = list(node.args.get("expressions") or [])
        if spec == "%I.%I" and len(rest) == 2:
            return exp.Anonymous(
                this="concat",
                expressions=[rest[0], exp.Literal.string("."), rest[1]],
            )
        if spec == "%I" and len(rest) == 1:
            return rest[0]
        return node

    @staticmethod
    def _strip_column_schema_qualifiers(node: exp.Expression) -> exp.Expression:
        """Column-side mirror of ``_strip_schema_qualifiers`` (``information_schema.X.c`` → ``_is_X.c``)."""
        if not isinstance(node, exp.Column):
            return node
        db_part = node.args.get("db")
        table_part = node.args.get("table")
        if db_part is None:
            return node
        schema = (
            str(db_part.this) if hasattr(db_part, "this") else str(db_part)
        ).lower()
        if schema not in {"pg_catalog", "information_schema"}:
            return node
        new = node.copy()
        new.set("db", None)
        new.set("catalog", None)  # else a stale ``slayer.pg_class.oid`` fails to bind
        if schema == "information_schema" and table_part is not None:
            tbl_name = (
                str(table_part.this) if hasattr(table_part, "this") else str(table_part)
            ).lower()
            new.set("table", exp.Identifier(this=f"_is_{tbl_name}", quoted=False))
        return new

    @staticmethod
    def _rewrite_current_schemas_bare(node: exp.Expression) -> exp.Expression:
        """Unindexed ``current_schemas(...)`` → ``['public']``, not DuckDB's own schema list."""
        if _AstRewriter._is_current_schemas(node):
            return exp.Anonymous(
                this="list_value", expressions=[exp.Literal.string("public")],
            )
        return node

    @staticmethod
    def _is_current_schemas(node: exp.Expression) -> bool:
        if isinstance(node, exp.CurrentSchemas):
            return True
        if _function_name_lower(node) == "current_schemas":
            return True
        if isinstance(node, exp.Dot):
            lhs = node.this
            rhs = node.expression
            if isinstance(lhs, exp.Identifier) and str(lhs.this).lower() == "pg_catalog":
                if isinstance(rhs, exp.CurrentSchemas):
                    return True
                if _function_name_lower(rhs) == "current_schemas":
                    return True
        return False

    @staticmethod
    def _rewrite_current_schemas_indexed(node: exp.Expression) -> exp.Expression:
        # Only ``current_schemas(...)[1]`` collapses to 'public'.
        if not isinstance(node, exp.Bracket):
            return node
        inner = node.this
        if isinstance(inner, exp.Paren):
            inner = inner.this
        if not _AstRewriter._is_current_schemas(inner):
            return node
        indices = node.args.get("expressions") or []
        if len(indices) != 1:
            return node
        index = indices[0]
        if not (isinstance(index, exp.Literal) and not index.is_string):
            return node
        try:
            # A release keeping the written index records its base; an earlier one rebased it to 0.
            written = int(str(index.this)) + (0 if node.args.get("source_offset") is not None else 1)
        except ValueError:
            return node
        if written != 1:
            return node
        return exp.Literal.string("public")

    def _rewrite_regclass_casts(self, node: exp.Expression) -> exp.Expression:
        if not isinstance(node, exp.Cast):
            return node
        target_kind = self._cast_target_kind(node)
        if target_kind != "regclass":
            return node
        inner = node.this
        if isinstance(inner, exp.Literal) and inner.is_string:
            text = inner.this  # raw string value (no quotes)
            return exp.Literal.number(self._lookup_static_regclass(text))
        # Numeric inners (``c.oid``, ``0``) are already OIDs; the UDF is VARCHAR-only.
        if isinstance(inner, exp.Column):
            return inner
        if isinstance(inner, exp.Literal) and not inner.is_string:
            return inner
        # Dynamic names, e.g. Metabase's ``CAST(FORMAT('%I.%I', s, t) AS regclass)``.
        return exp.Anonymous(this="slayer_regclass_oid", expressions=[inner])

    @staticmethod
    def _cast_target_kind(node: exp.Cast) -> str | None:
        to = node.args.get("to")
        if to is None:
            return None
        kind_attr = getattr(to, "this", None)
        if kind_attr is not None:
            return str(kind_attr).lower()
        return None

    def _lookup_static_regclass(self, text: str) -> int:
        return (
            self.regclass_map.get(text)
            or self.regclass_map.get(text.lower())
            or self.regclass_map.get(text.split(".")[-1].lower(), 0)
        )

    def _rewrite_regproc_regtype_casts(self, node: exp.Expression) -> exp.Expression:
        """``::regproc``-family casts → ``0``; ``::regtype`` → the type's OID; ``::regtype::text`` → its name."""
        if not isinstance(node, exp.Cast):
            return node
        target_kind = self._cast_target_kind(node)
        if target_kind in {"regproc", "regoper", "regoperator", "regprocedure"}:
            return exp.Literal.number(0)
        if target_kind == "regtype":
            return self._regtype_oid(node.this)
        inner = node.this
        if (isinstance(inner, exp.Cast) and self._cast_target_kind(inner) == "regtype"
                and node.to.is_type(*exp.DataType.TEXT_TYPES)):
            return exp.Anonymous(this="_slayer_regtype_text", expressions=[self._regtype_oid(inner.this)])
        return node

    @staticmethod
    def _regtype_oid(inner: Expression) -> Expression:
        """A ``::regtype`` operand as its OID: a type name's (``0`` when unknown); an OID as is."""
        if isinstance(inner, exp.Literal) and inner.is_string:
            return exp.Literal.number(_KNOWN_TYPE_OIDS.get(str(inner.this).lower(), 0))
        return inner

    def _substitute_context_functions(self, node: exp.Expression) -> exp.Expression:
        substituted = (
            self._substitute_qualified_context_call(node)
            or self._substitute_qualified_context_column(node)
            or self._substitute_dedicated_func(node)
            or self._substitute_bareword_column(node)
            or self._substitute_anonymous_function(node)
        )
        return substituted if substituted is not None else node

    def _substitute_qualified_context_call(
        self, node: exp.Expression,
    ) -> exp.Expression | None:
        """Replace the whole ``pg_catalog.<ctx-fn>()`` Dot, so it can't end up wrapping a literal."""
        if not isinstance(node, exp.Dot):
            return None
        lhs = node.this
        if not isinstance(lhs, exp.Identifier):
            return None
        if str(lhs.this).lower() != "pg_catalog":
            return None
        rhs = node.expression
        return (
            self._substitute_dedicated_func(rhs)
            or self._substitute_bareword_column(rhs)
            or self._substitute_anonymous_function(rhs)
        )

    def _substitute_qualified_context_column(
        self, node: exp.Expression,
    ) -> exp.Expression | None:
        """Replace no-parens ``pg_catalog.current_user`` (a Column with table ``pg_catalog``)."""
        if not isinstance(node, exp.Column):
            return None
        table = node.args.get("table")
        if table is None:
            return None
        table_name = (
            str(table.this) if hasattr(table, "this") else str(table)
        ).lower()
        if table_name != "pg_catalog":
            return None
        ident = node.this
        if not isinstance(ident, exp.Identifier):
            return None
        return self._literal_for_context_name(str(ident.this).lower())

    def _substitute_dedicated_func(self, node: exp.Expression) -> exp.Expression | None:
        """Dedicated sqlglot Func subclasses (typed nodes for niladic ctx fns)."""
        if isinstance(node, (exp.CurrentDatabase, getattr(exp, "CurrentCatalog", exp.CurrentDatabase))):
            return exp.Literal.string(self.datasource)
        if isinstance(node, (exp.CurrentUser, exp.SessionUser)):
            return exp.Literal.string("slayer")
        if isinstance(node, exp.CurrentSchema):
            return exp.Literal.string("public")
        return None

    def _substitute_bareword_column(self, node: exp.Expression) -> exp.Expression | None:
        """Bare ``current_role`` parses as an unqualified Column (``node.table == ""``)."""
        if not (isinstance(node, exp.Column) and not node.table):
            return None
        ident = node.this
        if not isinstance(ident, exp.Identifier):
            return None
        return self._literal_for_context_name(str(ident.this).lower())

    def _substitute_anonymous_function(self, node: exp.Expression) -> exp.Expression | None:
        """Less-common Anonymous function spellings — fallback path."""
        name = _function_name_lower(node)
        if name is None:
            return None
        return self._literal_for_context_name(name)

    def _literal_for_context_name(self, name: str) -> exp.Expression | None:
        if name in {"current_database", "current_catalog",
                    "currentdatabase", "currentcatalog"}:
            return exp.Literal.string(self.datasource)
        if name in {"current_user", "session_user", "current_role",
                    "currentuser", "sessionuser", "currentrole"}:
            return exp.Literal.string("slayer")
        # DuckDB's own current_schema returns 'main'.
        if name in {"current_schema", "currentschema"}:
            return exp.Literal.string("public")
        return None

    @staticmethod
    def _rename_stub_functions(node: exp.Expression) -> exp.Expression:
        # e.g. ``(information_schema._pg_expandarray(i.indkey)).n``: rename inner, keep outer field access.
        unwrapped = _unwrap_qualified_stub_call(node)
        if unwrapped is not None:
            return unwrapped
        name = _function_name_lower(node)
        if name is None:
            return node
        if name in _CONSTANT_STUB_LITERALS:
            return _to_literal(_CONSTANT_STUB_LITERALS[name])
        if name in _LOOKUP_STUB_NAMES:
            private = _LOOKUP_STUB_NAMES[name]
            args = list(node.args.get("expressions") or [])
            return exp.Anonymous(this=private, expressions=args[:_STUB_ARITY.get(name, len(args))])
        return node

    @staticmethod
    def _rewrite_any_array(node: Expression) -> Expression:
        """``<x> = ANY(<array>)`` as ``list_contains(<array>, <x>)``: DuckDB reads ``ANY`` as a subquery, which an
        outer join's condition may not hold."""
        if not isinstance(node, exp.EQ) or not isinstance(node.expression, exp.Any):
            return node
        inner = node.expression.this
        if isinstance(inner, exp.Paren):
            inner = inner.this
        if isinstance(inner, (exp.Query, exp.Subquery)):
            return node
        return exp.Anonymous(this="list_contains", expressions=[inner, node.this])

    @staticmethod
    def _rewrite_json_build_object(node: Expression) -> Expression:
        """``json_build_object(k, v, …)`` as the text Postgres gives it: ``{"k" : v, …}``."""
        if not isinstance(node, exp.JSONObject) and _function_name_lower(node) != "json_build_object":
            return node
        items = list(node.expressions)
        if isinstance(node, exp.JSONObject):
            items = [part for pair in items for part in (pair.this, pair.expression)]
        if len(items) % 2:
            return node

        def text(value: Expression) -> Expression:
            return exp.cast(exp.Anonymous(this="to_json", expressions=[value]), to="VARCHAR")

        parts: list[Expression] = [exp.Literal.string("{")]
        for i in range(0, len(items), 2):
            if i:
                parts.append(exp.Literal.string(", "))
            # A key is its text; a NULL value is ``null``.
            parts += [text(exp.cast(items[i], to="VARCHAR")), exp.Literal.string(" : "),
                      exp.Coalesce(this=text(items[i + 1]), expressions=[exp.Literal.string("null")])]
        parts.append(exp.Literal.string("}"))
        return exp.Anonymous(this="concat", expressions=parts)

    # DuckDB-native ``pg_*`` names we must NOT rewrite.
    _DUCKDB_NATIVE_PG_FUNCTIONS: frozenset[str] = frozenset()

    @classmethod
    def _stub_unknown_pg_functions(cls, node: exp.Expression) -> exp.Expression:
        """Unknown ``pg_*`` calls → NULL with a warning; non-``pg_`` names stay so typos still fail."""
        if not isinstance(node, exp.Anonymous):
            return node
        name = str(node.args.get("this", "")).lower()
        if not name.startswith("pg_"):
            return node
        if name in _CATALOG_FUNCTION_NAMES:
            return node
        if name in cls._DUCKDB_NATIVE_PG_FUNCTIONS:
            return node
        logger.warning(
            "pg-facade: stubbed unknown Postgres helper function %s(...) → NULL — "
            "consider adding it to _CONSTANT_STUB_LITERALS if this recurs.",
            name,
        )
        return exp.Null()

    @staticmethod
    def _rewrite_regex_operators(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.RegexpLike):
            return exp.Anonymous(
                this="regexp_matches",
                expressions=[node.this, node.expression],
            )
        if isinstance(node, exp.RegexpILike):
            return exp.Anonymous(
                this="regexp_matches",
                expressions=[node.this, node.expression, exp.Literal.string("i")],
            )
        return node

    # psql emits ``x OPERATOR(pg_catalog.~) y`` (``\du <pattern>``); DuckDB has no OPERATOR() syntax.
    _PG_REGEX_OPS = {"~", "~*", "!~", "!~*"}

    @staticmethod
    def _rewrite_schema_qualified_operator(node: exp.Expression) -> exp.Expression:
        if not isinstance(node, exp.Operator):
            return node
        raw = str(node.args.get("operator", ""))
        op = raw.rsplit(".", 1)[-1]
        lhs = node.this
        rhs = node.expression
        if op == "~":
            return exp.Anonymous(this="regexp_matches", expressions=[lhs, rhs])
        if op == "~*":
            return exp.Anonymous(
                this="regexp_matches",
                expressions=[lhs, rhs, exp.Literal.string("i")],
            )
        if op == "!~":
            return exp.Not(this=exp.Anonymous(
                this="regexp_matches", expressions=[lhs, rhs],
            ))
        if op == "!~*":
            return exp.Not(this=exp.Anonymous(
                this="regexp_matches",
                expressions=[lhs, rhs, exp.Literal.string("i")],
            ))
        return exp.condition(f"({lhs.sql()}) {op} ({rhs.sql()})")

    # psql's ``COLLATE pg_catalog."default"`` has no DuckDB equivalent; byte-wise suits ASCII names.
    @staticmethod
    def _strip_collate_clause(node: exp.Expression) -> exp.Expression:
        if isinstance(node, exp.Collate):
            return node.this
        return node

    # psql's ``CAST(x AS pg_catalog.text)`` → DuckDB type; unknown → VARCHAR.
    _PG_TO_DUCKDB_TYPES: dict[str, str] = {
        "text": "VARCHAR", "varchar": "VARCHAR", "char": "VARCHAR",
        "name": "VARCHAR",
        "int2": "SMALLINT", "int4": "INTEGER", "int8": "BIGINT",
        "oid": "BIGINT",
        "float4": "REAL", "float8": "DOUBLE", "numeric": "DECIMAL",
        "bool": "BOOLEAN", "date": "DATE",
        "timestamp": "TIMESTAMP", "timestamptz": "TIMESTAMP",
        "bytea": "BLOB",
    }
    # Kept as bare reg* types so the OID-lookup passes handle them.
    _PG_REG_TYPES = frozenset({
        "regclass", "regproc", "regtype",
        "regoper", "regoperator", "regprocedure",
    })

    @classmethod
    def _rewrite_schema_qualified_cast(cls, node: exp.Expression) -> exp.Expression:
        if not isinstance(node, exp.DataType):
            return node
        # sqlglot: ``pg_catalog.<type>`` = USERDEFINED with a dotted ``kind``.
        if node.args.get("this") != exp.DataType.Type.USERDEFINED:
            return node
        kind = node.args.get("kind")
        if not isinstance(kind, exp.Dot):
            return node
        lhs = kind.this
        rhs = kind.expression
        if not (isinstance(lhs, exp.Identifier) and str(lhs.this).lower() == "pg_catalog"):
            return node
        if not isinstance(rhs, exp.Identifier):
            return node
        pg_type = str(rhs.this).lower()
        if pg_type in cls._PG_REG_TYPES:
            return exp.DataType.build(pg_type.upper(), dialect="postgres")
        duckdb_type = cls._PG_TO_DUCKDB_TYPES.get(pg_type, "VARCHAR")
        return exp.DataType.build(duckdb_type)


_DUCKDB_TO_DATATYPE: dict[str, DataType] = {
    "TINYINT": DataType.INTEGER, "SMALLINT": DataType.INTEGER,
    "INTEGER": DataType.INTEGER, "BIGINT": DataType.INTEGER, "HUGEINT": DataType.INTEGER,
    "UTINYINT": DataType.INTEGER, "USMALLINT": DataType.INTEGER,
    "UINTEGER": DataType.INTEGER, "UBIGINT": DataType.INTEGER,
    "INT1": DataType.INTEGER, "INT2": DataType.INTEGER, "INT4": DataType.INTEGER,
    "INT8": DataType.INTEGER,
    "BIGINT[]": DataType.STRING,  # arrays fall back to TEXT
    "REAL": DataType.FLOAT, "FLOAT": DataType.FLOAT,
    "DOUBLE": DataType.FLOAT, "DECIMAL": DataType.DECIMAL,
    "NUMERIC": DataType.DECIMAL, "FLOAT4": DataType.FLOAT,
    "FLOAT8": DataType.FLOAT,
    "BOOLEAN": DataType.BOOLEAN, "BOOL": DataType.BOOLEAN,
    "DATE": DataType.DATE,
    "TIMESTAMP": DataType.DATETIME,
    "TIMESTAMP_NS": DataType.DATETIME, "TIMESTAMP_MS": DataType.DATETIME,
    "TIMESTAMP_S": DataType.DATETIME,
    "DATETIME": DataType.DATETIME,
    "VARCHAR": DataType.STRING, "TEXT": DataType.STRING, "STRING": DataType.STRING,
    "CHAR": DataType.STRING, "BPCHAR": DataType.STRING,
}


def _result_column(name: str, typename: str, pg_type: str | None) -> FacadeColumn:
    """A catalog answer's column of DuckDB type ``typename``; a list one is a typed array of its element's type."""
    if typename.strip().endswith("[]"):
        return FacadeColumn(name=name, type=DataType.ARRAY,
                            element=_duckdb_typename_to_datatype(typename.strip()[:-2]), pg_type=pg_type)
    return FacadeColumn(name=name, type=_duckdb_typename_to_datatype(typename), pg_type=pg_type)


#: Each relation's columns, in order, with the Postgres type of each a catalog relation types.
_Columns = dict[str, str | None]


def _output_pg_types(query: Expression | exp.Expr, relations: dict[str, _Columns],
                     ctes: dict[str, _Columns | None] | None = None) -> list[str | None] | None:
    """The Postgres type of each output column of ``query`` that reads a relation's column, or an expression over
    such columns, as is, else ``None``; ``None`` when its columns are not known."""
    if not isinstance(query, exp.Select):
        return None
    ctes = _typed_ctes(query, relations=relations, ctes=dict(ctes or {}))
    from_ = query.args.get("from_")
    sources: dict[str, _Columns | None] = {}
    for source in [*([from_.this] if from_ else []), *(join.this for join in query.args.get("joins") or [])]:
        sources[source.alias_or_name.lower()] = _source_columns(source, relations=relations, ctes=ctes)
    out: list[str | None] = []
    for projection in query.expressions:
        column = projection.unalias()
        if isinstance(column, exp.Star) or (isinstance(column, exp.Column) and isinstance(column.this, exp.Star)):
            starred = _star_pg_types(column, sources)
            if starred is None:
                return None
            out += starred
        else:
            out.append(_expression_pg_type(column, sources=sources, relations=relations, ctes=ctes))
    return out


def _star_pg_types(star: Expression, sources: dict[str, _Columns | None]) -> list[str | None] | None:
    """The types a ``*`` (or ``t.*``) expands to; ``None`` when a source it reads is not known."""
    read = [sources.get(star.table.lower())] if isinstance(star, exp.Column) else list(sources.values())
    if any(columns is None for columns in read):
        return None
    return [kind for columns in read if columns is not None for kind in columns.values()]


def _typed_ctes(query: exp.Select, *, relations: dict[str, _Columns],
                 ctes: dict[str, _Columns | None]) -> dict[str, _Columns | None]:
    """``ctes`` with each CTE of ``query``'s ``WITH`` added: its columns typed by its query, a recursive one's by its
    non-recursive term as Postgres types it; ``None`` if unknown."""
    with_ = query.args.get("with_")
    if with_ is None:
        return ctes
    for cte in with_.expressions:
        names = _cte_names(cte)
        body = cte.this.this if with_.args.get("recursive") and isinstance(cte.this, exp.Union) else cte.this
        kinds = _output_pg_types(body, relations, ctes)
        ctes[str(cte.alias).lower()] = (dict(zip(names, kinds)) if kinds is not None and "*" not in names
                                        and len(names) == len(kinds) else None)
    return ctes


def _cte_names(cte: exp.CTE) -> list[str]:
    """A CTE's output names: its column list's, else its query's."""
    alias = cte.args.get("alias")
    if alias is not None and alias.columns:
        return [str(c.name) for c in alias.columns]
    return cte.this.named_selects if isinstance(cte.this, exp.Query) else []


def _expression_pg_type(expression: Expression, *, sources: dict[str, _Columns | None],
                        relations: dict[str, _Columns], ctes: dict[str, _Columns | None]) -> str | None:
    """The Postgres type of a projection that passes a typed column through, else ``None``: a column, a CASE or
    COALESCE whose branches agree, a scalar subquery, or ``array_agg`` of one."""
    def typed(inner: Expression) -> str | None:
        return _expression_pg_type(inner, sources=sources, relations=relations, ctes=ctes)

    if isinstance(expression, exp.Column):
        return _column_pg_type(expression, sources)
    if isinstance(expression, exp.Paren):
        return typed(expression.this)
    branches = _branches(expression)
    if branches is not None:
        return _agreed(branches, typed)
    if isinstance(expression, exp.Subquery) and isinstance(expression.this, exp.Query):
        kinds = _output_pg_types(expression.this, relations, ctes)
        return kinds[0] if kinds is not None and len(kinds) == 1 else None
    if isinstance(expression, exp.ArrayAgg):
        inner = expression.this.this if isinstance(expression.this, exp.Order) else expression.this
        element = typed(inner)
        return f"{element}[]" if element is not None and not element.endswith("[]") else None
    return None


def _branches(expression: Expression) -> list[Expression] | None:
    """The values a CASE or COALESCE may take; ``None`` for any other expression."""
    if isinstance(expression, exp.Case):
        default = expression.args.get("default")
        return [*(i.args["true"] for i in expression.args.get("ifs") or []), *([default] if default else [])]
    if isinstance(expression, exp.Coalesce):
        return [expression.this, *expression.expressions]
    return None


def _agreed(branches: list[Expression], typed: Callable[[Expression], str | None]) -> str | None:
    """The one type the non-NULL ``branches`` agree on; ``None`` when one is unknown or they differ."""
    kinds = {typed(b) for b in branches if not isinstance(b, exp.Null)}
    return kinds.pop() if len(kinds) == 1 and None not in kinds else None


def _source_columns(source: Expression, *, relations: dict[str, _Columns],
                    ctes: dict[str, _Columns | None]) -> _Columns | None:
    """The columns a ``FROM`` item gives: a CTE's or a relation's, or a subquery's typed by its own output; ``None``
    if unknown."""
    if isinstance(source, exp.Table) and isinstance(source.this, exp.Identifier):
        name = source.name.lower()
        return ctes[name] if name in ctes else relations.get(name)
    if isinstance(source, exp.Subquery) and isinstance(source.this, exp.Query):
        names = source.this.named_selects
        kinds = _output_pg_types(source.this, relations, ctes)
        if kinds is None or "*" in names or len(names) != len(kinds):
            return None
        return dict(zip(names, kinds))
    return None


def _column_pg_type(column: exp.Column, sources: dict[str, _Columns | None]) -> str | None:
    """The Postgres type of the source column ``column`` names; ``None`` when no single known source holds it."""
    if column.table:
        held = sources.get(column.table.lower())
        return held.get(column.name) if held else None
    if any(columns is None for columns in sources.values()):
        return None
    holders = [columns for columns in sources.values() if columns is not None and column.name in columns]
    return holders[0][column.name] if len(holders) == 1 else None


def _duckdb_typename_to_datatype(typename: str) -> DataType:
    """Map a DuckDB type name to a coarse ``DataType``; an array, a struct and anything unmapped → STRING."""
    if str(typename).strip().endswith("]"):
        return DataType.STRING
    base = str(typename).split("(")[0].split("[")[0].strip().upper()
    return _DUCKDB_TO_DATATYPE.get(base, DataType.STRING)


_KIND_TO_DUCKDB_CREATE: dict[TypeKind, str] = {
    TypeKind.INT: "BIGINT",
    TypeKind.DECIMAL: "DECIMAL(38, 9)",
    TypeKind.DOUBLE: "DOUBLE",
    TypeKind.TEXT: "VARCHAR",
    TypeKind.BOOLEAN: "BOOLEAN",
    TypeKind.DATE: "DATE",
    TypeKind.TIMESTAMP: "TIMESTAMP",
    TypeKind.TIME: "TIME",
}
_DATATYPE_TO_DUCKDB_CREATE: dict[DataType, str] = {
    t: _KIND_TO_DUCKDB_CREATE[t.kind] for t in DataType if t.kind in _KIND_TO_DUCKDB_CREATE}


class CatalogSqlExecutor:
    """In-memory DuckDB with the catalog materialised; expensive — cache via ``executor_for``."""

    def __init__(
        self,
        *,
        catalog: FacadeCatalog,
        datasource: str,
        extra_relations: Iterable[CatalogRelation] | None = None,
        type_names: TypeNames = udt_name,
        strict: bool = False,
    ) -> None:
        self._datasource = datasource
        # Whether a catalog relation it does not serve is refused, rather than read as empty.
        self._strict = strict
        # One connection: a server answering on several threads runs one catalog query at a time.
        self._lock = threading.Lock()
        self._conn = duckdb.connect(":memory:")
        # Block file/HTTP readers (``read_text('/etc/hostname')``) and lock config against re-enabling.
        self._conn.execute("SET enable_external_access = false")
        try:
            self._conn.execute("SET lock_configuration = true")
        except duckdb.Error:
            pass  # older DuckDB lacks lock_configuration
        # regclass names: ``<schema>.<t>`` (else COL_DESCRIPTION gets OID 0), ``public.<t>`` alias, bare ``<t>``.
        self._regclass_map: dict[str, int] = dict(KNOWN_SYSTEM_OIDS)
        for ds, tbl in _all_tables(catalog):
            oid = _table_oid(ds, tbl)
            self._regclass_map[f"{ds}.{tbl.name}"] = oid
            self._regclass_map[f"public.{tbl.name}"] = oid
            self._regclass_map[tbl.name] = oid
        self._rewriter = _AstRewriter(
            datasource=datasource, regclass_map=self._regclass_map,
        )
        relations = build_catalog_relations(
            catalog, datasource, extra_relations=extra_relations, type_names=type_names,
        )
        self._registered_tables: set[str] = set()
        self._relation_columns: dict[str, _Columns] = {}
        for relation in relations:
            self._register_relation(relation)
        self._register_definitions(catalog_keys(catalog))
        self._register_stubs()

    def _register_relation(self, relation: CatalogRelation) -> None:
        table = exp.table_(relation.name, quoted=True)
        column_defs = [
            exp.ColumnDef(
                this=exp.to_identifier(c.name, quoted=True),
                kind=exp.DataType.build(
                    stored_type(c.pg_type) if isinstance(c, CatalogColumn) else _DATATYPE_TO_DUCKDB_CREATE[c.type],
                    dialect="duckdb"),
            )
            for c in relation.columns
        ]
        create = exp.Create(this=exp.Schema(this=table, expressions=column_defs), kind="TABLE")
        self._conn.execute(create.sql(dialect="duckdb"))
        self._registered_tables.add(relation.name.lower())
        self._relation_columns[relation.name.lower()] = {
            c.name: c.pg_type if isinstance(c, CatalogColumn) else None for c in relation.columns}
        if not relation.rows:
            return
        col_names = [c.name for c in relation.columns]
        params = [tuple(row.get(name) for name in col_names) for row in relation.rows]
        insert = exp.insert(
            expression=exp.Values(expressions=[exp.Tuple(expressions=[exp.Placeholder() for _ in col_names])]),
            into=table.copy(),
            columns=[exp.to_identifier(n, quoted=True) for n in col_names],
        )
        self._conn.executemany(insert.sql(dialect="duckdb"), params)

    def _register_definitions(self, keys: list[_Key]) -> None:
        """The texts ``format_type``, ``pg_get_constraintdef`` and ``pg_get_indexdef`` give, by OID."""
        tables = {
            "_slayer_type_names": list(FORMAT_TYPE_NAMES.items()),
            "_slayer_constraintdefs": [(k.oid, k.definition) for k in keys],
            "_slayer_indexdefs": [(k.index_oid, k.index_definition) for k in keys if k.kind == "p"],
        }
        columns: list[FacadeColumn | CatalogColumn] = [CatalogColumn(name="oid", pg_type="oid"),
                                                       CatalogColumn(name="text", pg_type="text")]
        for name, rows in tables.items():
            self._register_relation(CatalogRelation(name=name, columns=columns,
                                                    rows=[{"oid": oid, "text": text} for oid, text in rows]))

    def _register_stubs(self) -> None:
        macros = [
            "CREATE MACRO _slayer_format_type(p_oid, p_typmod) AS COALESCE("
            "    (SELECT text FROM _slayer_type_names WHERE oid = p_oid), CASE WHEN p_oid = 0 THEN '-' ELSE '???' END)",
            # A regtype's text: its type's name, ``-`` for 0, else the OID's digits.
            "CREATE MACRO _slayer_regtype_text(p_oid) AS CASE WHEN p_oid = 0 THEN '-' ELSE COALESCE("
            "    (SELECT text FROM _slayer_type_names WHERE oid = p_oid), CAST(p_oid AS VARCHAR)) END",
            "CREATE MACRO _slayer_constraintdef(p_oid) AS "
            "    (SELECT text FROM _slayer_constraintdefs WHERE oid = p_oid)",
            "CREATE MACRO _slayer_indexdef(p_oid) AS "
            "    (SELECT text FROM _slayer_indexdefs WHERE oid = p_oid)",
            "CREATE MACRO _slayer_obj_description(p_oid) AS "
            "    (SELECT description FROM pg_description "
            "     WHERE objoid = p_oid AND objsubid = 0 LIMIT 1)",
            "CREATE MACRO _slayer_col_description(p_oid, p_attnum) AS "
            "    (SELECT description FROM pg_description "
            "     WHERE objoid = p_oid AND objsubid = p_attnum LIMIT 1)",
            # One row per element: ``(stub).x`` the element, ``(stub).n`` its 1-based position. A comprehension, as
            # DuckDB 2 rejects the ``->`` lambda and 1.1–1.2 lack ``lambda i:``.
            "CREATE MACRO _slayer_pg_expandarray(p_arr) AS "
            "    UNNEST([struct_pack(x := p_arr[i], n := i) FOR i IN range(1, len(p_arr) + 1)])",
        ]
        for sql in macros:
            self._conn.execute(sql)
        self._conn.create_function(
            "slayer_regclass_oid", self._regclass_oid,
            ["VARCHAR"], "INTEGER",
        )

    def _regclass_oid(self, text: str | None) -> int:
        if text is None:
            return 0
        return self._regclass_map.get(text, self._regclass_map.get(text.lower(), 0))

    _SYNTHETIC_SCHEMAS: frozenset[str] = frozenset({
        "pg_catalog", "information_schema",
    })

    def _synthesize_missing_catalog_tables(
        self, root: exp.Expression,
    ) -> exp.Expression:
        """Replace unregistered ``pg_catalog.<x>``/``information_schema.<x>`` refs with an empty subquery.

        Columns are those the query references off the table; bare (user-schema)
        names never get synthesized, so typos stay loud.
        """
        replacements: list[tuple[exp.Table, exp.Subquery]] = []
        for tbl in root.find_all(exp.Table):
            schema = self._unserved_schema(tbl)
            if schema is None:
                continue
            name = str(tbl.name).lower()
            handle = tbl.alias or tbl.name
            columns = self._discover_referenced_columns(root, handle)
            if not columns:
                columns = ["oid"]  # e.g. ``SELECT *``: DuckDB needs something to project
            # Unaliased info-schema refs must be ``_is_<name>``, matching the column-qualifier rewrite.
            output_alias = handle
            if schema == "information_schema" and not tbl.alias:
                output_alias = f"_is_{name}"
            listed = {str(c.name) for any_ in root.find_all(exp.Any) for c in any_.find_all(exp.Column)}
            subq = self._build_empty_subquery(columns, alias=output_alias, arrays=listed)
            replacements.append((tbl, subq))
            logger.warning(
                "pg-facade: synthesized empty relation for unknown catalog "
                "table %r (columns: %s) — consider adding a stub in "
                "build_catalog_relations if this recurs.",
                (schema or "pg_catalog") + "." + name, ", ".join(columns),
            )
        for old, new in replacements:
            old.replace(new)
        return root

    def _served(self, schema: str, name: str) -> bool:
        """Whether catalog relation ``schema.name`` is registered; one that is not and is not read as empty (a removed
        relation, or any under ``strict``) is refused as an unknown relation."""
        if name in self._registered_tables or (
                schema == "information_schema" and f"_is_{name}" in self._registered_tables):
            return True
        if self._strict or (schema == "information_schema" and name in REMOVED_RELATIONS):
            raise TranslationError(f'relation "{schema}.{name}" does not exist', sqlstate=SQLSTATE_UNDEFINED_TABLE)
        return False

    def _unserved_schema(self, tbl: exp.Table) -> str | None:
        """The catalog schema ``tbl`` names when it is a relation this executor does not serve, else ``None``."""
        db_part = tbl.args.get("db")
        if db_part is None or not isinstance(tbl.this, exp.Identifier):  # a table function, e.g. generate_series
            return None
        schema = (str(db_part.this) if hasattr(db_part, "this") else str(db_part)).lower()
        if schema not in self._SYNTHETIC_SCHEMAS or self._served(schema, str(tbl.name).lower()):
            return None
        return schema

    @staticmethod
    def _discover_referenced_columns(
        root: exp.Expression, handle: str,
    ) -> list[str]:
        """Distinct column names referenced as ``handle.col`` or bare ``col``, first-seen order.

        Over-including bare columns is harmless: the synthetic relation is empty.
        """
        seen: dict[str, None] = {}
        handle_lower = handle.lower()
        for col in root.find_all(exp.Column):
            tbl_ident = col.args.get("table")
            if tbl_ident is not None:
                tbl_name = (
                    str(tbl_ident.this) if hasattr(tbl_ident, "this")
                    else str(tbl_ident)
                ).lower()
                if tbl_name != handle_lower:
                    continue
            colname = str(col.name)
            if colname and colname not in seen:
                seen[colname] = None
        return list(seen.keys())

    @staticmethod
    def _build_empty_subquery(
        columns: list[str], *, alias: str, arrays: frozenset[str] | set[str] = frozenset(),
    ) -> exp.Subquery:
        """Emit ``(SELECT NULL::VARCHAR AS c1, ... WHERE FALSE) AS <alias>``; a column in ``arrays`` (read by
        ``= ANY(…)``) is a ``VARCHAR[]``."""
        varchar = exp.DataType.build("VARCHAR", dialect="duckdb")
        listed = exp.DataType.build("VARCHAR[]", dialect="duckdb")
        parsed_sub = exp.select(
            *(exp.alias_(exp.cast(exp.null(), to=listed if c in arrays else varchar), c, quoted=True)
              for c in columns)
        ).where(exp.false())
        return exp.Subquery(
            this=parsed_sub,
            alias=exp.TableAlias(this=exp.to_identifier(alias)),
        )

    def execute(self, *, parsed: exp.Expression, sql: str) -> RowBatch:
        # Before the rewriter strips the qualifiers that mark a ref as catalog-qualified; an unquoted name reads lower case.
        parsed = self._synthesize_missing_catalog_tables(normalize_identifiers(parsed.copy(), dialect="postgres"))
        rewritten = self._rewriter.rewrite(parsed)
        try:
            duckdb_sql = rewritten.sql(dialect="duckdb")
            with self._lock:
                cursor = self._conn.execute(duckdb_sql)
                description = cursor.description
                data_rows = cursor.fetchall()
        except Exception as exc:  # noqa: BLE001 — every DuckDB failure surfaces
            logger.warning("catalog-sql exec failed: %s\nSQL: %s", exc, sql)
            raise TranslationError(str(exc)) from exc
        if description is None:
            return RowBatch(columns=[], rows=[])
        pg_types = _output_pg_types(rewritten, self._relation_columns)
        if pg_types is None or len(pg_types) != len(description):
            pg_types = [None] * len(description)
        columns: list[FacadeColumn] = []
        col_keys: list[str] = []
        seen_keys: dict[str, int] = {}
        for col, pg_type in zip(description, pg_types):
            name = col[0]
            typename = col[1] if len(col) > 1 else "VARCHAR"
            # Duplicate output names keep their wire name; dict keys get ``__<n>`` suffixes.
            base_key = name
            n = seen_keys.get(base_key, 0)
            seen_keys[base_key] = n + 1
            key = base_key if n == 0 else f"{base_key}__{n + 1}"
            columns.append(_result_column(name, str(typename), pg_type))
            col_keys.append(key)
        rows = [
            {col_keys[i]: value for i, value in enumerate(row)}
            for row in data_rows
        ]
        batch = RowBatch(columns=columns, rows=rows)
        # Non-schema attribute: positional row keys for wire emitters when names duplicate.
        object.__setattr__(batch, "_row_keys", col_keys)
        return batch


_EXECUTOR_CACHE_LIMIT = 4
_EXECUTOR_CACHE: "collections.OrderedDict[str, CatalogSqlExecutor]" = collections.OrderedDict()


_CACHE_LOCK = threading.Lock()


def _fingerprint(catalog: FacadeCatalog, datasource: str, type_names: TypeNames, strict: bool) -> str:
    """Stable executor cache key; tables sorted, columns not (their order drives ``attnum``)."""
    summary = [
        catalog.catalog_name,
        datasource,
        strict,
        sorted((t.value, type_names(t)) for t in DataType),
        sorted(sch.name for sch in catalog.schemas),  # an empty schema is listed too
        sorted([(sch.name, tbl.model_dump(mode="json")) for sch in catalog.schemas for tbl in sch.tables],
               key=lambda entry: (entry[0], entry[1]["name"])),
    ]
    payload = json.dumps(summary, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def executor_for(
    catalog: FacadeCatalog,
    datasource: str | None = None,
    *,
    extra_relations: Iterable[CatalogRelation] | None = None,
    type_names: TypeNames = udt_name,
    strict: bool = False,
) -> CatalogSqlExecutor:
    """Return a process-cached ``CatalogSqlExecutor`` for ``catalog``.

    ``datasource`` (default: first schema name) is what ``current_database()`` returns.
    Passing ``extra_relations`` bypasses the cache — hold the returned executor. ``strict``
    refuses a catalog relation the executor does not serve, rather than reading it as empty.
    """
    if datasource is None:
        datasource = (
            catalog.schemas[0].name if catalog.schemas else catalog.catalog_name
        )
    if extra_relations is not None:
        return CatalogSqlExecutor(
            catalog=catalog, datasource=datasource,
            extra_relations=extra_relations, type_names=type_names, strict=strict,
        )
    fp = _fingerprint(catalog, datasource, type_names, strict)
    with _CACHE_LOCK:
        cached = _EXECUTOR_CACHE.get(fp)
        if cached is not None:
            return cached
        executor = CatalogSqlExecutor(catalog=catalog, datasource=datasource, type_names=type_names, strict=strict)
        _EXECUTOR_CACHE[fp] = executor
        if len(_EXECUTOR_CACHE) > _EXECUTOR_CACHE_LIMIT:
            _EXECUTOR_CACHE.popitem(last=False)
        return executor


__all__ = [
    "CatalogRelation",
    "CatalogSqlExecutor",
    "KNOWN_SYSTEM_OIDS",
    "MEASURE_MARKER",
    "RELATIONSHIP",
    "build_catalog_relations",
    "executor_for",
    "is_catalog_only",
    "measure_type_name",
    "stable_oid",
    "udt_name",
]


_ = sqlglot  # quiet linters about the conditional import
