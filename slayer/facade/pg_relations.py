"""Postgres 14's catalog relations the wire serves: each one's columns and their Postgres types, in order, and the
type names ``format_type`` gives."""

from __future__ import annotations

from typing import Any

from slayer.core.enums import DataType

_Columns = tuple[tuple[str, str], ...]


def _columns(spec: str) -> _Columns:
    """``"name type, …"`` as ``(name, type)`` pairs."""
    return tuple((name, kind) for name, kind in (part.split() for part in spec.split(",")))


#: Each served ``pg_catalog`` relation's columns as Postgres 14 has them.
PG14_COLUMNS: dict[str, _Columns] = {
    "pg_namespace": _columns("oid oid, nspname name, nspowner oid, nspacl aclitem[]"),
    "pg_class": _columns(
        "oid oid, relname name, relnamespace oid, reltype oid, reloftype oid, relowner oid, relam oid, "
        "relfilenode oid, reltablespace oid, relpages int4, reltuples float4, relallvisible int4, reltoastrelid oid, "
        "relhasindex bool, relisshared bool, relpersistence char, relkind char, relnatts int2, relchecks int2, "
        "relhasrules bool, relhastriggers bool, relhassubclass bool, relrowsecurity bool, relforcerowsecurity bool, "
        "relispopulated bool, relreplident char, relispartition bool, relrewrite oid, relfrozenxid xid, "
        "relminmxid xid, relacl aclitem[], reloptions text[], relpartbound pg_node_tree"),
    "pg_attribute": _columns(
        "attrelid oid, attname name, atttypid oid, attstattarget int4, attlen int2, attnum int2, attndims int4, "
        "attcacheoff int4, atttypmod int4, attbyval bool, attalign char, attstorage char, attcompression char, "
        "attnotnull bool, atthasdef bool, atthasmissing bool, attidentity char, attgenerated char, "
        "attisdropped bool, attislocal bool, attinhcount int4, attcollation oid, attacl aclitem[], "
        "attoptions text[], attfdwoptions text[], attmissingval anyarray"),
    "pg_type": _columns(
        "oid oid, typname name, typnamespace oid, typowner oid, typlen int2, typbyval bool, typtype char, "
        "typcategory char, typispreferred bool, typisdefined bool, typdelim char, typrelid oid, typsubscript regproc, "
        "typelem oid, typarray oid, typinput regproc, typoutput regproc, typreceive regproc, typsend regproc, "
        "typmodin regproc, typmodout regproc, typanalyze regproc, typalign char, typstorage char, typnotnull bool, "
        "typbasetype oid, typtypmod int4, typndims int4, typcollation oid, typdefaultbin pg_node_tree, "
        "typdefault text, typacl aclitem[]"),
    "pg_proc": _columns(
        "oid oid, proname name, pronamespace oid, proowner oid, prolang oid, procost float4, prorows float4, "
        "provariadic oid, prosupport regproc, prokind char, prosecdef bool, proleakproof bool, proisstrict bool, "
        "proretset bool, provolatile char, proparallel char, pronargs int2, pronargdefaults int2, prorettype oid, "
        "proargtypes oidvector, proallargtypes oid[], proargmodes char[], proargnames text[], "
        "proargdefaults pg_node_tree, protrftypes oid[], prosrc text, probin text, prosqlbody pg_node_tree, "
        "proconfig text[], proacl aclitem[]"),
    "pg_settings": _columns(
        "name text, setting text, unit text, category text, short_desc text, extra_desc text, context text, "
        "vartype text, source text, min_val text, max_val text, enumvals text[], boot_val text, reset_val text, "
        "sourcefile text, sourceline int4, pending_restart bool"),
    "pg_description": _columns("objoid oid, classoid oid, objsubid int4, description text"),
    "pg_stat_user_tables": _columns(
        "relid oid, schemaname name, relname name, seq_scan int8, seq_tup_read int8, idx_scan int8, "
        "idx_tup_fetch int8, n_tup_ins int8, n_tup_upd int8, n_tup_del int8, n_tup_hot_upd int8, n_live_tup int8, "
        "n_dead_tup int8, n_mod_since_analyze int8, n_ins_since_vacuum int8, last_vacuum timestamptz, "
        "last_autovacuum timestamptz, last_analyze timestamptz, last_autoanalyze timestamptz, vacuum_count int8, "
        "autovacuum_count int8, analyze_count int8, autoanalyze_count int8"),
    "pg_enum": _columns("oid oid, enumtypid oid, enumsortorder float4, enumlabel name"),
    "pg_tables": _columns(
        "schemaname name, tablename name, tableowner name, tablespace name, hasindexes bool, hasrules bool, "
        "hastriggers bool, rowsecurity bool"),
    "pg_views": _columns("schemaname name, viewname name, viewowner name, definition text"),
    "pg_matviews": _columns(
        "schemaname name, matviewname name, matviewowner name, tablespace name, hasindexes bool, ispopulated bool, "
        "definition text"),
    "pg_constraint": _columns(
        "oid oid, conname name, connamespace oid, contype char, condeferrable bool, condeferred bool, "
        "convalidated bool, conrelid oid, contypid oid, conindid oid, conparentid oid, confrelid oid, "
        "confupdtype char, confdeltype char, confmatchtype char, conislocal bool, coninhcount int4, "
        "connoinherit bool, conkey int2[], confkey int2[], conpfeqop oid[], conppeqop oid[], conffeqop oid[], "
        "conexclop oid[], conbin pg_node_tree"),
    "pg_index": _columns(
        "indexrelid oid, indrelid oid, indnatts int2, indnkeyatts int2, indisunique bool, indisprimary bool, "
        "indisexclusion bool, indimmediate bool, indisclustered bool, indisvalid bool, indcheckxmin bool, "
        "indisready bool, indislive bool, indisreplident bool, indkey int2vector, indcollation oidvector, "
        "indclass oidvector, indoption int2vector, indexprs pg_node_tree, indpred pg_node_tree"),
    "pg_attrdef": _columns("oid oid, adrelid oid, adnum int2, adbin pg_node_tree"),
    "pg_am": _columns("oid oid, amname name, amhandler regproc, amtype char"),
    "pg_roles": _columns(
        "rolname name, rolsuper bool, rolinherit bool, rolcreaterole bool, rolcreatedb bool, rolcanlogin bool, "
        "rolreplication bool, rolconnlimit int4, rolpassword text, rolvaliduntil timestamptz, rolbypassrls bool, "
        "rolconfig text[], oid oid"),
    "pg_database": _columns(
        "oid oid, datname name, datdba oid, encoding int4, datcollate name, datctype name, datistemplate bool, "
        "datallowconn bool, datconnlimit int4, datlastsysoid oid, datfrozenxid xid, datminmxid xid, "
        "dattablespace oid, datacl aclitem[]"),
    "pg_collation": _columns(
        "oid oid, collname name, collnamespace oid, collowner oid, collprovider char, collisdeterministic bool, "
        "collencoding int4, collcollate name, collctype name, collversion text"),
    "pg_policy": _columns(
        "oid oid, polname name, polrelid oid, polcmd char, polpermissive bool, polroles oid[], "
        "polqual pg_node_tree, polwithcheck pg_node_tree"),
    "pg_trigger": _columns(
        "oid oid, tgrelid oid, tgparentid oid, tgname name, tgfoid oid, tgtype int2, tgenabled char, "
        "tgisinternal bool, tgconstrrelid oid, tgconstrindid oid, tgconstraint oid, tgdeferrable bool, "
        "tginitdeferred bool, tgnargs int2, tgattr int2vector, tgargs bytea, tgqual pg_node_tree, tgoldtable name, "
        "tgnewtable name"),
    "pg_inherits": _columns("inhrelid oid, inhparent oid, inhseqno int4, inhdetachpending bool"),
    "pg_publication": _columns(
        "oid oid, pubname name, pubowner oid, puballtables bool, pubinsert bool, pubupdate bool, pubdelete bool, "
        "pubtruncate bool, pubviaroot bool"),
    "pg_publication_rel": _columns("oid oid, prpubid oid, prrelid oid"),
    "pg_publication_tables": _columns("pubname name, schemaname name, tablename name"),
    "pg_partitioned_table": _columns(
        "partrelid oid, partstrat char, partnatts int2, partdefid oid, partattrs int2vector, partclass oidvector, "
        "partcollation oidvector, partexprs pg_node_tree"),
    "pg_rewrite": _columns(
        "oid oid, rulename name, ev_class oid, ev_type char, ev_enabled char, is_instead bool, ev_qual pg_node_tree, "
        "ev_action pg_node_tree"),
    "pg_extension": _columns(
        "oid oid, extname name, extowner oid, extnamespace oid, extrelocatable bool, extversion text, "
        "extconfig oid[], extcondition text[]"),
    "pg_sequence": _columns(
        "seqrelid oid, seqtypid oid, seqstart int8, seqincrement int8, seqmax int8, seqmin int8, seqcache int8, "
        "seqcycle bool"),
    "pg_range": _columns(
        "rngtypid oid, rngsubtype oid, rngmultitypid oid, rngcollation oid, rngsubopc oid, rngcanonical regproc, "
        "rngsubdiff regproc"),
}

#: Each Postgres type as the in-memory database stores it; an array type is its element's, as a list.
_STORED: dict[str, str] = {
    "oid": "BIGINT", "regproc": "BIGINT", "xid": "BIGINT", "int2": "SMALLINT", "int4": "INTEGER", "int8": "BIGINT",
    "float4": "REAL", "float8": "DOUBLE", "bool": "BOOLEAN", "name": "VARCHAR", "text": "VARCHAR", "char": "VARCHAR",
    "pg_node_tree": "VARCHAR", "anyarray": "VARCHAR", "bytea": "VARCHAR", "aclitem": "VARCHAR",
    "timestamptz": "TIMESTAMP", "int2vector": "SMALLINT[]", "oidvector": "BIGINT[]",
}
_ZERO_TYPES = frozenset({"oid", "regproc", "xid", "int2", "int4", "int8", "float4", "float8"})


def stored_type(pg_type: str) -> str:
    """The in-memory database's type for Postgres type ``pg_type``."""
    if pg_type.endswith("[]"):
        return _STORED[pg_type[:-2]] + "[]"
    return _STORED[pg_type]


_LOGICAL: dict[str, DataType] = {
    "oid": DataType.INTEGER, "regproc": DataType.INTEGER, "xid": DataType.INTEGER, "int2": DataType.INTEGER,
    "int4": DataType.INTEGER, "int8": DataType.INTEGER, "float4": DataType.FLOAT, "float8": DataType.FLOAT,
    "bool": DataType.BOOLEAN, "timestamptz": DataType.DATETIME,
}


def logical_type(pg_type: str) -> DataType:
    """The ``DataType`` a value of Postgres type ``pg_type`` is read as; an array (``int2vector``, …) an ``Array``."""
    if pg_type.endswith("[]") or stored_type(pg_type).endswith("[]"):
        return DataType.ARRAY
    return _LOGICAL.get(pg_type, DataType.STRING)


def default_value(pg_type: str) -> Any:
    """A column's value where a row gives none: false for a flag, 0 for a number or an OID, else NULL."""
    if pg_type == "bool":
        return False
    return 0 if pg_type in _ZERO_TYPES else None


#: The OID of the ``btree`` access method, every primary key's index's.
BTREE_AM_OID = 403
_SCALAR_TYPE_NAMES: dict[int, str] = {
    16: "boolean", 17: "bytea", 18: '"char"', 19: "name", 20: "bigint", 21: "smallint", 23: "integer", 25: "text",
    26: "oid", 114: "json", 700: "real", 701: "double precision", 1042: "character", 1043: "character varying",
    1082: "date", 1083: "time without time zone", 1114: "timestamp without time zone",
    1184: "timestamp with time zone", 1700: "numeric", 3802: "jsonb", 22: "int2vector", 24: "regproc", 28: "xid",
    30: "oidvector", 194: "pg_node_tree", 1033: "aclitem", 2277: "anyarray",
}
#: Postgres 14's ``pg_type`` rows for every type the wire reports: ``(oid, typname, typlen, typbyval, typtype,
#: typcategory, typalign, typstorage, typelem, typarray)``.
PG14_TYPES: tuple[tuple[int, str, int, bool, str, str, str, str, int, int], ...] = (
    (16, 'bool', 1, True, 'b', 'B', 'c', 'p', 0, 1000),
    (1000, '_bool', -1, False, 'b', 'A', 'i', 'x', 16, 0),
    (17, 'bytea', -1, False, 'b', 'U', 'i', 'x', 0, 1001),
    (1001, '_bytea', -1, False, 'b', 'A', 'i', 'x', 17, 0),
    (18, 'char', 1, True, 'b', 'S', 'c', 'p', 0, 1002),
    (1002, '_char', -1, False, 'b', 'A', 'i', 'x', 18, 0),
    (19, 'name', 64, False, 'b', 'S', 'c', 'p', 18, 1003),
    (1003, '_name', -1, False, 'b', 'A', 'i', 'x', 19, 0),
    (20, 'int8', 8, True, 'b', 'N', 'd', 'p', 0, 1016),
    (1016, '_int8', -1, False, 'b', 'A', 'd', 'x', 20, 0),
    (21, 'int2', 2, True, 'b', 'N', 's', 'p', 0, 1005),
    (1005, '_int2', -1, False, 'b', 'A', 'i', 'x', 21, 0),
    (22, 'int2vector', -1, False, 'b', 'A', 'i', 'p', 21, 1006),
    (1006, '_int2vector', -1, False, 'b', 'A', 'i', 'x', 22, 0),
    (23, 'int4', 4, True, 'b', 'N', 'i', 'p', 0, 1007),
    (1007, '_int4', -1, False, 'b', 'A', 'i', 'x', 23, 0),
    (24, 'regproc', 4, True, 'b', 'N', 'i', 'p', 0, 1008),
    (1008, '_regproc', -1, False, 'b', 'A', 'i', 'x', 24, 0),
    (25, 'text', -1, False, 'b', 'S', 'i', 'x', 0, 1009),
    (1009, '_text', -1, False, 'b', 'A', 'i', 'x', 25, 0),
    (26, 'oid', 4, True, 'b', 'N', 'i', 'p', 0, 1028),
    (1028, '_oid', -1, False, 'b', 'A', 'i', 'x', 26, 0),
    (28, 'xid', 4, True, 'b', 'U', 'i', 'p', 0, 1011),
    (1011, '_xid', -1, False, 'b', 'A', 'i', 'x', 28, 0),
    (30, 'oidvector', -1, False, 'b', 'A', 'i', 'p', 26, 1013),
    (1013, '_oidvector', -1, False, 'b', 'A', 'i', 'x', 30, 0),
    (194, 'pg_node_tree', -1, False, 'b', 'S', 'i', 'x', 0, 0),
    (700, 'float4', 4, True, 'b', 'N', 'i', 'p', 0, 1021),
    (1021, '_float4', -1, False, 'b', 'A', 'i', 'x', 700, 0),
    (701, 'float8', 8, True, 'b', 'N', 'd', 'p', 0, 1022),
    (1022, '_float8', -1, False, 'b', 'A', 'd', 'x', 701, 0),
    (1033, 'aclitem', 12, False, 'b', 'U', 'i', 'p', 0, 1034),
    (1034, '_aclitem', -1, False, 'b', 'A', 'i', 'x', 1033, 0),
    (1082, 'date', 4, True, 'b', 'D', 'i', 'p', 0, 1182),
    (1182, '_date', -1, False, 'b', 'A', 'i', 'x', 1082, 0),
    (1083, 'time', 8, True, 'b', 'D', 'd', 'p', 0, 1183),
    (1183, '_time', -1, False, 'b', 'A', 'd', 'x', 1083, 0),
    (1114, 'timestamp', 8, True, 'b', 'D', 'd', 'p', 0, 1115),
    (1115, '_timestamp', -1, False, 'b', 'A', 'd', 'x', 1114, 0),
    (1184, 'timestamptz', 8, True, 'b', 'D', 'd', 'p', 0, 1185),
    (1185, '_timestamptz', -1, False, 'b', 'A', 'd', 'x', 1184, 0),
    (1700, 'numeric', -1, False, 'b', 'N', 'i', 'm', 0, 1231),
    (1231, '_numeric', -1, False, 'b', 'A', 'i', 'x', 1700, 0),
    (2277, 'anyarray', -1, False, 'p', 'P', 'd', 'x', 0, 0),
)
#: ``format_type``'s name for each type OID it names; an array is its element's name and ``[]``.
FORMAT_TYPE_NAMES: dict[int, str] = {**_SCALAR_TYPE_NAMES, **{
    oid: f"{_SCALAR_TYPE_NAMES[elem]}[]" for oid, _name, _len, _byval, _type, category, _align, _storage, elem, _array
    in PG14_TYPES if category == "A" and oid not in _SCALAR_TYPE_NAMES}}
